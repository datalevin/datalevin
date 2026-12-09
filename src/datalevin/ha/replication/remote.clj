;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.replication.remote
  "Fetch remote WAL and watermarks, and run concurrent peer probes."
  (:require
   [clojure.string :as s]
   [datalevin.constants :as c]
   [datalevin.ha.client-cache :as cache]
   [datalevin.ha.util :as hu
    :refer [ha-request-timeout-ms ha-thread-label saturated-long-add
            shutdown-ha-executor!]]
   [datalevin.remote :as r]
   [datalevin.util :refer [raise]])
  (:import
   [java.net ConnectException URI]
   [java.nio.channels ClosedChannelException]
   [java.util.concurrent Callable ExecutorCompletionService
    ExecutorService Executors ForkJoinPool Future ThreadFactory TimeUnit]
   [java.util.concurrent.atomic AtomicLong]))

(def ^:private endpoint-pattern
  #"^(.+):([0-9]+)$")

(defn- parse-endpoint
  [endpoint]
  (when-let [[_ host port-str] (and (string? endpoint)
                                    (re-matches endpoint-pattern endpoint))]
    (let [port (parse-long port-str)]
      (when (and (not (s/blank? host))
                 (integer? port)
                 (<= 1 (long port) 65535))
        {:host host :port (long port)}))))

(defn- ha-client-credentials
  [m]
  (or (:ha-client-credentials m)
      {:username c/default-username
       :password c/default-password}))

(defn ha-endpoint-uri
  [db-name endpoint m]
  (when-let [{:keys [host port]} (parse-endpoint endpoint)]
    (let [{:keys [username password]} (ha-client-credentials m)]
      (str (URI. "dtlv"
                 (str username ":" password)
                 host
                 (int port)
                 (str "/" db-name)
                 nil
                 nil)))))

(defn fetch-ha-endpoint-watermark-lsn
  [db-name m endpoint local-last-applied-lsn]
  (let [local-endpoint (:ha-local-endpoint m)]
    (cond
      (or (nil? endpoint) (s/blank? endpoint))
      {:reachable? false
       :reason :missing-endpoint}

      (= endpoint local-endpoint)
      {:reachable? true
       :last-applied-lsn (local-last-applied-lsn m)
       :ha-authority-owner-node-id (:ha-authority-owner-node-id m)
       :ha-authority-term (:ha-authority-term m)
       :ha-role (:ha-role m)
       :ha-runtime? (boolean (:ha-authority m))
       :source :local}

      :else
      (if-let [uri (ha-endpoint-uri db-name endpoint m)]
        (let [client-opts
              {:pool-size 1
               :time-out (ha-request-timeout-ms m 5000)}]
          (try
            (cache/with-cached-ha-client
              m uri db-name client-opts
              (fn [client]
                (let [watermarks
                      (try
                        (cache/ha-client-request
                         client
                         :ha-watermark
                         [db-name :replication]
                         false)
                        (catch Exception e
                          (if (cache/unknown-ha-watermark-command? e)
                            (cache/ha-client-request
                             client
                             :txlog-watermarks
                             [db-name]
                             false)
                            (throw e))))]
                  {:reachable? true
                   :last-applied-lsn
                   (long (or (:last-applied-lsn watermarks) 0))
                   :txlog-last-applied-lsn
                   (long (or (:txlog-last-applied-lsn watermarks)
                             (:last-applied-lsn watermarks)
                             0))
                   :ha-local-last-applied-lsn
                   (some-> (:ha-local-last-applied-lsn watermarks) long)
                   :ha-authority-owner-node-id
                   (some-> (:ha-authority-owner-node-id watermarks) long)
                   :ha-authority-term
                   (some-> (:ha-authority-term watermarks) long)
                   :ha-role (:ha-role watermarks)
                   :ha-runtime? (:ha-runtime? watermarks)
                   :ha-control-node-leader?
                   (:ha-control-node-leader? watermarks)
                   :ha-control-node-state
                   (:ha-control-node-state watermarks)
                   :source (if (:ha-runtime? watermarks)
                             :remote-ha-runtime
                             :remote)})))
            (catch Exception e
              {:reachable? false
               :reason :endpoint-watermark-fetch-failed
               :message (ex-message e)})))
        {:reachable? false
         :reason :invalid-endpoint
         :endpoint endpoint}))))

(defn fetch-ha-leader-txlog-batch
  [db-name m leader-endpoint from-lsn upto-lsn]
  (if-let [uri (ha-endpoint-uri db-name leader-endpoint m)]
    (let [client-opts
          {:pool-size 1
           :time-out (ha-request-timeout-ms m 10000)}]
      (cache/with-cached-ha-client
        m uri db-name client-opts
        (fn [client]
          (r/fetch-tx-log-rows client db-name from-lsn upto-lsn
                               cache/ha-client-request))))
    (raise "Invalid HA leader endpoint for txlog fetch"
             {:error :ha/follower-invalid-leader-endpoint
              :leader-endpoint leader-endpoint})))

(def ^:private ha-probe-max-threads
  (-> (.availableProcessors (Runtime/getRuntime))
      (* 2)
      (max 4)
      (min 16)))

(def ^:private ^AtomicLong ha-probe-thread-seq
  (AtomicLong. 0))

(defn- new-ha-probe-thread-factory
  ([] (new-ha-probe-thread-factory nil))
  ([label]
   (let [^ThreadFactory delegate (Executors/defaultThreadFactory)]
     (reify ThreadFactory
       (newThread [_ runnable]
         (doto (.newThread delegate runnable)
           (.setName
            (str "datalevin-ha-probe"
                 (when label (str "-" label))
                 "-"
                 (.incrementAndGet ^AtomicLong ha-probe-thread-seq)))
           (.setDaemon true)))))))

(def ^:private ^ExecutorService default-ha-probe-executor
  (ForkJoinPool/commonPool))

(defn stop-ha-probe-executor!
  [db-name executor]
  (when (and executor
             (not (identical? executor default-ha-probe-executor)))
    (shutdown-ha-executor! executor
                           "HA probe executor"
                           {:db-name db-name})))

(defn new-ha-probe-executor
  [db-name]
  (Executors/newFixedThreadPool
   (int ha-probe-max-threads)
   (new-ha-probe-thread-factory (ha-thread-label db-name))))

(defn- ha-probe-executor-for
  [m]
  (or (:ha-probe-executor m)
      default-ha-probe-executor))

(defn ha-probe-round-timeout-ms
  [m]
  (long (max 1
             (long (or (:ha-probe-round-timeout-ms m)
                       (ha-request-timeout-ms m 1000))))))

(defn ha-parallel-mapv
  [m f coll timeout-value-fn round-timeout-ms make-task]
  (let [items (if (vector? coll)
                coll
                (vec coll))
        n     (count items)]
    (cond
      (zero? n)
      []

      (= 1 n)
      [(f (first items))]

      :else
      (let [^ExecutorService executor (ha-probe-executor-for m)
            ^ExecutorCompletionService completion
            (ExecutorCompletionService. executor)
            ^objects results          (object-array n)
            ^objects values           (object-array n)
            ^objects errors           (object-array n)
            ^objects futures          (object-array n)
            completed                 (boolean-array n)
            timeout-ms                (long (round-timeout-ms m))
            deadline-nanos
            (saturated-long-add
              (long (hu/ha-now-nanos))
              (.toNanos TimeUnit/MILLISECONDS timeout-ms))]
        (dotimes [idx n]
          (aset futures idx
                (.submit completion
                         ^Callable
                         (make-task
                           (int idx)
                           (nth items idx)
                           f
                           values
                           errors))))
        (letfn [(finish [^long first-failure]
                  (if (neg? first-failure)
                    (loop [idx 0
                           acc (transient [])]
                      (if (< idx n)
                        (recur (unchecked-inc-int idx)
                               (conj! acc (aget results idx)))
                        (persistent! acc)))
                    (let [index (int first-failure)
                          item  (nth items index)
                          error (aget errors index)
                          failure-count
                          (loop [idx   0
                                 count (long 0)]
                            (if (< idx n)
                              (recur (unchecked-inc-int idx)
                                     (if (and (aget completed idx)
                                              (some? (aget errors idx)))
                                       (unchecked-inc count)
                                       count))
                              count))]
                      (throw
                        (ex-info "HA parallel probe task failed"
                                 {:error         :ha/parallel-probe-failed
                                  :index         index
                                  :item          item
                                  :failure-count failure-count}
                                 error)))))
                (record-completion [^long remaining
                                    ^long first-failure
                                    ^Future completed-future]
                  (let [idx (int ^Integer (.get completed-future))]
                    (if (aget completed idx)
                      [remaining first-failure]
                      (do
                        (aset completed idx true)
                        (when-not (some? (aget errors idx))
                          (aset results idx (aget values idx)))
                        [(unchecked-dec remaining)
                         (if (and (neg? first-failure)
                                  (some? (aget errors idx)))
                           (long idx)
                           first-failure)]))))
                (drain-ready [^long remaining ^long first-failure]
                  (loop [remaining     remaining
                         first-failure first-failure]
                    (if-let [completed-future (.poll completion)]
                      (let [[next-remaining next-first-failure]
                            (record-completion
                              remaining
                              first-failure
                              completed-future)
                            remaining     (long next-remaining)
                            first-failure (long next-first-failure)]
                        (recur remaining first-failure))
                      [remaining first-failure])))
                (timeout-items []
                  (loop [idx 0
                         acc (transient [])]
                    (if (< idx n)
                      (recur (unchecked-inc-int idx)
                             (if (aget completed idx)
                               acc
                               (conj! acc (nth items idx))))
                      (persistent! acc))))
                (assign-timeout-results! []
                  (dotimes [idx n]
                    (when-not (aget completed idx)
                      (aset results idx
                            (timeout-value-fn (nth items idx))))))
                (cancel-pending! []
                  (dotimes [idx n]
                    (when-not (aget completed idx)
                      (when-let [^Future future (aget futures idx)]
                        (.cancel future true)))))]
          (loop [remaining     (long n)
                 first-failure (long -1)]
            (let [remaining     (long remaining)
                  first-failure (long first-failure)]
              (if (zero? remaining)
                (finish first-failure)
                ;; A zero-duration timed poll also observes interruption when
                ;; a result is already queued, just like the blocking wait.
                (let [completed-future
                      (or (.poll completion 0 TimeUnit/NANOSECONDS)
                          (let [remaining-nanos
                                (unchecked-subtract (long deadline-nanos)
                                                    (long (hu/ha-now-nanos)))]
                            (when (pos? remaining-nanos)
                              (.poll completion remaining-nanos
                                     TimeUnit/NANOSECONDS))))]
                  (if completed-future
                    (let [[next-remaining next-first-failure]
                          (record-completion
                            remaining
                            first-failure
                            completed-future)
                          remaining     (long next-remaining)
                          first-failure (long next-first-failure)]
                      (recur remaining first-failure))
                    (let [[next-remaining next-first-failure]
                          (drain-ready remaining first-failure)
                          remaining     (long next-remaining)
                          first-failure (long next-first-failure)]
                      (if (zero? remaining)
                        (finish first-failure)
                        (do
                          (cancel-pending!)
                          (if timeout-value-fn
                            (do
                              (assign-timeout-results!)
                              (finish first-failure))
                            (raise
                              "HA parallel probe timed out"
                              {:error         :ha/parallel-probe-timeout
                               :timeout-ms    timeout-ms
                               :pending-count remaining
                               :items         (timeout-items)})))))))))))))))

(defn normalize-leader-watermark-result
  [lease result]
  (let [leader-endpoint (:leader-endpoint lease)
        authority-lsn   (long (or (:leader-last-applied-lsn lease) 0))]
    (if (:reachable? result)
      (update result
              :last-applied-lsn
              #(long (or % authority-lsn)))
      (cond-> result
        (= :missing-endpoint (:reason result))
        (assoc :reason :missing-leader-endpoint)

        (= :invalid-endpoint (:reason result))
        (assoc :reason :invalid-leader-endpoint
               :leader-endpoint leader-endpoint)

        (= :endpoint-watermark-fetch-failed (:reason result))
        (assoc :reason :leader-watermark-fetch-failed)))))

(defn- ha-member-watermark-endpoints
  ([m]
   (ha-member-watermark-endpoints m nil))
  ([m extra-endpoints]
   (->> (concat [(:ha-local-endpoint m)]
                extra-endpoints
                (map :endpoint (:ha-members m)))
        (filter #(and (string? %)
                      (not (s/blank? %))))
        distinct
        vec)))

(defn ha-member-watermarks
  [parallel-mapv fetch-watermark db-name m extra-endpoints
   prefetched-watermarks]
  (let [endpoints (ha-member-watermark-endpoints m extra-endpoints)]
    (into {}
          (parallel-mapv
           m
           (fn [endpoint]
             [endpoint
              (if (contains? prefetched-watermarks endpoint)
                (get prefetched-watermarks endpoint)
                (fetch-watermark db-name m endpoint))])
           endpoints
           (fn [endpoint]
             [endpoint
              {:reachable? false
               :reason :endpoint-watermark-fetch-timed-out}])))))

(defn highest-reachable-watermark
  [m watermarks]
  (let [local-endpoint (:ha-local-endpoint m)]
    (reduce-kv
     (fn [best endpoint watermark]
       (if-not (:reachable? watermark)
         best
         (let [last-applied-lsn
               (long (or (:last-applied-lsn watermark) 0))
               candidate {:endpoint endpoint
                          :last-applied-lsn last-applied-lsn
                          :watermark watermark}]
           (cond
             (nil? best)
             candidate

             (> last-applied-lsn
                (long (:last-applied-lsn best)))
             candidate

             (and (= last-applied-lsn
                     (long (:last-applied-lsn best)))
                  (= endpoint local-endpoint)
                  (not= endpoint (:endpoint best)))
             candidate

             :else
             best))))
     nil
     watermarks)))

(defn transport-failure?
  [e]
  (boolean
   (some
    (fn [cause]
      (let [message (ex-message cause)]
        (or (instance? ClosedChannelException cause)
            (instance? ConnectException cause)
            (and (string? message)
                 (or (s/includes? message "Socket channel is closed.")
                     (s/includes? message "ClosedChannelException")
                     (s/includes? message "Unable to connect to server:")
                     (s/includes? message "Connection refused")
                     (s/includes? message "Connection reset by peer")
                     (s/includes? message "Broken pipe"))))))
    (take-while some? (iterate ex-cause e)))))
