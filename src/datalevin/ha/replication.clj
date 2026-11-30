;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.replication
  "Consensus-lease follower replication, probe, and local-store helpers."
  (:require
   [clojure.string :as s]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.custom-value :as cv]
   [datalevin.db :as db]
   [datalevin.ha.client-cache :as cache]
   [datalevin.ha.lease :as lease]
   [datalevin.ha.replication.bootstrap :as boot]
   [datalevin.ha.replication.store :as store]
   [datalevin.ha.snapshot :as snap]
   [datalevin.ha.util :as hu]
   [datalevin.interface :as i]
   [datalevin.index :as idx]
   [datalevin.kv :as kv]
   [datalevin.remote :as r]
   [datalevin.storage :as st]
   [datalevin.util :as u :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [datalevin.bits Indexable Retrieved CustomReference]
   [datalevin.interface IStore]
   [java.net ConnectException URI]
   [java.nio ByteBuffer]
   [java.nio.channels ClosedChannelException]
   [java.util.concurrent Callable ExecutorCompletionService
    ExecutorService Executors ForkJoinPool Future ThreadFactory TimeUnit]
   [java.util.concurrent.atomic AtomicLong]))

(defn- ha-replay-debug-enabled?
  []
  (u/env-enabled? "HA_REPLAY_DEBUG"))

(defmacro ^:private ha-replay-debug!
  [enabled? event data]
  `(when ~enabled?
     (binding [*out* *err*]
       (prn (assoc ~data :ha-replay-debug true :event ~event)))))

(def ^:private long-max2 hu/long-max2)
(def ^:private long-min2 hu/long-min2)
(def ^:private saturated-long-add hu/saturated-long-add)
(def ^:private ordered-ha-members hu/ordered-ha-members)
(def ^:private shutdown-ha-executor! hu/shutdown-ha-executor!)
(def ^:private ha-thread-label hu/ha-thread-label)
(def ^:private ha-request-timeout-ms hu/ha-request-timeout-ms)
(def effective-ha-runtime-local-opts hu/effective-ha-runtime-local-opts)
(def merge-ha-runtime-local-opts hu/merge-ha-runtime-local-opts)

(def ^:dynamic *ha-current-state-fn*
  (fn []
    nil))

(declare with-store-runtime-bindings)

(def ^:private read-ha-local-snapshot-current-lsn
  store/read-ha-local-snapshot-current-lsn)
(def ^:private read-ha-local-payload-lsn store/read-ha-local-payload-lsn)
(def ^:redef ha-local-watermark-snapshot-key
  store/ha-local-watermark-snapshot-key)
(def ^:redef fresh-ha-local-watermark-snapshot
  store/fresh-ha-local-watermark-snapshot)

(defn- raw-local-kv-store
  [m]
  (with-store-runtime-bindings
    #(store/raw-local-kv-store m)))

(defn- explicit-raw-local-kv-store
  [m]
  (store/explicit-raw-local-kv-store m))

(defn- ^:redef persist-ha-local-applied-lsn!
  [m applied-lsn]
  (with-store-runtime-bindings
    #(store/persist-ha-local-applied-lsn! m applied-lsn)))

(defn- note-ha-bootstrap-installed-state
  [m installed-lsn source-endpoint snapshot-lsn now-ms persisted-installed-lsn]
  (store/note-ha-bootstrap-installed-state
   m installed-lsn source-endpoint snapshot-lsn now-ms
   persisted-installed-lsn))

(defn- maybe-persist-ha-follower-local-applied-lsn
  [m applied-lsn now-ms]
  (with-store-runtime-bindings
    #(store/maybe-persist-ha-follower-local-applied-lsn*
      persist-ha-local-applied-lsn!
      m applied-lsn now-ms)))

(defn ^:redef read-ha-snapshot-payload-lsn
  [m]
  (with-store-runtime-bindings
    #(store/read-ha-snapshot-payload-lsn m)))

(defn ^:redef read-ha-local-last-applied-lsn
  [m]
  (with-store-runtime-bindings
    #(store/read-ha-local-last-applied-lsn m)))

(defn persist-ha-runtime-local-applied-lsn!
  [m]
  (with-store-runtime-bindings
    #(store/persist-ha-runtime-local-applied-lsn! m)))

(defn- ha-local-last-applied-lsn
  [m]
  (with-store-runtime-bindings
    #(store/ha-local-last-applied-lsn m)))

(defn ^:redef refresh-ha-local-watermarks
  [m]
  (with-store-runtime-bindings
    #(store/refresh-ha-local-watermarks m)))

(defn ^:redef ha-promotion-lag-guard
  ([m observed-lease]
   (with-store-runtime-bindings
     #(store/ha-promotion-lag-guard m observed-lease)))
  ([m observed-lease local-last-applied-lsn]
   (with-store-runtime-bindings
     #(store/ha-promotion-lag-guard
       m observed-lease local-last-applied-lsn))))

(defn ^:redef fresh-ha-promotion-local-last-applied-lsn
  [m observed-lease]
  (with-store-runtime-bindings
    #(store/fresh-ha-promotion-local-last-applied-lsn
      m observed-lease)))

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

(declare default-ha-probe-executor)

(defn ^:redef stop-ha-probe-executor!
  [db-name executor]
  (when (and executor
             (not (identical? executor default-ha-probe-executor)))
    (shutdown-ha-executor! executor
                           "HA probe executor"
                           {:db-name db-name})))

(defn- ha-client-credentials
  [m]
  (or (:ha-client-credentials m)
      {:username c/default-username
       :password c/default-password}))

(defn- ha-endpoint-uri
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

(def ^:redef sync-ha-snapshot-install-target!
  snap/sync-ha-snapshot-install-target!)
(def ha-snapshot-install-marker-path
  snap/ha-snapshot-install-marker-path)
(def recover-ha-local-store-dir-if-needed!
  snap/recover-ha-local-store-dir-if-needed!)
(def ^:private close-ha-local-store! snap/close-ha-local-store!)
(def ^:private refresh-ha-local-dt-db snap/refresh-ha-local-dt-db)

(def ^:private ha-local-store-reopen-info-key
  store/ha-local-store-reopen-info-key)

(def ^:dynamic *ha-with-local-store-swap-fn*
  (fn [f]
    (f)))

(defn- with-ha-local-store-swap
  [f]
  (*ha-with-local-store-swap-fn* f))

(def ^:dynamic *ha-with-local-store-read-fn*
  (fn [f]
    (f)))

(defn- with-store-runtime-bindings
  [f]
  (binding [store/*ha-current-state-fn* *ha-current-state-fn*
            store/*ha-with-local-store-swap-fn* *ha-with-local-store-swap-fn*
            store/*ha-with-local-store-read-fn* *ha-with-local-store-read-fn*]
    (f)))

(defn recover-ha-local-store-if-needed
  ([store]
   (recover-ha-local-store-if-needed store nil))
  ([store open-opts]
   (store/recover-ha-local-store-if-needed store open-opts)))

(defn- reopen-ha-local-store-if-needed
  [m]
  (with-store-runtime-bindings
    #(store/reopen-ha-local-store-if-needed m)))

(defn- ha-local-store-reopen-info
  [m]
  (with-store-runtime-bindings
    #(store/ha-local-store-reopen-info m)))

(defn- ^:redef reopen-ha-local-store-from-info
  [m {:keys [env-dir store-opts]}]
  (with-store-runtime-bindings
    #(store/reopen-ha-local-store-from-info
      m {:env-dir env-dir
         :store-opts store-opts})))

(defn- normalize-ha-bootstrap-retry-state
  [candidate-m fallback-m reopen-info]
  (with-store-runtime-bindings
    #(boot/normalize-ha-bootstrap-retry-state
      candidate-m fallback-m reopen-info)))

(defn- reconcile-ha-installed-snapshot-state
  ([m snapshot-lsn]
   (reconcile-ha-installed-snapshot-state m snapshot-lsn nil))
  ([m snapshot-lsn trusted-max-lsn]
   (with-store-runtime-bindings
     #(boot/reconcile-ha-installed-snapshot-state
       m snapshot-lsn trusted-max-lsn)))
  ([m snapshot-lsn trusted-max-lsn apply-record-fn]
   (with-store-runtime-bindings
     #(boot/reconcile-ha-installed-snapshot-state
       m snapshot-lsn trusted-max-lsn apply-record-fn))))

(defn ^:redef fetch-ha-endpoint-watermark-lsn
  [db-name m endpoint]
  (let [local-endpoint (:ha-local-endpoint m)]
    (cond
      (or (nil? endpoint) (s/blank? endpoint))
      {:reachable? false
       :reason :missing-endpoint}

      (= endpoint local-endpoint)
      {:reachable? true
       :last-applied-lsn (ha-local-last-applied-lsn m)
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

(def ^:redef open-ha-snapshot-remote-store!
  r/open-kv)

(def ^:redef copy-ha-remote-store!
  i/copy)

(def ^:redef unpin-ha-remote-store-backup-floor!
  i/txlog-unpin-backup-floor!)

(def ^:redef close-ha-snapshot-remote-store!
  i/close-kv)

(defn- ha-snapshot-remote-open-opts
  [timeout-ms]
  {:wal? true
   :client-opts {:pool-size 1
                 :time-out timeout-ms}})

(defn- safe-fetch-ha-endpoint-watermark-lsn
  [db-name m endpoint]
  (try
    (fetch-ha-endpoint-watermark-lsn db-name m endpoint)
    (catch Exception e
      {:reachable? false
       :reason :endpoint-watermark-fetch-failed
       :endpoint endpoint
       :message (ex-message e)})))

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

(defn ^:redef new-ha-probe-executor
  [db-name]
  (Executors/newFixedThreadPool
   (int ha-probe-max-threads)
   (new-ha-probe-thread-factory (ha-thread-label db-name))))

(defn- ha-probe-executor-for
  [m]
  (or (:ha-probe-executor m)
      default-ha-probe-executor))

(defn ^:redef ha-probe-round-timeout-ms
  [m]
  (long (max 1
             (long (or (:ha-probe-round-timeout-ms m)
                       (ha-request-timeout-ms m 1000))))))

(deftype ^:private HaParallelProbeTask [^int index
                                        item
                                        ^clojure.lang.IFn f
                                        values
                                        errors]
  Callable
  (call [_]
    (let [^objects values values
          ^objects errors  errors
          idx              (int index)]
      (try
        (aset values idx (f item))
        (Integer/valueOf idx)
        (catch Throwable t
          (aset errors idx t)
          (Integer/valueOf idx))))))

(defn- ha-parallel-mapv
  ([f coll]
   (ha-parallel-mapv nil f coll))
  ([m f coll]
   (ha-parallel-mapv m f coll nil))
  ([m f coll timeout-value-fn]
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
             timeout-ms                (long (ha-probe-round-timeout-ms m))
             deadline-nanos
             (saturated-long-add
               (long (hu/ha-now-nanos))
               (.toNanos TimeUnit/MILLISECONDS timeout-ms))]
         (dotimes [idx n]
           (aset futures idx
                 (.submit completion
                          ^Callable
                          (HaParallelProbeTask.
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
                 (let [remaining-nanos
                       (unchecked-subtract
                         (long deadline-nanos)
                         (long (hu/ha-now-nanos)))
                       completed-future
                       (when (pos? remaining-nanos)
                         (.poll completion
                                (long (max 1
                                           (quot remaining-nanos
                                                 1000000)))
                                TimeUnit/MILLISECONDS))]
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
                                :items         (timeout-items)}))))))))))))))))

(defn- normalize-leader-watermark-result
  [lease result]
  (let [leader-endpoint (:leader-endpoint lease)
        authority-lsn (long (or (:leader-last-applied-lsn lease) 0))]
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

(defn ^:redef fetch-leader-watermark-lsn
  [db-name m lease]
  (let [leader-endpoint (:leader-endpoint lease)
        result (safe-fetch-ha-endpoint-watermark-lsn
                db-name m leader-endpoint)]
    (normalize-leader-watermark-result lease result)))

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

(defn ^:redef ha-member-watermarks
  ([db-name m]
   (ha-member-watermarks db-name m nil {}))
  ([db-name m extra-endpoints]
   (ha-member-watermarks db-name m extra-endpoints {}))
  ([db-name m extra-endpoints prefetched-watermarks]
   (let [endpoints (ha-member-watermark-endpoints m extra-endpoints)]
     (into {}
           (ha-parallel-mapv
            m
            (fn [endpoint]
              [endpoint
               (if (contains? prefetched-watermarks endpoint)
                 (get prefetched-watermarks endpoint)
                 (safe-fetch-ha-endpoint-watermark-lsn
                  db-name m endpoint))])
            endpoints
            (fn [endpoint]
              [endpoint
               {:reachable? false
                :reason :endpoint-watermark-fetch-timed-out}]))))))

(defn- highest-reachable-ha-member-watermark*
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

(defn ^:redef highest-reachable-ha-member-watermark
  ([db-name m]
   (highest-reachable-ha-member-watermark db-name m {}))
  ([db-name m prefetched-watermarks]
   (highest-reachable-ha-member-watermark*
    m
    (ha-member-watermarks
     db-name
     m
     (keys prefetched-watermarks)
     prefetched-watermarks))))

(defn- ha-follower-max-batch-records
  [m]
  (long (or (:ha-follower-max-batch-records m)
            c/*ha-follower-max-batch-records*)))

(defn- ha-follower-target-batch-bytes
  [m]
  (long (or (:ha-follower-target-batch-bytes m)
            c/*ha-follower-target-batch-bytes*)))

(def ^:private ha-follower-adaptive-batch-assumed-record-bytes 4096)
(def ^:private ha-follower-adaptive-batch-sample-limit 16)
(def ^:private ha-follower-adaptive-batch-value-max-depth 3)
(def ^:private ha-follower-adaptive-batch-value-sample-limit 8)
(def ^:private ha-follower-adaptive-batch-byte-array-class
  (class (byte-array 0)))
(def ^:private ha-follower-adaptive-batch-value-overhead-bytes 16)
(def ^:private ha-follower-adaptive-batch-record-overhead-bytes 32)

(declare estimate-ha-follower-value-bytes*)

(defn- estimate-ha-follower-truncated-map-bytes
  ^long [value]
  (let [entry-count (if (counted? value)
                      (long (count value))
                      1)]
    (long (+ 32
             (* 2
                (long ha-follower-adaptive-batch-value-overhead-bytes)
                entry-count)))))

(defn- estimate-ha-follower-truncated-coll-bytes
  ^long [value]
  (let [item-count (if (counted? value)
                     (long (count value))
                     1)]
    (long (+ 16
             (* (long ha-follower-adaptive-batch-value-overhead-bytes)
                item-count)))))

(defn- extrapolate-ha-follower-sampled-bytes
  ^long [^long base-bytes ^long sample-bytes ^long sampled-count
         ^long total-count]
  (let [limit          (long ha-follower-adaptive-batch-value-sample-limit)
        avg-item-bytes (if (pos? sampled-count)
                         (long-max2
                           1
                           (long (Math/ceil
                                   (/ (double (- sample-bytes base-bytes))
                                      (double sampled-count)))))
                         (long ha-follower-adaptive-batch-value-overhead-bytes))
        known-total?   (not= total-count -1)]
    (cond
      (and known-total? (> total-count sampled-count))
      (let [remaining-count (unchecked-subtract total-count sampled-count)]
        (long (+ sample-bytes
                 (* avg-item-bytes remaining-count))))

      (and (not known-total?)
           (= sampled-count limit))
      (long (+ sample-bytes avg-item-bytes))

      :else
      sample-bytes)))

(defn- estimate-ha-follower-map-bytes
  ^long [value ^long remaining-depth]
  (if (<= remaining-depth 0)
    (estimate-ha-follower-truncated-map-bytes value)
    (let [limit       (long ha-follower-adaptive-batch-value-sample-limit)
          next-depth  (unchecked-dec remaining-depth)
          total-count (long (if (counted? value)
                              (count value)
                              -1))]
      (loop [entries       (seq value)
             sampled-count (long 0)
             sample-bytes  (long 32)]
        (if (and (< sampled-count limit)
                 (seq entries))
          (let [entry     (first entries)
                key-bytes (estimate-ha-follower-value-bytes*
                            (key entry)
                            next-depth)
                val-bytes (estimate-ha-follower-value-bytes*
                            (val entry)
                            next-depth)]
            (recur (rest entries)
                   (unchecked-inc sampled-count)
                   (+ sample-bytes
                      (long key-bytes)
                      (long val-bytes))))
          (extrapolate-ha-follower-sampled-bytes
            32
            sample-bytes
            sampled-count
            total-count))))))

(defn- estimate-ha-follower-coll-bytes
  ^long [value ^long remaining-depth]
  (if (<= remaining-depth 0)
    (estimate-ha-follower-truncated-coll-bytes value)
    (let [limit       (long ha-follower-adaptive-batch-value-sample-limit)
          next-depth  (unchecked-dec remaining-depth)
          total-count (long (if (counted? value)
                              (count value)
                              -1))]
      (loop [items         (seq value)
             sampled-count (long 0)
             sample-bytes  (long 16)]
        (if (and (< sampled-count limit)
                 (seq items))
          (let [item-bytes (long (estimate-ha-follower-value-bytes*
                                   (first items)
                                   next-depth))]
            (recur (rest items)
                   (unchecked-inc sampled-count)
                   (+ sample-bytes item-bytes)))
          (extrapolate-ha-follower-sampled-bytes
            16
            sample-bytes
            sampled-count
            total-count))))))

(defn- estimate-ha-follower-value-bytes*
  ^long [value ^long remaining-depth]
  (cond
    (nil? value)
    1

    (string? value)
    (+ 16 (* 2 (long (count value))))

    (keyword? value)
    (let [name-len (long (count (name value)))
          ns-len   (if-let [ns (namespace value)]
                     (long (count ns))
                     0)]
      (+ 24 (* 2 (+ name-len ns-len))))

    (symbol? value)
    (let [name-len (long (count (name value)))
          ns-len   (if-let [ns (namespace value)]
                     (long (count ns))
                     0)]
      (+ 24 (* 2 (+ name-len ns-len))))

    (number? value)
    8

    (boolean? value)
    1

    (char? value)
    2

    (instance? java.util.UUID value)
    16

    (instance? ha-follower-adaptive-batch-byte-array-class value)
    (alength ^bytes value)

    (instance? java.nio.ByteBuffer value)
    (.remaining ^java.nio.ByteBuffer value)

    (map? value)
    (estimate-ha-follower-map-bytes value remaining-depth)

    (vector? value)
    (estimate-ha-follower-coll-bytes value remaining-depth)

    (sequential? value)
    (estimate-ha-follower-coll-bytes value remaining-depth)

    (coll? value)
    (estimate-ha-follower-coll-bytes value remaining-depth)

    :else
    (long ha-follower-adaptive-batch-value-overhead-bytes)))

(defn- estimate-ha-follower-value-bytes ^long
  [value]
  (estimate-ha-follower-value-bytes*
   value
   (long ha-follower-adaptive-batch-value-max-depth)))

(defn- estimate-ha-follower-record-bytes ^long
  [record]
  (if-let [payload-bytes (some-> (:payload-bytes record) long)]
    (long-max2 1 payload-bytes)
    (long-max2
     1
     (+ (long ha-follower-adaptive-batch-record-overhead-bytes)
        (long (estimate-ha-follower-value-bytes (:lsn record)))
        (long (estimate-ha-follower-value-bytes (:ha-term record)))
        (long (estimate-ha-follower-value-bytes (:rows record)))
        (long (estimate-ha-follower-value-bytes (:ops record)))))))

(defn- estimate-ha-follower-batch-bytes
  [records]
  (when (seq records)
    (let [sample (vec (take ha-follower-adaptive-batch-sample-limit records))
          sample-count (count sample)]
      (when (pos? sample-count)
        (let [sample-bytes (reduce
                            (fn [^long total record]
                              (+ total
                                 (long-max2 1
                                            (estimate-ha-follower-record-bytes
                                             record))))
                            0
                            sample)
              avg-record-bytes (long-max2
                                1
                                (long (Math/ceil
                                       (/ (double sample-bytes)
                                          (double sample-count)))))]
          (long (* avg-record-bytes (long (count records)))))))))

(defn- summarize-ha-follower-batch-record
  [record]
  (cond-> {:lsn (long (:lsn record))
           :row-count (count (:rows record))
           :op-count (count (:ops record))}
    (some? (:payload-bytes record))
    (assoc :payload-bytes (long (:payload-bytes record)))))

(defn- ha-follower-request-batch-records
  [m]
  (let [max-records      (long-max2 1 (ha-follower-max-batch-records m))
        target-bytes     (long-max2 1 (ha-follower-target-batch-bytes m))
        last-batch-size  (long (or (:ha-follower-last-batch-size m) 0))
        last-batch-bytes (long (or (:ha-follower-last-batch-estimated-bytes m)
                                   0))
        avg-record-bytes
        (if (and (pos? last-batch-size)
                 (pos? last-batch-bytes))
          (long-max2 1
                     (long (Math/ceil
                             (/ (double last-batch-bytes)
                                (double last-batch-size)))))
          (long ha-follower-adaptive-batch-assumed-record-bytes))
        target-records   (long-max2 1
                                    (quot (long target-bytes)
                                          avg-record-bytes))]
    (long-min2 max-records target-records)))

(def ^:private ha-follower-max-sync-backoff-ms 30000)

(defn- next-ha-follower-sync-backoff-ms
  [m]
  (let [renew-ms (long-max2 100
                            (or (:ha-lease-renew-ms m)
                                c/*ha-lease-renew-ms*))
        base-ms (long-max2 250 (quot renew-ms 2))
        prev-ms (long (or (:ha-follower-sync-backoff-ms m) 0))
        max-ms (long-max2 ha-follower-max-sync-backoff-ms
                          (unchecked-multiply (long 6) renew-ms))
        candidate (if (pos? prev-ms)
                    (unchecked-multiply (long 2) prev-ms)
                    base-ms)]
    (long-min2 max-ms candidate)))

(defn- ha-follower-gap-error?
  [e]
  (let [data (ex-data e)]
    (or (= :txlog/not-enabled (:type data))
        (contains? #{:ha/txlog-gap
                     :ha/txlog-source-behind
                     :ha/txlog-source-authority-mismatch
                     :ha/txlog-non-contiguous
                     :ha/txlog-record-invalid-term
                     :ha/txlog-divergent-local-record
                     :ha/txlog-gap-unresolved}
                   (:error data)))))

(defn- collect-ha-gap-actual-lsns
  [x]
  (cond
    (map? x)
    (let [actual-lsn (:actual-lsn x)]
      (into (if (integer? actual-lsn)
              [(long actual-lsn)]
              [])
            (mapcat collect-ha-gap-actual-lsns)
            (vals x)))

    (sequential? x)
    (into [] (mapcat collect-ha-gap-actual-lsns) x)

    :else
    []))

(defn- ha-gap-bootstrap-next-lsn
  [fallback-next-lsn gap-data]
  (let [fallback-next-lsn (long fallback-next-lsn)
        retained-start-lsn
        (when-let [actuals (seq (filter
                                  #(> (long %) fallback-next-lsn)
                                  (collect-ha-gap-actual-lsns gap-data)))]
          (apply min actuals))]
    (long-max2 fallback-next-lsn
               (long (or retained-start-lsn 0)))))

(defn- ha-leader-endpoint
  [m lease]
  (or (:leader-endpoint lease)
      (some->> (:ha-members m)
               (filter #(= (:leader-node-id lease) (:node-id %)))
               first
               :endpoint)))

(defn- ha-default-follower-source-endpoints
  [m lease]
  (let [local-endpoint (:ha-local-endpoint m)
        leader-endpoint (ha-leader-endpoint m lease)
        ordered-members (ordered-ha-members m)
        fallback-endpoints
        (into []
              (comp
               (map :endpoint)
               (remove nil?)
               (remove s/blank?)
               (remove #(= % local-endpoint))
               (remove #(= % leader-endpoint)))
              ordered-members)]
    (->> (cond-> []
           (and (string? leader-endpoint)
                (not (s/blank? leader-endpoint))
                (not= leader-endpoint local-endpoint))
           (conj leader-endpoint)
           :always
           (into fallback-endpoints))
         distinct
         vec)))

(defn- reuse-ha-follower-source-order?
  [m]
  (and (true? (:ha-follower-source-order-dynamic? m))
       (vector? (:ha-follower-source-order m))
       (= (:ha-follower-source-order-authority-version m)
          (:ha-authority-version m))))

(defn- ha-follower-source-endpoints
  [m lease]
  (let [default-sources (ha-default-follower-source-endpoints m lease)]
    (if-not (reuse-ha-follower-source-order? m)
      default-sources
      (let [leader-endpoint (ha-leader-endpoint m lease)
            valid-endpoints (set default-sources)
            cached-tail
            (->> (:ha-follower-source-order m)
                 (filter valid-endpoints)
                 (remove #(= % leader-endpoint))
                 distinct
                 vec)
            merged
            (->> (concat
                  (when (and (string? leader-endpoint)
                             (not (s/blank? leader-endpoint))
                             (valid-endpoints leader-endpoint))
                    [leader-endpoint])
                  cached-tail
                  (remove (set cached-tail) default-sources))
                 (filter valid-endpoints)
                 distinct
                 vec)]
        (if (seq merged)
          merged
          default-sources)))))

(defn- ha-source-watermark-lsn
  [leader-endpoint source-endpoint watermark]
  (when (:reachable? watermark)
    (let [last-lsn (some-> (:last-applied-lsn watermark) long)
          txlog-lsn (some-> (or (:txlog-last-applied-lsn watermark)
                                (:last-applied-lsn watermark))
                            long)]
      (if (= source-endpoint leader-endpoint)
        (or last-lsn txlog-lsn)
        txlog-lsn))))

(defn- ha-source-authority-check
  [lease source-endpoint watermark]
  (let [leader-endpoint (:leader-endpoint lease)
        leader-node-id (:leader-node-id lease)
        lease-term (:term lease)]
    (cond
      (= source-endpoint leader-endpoint)
      {:ok? true}

      (not (:reachable? watermark))
      {:ok? false
       :reason :source-watermark-unreachable
       :watermark watermark}

      (not (:ha-runtime? watermark))
      {:ok? false
       :reason :source-not-ha-runtime
       :watermark watermark}

      (not (integer? leader-node-id))
      {:ok? false
       :reason :lease-missing-leader-node-id
       :leader-node-id leader-node-id}

      (not (integer? lease-term))
      {:ok? false
       :reason :lease-missing-term
       :lease-term lease-term}

      (not (integer? (:ha-authority-owner-node-id watermark)))
      {:ok? false
       :reason :source-missing-authority-owner-node-id
       :watermark watermark}

      (not (integer? (:ha-authority-term watermark)))
      {:ok? false
       :reason :source-missing-authority-term
       :watermark watermark}

      (not= (long leader-node-id)
            (long (:ha-authority-owner-node-id watermark)))
      {:ok? false
       :reason :source-authority-owner-mismatch
       :leader-node-id (long leader-node-id)
       :source-authority-owner-node-id
       (long (:ha-authority-owner-node-id watermark))
       :watermark watermark}

      (not= (long lease-term)
            (long (:ha-authority-term watermark)))
      {:ok? false
       :reason :source-authority-term-mismatch
       :lease-term (long lease-term)
       :source-authority-term (long (:ha-authority-term watermark))
       :watermark watermark}

      :else
      {:ok? true
       :watermark watermark})))

(defn- assert-ha-source-authority!
  [lease source-endpoint watermark]
  (let [check (ha-source-authority-check lease source-endpoint watermark)]
    (when-not (:ok? check)
      (raise
        "Follower txlog replay source is not aligned with current authority"
        {:error           :ha/txlog-source-authority-mismatch
         :source-endpoint source-endpoint
         :leader-endpoint (:leader-endpoint lease)
         :leader-node-id  (:leader-node-id lease)
         :lease-term      (:term lease)
         :source-check    (dissoc check :ok?)
         :watermark       watermark}))))

(declare ha-leader-safe-lsn)

(defn- ha-gap-fallback-follower-probe
  [db-name m lease leader-endpoint leader-safe-lsn required-lsn
   {:keys [endpoint node-id]}]
  (try
    (let [watermark       (safe-fetch-ha-endpoint-watermark-lsn
                            db-name m endpoint)
          authority-check (ha-source-authority-check
                            lease endpoint watermark)
          raw-last-lsn    (ha-source-watermark-lsn
                            leader-endpoint
                            endpoint
                            watermark)
          last-lsn        (when (some? raw-last-lsn)
                            (long-min2 raw-last-lsn
                                       leader-safe-lsn))
          eligible?       (and (:ok? authority-check)
                               (some? last-lsn)
                               (not (neg? (Long/compare
                                            (long last-lsn)
                                            (long required-lsn)))))]
      {:endpoint             endpoint
       :node-id              node-id
       :watermark            watermark
       :authority-ok?        (:ok? authority-check)
       :authority-check      authority-check
       :last-applied-lsn     last-lsn
       :raw-last-applied-lsn raw-last-lsn
       :leader-safe-lsn      leader-safe-lsn
       :eligible?            eligible?})
    (catch Throwable e
      {:endpoint             endpoint
       :node-id              node-id
       :watermark            nil
       :authority-ok?        false
       :authority-check      {:ok?     false
                              :reason  :probe-exception
                              :message (ex-message e)
                              :data    (ex-data e)}
       :last-applied-lsn     nil
       :raw-last-applied-lsn nil
       :leader-safe-lsn      leader-safe-lsn
       :eligible?            false})))

(defn- ha-gap-fallback-follower-timeout
  [leader-safe-lsn {:keys [endpoint node-id]}]
  {:endpoint             endpoint
   :node-id              node-id
   :watermark            nil
   :authority-ok?        false
   :authority-check      {:ok?    false
                          :reason :probe-timeout}
   :last-applied-lsn     nil
   :raw-last-applied-lsn nil
   :leader-safe-lsn      leader-safe-lsn
   :eligible?            false})

(defn- ha-gap-fallback-source-selection
  ([db-name m lease next-lsn]
   (ha-gap-fallback-source-selection
     db-name m lease next-lsn
     (fetch-leader-watermark-lsn db-name m lease)))
  ([db-name m lease next-lsn leader-watermark]
   (let [required-lsn    (long (max 0 (dec (long next-lsn))))
         leader-safe-lsn (ha-leader-safe-lsn lease leader-watermark)
         local-endpoint  (:ha-local-endpoint m)
         leader-endpoint (ha-leader-endpoint m lease)
         follower-members
         (->> (ordered-ha-members m)
              (filter (fn [{:keys [endpoint]}]
                        (and (string? endpoint)
                             (not (s/blank? endpoint))
                             (not= endpoint local-endpoint)
                             (not= endpoint leader-endpoint))))
              vec)
         followers
         (ha-parallel-mapv
           m
           (fn [member]
             (ha-gap-fallback-follower-probe
               db-name m lease leader-endpoint leader-safe-lsn required-lsn
               member))
           follower-members
           (fn [member]
             (ha-gap-fallback-follower-timeout leader-safe-lsn member)))
         eligible-followers
         (sort-by (juxt (comp - :last-applied-lsn) :node-id)
                  (filter :eligible? followers))
         unknown-followers
         (sort-by :node-id
                  (filter :authority-ok? (remove :eligible? followers)))
         source-endpoints
         (->> (concat (when (and (string? leader-endpoint)
                                 (not (s/blank? leader-endpoint))
                                 (not= leader-endpoint local-endpoint))
                        [leader-endpoint])
                      (map :endpoint eligible-followers)
                      (map :endpoint unknown-followers))
              distinct
              vec)
         source-watermarks
         (->> followers
              (filter :authority-ok?)
              (keep (fn [{:keys [endpoint watermark]}]
                      (when (some? watermark)
                        [endpoint watermark])))
              (into {}))]
     {:source-endpoints  source-endpoints
      :source-watermarks source-watermarks})))

(defn- ha-gap-fallback-source-endpoints
  ([db-name m lease next-lsn]
   (:source-endpoints
    (ha-gap-fallback-source-selection db-name m lease next-lsn)))
  ([db-name m lease next-lsn leader-watermark]
   (:source-endpoints
    (ha-gap-fallback-source-selection
     db-name m lease next-lsn leader-watermark))))

(declare fetch-ha-leader-txlog-batch)
(declare assert-contiguous-lsn!)
(declare assert-ha-follower-record-terms!)

(defn- ha-leader-safe-lsn
  [lease leader-watermark]
  (let [authority-lsn (long (or (:leader-last-applied-lsn lease) 0))]
    (long-max2 authority-lsn
               (if (:reachable? leader-watermark)
                 (long (or (:last-applied-lsn leader-watermark) 0))
                 0))))

(defn- ha-source-advertised-last-applied-lsn
  ([db-name m lease source-endpoint]
   (ha-source-advertised-last-applied-lsn
     db-name m lease source-endpoint
     (fetch-leader-watermark-lsn db-name m lease)
     nil))
  ([db-name m lease source-endpoint leader-watermark]
   (ha-source-advertised-last-applied-lsn
     db-name m lease source-endpoint leader-watermark
     nil))
  ([db-name m lease source-endpoint leader-watermark source-watermark]
   (let [leader-endpoint (ha-leader-endpoint m lease)
         authority-lsn   (long (or (:leader-last-applied-lsn lease) 0))
         leader-safe-lsn (ha-leader-safe-lsn lease leader-watermark)
         watermark       (or source-watermark
                             (if (= source-endpoint leader-endpoint)
                               leader-watermark
                               (safe-fetch-ha-endpoint-watermark-lsn
                                 db-name m source-endpoint)))]
     (if (= source-endpoint leader-endpoint)
       (let [remote-lsn (ha-source-watermark-lsn
                          leader-endpoint
                          source-endpoint
                          watermark)]
         {:known?                     (or (some? remote-lsn)
                                          (pos? authority-lsn))
          ;; Use the source's fresh watermark when we have it. The cached lease
          ;; observation can be ahead of what the leader currently serves during
          ;; follower catch-up, and treating that stale authority LSN as
          ;; authoritative turns speculative cursor overshoot into a false gap.
          :last-applied-lsn           (when (or (some? remote-lsn)
                                                (pos? authority-lsn))
                                        (long (or remote-lsn authority-lsn)))
          :authority-last-applied-lsn authority-lsn
          :watermark                  watermark})
       (let [raw-last-lsn (ha-source-watermark-lsn
                            leader-endpoint
                            source-endpoint
                            watermark)
             last-lsn     (when (some? raw-last-lsn)
                            (long-min2 raw-last-lsn leader-safe-lsn))]
         {:known?               (some? last-lsn)
          :last-applied-lsn     last-lsn
          :raw-last-applied-lsn raw-last-lsn
          :leader-safe-lsn      leader-safe-lsn
          :watermark            watermark})))))

(defn- bootstrap-floor-covers-source-behind?
  [m source-endpoint next-lsn source-last-applied-lsn]
  (let [local-last-applied-lsn
        (long (max 0
                   (long (or (:ha-local-last-applied-lsn m)
                             0))))
        bootstrap-floor-lsn
        (long (max 0
                   (long (or (:ha-follower-bootstrap-snapshot-last-applied-lsn
                              m)
                             0))))]
    (and (pos? bootstrap-floor-lsn)
         (= source-endpoint
            (:ha-follower-bootstrap-source-endpoint m))
         (= local-last-applied-lsn bootstrap-floor-lsn)
         (= (long next-lsn)
            (unchecked-inc local-last-applied-lsn))
         (< (long source-last-applied-lsn)
            local-last-applied-lsn))))

(defn- ^:redef fetch-ha-follower-records-with-gap-fallback
  [db-name m lease next-lsn upto-lsn]
  (let [sources              (ha-follower-source-endpoints m lease)
        leader-endpoint      (ha-leader-endpoint m lease)
        cached-source-order? (reuse-ha-follower-source-order? m)
        leader-watermark*    (delay (fetch-leader-watermark-lsn
                                      db-name m lease))]
    (loop [remaining         sources
           source-order      sources
           reordered?        cached-source-order?
           source-watermarks {}
           gap-errors        []]
      (if-let [source-endpoint (first remaining)]
        (let [attempt
              (try
                (let [leader-source? (= source-endpoint leader-endpoint)
                      source-watermark
                      (when-not leader-source?
                        (or (get source-watermarks
                                 source-endpoint)
                            (safe-fetch-ha-endpoint-watermark-lsn
                              db-name m source-endpoint)))

                      _ (when source-watermark
                          (assert-ha-source-authority!
                            lease source-endpoint source-watermark))

                      records
                      (vec (or (fetch-ha-leader-txlog-batch
                                 db-name m source-endpoint next-lsn upto-lsn)
                               []))]
                  (if (seq records)
                    (let [last-record-term
                          (do
                            (assert-contiguous-lsn! next-lsn records)
                            (assert-ha-follower-record-terms!
                              lease source-endpoint records
                              (:ha-follower-last-applied-term m)))]
                      {:ok?   true
                       :value {:source-endpoint                source-endpoint
                               :records                        records
                               :last-record-term               last-record-term
                               :source-order                   source-order
                               :source-order-dynamic?          reordered?
                               :source-last-applied-lsn-known? false
                               :source-last-applied-lsn        nil}})
                    (let [{:keys [known? last-applied-lsn]}
                          (ha-source-advertised-last-applied-lsn
                            db-name m lease source-endpoint @leader-watermark*
                            source-watermark)
                          source-last-applied-lsn
                          (long (or last-applied-lsn 0))
                          local-last-applied-lsn
                          (long (max 0
                                     (long (or (:ha-local-last-applied-lsn m)
                                               0))))
                          speculative-cursor?
                          (> (long next-lsn)
                             (unchecked-inc local-last-applied-lsn))]
                      (cond
                        (and known?
                             (< source-last-applied-lsn
                                (long (max 0
                                           (dec (long next-lsn))))))
                        (if (or (bootstrap-floor-covers-source-behind?
                                  m
                                  source-endpoint
                                  next-lsn
                                  source-last-applied-lsn)
                                (and speculative-cursor?
                                     (>= source-last-applied-lsn
                                         local-last-applied-lsn)))
                          ;; Either the advisory replay cursor overshot a
                          ;; source that is caught up to the local floor, or a
                          ;; just-installed bootstrap snapshot already proves
                          ;; the local floor while the source watermark is
                          ;; stale. Return an empty success so the caller
                          ;; clamps to the materialized local floor instead of
                          ;; re-entering snapshot bootstrap.
                          {:ok? true
                           :value
                           {:source-endpoint                source-endpoint
                            :records                        records
                            :source-order                   source-order
                            :source-order-dynamic?          reordered?
                            :source-last-applied-lsn-known? true
                            :source-last-applied-lsn
                            source-last-applied-lsn}}
                          {:ok? false
                           :gap-error
                           {:source-endpoint source-endpoint
                            :message
                            "Follower txlog replay source is behind local cursor"
                            :data
                            {:error        :ha/txlog-source-behind
                             :expected-lsn (long next-lsn)
                             :actual-lsn   nil
                             :source-last-applied-lsn
                             source-last-applied-lsn}}})

                        (and known?
                             (>= source-last-applied-lsn
                                 (long next-lsn)))
                        {:ok? false
                         :gap-error
                         {:source-endpoint source-endpoint
                          :message
                          "Follower txlog replay detected empty source gap"
                          :data
                          {:error        :ha/txlog-gap
                           :expected-lsn (long next-lsn)
                           :actual-lsn   nil
                           :source-last-applied-lsn
                           source-last-applied-lsn}}}

                        reordered?
                        {:ok?   false
                         :skip? true}

                        :else
                        {:ok? true
                         :value
                         {:source-endpoint                source-endpoint
                          :records                        records
                          :source-order                   source-order
                          :source-order-dynamic?          reordered?
                          :source-last-applied-lsn-known? known?
                          :source-last-applied-lsn
                          (when known?
                            (long (or last-applied-lsn 0)))}}))))
                (catch Exception e
                  (if (ha-follower-gap-error? e)
                    {:ok? false
                     :gap-error
                     {:source-endpoint source-endpoint
                      :message         (ex-message e)
                      :data            (ex-data e)}}
                    (if reordered?
                      {:ok? false
                       :gap-error
                       {:source-endpoint source-endpoint
                        :message         (ex-message e)
                        :data
                        (assoc (or (ex-data e) {})
                               :error (or (:error (ex-data e))
                                          :ha/txlog-source-unavailable))}}
                      (throw e)))))]
          (cond
            (:ok? attempt)
            (:value attempt)

            (:skip? attempt)
            (recur (rest remaining)
                   source-order
                   reordered?
                   source-watermarks
                   gap-errors)

            :else
            (let [{fallback-sources             :source-endpoints
                   prefetched-source-watermarks :source-watermarks}
                  (when-not reordered?
                    (ha-gap-fallback-source-selection
                      db-name m lease next-lsn @leader-watermark*))
                  remaining'    (if reordered?
                                  (rest remaining)
                                  (->> fallback-sources
                                       (remove #{source-endpoint})
                                       vec))
                  source-order' (if reordered?
                                  source-order
                                  (vec (cons source-endpoint remaining')))]
              (recur remaining'
                     source-order'
                     true
                     (if reordered?
                       source-watermarks
                       (merge source-watermarks
                              prefetched-source-watermarks))
                     (conj gap-errors (:gap-error attempt))))))
        (raise
          "Follower txlog replay gap unresolved across deterministic sources"
          {:error                 :ha/txlog-gap-unresolved
           :expected-lsn          next-lsn
           :upto-lsn              upto-lsn
           :source-order          source-order
           :source-order-dynamic? reordered?
           :gap-errors            gap-errors})))))

(defn ^:redef fetch-ha-leader-txlog-batch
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

(defn- assert-contiguous-lsn!
  [expected-from records]
  (let [expected-from (long expected-from)]
    (when (seq records)
      (let [first-lsn (long (:lsn (first records)))]
        (when (not= first-lsn expected-from)
          (raise "Follower txlog replay detected LSN gap"
                 {:error        :ha/txlog-gap
                  :expected-lsn expected-from
                  :actual-lsn   first-lsn})))
      (loop [prev expected-from
             rs   (rest records)]
        (when-let [record (first rs)]
          (let [actual (long (:lsn record))
                want   (unchecked-inc (long prev))]
            (when (not= actual want)
              (raise
                "Follower txlog replay detected non-contiguous LSN"
                {:error        :ha/txlog-non-contiguous
                 :expected-lsn want
                 :actual-lsn   actual}))
            (recur actual (rest rs))))))))

(defn- assert-ha-follower-record-terms!
  ([lease source-endpoint records]
   (assert-ha-follower-record-terms! lease source-endpoint records nil))
  ([lease source-endpoint records last-applied-term]
   (when-some [lease-term* (:term lease)]
     (let [lease-term        (long lease-term*)
           last-applied-term (some-> last-applied-term long)]
       (reduce
         (fn [prev-term record]
           (if-some [record-term* (:ha-term record)]
             (let [record-term (long record-term*)]
               (when-not (pos? record-term)
                 (raise
                   "Follower txlog replay record has invalid HA term"
                   {:error           :ha/txlog-record-invalid-term
                    :source-endpoint source-endpoint
                    :lease-term      lease-term
                    :record-lsn      (:lsn record)
                    :record-term     record-term}))
               ;; Catch-up can legitimately span multiple committed leadership
               ;; terms after failover, so older record terms remain valid
               ;; until the follower has actually replayed past them. Once the
               ;; local committed prefix has advanced through a later term,
               ;; later batches must not fall back below that term even if the
               ;; sync source changes.
               (when (> record-term lease-term)
                 (raise
                   "Follower txlog replay record term is ahead of current lease"
                   {:error           :ha/txlog-record-invalid-term
                    :source-endpoint source-endpoint
                    :lease-term      lease-term
                    :record-lsn      (:lsn record)
                    :record-term     record-term}))
               (when (and prev-term
                          (< record-term (long prev-term)))
                 (raise
                   "Follower txlog replay record terms regressed"
                   {:error                :ha/txlog-record-invalid-term
                    :source-endpoint      source-endpoint
                    :lease-term           lease-term
                    :previous-record-term prev-term
                    :record-lsn           (:lsn record)
                    :record-term          record-term}))
               record-term)
             prev-term))
         last-applied-term
         records)))))

(defn- assert-ha-follower-record-term!
  [m record]
  (when-some [record-term* (:ha-term record)]
    (let [record-term (long record-term*)]
      (when-not (pos? record-term)
        (raise
          "Follower txlog replay record has invalid HA term"
          {:error       :ha/txlog-record-invalid-term
           :record-lsn  (:lsn record)
           :record-term record-term}))
      (when-some [authority-term* (:ha-authority-term m)]
        (let [authority-term (long authority-term*)]
          ;; Single-record apply shares the same rule as batch validation:
          ;; historical committed records may trail the current authority term,
          ;; but replay must never advance into a future term.
          (when (> record-term authority-term)
            (raise
              "Follower txlog replay record term is ahead of current authority"
              {:error          :ha/txlog-record-invalid-term
               :record-lsn     (:lsn record)
               :record-term    record-term
               :authority-term authority-term})))))))

(defn- eav-replay-value-aid
  [x]
  (cond
    (instance? Indexable x) (.-a ^Indexable x)
    (instance? Retrieved x) (.-a ^Retrieved x)
    (bytes? x) (let [^bytes bs x]
                 (when (>= (alength bs) Integer/BYTES)
                   (b/avg->aid (ByteBuffer/wrap bs))))
    :else nil))

(defn- eav-replay-values
  [x]
  (cond
    (nil? x) []
    (instance? Indexable x) [x]
    (instance? Retrieved x) [x]
    (instance? java.util.Collection x) x
    (sequential? x) x
    :else []))

(defn- replay-cardinality-one-eav-targets
  [replay-rows]
  (into
   #{}
   (mapcat
    (fn [row]
      (when (vector? row)
        (let [[op dbi e v] row]
          (when (and (= dbi c/eav)
                     (integer? e))
            (case op
              :put
              (when-let [aid (eav-replay-value-aid v)]
                [[(long e) aid]])

              :del-list
              (keep
               (fn [x]
                 (when-let [aid (eav-replay-value-aid x)]
                   [(long e) aid]))
               (eav-replay-values v))

              [])))))
    replay-rows)))

(defn- replay-indexable-for-existing-eav
  [kv-store props e aid existing]
  (cond
    (instance? Indexable existing)
    existing

    (instance? Retrieved existing)
    (let [^Retrieved r existing
          v (.-v r)]
      (if (instance? CustomReference v)
        (cd/indexable e aid (.-reference ^CustomReference v))
        (let [g              (or (.-g r) c/normal)
              value          (idx/retrieved->v kv-store r)
              ^Indexable idx (b/indexable (long e)
                                          aid
                                          value
                                          (idx/value-type props)
                                          (long g))]
          (Indexable. (long e) aid value (.-f idx) (.-b idx) g))))

    :else
    nil))

(defn- cardinality-one-eav-cleanup-row-set
  [^Indexable idx e]
  (cond-> [[:del-list c/ave idx [(long e)] :avg :id]
           [:del-list c/eav (long e) [idx] :id :avg]]
    (not= c/normal (.-g idx))
    (conj [:del c/giants (.-g idx) :id])
    (= c/type-custom (.-f idx))
    (conj [:del c/custom-values
           (cv/reference-id (.-reference ^CustomReference (.-v idx))) :id])))

(defn- ha-cardinality-one-eav-cleanup-rows
  [store kv-store replay-rows]
  (if-not (instance? IStore store)
    []
    (let [schema         (i/schema store)
          attrs          (i/attrs store)
          eav-list-cache (volatile! {})
          targets        (sort-by (fn [[e aid]] [e aid])
                                  (replay-cardinality-one-eav-targets
                                   replay-rows))]
      (vec
       (mapcat
        (fn [[e aid]]
          (let [attr  (get attrs aid)
                props (get schema attr)]
            (when (and props
                       (not= :db.cardinality/many
                             (:db/cardinality props)))
              (mapcat
               (fn [existing]
                 (when (and (some? (eav-replay-value-aid existing))
                            (= aid (eav-replay-value-aid existing)))
                   (when-let [idx (replay-indexable-for-existing-eav
                                   kv-store props e aid existing)]
                     (cardinality-one-eav-cleanup-row-set idx e))))
               (let [cache @eav-list-cache]
                 (if (contains? cache e)
                   (get cache e)
                   (let [existing-list (i/get-list kv-store
                                                   c/eav
                                                   (long e)
                                                   :id
                                                   :avg)]
                     (vreset! eav-list-cache
                              (assoc cache e existing-list))
                     existing-list)))))))
        targets)))))

(defn ^:redef apply-ha-follower-txlog-record!
  [m record]
  (let [store       (:store m)
        kv-store    (raw-local-kv-store m)
        rows        (:rows record)
        ops         (:ops record)
        replay-rows (cond
                      (sequential? rows) (vec rows)
                      (sequential? ops)  (vec ops)
                      :else              nil)]
    (when-not kv-store
      (raise "Follower txlog replay requires a local KV store"
             {:error :ha/follower-missing-store}))
    (assert-ha-follower-record-term! m record)
    (cond
      replay-rows
      (let [schema-overrides
            (reduce
              (fn [overrides [op dbi attr props]]
                (if (= dbi c/schema)
                  (case op
                    :put (assoc overrides attr props)
                    :del (dissoc overrides attr)
                    overrides)
                  overrides))
              {} replay-rows)
            replayed-max-gt
            (reduce
              (fn [^long acc [op dbi k]]
                (if (and (= op :put)
                         (= dbi c/giants)
                         (integer? k))
                  (long-max2 acc (unchecked-inc (long k)))
                  acc))
              0 replay-rows)
            next-state
            (do
              ;; Cleanup depends on the follower's current EAV contents. Derive
              ;; it under the same write lock that serializes WAL append and
              ;; LMDB materialization; otherwise adjacent records can both
              ;; observe the same old cardinality-one value and leave a stale
              ;; duplicate behind.
              (kv/mirror-replayed-txlog-record!
                kv-store
                record
                #(ha-cardinality-one-eav-cleanup-rows
                   store kv-store replay-rows)
                {:replay-skipped? true})
              (when (and (instance? IStore store)
                         (pos? (long replayed-max-gt)))
                (st/sync-max-gt-floor! store replayed-max-gt))
              (if (and (instance? IStore store)
                       (seq schema-overrides))
                (let [reopen-info (ha-local-store-reopen-info m)]
                  (with-ha-local-store-swap
                    (fn []
                      (close-ha-local-store! m)
                      (try
                        (reopen-ha-local-store-from-info m reopen-info)
                        (catch Throwable e
                          (raise
                            "HA follower schema replay failed to reopen local store"
                            {:error       :ha/follower-schema-reopen-failed
                             :record-lsn  (:lsn record)
                             :reopen-info reopen-info
                             :message     (ex-message e)
                             :data        (ex-data e)
                             :state
                             (-> m
                                 (assoc ha-local-store-reopen-info-key
                                        reopen-info
                                        :dt-db nil)
                                 (dissoc :engine :index))}))))))
                m))
            debug?            (ha-replay-debug-enabled?)
            readback-kv-store (when debug?
                                (raw-local-kv-store next-state))
            probe-eid         (when debug?
                                (some->> replay-rows
                                         (keep (fn [[op dbi k]]
                                                 (when (and (= op :put)
                                                            (= dbi c/eav)
                                                            (integer? k))
                                                   (long k))))
                                         first))
            readback
            (when readback-kv-store
              {:lsn         (long (:lsn record))
               :payload-lsn (read-ha-local-payload-lsn readback-kv-store)
               :meta-max-tx (long (or (try
                                        (i/get-value readback-kv-store
                                                     c/meta
                                                     :max-tx
                                                     :attr
                                                     :long)
                                        (catch Throwable _
                                          nil))
                                      0))
               :probe-eid   probe-eid
               :probe-eav-list
               (when probe-eid
                 (try
                   (vec (i/get-list readback-kv-store
                                    c/eav
                                    probe-eid
                                    :id
                                    :avg))
                   (catch Throwable _
                     nil)))})
            next-state        (if debug?
                                (assoc next-state
                                       :ha-follower-last-apply-readback readback)
                                (dissoc next-state
                                        :ha-follower-last-apply-readback))]
        (ha-replay-debug! debug?
          :apply-ha-follower-record
          {:record-lsn        (long (:lsn record))
           :ha-node-id        (:ha-node-id next-state)
           :ha-local-endpoint (:ha-local-endpoint next-state)
           :ha-term           (some-> (:ha-term record) long)
           :row-count         (count replay-rows)
           :rows              replay-rows
           :readback          readback
           :source-endpoint   (:ha-follower-source-endpoint next-state)
           :leader-endpoint   (:ha-follower-leader-endpoint next-state)})
        (when (instance? IStore (:store next-state))
          (when-let [target-max-tx
                     (some->> replay-rows
                              (keep (fn [[op dbi k v]]
                                      (when (and (= op :put)
                                                 (= dbi c/meta)
                                                 (= k :max-tx)
                                                 (integer? v))
                                        (long v))))
                              last)]
            (st/sync-max-tx-floor! (:store next-state) (long target-max-tx))
            (ha-replay-debug! debug?
              :apply-ha-follower-record-max-tx
              {:record-lsn        (long (:lsn record))
               :ha-node-id        (:ha-node-id next-state)
               :ha-local-endpoint (:ha-local-endpoint next-state)
               :target-max-tx     (long target-max-tx)
               :store-max-tx      (long (i/max-tx (:store next-state)))})))
        next-state)

      :else
      (raise "Follower txlog replay record is missing rows"
             {:error  :ha/follower-invalid-record
              :record record}))))

(defn ^:redef apply-ha-follower-txlog-records!
  "Replay consecutive data records together, refreshing schema between groups."
  [m records]
  (reduce
    (fn [m records]
      (if (or (= 1 (count records))
              (not (kv/batchable-replay-record? (first records)))
              (ha-replay-debug-enabled?))
        (reduce apply-ha-follower-txlog-record! m records)
        (let [store    (:store m)
              kv-store (raw-local-kv-store m)]
          (when-not kv-store
            (raise "Follower txlog replay requires a local KV store"
                   {:error :ha/follower-missing-store}))
          (doseq [record records] (assert-ha-follower-record-term! m record))
          (kv/mirror-replayed-txlog-records!
            kv-store records
            (fn [writing record]
              (ha-cardinality-one-eav-cleanup-rows store writing (:rows record))))
          (when (instance? IStore store)
            (let [[max-gt max-tx]
                  (reduce
                    (fn [[^long gt ^long tx] [op dbi k v]]
                      (cond
                        (and (= op :put) (= dbi c/giants) (integer? k))
                        [(long-max2 gt (inc (long k))) tx]
                        (and (= op :put) (= dbi c/meta)
                             (= k :max-tx) (integer? v))
                        [gt (long-max2 tx (long v))]
                        :else [gt tx]))
                    [0 0] (mapcat #(or (:rows %) (:ops %)) records))]
              (when (pos? (long max-gt))
                (st/sync-max-gt-floor! store max-gt))
              (when (pos? (long max-tx))
                (st/sync-max-tx-floor! store max-tx))))
          (dissoc m :ha-follower-last-apply-readback))))
    m (partition-by kv/batchable-replay-record? records)))

(def ^:dynamic *ha-follower-apply-record-fn* nil)

(defn- ha-follower-stale-state-error?
  [e]
  (= :ha/follower-stale-state
     (or (:error (ex-data e))
         (:type (ex-data e)))))

(defn ^:redef report-ha-replica-floor!
  [db-name m leader-endpoint applied-lsn]
  (if-let [uri (ha-endpoint-uri db-name leader-endpoint m)]
    (let [client-opts
          {:pool-size 1
           :time-out (ha-request-timeout-ms m 10000)}]
      (cache/with-cached-ha-client
        m uri db-name client-opts
        (fn [client]
          (cache/ha-client-request
           client
           :txlog-update-replica-floor!
           [db-name (:ha-node-id m) (long applied-lsn)]
           false))))
    (raise "Invalid HA leader endpoint for replica-floor update"
             {:error :ha/follower-invalid-leader-endpoint
              :leader-endpoint leader-endpoint
              :applied-lsn applied-lsn})))

(defn ^:redef clear-ha-replica-floor!
  [db-name m leader-endpoint]
  (if-let [uri (ha-endpoint-uri db-name leader-endpoint m)]
    (let [client-opts
          {:pool-size 1
           :time-out (long (max 500
                                (min 10000
                                     (long (or (:ha-lease-renew-ms m)
                                               c/*ha-lease-renew-ms*)))))}]
      (cache/with-cached-ha-client
        m uri db-name client-opts
        (fn [client]
          (cache/ha-client-request
           client
           :txlog-clear-replica-floor!
           [db-name (:ha-node-id m)]
           false))))
    (raise "Invalid HA leader endpoint for replica-floor clear"
             {:error :ha/follower-invalid-leader-endpoint
              :leader-endpoint leader-endpoint})))

(defn- ha-replica-floor-reset-required?
  [e]
  (boolean
    (some
      (fn [cause]
        (let [data     (ex-data cause)
              err-data (:err-data data)
              type*    (or (:type err-data) (:type data))
              old-lsn  (or (:old-lsn data) (:old-lsn err-data))
              new-lsn  (or (:new-lsn data) (:new-lsn err-data))
              message  (ex-message cause)]
          (and (= :txlog/invalid-floor-provider-state type*)
               (or (and (integer? old-lsn)
                        (integer? new-lsn)
                        (< (long new-lsn) (long old-lsn)))
                   (and (string? message)
                        (s/includes?
                          message
                          "Replica floor LSN cannot move backward"))))))
      (take-while some? (iterate ex-cause e)))))

(defn- ha-replica-floor-transport-failure?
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

(defn ^:redef fetch-ha-endpoint-snapshot-copy!
  [db-name m endpoint dest-dir]
  (if-let [uri (ha-endpoint-uri db-name endpoint m)]
    (let [timeout-ms (long (max 1000
                                (min 60000
                                     (* 4
                                        (long (or (:ha-lease-renew-ms m)
                                                  c/*ha-lease-renew-ms*))))))
          remote-store (open-ha-snapshot-remote-store!
                        uri
                        (ha-snapshot-remote-open-opts timeout-ms))]
      (try
        (let [copy-meta (copy-ha-remote-store! remote-store dest-dir false)]
          (when-let [pin-id (get-in copy-meta [:backup-pin :pin-id])]
            (try
              (unpin-ha-remote-store-backup-floor! remote-store pin-id)
              (catch Exception e
                (let [data {:db-name db-name
                            :source-endpoint endpoint
                            :pin-id pin-id}]
                  (if (ha-replica-floor-transport-failure? e)
                    (log/debug
                      "Best-effort HA snapshot-copy backup pin cleanup skipped because the source endpoint is unavailable"
                      (assoc data :message (ex-message e)))
                    (log/debug
                      e
                      "Best-effort HA snapshot-copy backup pin cleanup failed"
                      data))))))
          {:copy-meta copy-meta})
        (finally
          (close-ha-snapshot-remote-store! remote-store))))
    (raise "Invalid HA endpoint for snapshot copy"
             {:error :ha/follower-invalid-snapshot-endpoint
              :db-name db-name
              :source-endpoint endpoint})))

(defn- validate-ha-snapshot-copy!
  [db-name m source-endpoint snapshot-dir copy-meta required-lsn]
  (boot/validate-ha-snapshot-copy!
   db-name m source-endpoint snapshot-dir copy-meta required-lsn))

(defn ^:redef install-ha-local-snapshot!
  [m snapshot-dir]
  (with-store-runtime-bindings
    #(boot/install-ha-local-snapshot! m snapshot-dir)))

(defn- replica-floor-report-due?
  [m leader-endpoint leader-term applied-lsn now-nanos]
  (let [applied-lsn (long applied-lsn)
        now-nanos (long now-nanos)
        {:keys [ttl-ms reported-at-nanos] :as previous}
        (:ha-follower-replica-floor-report m)]
    (or (nil? previous)
        (not= leader-endpoint (:leader-endpoint previous))
        (not= leader-term (:leader-term previous))
        (< applied-lsn (long (:applied-lsn previous)))
        ;; Older leaders do not advertise their TTL. Keep reporting each poll
        ;; rather than risk expiring a floor under an unknown retention policy.
        (nil? ttl-ms)
        (let [heartbeat-ms (if (pos? (long ttl-ms))
                             (max 1 (min 10000 (quot (long ttl-ms) 3)))
                             10000)
              interval-ms (if (> applied-lsn (long (:applied-lsn previous)))
                            (min 1000 heartbeat-ms)
                            heartbeat-ms)
              elapsed-nanos (- now-nanos (long reported-at-nanos))]
          (or (neg? elapsed-nanos)
              (>= (quot elapsed-nanos 1000000) interval-ms))))))

(defn- maybe-report-ha-replica-floor*
  [db-name m leader-endpoint leader-term applied-lsn now-nanos report! clear!]
  (if-not (replica-floor-report-due?
            m leader-endpoint leader-term applied-lsn now-nanos)
    m
    (try
      (let [result
            (try
              (report! db-name m leader-endpoint applied-lsn)
              (catch Exception e
                (if (ha-replica-floor-reset-required? e)
                  (do
                    (log/info
                      "HA follower cleared stale leader replica floor after local reset"
                      {:db-name         db-name
                       :ha-node-id      (:ha-node-id m)
                       :leader-endpoint leader-endpoint
                       :applied-lsn     applied-lsn})
                    (clear! db-name m leader-endpoint)
                    (report! db-name m leader-endpoint applied-lsn))
                  (throw e))))]
        ;; Busy writers and store swaps can skip the update without throwing.
        ;; Only an acknowledged report can postpone the next attempt.
        (if (:ok? result)
          (assoc m :ha-follower-replica-floor-report
                 {:leader-endpoint   leader-endpoint
                  :leader-term       leader-term
                  :applied-lsn       applied-lsn
                  :reported-at-nanos now-nanos
                  :ttl-ms            (:ttl-ms result)})
          m))
      (catch Exception e
        (if (ha-replica-floor-transport-failure? e)
          (log/debug
            "HA follower skipped replica-floor update because the leader endpoint is unavailable"
            {:db-name         db-name
             :ha-node-id      (:ha-node-id m)
             :leader-endpoint leader-endpoint
             :applied-lsn     applied-lsn
             :message         (ex-message e)})
          (log/warn
            e "HA follower failed to update leader replica floor"
            {:db-name         db-name
             :ha-node-id      (:ha-node-id m)
             :leader-endpoint leader-endpoint
             :applied-lsn     applied-lsn}))
        m))))

(defn- maybe-report-ha-replica-floor
  [db-name m leader-endpoint leader-term applied-lsn]
  (maybe-report-ha-replica-floor*
    db-name m leader-endpoint leader-term applied-lsn (hu/ha-now-nanos)
    report-ha-replica-floor! clear-ha-replica-floor!))

(defn- sync-ha-follower-batch*
  [db-name m lease next-lsn now-ms fetch-records report-floor]
  (let [m                       (reopen-ha-local-store-if-needed m)
        leader-endpoint         (ha-leader-endpoint m lease)
        requested-batch-records (long (ha-follower-request-batch-records m))]
    (when (or (nil? leader-endpoint) (s/blank? leader-endpoint))
      (raise "HA follower is missing leader endpoint for txlog sync"
             {:error :ha/follower-missing-leader-endpoint
              :lease lease}))
    (let [upto-lsn (long (+ (long next-lsn)
                            (dec requested-batch-records)))
          {:keys [records last-record-term source-endpoint source-order
                  source-order-dynamic?
                  source-last-applied-lsn-known?
                  source-last-applied-lsn]}
          (fetch-records db-name m lease next-lsn upto-lsn)

          _ (ha-replay-debug! (ha-replay-debug-enabled?)
              :sync-ha-follower-batch-fetch
              {:ha-node-id            (:ha-node-id m)
               :ha-local-endpoint     (:ha-local-endpoint m)
               :leader-endpoint       leader-endpoint
               :next-lsn              (long next-lsn)
               :upto-lsn              upto-lsn
               :record-count          (count records)
               :record-lsns           (mapv (comp long :lsn) records)
               :source-endpoint       source-endpoint
               :source-order          source-order
               :source-order-dynamic? source-order-dynamic?
               :source-last-applied-lsn-known?
               source-last-applied-lsn-known?
               :source-last-applied-lsn
               (some-> source-last-applied-lsn long)})

          next-m (if *ha-follower-apply-record-fn*
                   (reduce *ha-follower-apply-record-fn* m records)
                   (apply-ha-follower-txlog-records! m records))

          _ (when (and (seq records)
                       (instance? IStore (:store next-m)))
              ;; Follower replay writes raw KV rows and bypasses the normal
              ;; datalog transaction path, so clear any cached query misses
              ;; before publishing a refreshed dt-db view.
              (db/refresh-cache (:store next-m)))

          last-record-lsn
          (when-let [record (peek records)]
            (long (:lsn record)))
          ;; Empty batches do not advance the follower's materialized local
          ;; state. Keep the next fetch anchored to the applied floor so a
          ;; speculative cursor cannot skip missing rows forever.
          ;; Snapshot installs publish a validated floor before the resume
          ;; fetch; do not let a conservative reopened store marker lower it.
          bootstrap-floor-lsn
          (long (if (and (integer? (:ha-follower-last-bootstrap-ms next-m))
                         (string? (:ha-follower-bootstrap-source-endpoint
                                   next-m))
                         (integer?
                           (:ha-follower-bootstrap-snapshot-last-applied-lsn
                            next-m)))
                  (:ha-follower-bootstrap-snapshot-last-applied-lsn next-m)
                  0))
          current-local-floor-lsn
          (long (max 0
                     (if (seq records)
                       (long (or (:ha-local-last-applied-lsn next-m)
                                 (:ha-local-last-applied-lsn m)
                                 0))
                       (long-max2
                         bootstrap-floor-lsn
                         (long (read-ha-local-last-applied-lsn next-m))))))
          applied-lsn           (long (or last-record-lsn
                                          current-local-floor-lsn))
          next-fetch-lsn
          (unchecked-inc applied-lsn)
          batch-estimated-bytes (estimate-ha-follower-batch-bytes records)
          next-m
          (if (seq records)
            (maybe-persist-ha-follower-local-applied-lsn
              next-m applied-lsn now-ms)
            next-m)
          next-m
          (report-floor db-name next-m leader-endpoint (:term lease)
                        applied-lsn)]
      {:records         records
       :applied-lsn     applied-lsn
       :leader-endpoint leader-endpoint
       :source-endpoint source-endpoint
       :source-order    source-order
       :state
       (-> (assoc next-m
                  :ha-local-last-applied-lsn applied-lsn
                  :ha-follower-last-applied-term
                  (or last-record-term
                      (:ha-follower-last-applied-term m))
                  :ha-follower-requested-batch-records
                  requested-batch-records
                  :ha-follower-last-batch-records
                  (when (seq records)
                    (mapv summarize-ha-follower-batch-record
                          records))
                  :ha-follower-last-batch-estimated-bytes
                  (or batch-estimated-bytes
                      (:ha-follower-last-batch-estimated-bytes m))
                  :ha-follower-next-lsn next-fetch-lsn
                  :ha-follower-last-batch-size (count records)
                  :ha-follower-last-sync-ms now-ms
                  :ha-follower-leader-endpoint leader-endpoint
                  :ha-follower-source-endpoint source-endpoint
                  :ha-follower-source-order source-order
                  :ha-follower-source-last-applied-lsn-known?
                  source-last-applied-lsn-known?
                  :ha-follower-source-last-applied-lsn
                  (some-> source-last-applied-lsn long)
                  :ha-follower-source-order-dynamic?
                  source-order-dynamic?
                  :ha-follower-source-order-authority-version
                  (:ha-authority-version next-m)
                  :ha-follower-sync-backoff-ms nil
                  :ha-follower-next-sync-not-before-ms nil
                  :ha-follower-degraded? nil
                  :ha-follower-degraded-reason nil
                  :ha-follower-degraded-details nil
                  :ha-follower-degraded-since-ms nil
                  :ha-follower-last-error nil
                  :ha-follower-last-error-details nil
                  :ha-follower-last-error-ms nil)
           refresh-ha-local-dt-db)})))

(defn- sync-ha-follower-batch
  [db-name m lease next-lsn now-ms]
  (sync-ha-follower-batch*
    db-name m lease next-lsn now-ms
    fetch-ha-follower-records-with-gap-fallback
    maybe-report-ha-replica-floor))

(defn- ^:redef bootstrap-ha-follower-from-snapshot
  [db-name m lease source-order next-lsn now-ms]
  (with-store-runtime-bindings
    #(boot/bootstrap-ha-follower-from-snapshot*
       {:normalize-ha-bootstrap-retry-state
        normalize-ha-bootstrap-retry-state
        :ha-local-store-reopen-info
        ha-local-store-reopen-info
        :fetch-ha-endpoint-snapshot-copy!
        fetch-ha-endpoint-snapshot-copy!
        :validate-ha-snapshot-copy!
        validate-ha-snapshot-copy!
        :install-ha-local-snapshot!
        install-ha-local-snapshot!
        :explicit-raw-local-kv-store
        explicit-raw-local-kv-store
        :raw-local-kv-store
        raw-local-kv-store
        :read-ha-local-snapshot-current-lsn
        read-ha-local-snapshot-current-lsn
        :reconcile-ha-installed-snapshot-state
        reconcile-ha-installed-snapshot-state
        :persist-ha-local-applied-lsn!
        persist-ha-local-applied-lsn!
        :note-ha-bootstrap-installed-state
        note-ha-bootstrap-installed-state
        :apply-ha-follower-record!
        apply-ha-follower-txlog-record!
        :sync-ha-follower-batch
        sync-ha-follower-batch}
      db-name m lease source-order next-lsn now-ms)))

(defn- next-ha-follower-sync-lsn
  [local-next-lsn tracked-next-lsn]
  (let [local-next-lsn (long (max 1 (long local-next-lsn)))]
    (if (and (integer? tracked-next-lsn)
             (pos? (long tracked-next-lsn)))
      (long-min2 (long tracked-next-lsn) local-next-lsn)
      local-next-lsn)))

(defn- assoc-ha-follower-gap-bootstrap-failure
  [bootstrap-state now-ms source-order source-order-dynamic?
   source-order-authority-version details]
  (let [backoff-ms (next-ha-follower-sync-backoff-ms bootstrap-state)]
    (assoc bootstrap-state
           :ha-follower-source-order source-order
           :ha-follower-source-order-dynamic? source-order-dynamic?
           :ha-follower-source-order-authority-version
           source-order-authority-version
           :ha-follower-last-error :sync-failed
           :ha-follower-last-error-details details
           :ha-follower-last-error-ms now-ms
           :ha-follower-degraded? true
           :ha-follower-degraded-reason :wal-gap
           :ha-follower-degraded-details details
           :ha-follower-degraded-since-ms
           (or (:ha-follower-degraded-since-ms bootstrap-state)
               now-ms)
           :ha-follower-last-batch-size 0
           :ha-follower-last-batch-records nil
           :ha-follower-sync-backoff-ms backoff-ms
           :ha-follower-next-sync-not-before-ms
           (+ (long now-ms) (long backoff-ms)))))

(defn- remote-leader-lease
  [m]
  (when (= :follower (:ha-role m))
    (let [lease (:ha-authority-lease m)
          owner (:leader-node-id lease)]
      (when (and (some? owner) (not= owner (:ha-node-id m)))
        lease))))

(defn ^:redef sync-ha-follower-state
  "Sync from the remote leader. With nil now-ms, sample time once a source exists."
  [db-name m now-ms]
  (if-let [lease (remote-leader-lease m)]
    (let [now-ms (or now-ms (hu/ha-now-ms))]
      (cond
        (lease/lease-expired? lease now-ms)
        m

        (and (integer? (:ha-follower-next-sync-not-before-ms m))
             (< (long now-ms)
                (long (:ha-follower-next-sync-not-before-ms m))))
        m

        :else
        (let [leader-endpoint (ha-leader-endpoint m lease)]
          (if (or (nil? leader-endpoint) (s/blank? leader-endpoint))
            (assoc m
                   :ha-follower-last-error :missing-leader-endpoint
                   :ha-follower-last-error-details {:lease lease}
                   :ha-follower-last-error-ms now-ms)
            (try
              (let [m (reopen-ha-local-store-if-needed m)
                    local-next-lsn
                    (long (max 1
                               (unchecked-inc
                                 (long (ha-local-last-applied-lsn m)))))
                    tracked-next-lsn
                    (when (integer? (:ha-follower-next-lsn m))
                      (long (:ha-follower-next-lsn m)))
                    ;; The follower cursor is only advisory. The local applied
                    ;; floor is authoritative because it reflects the
                    ;; materialized store after snapshot installs and reopens.
                    next-lsn
                    (next-ha-follower-sync-lsn
                      local-next-lsn tracked-next-lsn)]
                (:state (sync-ha-follower-batch
                          db-name m lease next-lsn now-ms)))
              (catch Exception e
                (let [error-state (or (:state (ex-data e)) m)
                      fallback-next-lsn
                      (long (max 1
                                 (unchecked-inc
                                   (long
                                     (ha-local-last-applied-lsn
                                       error-state)))))]
                  (cond
                    (ha-follower-stale-state-error? e)
                    error-state

                    (ha-follower-gap-error? e)
                    (let [source-order
                          (vec (or (:source-order (ex-data e))
                                   (ha-gap-fallback-source-endpoints
                                     db-name error-state lease
                                     fallback-next-lsn)))
                          source-order-dynamic?
                          (if (contains? (ex-data e) :source-order-dynamic?)
                            (true? (:source-order-dynamic? (ex-data e)))
                            true)
                          bootstrap-next-lsn
                          (ha-gap-bootstrap-next-lsn
                            fallback-next-lsn
                            (ex-data e))
                          bootstrap
                          (bootstrap-ha-follower-from-snapshot
                            db-name error-state lease source-order
                            bootstrap-next-lsn
                            now-ms)]
                      (if (:ok? bootstrap)
                        (:state bootstrap)
                        (let [bootstrap-state (:state bootstrap)
                              details
                              {:message
                               "Follower txlog gap unresolved and snapshot bootstrap failed"
                               :data
                               {:error
                                :ha/follower-snapshot-bootstrap-failed
                                :gap-error       {:message (ex-message e)
                                                  :data    (ex-data e)}
                                :snapshot-errors (:errors bootstrap)}
                               :leader-endpoint leader-endpoint
                               :source-order    source-order}]
                          (assoc-ha-follower-gap-bootstrap-failure
                            bootstrap-state now-ms source-order
                            source-order-dynamic?
                            (:ha-authority-version error-state)
                            details))))

                    :else
                    (let [details    {:message         (ex-message e)
                                      :data            (ex-data e)
                                      :leader-endpoint leader-endpoint
                                      :source-order
                                      (ha-follower-source-endpoints error-state
                                                                    lease)}
                          backoff-ms (next-ha-follower-sync-backoff-ms
                                       error-state)]
                      (assoc error-state
                             :ha-follower-last-error :sync-failed
                             :ha-follower-last-error-details details
                             :ha-follower-last-error-ms now-ms
                             :ha-follower-sync-backoff-ms backoff-ms
                             :ha-follower-next-sync-not-before-ms
                             (+ (long now-ms)
                                (long backoff-ms))))))))))))
    m))
