;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.client.session
  "Request exchange, copy-in, and single-owner session recovery."
  (:require
   [clojure.string :as s]
   [datalevin.client.copy :as file-copy]
   [datalevin.client.ha :as ha]
   [datalevin.client.request :as cr]
   [datalevin.command :as cmd]
   [datalevin.constants :as c]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.util Set]
   [java.util.concurrent ConcurrentHashMap]
   [java.util.concurrent.atomic AtomicReference]))

(defn- retryable-server-busy?
  [{:keys [type err-data]}]
  (and (= type :error-response)
       (= :server/busy (:error err-data))
       (true? (:retryable? err-data))))

(defn- wait-retry
  "Back off after releasing the connection, within the existing request budget."
  ^long [phase ^long delay-ms]
  (cr/check! phase)
  (Thread/sleep (min delay-ms (cr/remaining-ms delay-ms)))
  (cr/check! phase)
  (min 200 (* 2 delay-ms)))

(defn- wait-server-busy-retry ^long [^long delay-ms]
  (wait-retry :server-busy delay-ms))

(defn- reopen-after-transport-failure
  "Run a reopen. The server answered the request with `:reopen`, so it did not
  run it. If the open loses its connection, the request is sent again and gets
  `:reopen` again, until the deadline: an open that did happen is harmless to
  repeat, and a lost one has to be repeated."
  [open!]
  (try
    (open!)
    (catch Exception e
      (cr/rethrow-interrupted! e)
      (when (or (cr/codec-error? e)
                (ha/write-indeterminate? e)
                (not (contains? (ex-data e) :msg)))
        (throw e)))))

(defn- checkout-current
  "A concurrent renewal can retire the pool while checkout waits. Return nil
  to retry against its replacement before sending a request."
  [client pool read? {:keys [checkout get-pool]}]
  (try
    (checkout pool read?)
    (catch Exception e
      (cr/rethrow-interrupted! e)
      (when (identical? (get-pool client) pool)
        (throw e))
      nil)))

(defn- exchange!
  [conn req host port {:keys [send-n-receive close reserve-reader?]}]
  (try
    (let [reply (send-n-receive conn req)]
      ;; Older servers may accept the open but ignore the requested floor.
      (when (and reserve-reader?
                 (:ha-min-lsn req)
                 (= :command-complete (:type reply)))
        (let [lsn (get-in reply [:result :ha-snapshot-lsn])]
          (when-not (and (pos-int? lsn)
                         (<= (long (:ha-min-lsn req)) (long lsn)))
            (raise "Server did not confirm the requested LSN floor"
                   {:error :ha/read-unsupported}))))
      (when (and reserve-reader?
                 (not (#{:command-complete :error-response :reopen :reconnect}
                        (:type reply))))
        (raise "Unexpected data while opening a read transaction"
               {:error :transaction/invalid-open}))
      reply)
    (catch Throwable t
      ;; Encoding failed before the first byte. Return the healthy socket
      ;; through request-bound!'s finally without scheduling a replacement.
      (when (cr/encoding-error? t) (throw t))
      (cr/cleanup-after-failure! t #(close conn))
      (cr/failed-exchange! req)
      (when-not (instance? Exception t) (throw t))
      (ha/reject-unsafe-transport-replay! req (str host ":" port) t)
      nil)))

(defn- request-on-connection!
  [conn req host port {:keys [close copy-out] :as ops}]
  (when-let [{:keys [type] :as reply} (exchange! conn req host port ops)]
    (try
      (cr/response! req reply)
      (case type
        :copy-out-response
        (let [result (copy-out conn req reply)]
          (cr/response! req result)
          result)
        :reconnect (do (close conn) reply)
        (:reopen :command-complete :error-response) reply)
      (catch Exception e
        (cr/failed-exchange! req)
        (ha/reject-unsafe-transport-replay! req (str host ":" port) e)
        (throw e)))))

(defn request-bound!
  [client req host port
   {:keys [get-pool release-connection renew!
           open-database admin-support-for-pool? ensure-admin-support!
           reserve-reader?]
    :as ops}]
  (let [admin?    (:admin-required-capabilities req)
        reserved? (when reserve-reader? (volatile! false))
        read?     (and (not (:writing? req))
                       (cmd/read-only? (:type req)))]
    (loop [busy-delay-ms 25
           retry-delay-ms 0]
      (cr/check! :request)
      (when (and file-copy/*receiver*
                 (= :copy (:type req)))
        (file-copy/reset-before-request! file-copy/*receiver*))
      (when admin? (ensure-admin-support! client req))
      (let [pool' (get-pool client)
            conn  (checkout-current client pool' read? ops)
            res
            (try
              (when (and conn
                         (or (not admin?)
                             (admin-support-for-pool? client req pool')))
                (let [reply (request-on-connection! conn req host port ops)]
                  (if (and reserve-reader?
                           (= :command-complete (:type reply)))
                    (let [info   (select-keys (:result reply)
                                              [:ha-snapshot-lsn :db-counters])
                          reader (assoc info :pool pool' :connection conn)
                          result (assoc reply :result reader)]
                      (vreset! reserved? true)
                      result)
                    reply)))
              (finally
                ;; Recovery must be able to use a one-slot pool.
                (when (and conn
                           (not (and reserve-reader?
                                     @reserved?)))
                  (release-connection pool' conn))))
            res'
            (case (:type res)
              :reconnect
              (do
                (renew! client pool' (cr/deadline))
                nil)

              :reopen
              (let [db-name (:db-name res)
                    db-type (:db-type (if reserve-reader? req res))]
                (when (= :admin-status (:type req))
                  (raise "Admin status cannot reopen a database"
                         {:error   :admin/unexpected-reopen
                          :db-name db-name}))
                (reopen-after-transport-failure
                  #(if admin?
                     (open-database client db-name db-type nil nil false
                                    (assoc (select-keys
                                             req
                                             [:expected-db-id
                                              :expected-db-type
                                              :admin-required-capabilities])
                                           :existing-only? true))
                     (open-database client db-name db-type)))
                nil)

              res)]
        ;; The deadline limits retries, not an already completed response.
        (cond
          ;; A reader may already be holding the last slot while it waits
          ;; for this open. Preserve the explicit admission error.
          (and (not reserve-reader?)
               (not admin?)
               (retryable-server-busy? res'))
          (recur (wait-server-busy-retry busy-delay-ms) 0)

          res' res'

          ;; Replace a stale connection immediately, but bound the rate
          ;; when successive exchanges fail on fresh connections.
          (zero? retry-delay-ms)
          (do (cr/check! :retry) (recur busy-delay-ms 25))

          :else
          (recur busy-delay-ms (wait-retry :retry retry-delay-ms)))))))

(defn copy-in!
  [client req data batch-size
   {:keys [get-pool send-n-receive close release-connection copy-in*
           renew! open-database]
    :as ops}]
  (loop [busy-delay-ms 25]
    (cr/check! :copy-in)
    (let [pool' (get-pool client)
          conn  (checkout-current client pool' false ops)
          result
          (when conn
            (try
              (let [{:keys [type] :as response}
                    (send-n-receive conn req)]
                ;; A copy-in header has not committed the payload. Its
                ;; final response, rather than admission, resolves it.
                (when-not (= :copy-in-response type)
                  (cr/response! req response))
                (case type
                  :copy-in-response
                  (let [result (copy-in* conn req data batch-size)]
                    (cr/response! req result)
                    result)
                  ;; These responses precede payload acceptance. Retrying
                  ;; after renewal/reopen cannot replay a mutation.
                  (:reconnect :reopen)
                  (assoc response ::retry-unexecuted? true)
                  (:command-complete :error-response)
                  response
                  (raise "Server refuses to accept copy in"
                         {:req req})))
              (catch Exception e
                (cr/failed-exchange! req)
                (u/close-on-failure e #(close conn)))
              (finally (release-connection pool' conn))))]
      (cond
        (retryable-server-busy? result)
        (recur (wait-server-busy-retry busy-delay-ms))

        (and conn
             (not (::retry-unexecuted? result)))
        result

        :else
        (do
          (cr/check! :retry)
          (case (:type result)
            :reconnect (renew! client pool' (cr/deadline))
            :reopen    (open-database client (:db-name result)
                                      (:db-type result))
            nil)
          (recur busy-delay-ms))))))

(defn recovery-attempt [client closed]
  {:result (promise)
   :transport-owner (when client
                      {:lock client
                       :closed closed
                       :resources (ConcurrentHashMap/newKeySet)})})

(defn- complete-recovery!
  [client ^AtomicReference reference attempt result]
  (locking client
    (.compareAndSet reference attempt nil)
    (deliver (:result attempt) result)
    (.notifyAll ^Object client)))

(defn recovery-result
  "Keep an owner's cancellation local. Waiters may retry an abandoned attempt
  after cleanup, using their own remaining budgets. Capture before cleanup can
  alter the owner's interrupt flag."
  [failure]
  (if (or (= :socket/timeout (:error (ex-data failure)))
          (cr/interrupted? failure))
    ::abandoned
    failure))

(defn finish-recovery-transports! [attempt failure]
  (when-let [^Set resources (get-in attempt [:transport-owner :resources])]
    (try
      (when failure
        (doseq [^java.io.Closeable transport resources]
          (cr/cleanup-after-failure! failure #(.close transport))))
      ;; Successful publication transfers ownership to the client's pool.
      (finally (.clear resources)))))

(defn wait-for-recovery!
  [client attempt]
  (locking client
    (loop []
      (cr/check! :recovery)
      (if (realized? (:result attempt))
        (let [result @(:result attempt)]
          (when-not (= ::abandoned result) result))
        (do (cr/await! client :recovery) (recur))))))

(defn renew!
  [client observed-pool deadline-ns closed ^AtomicReference reference
   {:keys [get-pool check-pool-open! open-replacement-pool! publish-session!
           close-pool]}]
  (cr/with-budget (assoc (cr/budget 1 0 closed nil)
                         :deadline (long deadline-ns)
                         :maximum (long deadline-ns))
    (let [[owner? attempt]
          (locking client
            (cr/check! :renewal)
            (when (identical? (get-pool client) observed-pool)
              (check-pool-open! observed-pool)
              (if-let [pending (.get reference)]
                [false pending]
                (let [pending (assoc (recovery-attempt client closed)
                                     :pool observed-pool)]
                  (.set reference pending)
                  [true pending]))))]
      (when attempt
        (if owner?
          (binding [cr/*transport-owners*
                    (conj cr/*transport-owners* (:transport-owner attempt))]
            (let [candidate (volatile! nil)
                  failure   (volatile! nil)
                  result    (volatile! nil)]
              (try
                (let [[client-id replacement]
                    (open-replacement-pool! client observed-pool)]
                (vreset! candidate replacement)
                  (when (publish-session! client observed-pool attempt
                                         client-id replacement)
                    (vreset! candidate nil)
                    (close-pool observed-pool)))
                (catch Throwable t
                  (vreset! failure t)
                  (vreset! result (recovery-result t))
                  (throw t))
                (finally
                  (try
                    (when-let [pool @candidate]
                      (if-let [t @failure]
                        (cr/cleanup-after-failure! t #(close-pool pool))
                        (close-pool pool)))
                    (finally
                      (finish-recovery-transports! attempt @failure)
                      (complete-recovery! client reference attempt
                                          @result)))))))
          ;; Cancellation and expiry abandon only the owner's attempt. A live
          ;; caller can claim the next attempt on its ordinary request loop.
          (when-let [failure (wait-for-recovery! client attempt)]
            (throw failure)))))))

(defn cleanup-all! [cleanups]
  (let [failure (volatile! nil)]
    (doseq [cleanup cleanups]
      (try (cleanup)
           (catch Throwable t
             (u/record-failure! failure t))))
    (when-let [t @failure] (throw t))))

(defn open-database!
  "Send the store-specific open command and return its result."
  [request client db-name db-type schema opts return-db-info? maintenance]
  (let [request-map
        (cond
          (= db-type c/db-store-kv)
          {:type :open-kv :db-name db-name :opts opts}

          (= db-type c/db-store-datalog)
          (cond-> {:type :open :db-name db-name}
            schema          (assoc :schema schema)
            opts            (assoc :opts (assoc opts :db-name db-name))
            return-db-info? (assoc :return-db-info? true))

          :else
          {:type (if (= db-type "index")
                   :new-vector-index :new-search-engine)
           :args [db-name opts]})
        {:keys [type message result err-data]}
        (request client (merge maintenance request-map))]
    (when (= type :error-response)
      (raise "Unable to open database:" db-name " " message
             (cond-> {:db-type db-type}
               maintenance (assoc :err-data err-data :error (:error err-data)
                                  :server-message message))))
    result))

(defn ensure-admin-support!
  [client req request admin-session remember-admin-support! supported?]
  (loop []
    (if (supported? client req)
      true
      (let [session  (admin-session client)
            db-name  (cr/db-name-arg req)
            response (request client {:type     :admin-status
                                             :args     [db-name
                                                        {:runtime? false}]
                                             :writing? false})
            result   (:result response)]
        (when (and (= :error-response (:type response))
                   (not (s/includes? (or (:message response) "")
                                     "Unknown message type :admin-status")))
          (raise (:message response)
                 {:error          (get-in response [:err-data :error])
                  :err-data       (:err-data response)
                  :server-message (:message response)}))
        (when-not (and (= :command-complete (:type response))
                       (set? (:admin-capabilities result))
                       (every? #(contains? (:admin-capabilities result) %)
                               (:admin-required-capabilities req)))
          (raise
            "Server does not support the required administration capabilities"
            {:error    :admin/unsupported-server
             :required (:admin-required-capabilities req)}))
        (remember-admin-support! client session result)
        (if (and session
                 (not= session (admin-session client))) (recur)
          true)))))
