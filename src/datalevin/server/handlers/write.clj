;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers.write
  "Client operation replay, write admission, and commit counters."
  (:require
   [datalevin.binding.cpp :as cpp]
   [datalevin.client-op :as cop]
   [datalevin.constants :as c]
   [datalevin.ha.control :as ctrl]
   [datalevin.inline :as inl]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.kv.txlog :as kvtx]
   [datalevin.lmdb :as l]
   [datalevin.server.client-op-cache :as op-cache]
   [datalevin.server.handlers.common
    :refer [acquire-db-transaction-slot! database-changed! db-lock db-state
            kv-store]]
   [datalevin.server.handlers.read :refer [ha-runtime-read-state?]]
   [datalevin.storage.metadata :as metadata]
   [datalevin.tx-group.batch :as batch]
   [datalevin.tx-group.batch.datalog :as datalog]
   [datalevin.tx-group.batch.embedded :as embedded]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.storage Store]
   [java.util.concurrent ConcurrentHashMap Semaphore]))

(def ^:private client-op-await-timeout-ms 30000)

(defn- client-op-request
  [{:keys [client-op-id client-op-hash client-op-response-kind type]}]
  (let [present-keys (keep (fn [[k v]] (when (some? v) k))
                           [[:client-op-id client-op-id]
                            [:client-op-hash client-op-hash]
                            [:client-op-response-kind
                             client-op-response-kind]])]
    (cond
      (empty? present-keys)
      nil

      (= 3 (count present-keys))
      {:client-op-id  client-op-id
       :request-type  type
       :request-hash  client-op-hash
       :response-kind client-op-response-kind}

      :else
      (raise "Incomplete HA client op metadata"
               {:message-type type
                :present-keys present-keys
                :error        :ha/client-op-invalid-request}))))

(defn- client-op-cache
  [deps server db-name]
  (op-cache/prune!
    (or (:ha-client-op-cache (db-state deps server db-name))
        (:ha-client-op-cache
         ((:update-db deps) server db-name
          (fn [m]
            (if (:ha-client-op-cache m)
              m
              (assoc m :ha-client-op-cache (op-cache/create)))))))))

(defn- read-committed-client-op-record
  [deps server skey db-name writing? client-op-id]
  (let [store (kv-store deps server skey db-name writing?)]
    (i/get-value store
                 c/ha-client-ops
                 (cop/kv-info-key client-op-id)
                 :string
                 :data)))

(defn- validate-client-op-record!
  [{:keys [client-op-id request-type request-hash response-kind]}
   record]
  (when (or (not= request-type (:request-type record))
            (not= request-hash (:request-hash record))
            (not= response-kind (:response-kind record)))
    (raise "HA client op id reused for a different request"
             {:error              :ha/client-op-conflict
              :client-op-id       client-op-id
              :request-type       request-type
              :request-hash       request-hash
              :response-kind      response-kind
              :existing-record    (select-keys record
                                               [:request-type
                                                :request-hash
                                                :response-kind])}))
  record)

(defn- await-pending-client-op!
  [client-op-id result-promise]
  (let [result (deref result-promise client-op-await-timeout-ms ::timeout)]
    (if (= ::timeout result)
      (raise "Timed out waiting for HA client op replay"
               {:error        :ha/client-op-timeout
                :client-op-id client-op-id
                :timeout-ms   client-op-await-timeout-ms})
      result)))

(defn- confirm-client-op-replay!
  [deps server skey db-name writing?]
  (when (and (not writing?)
             kvtx/*after-txlog-append-fn*
             (ha-runtime-read-state? (db-state deps server db-name)))
    ;; A locally committed record can be visible while its original caller is
    ;; still confirming. Cover the applied watermark read AFTER the record;
    ;; presence in LMDB alone is not sufficient to acknowledge a replay.
    (let [store (kv-store deps server skey db-name false)
          lsn   (kv/txlog-last-applied-lsn store)]
      (kvtx/*after-txlog-append-fn*
        {:operation :client-op-replay :txlog-lsn lsn}))))

(defn with-idempotent-client-op
  [deps server skey db-name writing? message exec-fn]
  (if-let [request (client-op-request message)]
    (let [{:keys [client-op-id response-kind]}
          request
          cache                          (client-op-cache deps server db-name)
          ^ConcurrentHashMap pending-map (:pending cache)]
      (if-let [record (some->> client-op-id
                               (read-committed-client-op-record
                                deps server skey db-name writing?)
                               (validate-client-op-record! request))]
        (do
          (confirm-client-op-replay! deps server skey db-name writing?)
          {:replay?       true
           :response-kind response-kind
           :response      (cop/record-response record)})
        (let [result-promise (promise)
              pending-entry  {:request request
                              :result-promise result-promise}
              existing       (.putIfAbsent pending-map client-op-id
                                           pending-entry)]
          (if existing
            (let [_ (validate-client-op-record! request (:request existing))
                  {:keys [status response-kind response exception]}
                  (await-pending-client-op! client-op-id
                                            (:result-promise existing))]
              (case status
                :ok    {:replay?       true
                        :response-kind response-kind
                        :response      response}
                :error (throw exception)
                (raise "Unexpected pending HA client op state"
                         {:client-op-id client-op-id
                          :status       status})))
            (try
              (let [response (exec-fn request)]
                (op-cache/complete! cache pending-entry
                                    {:status        :ok
                                     :response-kind response-kind
                                     :response      response})
                {:replay?       false
                 :response-kind response-kind
                 :response      response})
              (catch Throwable t
                (op-cache/fail! cache pending-entry t)
                (throw t)))))))
    {:replay? false
     :response (exec-fn nil)}))

(defn server-write-control
  "Attach one server-owned collector, admitting the physical batch through
  the existing transaction semaphore before taking the native writer lock."
  [deps server db-name store]
  (let [raw      (kv/raw-lmdb store)
        info     (i/kv-info raw)
        state    (db-state deps server db-name)
        ha?      (some? (:ha-mode @info))
        guarded? (and (= :leader (:ha-role state))
                      (inl/implements-protocol? ctrl/ILeaseAuthority
                                                (:ha-authority state))
                      cpp/*before-write-commit-fn*
                      kvtx/*after-txlog-append-fn*
                      kvtx/*commit-payload-ha-term*)]
    (when (and (not kv/*server-write-slot-held?*)
               (not (l/writing? raw))
               (not (Thread/holdsLock (l/write-txn raw)))
               (or (not (ha-runtime-read-state? state)) guarded?)
               (or (not ha?) guarded?))
      (locking info
        (when-not (:independent-control @info)
          (let [hooks
                {:server? true
                 :check-submission!
                 (fn []
                   (when (and (:ha-mode @info)
                              (not (and cpp/*before-write-commit-fn*
                                        kvtx/*after-txlog-append-fn*
                                        kvtx/*commit-payload-ha-term*)))
                     (raise "HA collector requires guarded server admission"
                            {:error :ha/write-rejected
                             :reason :missing-write-guards
                             :retryable? false})))
                 :wrap-batch!
                 (fn [execute _]
                   (let [^Semaphore lock (db-lock deps server db-name)]
                     (try (acquire-db-transaction-slot! deps server db-name
                                                        lock)
                          (catch Exception e (batch/cancel-before-dispatch! e)))
                     (try (execute) (finally (.release lock)))))
                 :publish-db!
                 (fn [committed]
                   ;; Publication replaces the Store wrapper, retaining the
                   ;; raw environment and its collector (including on resize
                   ;; and schema changes).
                   ((:update-db deps) server db-name
                    #(assoc % :dt-db committed :store (:store committed)))
                   (database-changed! deps server db-name false))}]
            (if-let [dt-db (:dt-db state)]
              (datalog/attach! dt-db hooks)
              (embedded/attach! store hooks))))
        (let [control (:independent-control @info)]
          (when (:server? control) control))))))

(defn server-write-group
  [deps server db-name store kind]
  (let [state       (db-state deps server db-name)
        ha-guarded? (and (= :leader (:ha-role state))
                         (inl/implements-protocol? ctrl/ILeaseAuthority
                                                   (:ha-authority state))
                         (some? cpp/*before-write-commit-fn*)
                         (some? kvtx/*after-txlog-append-fn*))]
    (when (or (not (ha-runtime-read-state? state)) ha-guarded?)
      ;; Only omit the dispatch guards while selecting the queue. The runner
      ;; retains them around the physical commit: cached lease admission before
      ;; WAL append, then shared LSN confirmation before acknowledging callers.
      (binding [cpp/*before-write-commit-fn* nil
                kvtx/*after-txlog-append-fn* nil]
        (kv/write-group store kind ha-guarded?)))))

(defn store-counters [^Store store max-eid max-tx]
  {:max-eid max-eid
   :max-tx max-tx
   :last-modified (i/last-modified store)
   :schema-revision (metadata/schema-revision (.-lmdb store))})

(defn store-db-info [^Store store max-eid max-tx]
  (assoc (store-counters store max-eid max-tx) :opts (i/opts store)))
