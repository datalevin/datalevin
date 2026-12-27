;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers.datalog
  "Datalog schema changes, loads, transactions, and responses."
  (:require
   [datalevin.client-op :as cop]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as cache]
   [datalevin.db.tx.admission :as tx]
   [datalevin.db.tx.compile :as txcompile]
   [datalevin.db.tx.template :as template]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.kv.txlog :as kvtx]
   [datalevin.lmdb :as l]
   [datalevin.prepare :as prepare]
   [datalevin.server.api :refer [write-result!]]
   [datalevin.server.copy :as scopy]
   [datalevin.server.handlers.common
    :refer [database-changed! db-alter-permission! db-state dt-store
            with-direct-db-transaction-slot write-complete!]]
   [datalevin.server.handlers.read
    :refer [durable-dt-store-max-tx with-ha-read-floor]]
   [datalevin.server.handlers.write
    :refer [server-write-control server-write-group store-counters
            store-db-info with-idempotent-client-op]]
   [datalevin.server.prepared :as prepared]
   [datalevin.storage :as st]
   [datalevin.tx-group.batch.datalog :as datalog]
   [datalevin.tx-group.compat :as group]
   [datalevin.util :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [datalevin.db.tx.plan TxPlan]
   [datalevin.storage Store]))

(defn- tx-response-count
  ^long [res]
  (+ (count (:tx-data res)) (count (:tempids res))))

(defn- write-tx-response!
  [deps skey res]
  (if (< (tx-response-count res) ^long c/+wire-datom-batch-size+)
    (write-result! deps skey res)
    (let [{:keys [tx-data tempids]} res
          response-meta             (dissoc res :tx-data :tempids)]
      ((:copy-out deps scopy/copy-out)
        skey (into (vec tx-data) tempids)
        c/+wire-datom-batch-size+ nil response-meta))))

(defn set-schema
  [deps server skey {:keys [args writing?]}]
  (let [db-name (nth args 0)
        store   (dt-store deps server skey db-name writing?)
        db-name ((:store->db-name deps) server store)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (write-result!
          deps
          skey
          (with-direct-db-transaction-slot
            deps server db-name writing?
            (fn []
              (let [result (apply i/set-schema store (rest args))]
                (cache/refresh-cache store)
                result))))))))

(defn index-attr
  [deps server skey {:keys [args writing?]}]
  (let [[db-name attr] args]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (write-result! deps skey
                       (with-direct-db-transaction-slot
                         deps server db-name writing?
                         (fn []
                           (let [store  (dt-store deps server skey db-name
                                                  writing?)
                                 result (i/index-attr store attr)]
                             (cache/refresh-cache store)
                             result))))))))

(defn- refresh-db-after-resize!
  [deps server db-name writing? previous]
  (let [wlmdb  (when writing?
                 (l/mark-write ((:get-kv-store deps) server db-name)))
        ;; Resize aborts the entire native transaction. Start replay from
        ;; committed schema and counters, as when opening the writer.
        store  ((:get-store deps) server db-name)
        store  (if writing? (st/transfer store wlmdb) store)
        new-db (db/carry-runtime-opts (db/new-db store) previous)]
    ((:update-db deps) server db-name
     (fn [m]
       (cond-> (assoc m (if writing? :wdt-db :dt-db) new-db)
         writing? (assoc :wlmdb wlmdb :wstore store))))))

(defn load-datoms
  [deps server skey {:keys [mode args writing?]}]
  (let [db-name (nth args 0)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (let [result
              (with-direct-db-transaction-slot
                deps server db-name writing?
                (fn []
                  (let [store    (dt-store deps server skey db-name writing?)
                        k        (if writing? :wdt-db :dt-db)
                        previous (get (db-state deps server db-name) k)
                        datoms   (case mode
                                   :copy-in (scopy/copy-in skey)
                                   :request (nth args 1)
                                   (raise "Missing :mode when loading datoms"
                                          {}))]
                    (try
                      (when (and writing?
                                 (seq datoms))
                        (kvtx/txlog-spool-pending!
                          (kv/raw-lmdb (.-lmdb ^Store store))))
                      (let [result (i/load-datoms store datoms)]
                        ;; Raw loads bypass transact*, so publish the new entity
                        ;; counter and invalidate queries before the next
                        ;; request.
                        (when (seq datoms)
                          (let [target (i/last-modified store)]
                            (st/mark-state-current! store target)
                            (cache/refresh-cache store target)
                            ((:update-db deps) server db-name
                             #(assoc % k (db/carry-runtime-opts
                                           (db/new-db store nil previous)
                                           previous)))
                            (database-changed! deps server db-name writing?)))
                        result)
                      (catch Exception e
                        (when (l/resized? e)
                          (refresh-db-after-resize!
                            deps server db-name writing? previous))
                        (throw e))))))]
          (if (= mode :copy-in)
            (write-complete! deps skey)
            (write-result! deps skey result)))))))

(def ^:dynamic ^:private *datalog-write-group* nil)
(def ^:dynamic ^:private *datalog-write-control* nil)

(defn- with-datalog-transaction-slot
  [deps server skey db-name writing? simulated? f]
  (let [lmdb (when-not (or writing? simulated?)
               (let [store (dt-store deps server skey db-name false)]
                 (when (instance? Store store) (.-lmdb ^Store store))))]
    (if-let [control (when lmdb
                       (server-write-control deps server db-name lmdb))]
      (binding [*datalog-write-control* control] (f))
      (if-let [g (when lmdb
                   (server-write-group deps server db-name lmdb
                                       :server-datalog))]
        (binding [*datalog-write-group* g] (f))
        (with-direct-db-transaction-slot deps server db-name writing? f)))))

(defn- commit-stamped-report [report ordered? independent?]
  (when report
    (binding [c/*ordered-datom-writes?*          ordered?
              st/*enforce-blind-unique-inserts?* false]
      (assoc report :db-after
             (db/commit-prepared-tx-data!
               (:db-after report) (:tx-data report) report independent?)))))

(defn- prepare-server-tx
  ([db txs] (prepare-server-tx db txs (txcompile/stable-request-shape txs)))
  ([db txs request-shape]
  ;; Pure compilation returns ordinary declines; exceptions are defects and
  ;; must reach the caller. Only runtime operand binding retains a writer retry.
  (when-let [plan
             (or (tx/admit db txs :capture {:request-shape request-shape})
                 (try
                   (tx/admit db txs :server-binding)
                   (catch Exception e
                     (db/observe-tx-compiler!
                       :compiler-exception {:phase :server-binding
                                            :exception e})
                     (log/warn
                       e (clojure.core/str
                           "Server transaction operand binding failed; "
                           "retrying under the writer"))
                     nil)))]
    (db/observe-tx-compiler! :server-prepared {:db db :forms txs :plan plan})
    [:compiled plan txs request-shape])))

(defn- execute-compiled-request!
  [db prepared forms tx-meta request-shape]
  (let [report       (tx/prepare-local-tx-data
                       db forms tx-meta (System/currentTimeMillis) prepared nil
                       {:stage? false :route? true :owned-max-eid (:max-eid db)
                        :request-shape request-shape})
        ordered?     (= :blind-insert (tx/compiled-request-route report))
        independent? (tx/request-storage-independent? report)]
    (commit-stamped-report (tx/clear-compiled-request-route report) ordered?
                           independent?)))

(defn- transact-prepared
  [db [kind prepared forms request-shape] tx-meta]
  (case kind
    :compiled
    (execute-compiled-request! db prepared forms tx-meta request-shape)

    nil))

(defn- scalar-prepared-request?
  "Use scalar collector bookkeeping for compiled scalar operands."
  [[kind outcome]]
  (and (identical? kind :compiled)
       (instance? TxPlan outcome)
       (contains? #{:scalar :scalar-operations :scalar-aliases}
                  (:strategy outcome))))

(defn- stamp-group-report [report]
  ;; Capture this request's counters before the next write advances them.
  ;; The private writing store closes before the response is sent.
  (let [{:keys [store max-eid max-tx]} (:db-after report)]
    (assoc report ::group-db-info (store-counters store max-eid max-tx))))

(defn- transact-group-member! [transact conn]
  (let [report (transact @conn)]
    (reset! conn (:db-after report))
    (stamp-group-report report)))

(defn- transact*
  ([deps db0 txs tx-meta s? server db-name writing?]
   (let [request-shape (when-not s? (txcompile/stable-request-shape txs))]
     (transact* deps db0 txs tx-meta s? server db-name writing?
                (when-not s? (prepare-server-tx db0 txs request-shape))
                request-shape)))
  ([deps db0 txs tx-meta s? server db-name writing? prepared]
   (transact* deps db0 txs tx-meta s? server db-name writing? prepared
              (or (nth prepared 3 nil)
                  (when-not s? (txcompile/stable-request-shape txs)))))
  ([deps db0 txs tx-meta s? server db-name writing? prepared request-shape]
   (try
     ;; Non-simulated paths already supply a private writer DB. Preserve its
     ;; pending indexes so general resolution sees preceding batch writes.
     ;; Simulations need fresh overlays because db0 is published to readers.
     (let [transact (fn [db]
                      (or (when-not s?
                            (or (transact-prepared db prepared (or tx-meta {}))
                                ;; A declined caller snapshot may become
                                ;; eligible
                                ;; under this writer's current schema/options.
                                (when-let [outcome (tx/admit db txs :capture
                                                             {:request-shape
                                                                request-shape})]
                                  (transact-prepared
                                    db [:compiled outcome txs request-shape]
                                    (or tx-meta {})))))
                          (tx/transact-tx-data
                            (db/->TxReport
                              db (if s? (db/transfer db (:store db)) db)
                              [] {} (or tx-meta {}))
                            txs s? nil request-shape)))]
       (cond
         *datalog-write-control*
         (let [conn (atom db0)]
           (if (scalar-prepared-request? prepared)
             ;; Scalar preparation retains pending datoms between requests.
             (datalog/run-scalar!
               *datalog-write-control* conn prepared txs tx-meta
               (fn [_ db prepared tx-meta]
                 (some-> (transact-prepared db prepared tx-meta)
                         stamp-group-report))
               (fn [tx _ _] (transact-group-member! transact tx)))
             (datalog/transact!
               *datalog-write-control* conn
               #(stamp-group-report (transact %))
               {:context {:datalog-prepare? true
                          :isolated? (st/synchronous-secondary-indexing?
                                       (:store db0))}})))

         *datalog-write-group*
         (group/submit!
           *datalog-write-group*
           (fn [execute]
             (with-direct-db-transaction-slot
               deps server db-name false
               (fn []
                 (let [conn     (atom (:dt-db (db-state deps server db-name)))
                       outcome  (d/with-transaction [tx conn]
                                  (if (group/batched?)
                                    (db/execute-write-group tx execute)
                                    (let [report (execute tx)]
                                      {:result report
                                       :changed? (boolean
                                                   (seq (:tx-data report)))})))
                       db-after @conn]
                   ((:update-db deps) server db-name
                    #(assoc % :dt-db db-after :store (:store db-after)))
                   (when (:changed? outcome)
                     (database-changed! deps server db-name false))
                   (:result outcome)))))
           #(transact-group-member! transact %))

         (or writing? s?)
         (transact db0)
         ;; Acquire the native writer before evaluating transaction functions.
         ;; Publish the new Store/DB only after commit; exceptions also roll
         ;; back
         ;; schema changes and :db/ensure failures within this request.
         :else
         (let [conn   (atom db0)
               report (d/with-transaction [tx conn]
                        (let [report (transact @tx)]
                          (reset! tx (:db-after report))
                          report))]
           (assoc report :db-before db0 :db-after @conn))))
     (catch Exception e
       (when (:resized (ex-data e))
         (refresh-db-after-resize! deps server db-name writing? db0))
       (throw e)))))

(defn- build-tx-response
  [deps server skey db-name txs simulated? writing? tx-meta response-kind
   prepared request-shape]
  (let [db-key     (if writing? :wdt-db :dt-db)
        db0        (get (db-state deps server db-name) db-key)
        report     (transact* deps db0 txs tx-meta simulated? server db-name
                              writing? prepared request-shape)
        db1        (:db-after report)
        group-info (::group-db-info report)
        eid        (or (:max-eid group-info) (:max-eid db1))
        ack?       (= response-kind cop/tx-data-ack-response-kind)]
    ;; Grouped writes publish once per batch. Simulations never publish.
    (when-not (or simulated? group-info)
      ((:update-db deps) server db-name
       #(cond-> (assoc % db-key db1)
          (not writing?) (assoc :store (:store db1))))
      (when (seq (:tx-data report))
        (database-changed! deps server db-name writing?)))
    (cond-> (if ack?
              {:result :transacted}
              {:tx-data (:tx-data report)
               :tempids (assoc (:tempids report) :max-eid eid)})
      (and (not ack?)
           (:new-attributes report))
      (assoc :new-attributes (:new-attributes report))

      (not= response-kind cop/tx-data-response-kind)
      (assoc :db-info
             (or group-info
                 (let [store (dt-store deps server skey db-name writing?)]
                   (store-counters store eid (i/max-tx store))))))))

(defn- client-op-metadata
  [{:keys [client-op-id request-type request-hash response-kind] :as op}]
  (when op
    (cop/tx-meta client-op-id request-type request-hash response-kind)))

(defn- transact-response
  [deps server skey {:keys [mode args writing?] :as message} response-kind]
  (let [db-name (nth args 0)
        ack?    (= response-kind cop/tx-data-ack-response-kind)]
    (db-alter-permission!
      deps server skey db-name
      "Don't have permission to alter the database"
      (fn []
        (let [simulated? (last args)
              requested  (:client-op-response-kind message)]
          (when (and ack?
                     (or simulated?
                         (and requested
                              (not= response-kind requested))))
            (raise "Invalid transaction acknowledgement request"
                   {:error :ha/client-op-invalid-request}))
          (let [{:keys [response replay?]}
                (with-idempotent-client-op
                  deps server skey db-name writing? message
                  (fn [client-op]
                    (let [txs (case mode
                                :copy-in (scopy/copy-in skey)
                                :request (nth args 1)
                                (raise "Missing :mode when transact data" {}))
                          request-shape
                          (when-not simulated?
                            (txcompile/stable-request-shape txs))
                          prepared
                          (when-not simulated?
                            (prepare-server-tx
                              (get (db-state deps server db-name)
                                   (if writing? :wdt-db :dt-db))
                              txs request-shape))]
                      (with-datalog-transaction-slot
                        deps server skey db-name writing? simulated?
                        #(build-tx-response
                           deps server skey db-name txs simulated? writing?
                           (client-op-metadata client-op)
                           response-kind prepared request-shape)))))]
            (if (or replay? ack?)
              (write-result! deps skey response)
              (write-tx-response! deps skey response))))))))

(defn tx-data
  [deps server skey message]
  (transact-response deps server skey message cop/tx-data-response-kind))

(defn db-info
  [deps server skey {:keys [args writing?] :as message}]
  (let [db-name  (nth args 0)
        dt-store (dt-store deps server skey db-name writing?)]
    (with-ha-read-floor deps server db-name writing? message dt-store
      #(write-result! deps skey
                      (store-db-info dt-store (i/init-max-eid dt-store)
                                     (durable-dt-store-max-tx dt-store))))))

(defn tx-data+db-info
  [deps server skey message]
  (transact-response deps server skey message
                     cop/tx-data+db-info-response-kind))

(defn tx-data-prepared
  [deps server skey {:keys [args writing?] :as message}]
  (let [db-name                 (nth args 0)
        {:keys [input tx-meta]} (nth args 2)]
    (db-alter-permission!
      deps server skey db-name "Don't have permission to alter the database"
      (fn []
        (when (and (:client-op-response-kind message)
                   (not= cop/tx-data+db-info-response-kind
                         (:client-op-response-kind message)))
          (raise "Invalid prepared transaction response kind"
                 {:error :ha/client-op-invalid-request}))
        (let [{:keys [response replay?]}
              (with-idempotent-client-op
                deps server skey db-name writing? message
                (fn [client-op]
                  (let [database (get (db-state deps server db-name)
                                      (if writing? :wdt-db :dt-db))
                        compiled (prepared/write-template!
                                   skey message
                                   (prepare/make-prepare-ctx database))
                        rows     (template/input-rows compiled input)
                        outcome  (template/bind-template compiled rows)
                        forms
                        (if outcome (template/request-input compiled rows)
                          (template/materialize compiled rows))
                        metadata (merge (when (map? tx-meta) tx-meta)
                                        (client-op-metadata client-op))]
                    (with-datalog-transaction-slot
                      deps server skey db-name writing? false
                      #(build-tx-response deps server skey db-name forms
                                          false writing? metadata
                                          cop/tx-data+db-info-response-kind
                                          (when outcome
                                            [:compiled outcome forms]) nil)))))]
          (if replay? (write-result! deps skey response)
            (write-tx-response! deps skey response)))))))

(defn tx-data-ack
  [deps server skey message]
  (transact-response deps server skey message cop/tx-data-ack-response-kind))
