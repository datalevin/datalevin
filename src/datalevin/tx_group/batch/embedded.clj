;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns ^:no-doc datalevin.tx-group.batch.embedded
  "Embedded KV integration. Keep the existing opener, catalog, WAL metadata,
  snapshot/recovery layout and administration; replace only data collection."
  (:require
   [datalevin.binding.cpp.lifecycle :as lifecycle]
   [datalevin.binding.cpp :as cpp]
   [datalevin.constants :as c]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.kv.snapshot :as snapshot]
   [datalevin.kv.scheduler :as scheduler]
   [datalevin.kv.txlog :as kvtx]
   [datalevin.kv.txlog.watermarks :as wm]
   [datalevin.lmdb :as l]
   [datalevin.tx-group.batch :as batch]
   [datalevin.tx-group.batch.charge :as charge]
   [datalevin.tx-group.batch.factory :as factory]
   [datalevin.tx-group.batch.public :as public]
   [datalevin.tx-group.batch.rmw :as rmw]
   [datalevin.tx-group.failure :as failure]
   [datalevin.txlog :as wal]
   [datalevin.txlog.append :as append]
   [datalevin.txlog.writer-lock :as writer])
  (:import
   [datalevin.binding.cpp Rtx]
   [datalevin.cpp Txn]
   [datalevin.lmdb DatomKVTxData KVTxData]
   [datalevin.kv.encoding StorageRows]
   [clojure.lang Var]
   [org.eclipse.collections.impl.list.mutable FastList]
   [java.util.concurrent.atomic AtomicBoolean]
   [java.util ArrayList Arrays]))

(def ^:dynamic *defer-attachment?*
  "Defer attachment while a server re-index replaces its environment."
  false)

(defn- application-error! [t]
  (if (or (rmw/clean-body-failure? t) (failure/expected-native-rejection? t))
    (batch/cancel-before-dispatch! t)
    (throw t)))

(defn- public-error [t]
  (let [cause (ex-cause t)]
    (cond
      (and cause
           (batch/cancellation-wrapper? t))
      (failure/unwrap-user-body-failure cause)
      (failure/user-body-failure? t) (failure/unwrap-user-body-failure t)
      ;; Keep the established HA wire error visible to idempotent callers,
      ;; together with the collector's already committed local WAL outcome.
      (and cause
           (= :ha/write-indeterminate (:error (ex-data cause))))
      (ex-info (ex-message cause) (merge (ex-data t) (ex-data cause)) cause)
      :else t)))

(defn- submit! [collector request]
  (try (batch/submit! collector request)
       (catch Throwable t (throw (public-error t)))))

(defn- frame-bindings [frame]
  (let [owner (Var/getThreadBindingFrame)]
    (try
      (Var/resetThreadBindingFrame frame)
      (get-thread-bindings)
      (finally (Var/resetThreadBindingFrame owner)))))

(defn- caller-context []
  (let [before cpp/*before-write-commit-fn*
        after  kvtx/*after-txlog-append-fn*
        term   kvtx/*commit-payload-ha-term*]
    (when (or before after term)
      (cond-> {}
        term (assoc :ha-term term)
        before (assoc :before-append!
                      (bound-fn [] (before {:operation :close-transact-kv})))
        after (assoc :append-info (volatile! nil)
                     :confirm! (bound-fn [context _]
                                 (when-let [info @(:append-info context)]
                                   (after {:operation :close-transact-kv
                                           :txlog-lsn (:lsn info)
                                           :append-res info}))))))))

(defn- prepare
  ([raw name txs kt vt] (prepare raw name txs kt vt false))
  ([raw name txs kt vt owned-datoms?] (prepare raw name txs kt vt owned-datoms?
                                               nil))
  ([raw name txs kt vt owned-datoms? scratch]
  (let [storage?               (instance? StorageRows txs)
        txs                    (if storage? (.-rows ^StorageRows txs) txs)
        owned-datoms?          (or owned-datoms? storage?)
        log-rows               (ArrayList.)
        ;; Owned storage already takes the row loop, which discovers datoms
        ;; and counts their bytes while freezing them. Do not detect them first.
        direct?                (or owned-datoms? (l/datom-kv-txs? txs))
        datom-bytes            (when direct? (long-array 1))
        ^booleans conditional? (when direct? (boolean-array 1))
        rows
        (if direct?
          (let [rows         (FastList. (count txs))
                other        (FastList.)
                flush-other! (fn []
                               (when-not (.isEmpty other)
                                 (.addAll rows ^FastList
                                          (public/prepare-rows
                                            raw (fn [_]) name other
                                            kt vt false true log-rows
                                            scratch))
                                 (.clear other)))]
            (doseq [tx txs]
              (if (instance? DatomKVTxData tx)
                (let [^DatomKVTxData tx tx
                      ^bytes avg        (.-avg tx)
                      ;; Storage's indexable-bytes already detaches AVG
                      ;; from its scratch buffer. Other inputs still copy.
                      frozen
                      (if owned-datoms? tx
                          (l/->DatomKVTxData
                            (.-e tx)
                            (Arrays/copyOf avg (alength avg))
                            (.-added? tx) (.-no-overwrite? tx)))]
                  (flush-other!)
                  (.add rows frozen)
                  (aset datom-bytes 0 (+ (aget datom-bytes 0) 8
                                         (alength avg)))
                  (.add log-rows frozen)
                  (when (and (not (aget conditional? 0))
                             (.-no-overwrite? tx))
                    (aset conditional? 0 true)))
                (if-let [frozen (when
                                  (and storage?
                                       (instance? KVTxData tx))
                                  (public/freeze-owned-eav-row
                                    tx scratch))]
                  (do (flush-other!)
                      (.add rows tx)
                      (.add log-rows frozen))
                  (let [^KVTxData row (if (instance? KVTxData tx) tx
                                         (if name (l/->kv-tx-data tx kt vt)
                                             (l/->kv-tx-data tx)))]
                    (.add other row)
                    (when (and (not (aget conditional? 0))
                               (seq (.-flags row))
                               ;; Empty list operations emit no native
                               ;; rows.
                               (or
                                 (not (#{:put-list :del-list} (.-op row)))
                                 (seq (.-v row))))
                      (aset conditional? 0 true))))))
            (flush-other!)
            rows)
          (public/prepare-rows raw (fn [_]) name txs
                               kt vt false true log-rows scratch))]
    ;; Only a substantial unconditional datom region can repay the worker
    ;; handoff. Native rejection flags must resolve before WAL dispatch.
    (cond-> {:rows rows :wal-rows log-rows}
      (and datom-bytes
           (> (aget ^longs datom-bytes 0) 4096)
           (not (aget conditional? 0)))
      (assoc :native-tail-bytes (aget ^longs datom-bytes 0))))))

(defn- shared-writer-executor [raw execute!]
  (fn [b]
    (let [lock (try
                 (kvtx/enter-writer! raw)
                 (catch InterruptedException e
                   (.interrupt (Thread/currentThread))
                   (batch/cancel-before-dispatch! e))
                 (catch clojure.lang.ExceptionInfo e
                   (if (:retryable? (ex-data e))
                     (batch/cancel-before-dispatch! e)
                     (throw e))))]
      (try (execute! b) (finally (writer/leave! lock))))))

(defn attach!
  "Install the data collector once on an existing embedded WAL handle."
  ([db] (attach! db nil))
  ([db hooks]
  (let [raw   (kv/raw-lmdb db)
        info  (i/kv-info raw)
        state (wal/state raw)]
    (when (and (not *defer-attachment?*)
               state
               (or (not (:ha-mode @info)) (:server? hooks))
               (or (:datalog? hooks) (not (i/dbi-opts raw c/eav))))
      (locking info
        (when-not (:independent-control @info)
          (let [limits  (assoc (charge/resolve-limits
                                {:write-batch-size
                                 (max
                                   1
                                   (min
                                     (long
                                       (:max-requests charge/default-limits))
                                     (long
                                       (or
                                         (:write-batch-size
                                           @info)
                                         (wal/group-commit
                                           @info)))))})
                               ;; Production bounds request count only. Charges
                               ;; cover controls, excluding payload preparation,
                               ;; WAL bodies and results. Byte-limit options are
                               ;; validated by the opener, but not applied here.
                               ;; Preserve accepted input sizes and body
                               ;; timeouts;
                               ;; see doc/wal.md for the memory limitation.
                               :rmw-allowance-bytes
                               charge/request-control-bundle)
                ;; Collector execution serializes native owners. Caller-side
                ;; preparation never touches this reusable value buffer.
                scratch (object-array 1)
                collector
                (volatile! nil)
                closing (AtomicBoolean.)
                metadata
                (volatile! nil)
                runtime (factory/executor
                          state raw
                          {:execution-profile (if (:datalog? hooks) :datalog-rmw
                                                :kv-rmw)
                           :runtime-control
                           (merge kvtx/txlog-append-hooks
                           {:check-admission! #(when-not (.get closing)
                                                 (when @collector
                                                   (batch/check-serving!
                                                     @collector)))
                            :on-failure! #(when @collector
                                           (batch/fence! @collector %))})
                           :native-opts
                           (cond-> {:write-metadata!
                                    (fn [wdb token]
                                      (vreset!
                                        metadata
                                        (kvtx/write-batch-commit-metadata!
                                          wdb
                                          state
                                          token)))}
                             (and (:datalog? hooks)
                                  (not (:ha-mode @info)))
                             (assoc :install-commit-gate!
                                    (fn [wdb gate]
                                      (let [^Rtx rtx @(l/write-txn wdb)]
                                        (.setCommitGate ^Txn (.-txn rtx)
                                                        gate)))))
                           :rmw-opts
                           {:charge-fn (fn [_ _])
                            :finish-preparation! (:finish-preparation! hooks)
                            :storage-rows! (:storage-rows! hooks)
                            :storage-tail! (:storage-tail! hooks)
                            :before-batch! (:before-batch! hooks)
                            :before-body! (:before-body! hooks)
                            :ensure-body-ready!
                            (fn [wdb]
                              ;; The opener owns flags and
                              ;; scheduler startup.
                              ;; Keep recovery as a
                              ;; fallback, but validate the
                              ;; payload floor in every
                              ;; acquired writer.
                              (when-not
                                (:txlog-recovered?
                                  @(i/kv-info wdb))
                                (kv/ensure-txlog-ready!
                                  wdb
                                  false))
                              (kvtx/align-runtime-txlog-payload-floor!
                                wdb
                                true)
                              (when-let [native-view!
                                         (:native-view!
                                           hooks)]
                                (native-view! wdb)))

                            :application-error! application-error!
                            :before-append!
                            (fn [b]
                              (let [term (:ha-term
                                           (batch/context
                                             (batch/batch-at
                                               b
                                               0)))]
                                (dotimes [idx (batch/batch-count
                                                b)]
                                  (let [d (batch/batch-at
                                            b
                                            idx)]
                                    (when-not
                                      (=
                                        term
                                        (:ha-term
                                          (batch/context d)))
                                      (application-error!
                                        (ex-info
                                          (clojure.core/str
                                            "Cannot combine writes from "
                                            "different HA terms")
                                          {:error :ha/write-rejected
                                           :reason :leadership-changed
                                           :retryable?
                                           true})))
                                    (when
                                      (or
                                        (:storage-staged?
                                          (batch/data d))
                                        (seq
                                          (:rows
                                            (batch/data
                                              d))))
                                      (when-let [before
                                                 (:before-append!
                                                   (batch/context d))]
                                        (try
                                          (before)
                                          (catch Throwable t
                                            (application-error!
                                              t)))))))))

                            :prepare-rows!
                            (fn [raw descriptor name txs kt vt]
                              (prepare
                                raw
                                name
                                txs
                                kt
                                vt
                                (:datalog-prepare?
                                  (batch/context
                                    descriptor))
                                scratch))

                            :encode-body #(wal/prepare-append-body %1 %2)
                            :committed!
                            (fn [b _]
                              (kvtx/finish-batch-commit!
                                state
                                @metadata)
                              (dotimes [idx (batch/batch-count b)]
                                (when-let [info (:append-info
                                                  (batch/context
                                                    (batch/batch-at
                                                      b
                                                      idx)))]
                                  (vreset!
                                    info
                                    (:append-res @metadata))))
                              (vreset! metadata nil)
                              (when-let [committed! (:committed!
                                                      hooks)]
                                (committed! b)))}})
                run-batch! (cond->> (:executor runtime)
                             (:writer-lock state) (shared-writer-executor raw))
                c
                (batch/create (fn [b]
                                ;; Native commit and existing metadata cache
                                ;; publication share the same writer lock as
                                ;; standalone admin/manual transactions.
                                (let [execute (fn []
                                                (locking (l/write-txn raw)
                                                  (if-let [wrap
                                                           (:wrap-execution
                                                             hooks)]
                                                    (wrap #(run-batch! b) b)
                                                    (run-batch! b))))]
                                  ;; Server admission precedes the native
                                  ;; monitor; explicit remote transactions
                                  ;; acquire their semaphore in that order.
                                  (if-let [wrap (:wrap-batch! hooks)]
                                    (wrap execute b)
                                    (execute))))
                              {:limits limits :preparation-timeout-ms 0
                               :collection-delay-nanos
                                 (kv/write-batch-delay-nanos raw)})
                _       (vreset! collector c)
                _       (batch/initialize-prefix!
                          c (long @(:meta-last-applied-lsn state)))
                check!  (fn []
                          (when (.get closing)
                            (throw (ex-info "LMDB handle is closed"
                                            {:type :lmdb/closed})))
                          (batch/check-serving! c))
                close!  (fn []
                          ;; An idle writer monitor also coordinates background
                          ;; indexing with close. Reject only an active writer.
                          (when (cpp/native-write-active? raw)
                            (throw (ex-info "Close KV outside its transaction"
                                            {})))
                          (.set closing true)
                          ;; Let the current native transaction establish its
                          ;; outcome before rejecting queued requests, as close
                          ;; did before collector integration.
                          (locking (l/write-txn raw) (batch/close! c))
                          (when-not (batch/await-quiescence! c 30000)
                            (throw
                              (ex-info "Native writer did not stop before close"
                                       {:error :txlog/native-close-timeout})))
                          (when-not ((:close! runtime))
                            (throw
                              (ex-info "WAL worker did not stop before close"
                                       {:error :txlog/wal-close-timeout})))
                          (try
                            (when @(:healthy? (:sync-manager state))
                              (wal/force-through!
                                state (dec (long @(:next-lsn state))) 0))
                            (finally
                              (aset scratch 0 nil)
                              (i/close-kv raw))))
                body!
                (fn [body opts]
                  (check!)
                  (when-let [check-submission! (:check-submission! hooks)]
                    (check-submission!))
                  (let [result     (volatile! nil)
                        completed? (volatile! false)
                        aborted?   (volatile! false)
                        submitter  (Thread/currentThread)
                        ;; The blocking submitter keeps its frame alive.
                        ;; Only foreign owners need a binding map and
                        ;; thread-local boxes for dynamic set!.
                        frame      (Var/getThreadBindingFrame)
                        run        (fn [tx]
                                     (vreset! result (body tx))
                                     (vreset! completed? true)
                                     @result)]
                    (try (public/run-body
                           c
                           (fn [tx]
                             (if
                               (identical?
                                 submitter
                                 (Thread/currentThread))
                               (run tx)
                               (with-bindings
                                 (frame-bindings frame)
                                 (run tx))))
                           (assoc
                             opts
                             :ready?  true
                             :context
                             (assoc
                               (merge
                                 (:context opts)
                                 (caller-context))
                               ;; Explicit bodies
                               ;; can abort after
                               ;; arbitrary
                               ;; caller effects.
                               ;; Give them their
                               ;; own native
                               ;; outcome without
                               ;; replaying the
                               ;; body or
                               ;; cancelling
                               ;; unrelated
                               ;; queued
                               ;; requests.
                               ;; Both local and
                               ;; server Datalog
                               ;; preparation
                               ;; mark internal
                               ;; requests,
                               ;; independently
                               ;; of
                               ;; how pending
                               ;; scalar datoms
                               ;; are drained.
                               :isolated?
                               (or
                                 (not
                                   (get-in
                                     opts
                                     [:context :datalog-prepare?]))
                                 (get-in
                                   opts
                                   [:context
                                    :isolated?]))

                               ::rmw/explicit-abort?
                               aborted?)))
                         (catch Throwable t
                           ;; A peer can abort after this body finishes.
                           ;; Only this request's own abort may return its
                           ;; body result when the shared batch rolls
                           ;; back.
                           (if (and @completed?
                                    @aborted?
                                    (= :txlog/request-aborted
                                       (:error (ex-data t))))
                             @result (throw (public-error t)))))))
                control
                {:embedded? true :server? (:server? hooks)
                 :datalog-context (:context hooks)
                 :direct-write? (fn [] (and (:server? hooks)
                                            kv/*server-write-slot-held?*))
                 :collector c :body! body! :close! close! :check! check!
                 :update!
                 (fn [op]
                   (check!)
                   (when-let [check-submission! (:check-submission! hooks)]
                     (check-submission!))
                   (submit! c {:op op :context (assoc (caller-context)
                                                      :kv-update? true)}))
                 :internal-body!
                 (fn [op context]
                   (check!)
                   (when-let [check-submission! (:check-submission! hooks)]
                     (check-submission!))
                   (submit! c
                            {:op op :context (merge context (caller-context))}))
                 :transact!
                 (fn [name txs kt vt]
                   (check!)
                   (when-let [check-submission! (:check-submission! hooks)]
                     (check-submission!))
                   (if (seq txs)
                     (let [context (caller-context)]
                       (submit!
                         c {:allowance charge/request-control-bundle
                            :context context
                            :prepare
                            (fn [_]
                              (let [{:keys [rows wal-rows]}
                                    (prepare raw name
                                             txs kt vt)
                                    conditional? (boolean
                                                   (some
                                                     #(if (instance? KVTxData %)
                                                        (seq
                                                          (.-flags ^KVTxData %))
                                                        (.-no-overwrite?
                                                          ^DatomKVTxData %))
                                                     rows))]
                                {:rows rows :state-dependent? conditional?
                                 :wal-body (when (seq rows)
                                             (wal/prepare-append-body
                                               wal-rows context))
                                 :result :transacted}))}))
                     :transacted))
                 :clear-dbi! #(public/clear-admin!
                                raw
                                state
                                c
                                (get-in
                                  runtime
                                  [:worker :wake!])
                                (assoc
                                  (i/env-opts raw)
                                  :check-retention? false
                                  :wal-context
                                  {:ha-term kvtx/*commit-payload-ha-term*}

                                  :before-append!
                                  (fn []
                                    (when-let [f cpp/*before-write-commit-fn*]
                                      (f {:operation :clear-dbi})))

                                  :write-metadata!
                                  (fn [wdb token]
                                    (vreset!
                                      metadata
                                      (kvtx/write-batch-commit-metadata!
                                        wdb
                                        state
                                        token)))

                                  :committed!
                                  (fn [token]
                                    (kvtx/finish-batch-commit! state @metadata)
                                    (vreset!
                                      metadata
                                      nil)
                                    (when-let
                                      [f kvtx/*after-txlog-append-fn*]
                                      (f
                                        {:operation :clear-dbi
                                         :txlog-lsn (append/last-lsn token)}))))
                                %)
                 :watermarks #(wm/txlog-watermarks raw)
                 :last-applied-lsn #(wm/local-applied-lsn raw)
                 :force! #(kvtx/with-write-txn-lock-before-runtime-txlog-state
                            raw (fn [] (assoc (kvtx/txlog-force-sync! state)
                                              :watermarks
                                              (wm/txlog-watermarks-map
                                                raw state))))
                 :snapshot!
                   #(kvtx/with-write-txn-lock-before-runtime-txlog-state
                      raw (fn [] (snapshot/create-snapshot-now! raw)))
                 :snapshots #(snapshot/list-snapshot-entries raw)
                 :scheduler-state #(scheduler/snapshot-scheduler-state-map raw)
                 :unsupported! (fn [op]
                                 (throw
                                   (ex-info
                                     "Operation requires its own transaction"
                                           {:operation op
                                            :outcome :not-committed})))}]
            (vswap! info assoc :independent-control control
                    :close-independent! close!)
            (lifecycle/register-shutdown-close! raw #(i/close-kv db))))))
    db)))
