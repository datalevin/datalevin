;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.dynamic
  "Demanded-form execution, expansion and retry state for ordered/dynamic plans.
  Shared normalized operations live in tx.execute; caller binding lives in
  tx.bind."
  (:require
   [datalevin.constants :refer [tx0 txmax]]
   [datalevin.datom :as d :refer [datom datom-added]]
   [datalevin.db.tx.compile :as compile]
   [datalevin.db.tx.compile.shared :as shared]
   [datalevin.db.tx.compile.upsert :as upsert]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.db.tx.execute :as runtime]
   [datalevin.db.tx.plan :as plan]
   [datalevin.db.tx.prepare :as txprep]
   [datalevin.idoc :as idoc]
   [datalevin.index :as idx]
   [datalevin.interface :as i :refer [fetch init-max-eid opts]]
   [datalevin.prepare :as coreprep]
   [datalevin.udf :as udf]
   [datalevin.util :as u :refer [conjv conjs concatv cond+ raise]]
   [datalevin.validate :as vld])
  (:import
   [datalevin.datom Datom]
   [datalevin.db.tx.common BatchPreparation]
   [datalevin.db.tx.plan AttrInfo BoundMap BoundOperation]
   [datalevin.db.tx.prepare IdentityResolution ResolvedIdentityAdd]
   [java.util ArrayList Collection HashMap HashSet List SortedSet]))

;; Preserve report and internal-annotation keyword identities for existing
;; projections and transaction traces; this namespace owns their lifetimes.

(deftype ^:private TxStep [report entities])
(deftype ^:private TxRetry [report])

(deftype ^:private ResolvedTuple [^long e a value before])
(deftype ^:private ResolvedIdentityMap
    [entity resolution ^boolean syntax-checked?])

(defn- refresh-context
  [report context]
  (when-let [ctx @context]
    (let [store (:store (:db-after report))]
      (when-not (plan/current? ctx (i/schema store) (opts store))
        (vreset! context (coreprep/make-prepare-ctx (:db-after report))))))
  report)

(defn- after-value-callbacks
  "Ordinary plans exclude callbacks. Other additions refresh schema decisions
  after predicates or host coercion before publishing their datoms."
  [report props value context]
  (if (or (::runtime/reference-free? report)
          (and (not (:db.attr/preds props))
               (or (contains? plan/ordinary-scalar-types (:db/valueType props))
                   (identical? :db.type/ref (:db/valueType props)))
               (plan/inert-scalar-class? value)))
    report
    (refresh-context report context)))

(defn- validate-datom
  [db ^Datom datom resolution props]
  (when (and (datom-added datom)
             (:db/unique props))
    (let [a (.-a datom)
          v (.-v datom)]
      (vld/validate-datom-unique
        true
        datom
        (fn []
          (if resolution
            (txprep/identity-owner db resolution)
            (txcommon/av-first-e db a v)))))))

(defn- current-tx
  {:inline (fn [report] `(-> ~report :db-before :max-tx long inc))}
  ^long [report]
  (-> report :db-before :max-tx long inc))

(defn- next-eid
  {:inline (fn [db] `(inc (long (:max-eid ~db))))}
  ^long [db]
  (inc (long (:max-eid db))))

(defn- tx-id? ^Boolean [e] (identical? :db/current-tx e))

(defn- new-eid? [db ^long eid] (> eid ^long (:max-eid db)))

(defn- advance-max-eid [db eid]
  (cond-> db
    (new-eid? db eid)
    (assoc :max-eid eid)))

(defn- append-tx-datom!
  [report ^Datom datom]
  (.add ^ArrayList (:tx-data report) datom)
  (when-let [pending (::runtime/pending-attr-index report)]
    (when-let [^HashMap index @pending]
      (.put index [(.-e datom) (.-a datom)] datom)))
  report)

(defn- mark-auto-tempids
  [tempids]
  (with-meta tempids (assoc (meta tempids) ::runtime/auto-tempids? true)))

(defn- allocate-eid
  ([_ report eid _context]
   (update report :db-after advance-max-eid eid))
  ([tx-time report e eid context]
   (let [db      (:db-after report)
         new?    (new-eid? db eid)
         db-opts (:opts @context)]
     (cond-> report
       (tx-id? e)
       (->
         (update :tempids assoc e eid)
         (update ::runtime/reverse-tempids update eid conjs e))

       (txprep/tempid? e)
       (->
         (update :tempids assoc e eid)
         (update ::runtime/reverse-tempids update eid conjs e))

       (and new?
            (not (txprep/tempid? e)))
       (update :tempids assoc eid eid)

       (and (txprep/auto-tempid? e)
            (not (::runtime/auto-tempids? (meta (:tempids report)))))
       (update :tempids mark-auto-tempids)

       (and new?
            (db-opts :auto-entity-time?))
       (append-tx-datom! (d/datom eid :db/created-at tx-time))

       true
       (update :db-after advance-max-eid eid)))))

(defn- with-datom
  [db ^Datom datom resolution props stage-resolver?]
  (validate-datom db datom resolution props)
  ;; Only a complete ordinary plan can prove that no later resolver read needs
  ;; this datom. Shared batches and all unproven requests retain tombstones.
  (when stage-resolver?
    (txcommon/stage-batch-datom! db datom props))
  (if (datom-added datom) (advance-max-eid db (.-e datom)) db))

(declare effective-attr-value effective-attr-preparation)

(defn- queue-tuple
  [queue tuple idx report db e _ v context]
  (let [^ResolvedTuple queued (get queue tuple)
        before                (if queued
                                (.-before queued)
                                (effective-attr-preparation report db e tuple))
        value                 (or (when queued (.-value queued))
                                  (idx/logical-value before)
                                  (vec (repeat (-> @context :schema
                                                   (get tuple)
                                                   :db/tupleAttrs
                                                   count)
                                               nil)))]
    (assoc queue tuple (ResolvedTuple. e tuple (assoc value idx v) before))))

(defn- queue-tuples
  [queue tuples report db e a v context]
  (reduce-kv
    (fn [queue tuple idx]
      (queue-tuple queue tuple idx report db e a v context))
    queue
    tuples))

(defn- track-retraction
  [report datom]
  (when-let [retracted (and (not (datom-added datom))
                            (::runtime/tx-retracted report))]
    (conj! retracted datom))
  report)

(defn- transact-report
  ([report datom context] (transact-report report datom nil context))
  ([report ^Datom datom resolution context]
   (transact-report report datom resolution
                    (get (:schema @context) (.-a datom)) context))
  ([report ^Datom datom resolution props context]
   (let [db      (:db-after report)
         rschema (:rschema @context)
         a       (.-a datom)
         db'     (with-datom db datom resolution props
                            (not (::runtime/skip-resolver-index? report)))
         report' (-> report
                     (cond-> (not (identical? db db')) (assoc :db-after db'))
                     (append-tx-datom! datom)
                     (track-retraction datom))]
     (if-let [tuples (when-let [sources (:db/attrTuples rschema)]
                       (get sources a))]
       (let [e      (.-e datom)
             v      (if (datom-added datom) (.-v datom) nil)
             queue  (or (-> report' ::runtime/queued-tuples (get e)) {})
             queue' (queue-tuples queue tuples report' db e a v context)]
         (update report' ::runtime/queued-tuples assoc e queue'))
       report'))))

(defn- transact-same-value
  ([report datom resolution]
   (transact-same-value report datom resolution (volatile! nil)))
  ([report ^Datom datom resolution context]
   (transact-same-value report datom resolution
                        (get (:schema @context) (.-a datom)) context))
  ([report datom resolution props context]
   ;; Build membership on the first redundant operation, then maintain it as
   ;; retractions are emitted. Transactions without redundant values avoid it.
   ;; Keep even re-added values; Datom equivalence ignores tx, added? and
   ;; metadata.
   (let [report (if (::runtime/tx-retracted report)
                  report
                  (assoc report ::runtime/tx-retracted
                         (reduce (fn [retracted d]
                                   (if (datom-added d)
                                     retracted
                                     (conj! retracted d)))
                                 (transient #{}) (:tx-data report))))]
     (if (contains? (::runtime/tx-retracted report) datom)
       (transact-report report datom resolution props context)
       ;; Only reference tempid validation consumes redundant additions. The
       ;; ordinary-addition plan proves that no later input can introduce one.
       (if (::runtime/reference-free? report)
         report
         (update report ::runtime/tx-redundant conjv datom))))))

(defn- apply-add
  "Apply a normalized value against its known previous value. Ordinary input,
  CAS and derived tuples share datom publication and constraint maintenance."
  ([report ^Datom new-datom old-value context]
   (apply-add report new-datom old-value nil
              (get (:schema @context) (.-a new-datom)) context))
  ([report ^Datom new-datom old-value resolution props context]
   (case (txcommon/addition-transition old-value (.-v new-datom))
     :new
     (transact-report report new-datom resolution props context)

     :same
     (transact-same-value report new-datom resolution props context)

     :replace
     (-> report
         (transact-report (idx/retraction
                            (.-e new-datom) (.-a new-datom) old-value
                            (d/datom-tx new-datom)) nil props context)
         (transact-report new-datom resolution props context)))))

(defn- pending-attr-state
  [report e a]
  (if-let [pending (::runtime/pending-attr-index report)]
    (let [^HashMap index
          (or @pending
              ;; Seed the complete prefix once. A miss then proves that this
              ;; request has no pending E/A state; it must not rescan history.
              (let [index (HashMap.)]
                (doseq [^Datom datom (:tx-data report)]
                  (.put index [(.-e datom) (.-a datom)] datom))
                (vreset! pending index)
                index))]
      (if-let [^Datom datom (.get index [(long e) a])]
        (if (datom-added datom) (.-v datom) ::runtime/retracted-attr-state)
        ::runtime/missing-attr-state))
    (let [^List datoms (:tx-data report)]
      (loop [i (dec (.size datoms))]
        (if (neg? i)
          ::runtime/missing-attr-state
          (let [^Datom d (.get datoms i)]
            (if (and (= e (.-e d))
                     (= a (.-a d)))
              (if (datom-added d) (.-v d) ::runtime/retracted-attr-state)
              (recur (dec i)))))))))

(defn- effective-attr-preparation
  [report db e a]
  (if (> (long e) ^long (::runtime/max-eid-before report))
    ;; New entities have no stored values to mask. The existing EAV overlay
    ;; already reflects their additions and retractions; avoid scanning all
    ;; preceding transaction datoms each time a new tuple is queued.
    (when-let [^Datom d (txcommon/ea-first-datom db e a false)] (.-v d))
    (let [pending (pending-attr-state report e a)]
      (cond
        (identical? pending ::runtime/missing-attr-state)
        (txcommon/preparation-first-v db e a)

        (identical? pending ::runtime/retracted-attr-state)
        nil

        :else
        pending))))

(defn- effective-attr-value
  [report db e a]
  (idx/logical-value (effective-attr-preparation report db e a)))

(defn- validate-installed-callable-write
  [report db e a v ent]
  (case a
    :db/udf
    (let [descriptor (udf/descriptor v)
          ident      (effective-attr-value report db e :db/ident)]
      (vld/validate-installed-udf-ident ident descriptor ent)
      (when (some? (effective-attr-value report db e :db/fn))
        (raise
          "Installed callable entity cannot have both :db/fn and :db/udf at "
                 ent
                 {:error   :transact/syntax
                  :tx-data ent
                  :db/id   e})))

    :db/fn
    (when (some? (effective-attr-value report db e :db/udf))
      (raise "Installed callable entity cannot have both :db/fn and :db/udf at "
               ent
               {:error   :transact/syntax
                :tx-data ent
                :db/id   e}))

    :db/ident
    (when-some [descriptor (effective-attr-value report db e :db/udf)]
      (vld/validate-installed-udf-ident v (udf/descriptor descriptor) ent))

    nil))

(defn- transact-resolved-add
  "Publish a normalized datom. IDs, value, transaction and metadata are already
  carried by the datom; old-value reads do not repeat input resolution."
  ([report new-datom props context]
   (transact-resolved-add report new-datom props nil context))
  ([report ^Datom new-datom props resolution context]
   (let [e       (.-e new-datom)
         a       (.-a new-datom)
         value   (.-v new-datom)
         db      (:db-after report)
         store   (:store db)
         report  (if (or props (contains? (::runtime/new-attributes report) a))
                   report
                   (update report ::runtime/new-attributes u/conjv a))
         stored? (<= e ^long (::runtime/max-eid-before report))
         many?   (identical? (:db/cardinality props) :db.cardinality/many)
         ^Datom old-datom
         (if (::runtime/skip-resolver-index? report)
           (when stored?
             (if many?
               (first (fetch store (datom e a value)))
               (i/ea-first-datom store e a)))
           (if many?
             (txcommon/eav-first-datom db e a value stored?)
             (txcommon/ea-first-datom db e a stored?)))]
     (apply-add
       report new-datom (idx/datom-prepared-value old-datom) resolution props
       context))))

(defn- transact-add
  ([report [_ _ a _ _ :as ent] context]
   (let [ctx @context]
     (transact-add report ent (get (:schema ctx) a) (:opts ctx) context)))
  ([report [_ e a v tx :as ent] props store-opts context]
   (vld/validate-attr a ent)
   (vld/validate-val v ent)
   (let [db        (:db-after report)
         e         (long (txcommon/entid-strict db e))
         _         (validate-installed-callable-write report db e a v ent)
         v         (if (identical? (:db/valueType props) :db.type/ref)
                     (txcommon/entid-strict db v) v)
         value     (coreprep/correct-value-with-props store-opts props a v)
         before    @context
         report    (after-value-callbacks report props v context)
         ctx       @context
         props     (if (identical? before ctx) props (get (:schema ctx) a))
         preds     (:db.attr/preds props)
         report    (if preds
                     (do
                       (txcommon/flush-batch-prepare!)
                       (vld/validate-attr-preds
                         e a value props #(txprep/resolve-attr-pred-udf db %))
                       (after-value-callbacks report props v context))
                     report)
         props     (if (and preds
                            (not (identical? ctx @context)))
                     (get (:schema @context) a)
                     props)
         meta*     (meta ent)
         new-datom (cond-> (datom e a value (or tx (current-tx report)))
                     meta* (with-meta meta*))]
     (transact-resolved-add report new-datom props context))))

(defn- transact-retract-datom [report ^Datom d context]
  (let [tx (current-tx report)]
    (transact-report
      report (idx/retraction
               (.-e d) (.-a d) (idx/datom-prepared-value d) tx) context)))

(defn- transact-known-old-add
  "Validate and apply an addition whose previous cardinality-one value is
  already known. CAS and document patches retain metadata and predicates."
  [report db _store entity e a nv ^Datom old-datom context]
  (vld/validate-val nv entity)
  (let [tx        (current-tx report)
        _         (validate-installed-callable-write report db e a nv entity)
        props     (get (:schema @context) a)
        nv'       (coreprep/correct-value-with-props
                    (:opts @context) props a nv)
        before    @context
        report    (after-value-callbacks report props nv context)
        props     (if (identical? before @context)
                    props
                    (get (:schema @context) a))
        report    (if (:db.attr/preds props)
                    (do
                      (txcommon/flush-batch-prepare!)
                      (vld/validate-attr-preds
                        e a nv' props #(txprep/resolve-attr-pred-udf db %))
                      (after-value-callbacks report props nv context))
                    report)
        meta*     (meta entity)
        new-datom (cond-> (datom e a nv' tx)
                    meta* (with-meta meta*))]
    (apply-add report new-datom (idx/datom-prepared-value old-datom) context)))

(defn- retract-components
  ([db datoms]
   (retract-components db #{} datoms))
  ([db components datoms]
   (reduce (fn [components ^Datom d]
             (if (txcommon/component? db (.-a d))
               (conj components [:db.fn/retractEntity (.-v d)])
               components))
           components
           datoms)))

(defn- dissoc-present
  [m k]
  (if (contains? m k) (dissoc m k) m))

(defn- final-tempids
  [report tx-id]
  (let [tempids (:tempids report)]
    (assoc (if (::runtime/auto-tempids? (meta tempids))
             (u/removem txprep/auto-tempid? tempids)
             tempids)
           :db/current-tx tx-id)))

(defn- finalize-tx-data
  [report]
  (let [^List tx-data (:tx-data report)]
    (if-let [tempids (not-empty (::runtime/value-tempids report))]
      ;; Freeze the append buffer and collect entity evidence in the same walk.
      ;; Redundant additions still define entities, even without emitted datoms.
      (let [n (.size tx-data)]
        (loop [i      0
               result (transient [])
               unused (transient tempids)]
          (if (< i n)
            (let [^Datom datom (.get tx-data i)]
              (recur (unchecked-inc i) (conj! result datom)
                     (if (datom-added datom)
                       (dissoc! unused (.-e datom))
                       unused)))
            (let [unused (reduce (fn [unused ^Datom datom]
                                   (if (datom-added datom)
                                     (dissoc! unused (.-e datom))
                                     unused))
                                 unused (::runtime/tx-redundant report))]
              (vld/validate-value-tempids (vals (persistent! unused)))
              (assoc report :tx-data (persistent! result))))))
      (assoc report :tx-data (vec tx-data)))))

(defn- retry-with-tempid
  [initial-report report _es tempid upserted-eid _tx-time]
  (let [eid (get (::runtime/upserted-tempids initial-report) tempid)]
    (vld/validate-upsert-retry-conflict eid tempid upserted-eid)
    ;; Retain stable mappings and tempids that own this in-flight target.
    (let [target-tempids
          (get (::runtime/reverse-tempids report) upserted-eid)
          tempids'
          (-> (:tempids initial-report)
              (merge (select-keys (:tempids report)
                                  target-tempids))
              (assoc tempid upserted-eid))
          tempids'
          (if (and (not (::runtime/auto-tempids? (meta tempids')))
                   (or (txprep/auto-tempid? tempid)
                       (some txprep/auto-tempid? target-tempids)))
            (mark-auto-tempids tempids')
            tempids')
          report'
          (-> initial-report
              (assoc :tempids tempids')
              (update ::runtime/upserted-tempids assoc
                      tempid upserted-eid))]
      (when-let [context txcommon/*batch-prepare*]
        (if (instance? BatchPreparation context)
          (txcommon/restore-preparation! context (:db-after initial-report))
          (when-let [restore! (:restore! context)] (restore!))))
      (TxRetry. report'))))

(defn- flush-tuples
  [report schema]
  (let [queued (::runtime/queued-tuples report)
        ;; Identity tuples can restart resolution; predicates can execute user
        ;; code. Preserve ordered general dispatch for that whole flush.
        resolved?
        (every? (fn [[_ tuples]]
                  (every?
                    (fn [a]
                      (let [props (schema a)]
                        (and (not= :db.unique/identity (:db/unique props))
                             (not (:db.attr/preds props)))))
                    (keys tuples)))
                queued)]
    (persistent!
      (reduce-kv
        (fn [entities eid tuples+values]
          (reduce-kv
            (fn [entities tuple ^ResolvedTuple change]
              (let [queued-value (.-value change)
                    value        (when-not (every? nil? queued-value)
                                   queued-value)
                    current      (.-before change)]
                (if (= value (idx/logical-value current))
                  entities
                  (conj! entities
                         (if resolved?
                           (if (nil? value)
                             (ResolvedTuple. eid tuple nil current)
                             change)
                           (if (nil? value)
                             ^::runtime/internal
                             [:db/retract eid tuple (idx/logical-value current)]
                             ^::runtime/internal
                             [:db/add eid tuple value]))))))
            entities tuples+values))
        (transient []) queued))))

(defn- transact-resolved-tuple
  [report schema store-opts ^ResolvedTuple change context]
  (let [e     (.-e change)
        a     (.-a change)
        value (.-value change)
        tx    (current-tx report)]
    (if (nil? value)
      (transact-report report (idx/retraction e a (.-before change) tx) context)
      (let [value     (coreprep/correct-value-with-props
                        store-opts (schema a) a value)
            new-datom (with-meta (datom e a value tx)
                                 {::runtime/internal true})]
        (apply-add report new-datom (.-before change) context)))))

(defn- finalize-report
  [report]
  (let [new-attrs (::runtime/new-attributes report)
        report    (finalize-tx-data report)
        tempids   (final-tempids report (current-tx report))
        report    (-> report
                      ;; No attempt-local mutable collection escapes in the
                      ;; published report or in a simulated transaction view.
                      (assoc :tempids tempids)
                      (dissoc-present ::runtime/value-tempids)
                      (dissoc-present ::runtime/tx-redundant)
                      (dissoc-present ::runtime/upserted-tempids)
                      (dissoc-present ::runtime/reverse-tempids)
                      (dissoc-present ::runtime/max-eid-before)
                      (dissoc-present ::runtime/reference-free?)
                      (dissoc-present ::runtime/skip-resolver-index?)
                      (dissoc-present ::runtime/pending-attr-index)
                      (dissoc-present ::runtime/tx-retracted)
                      (dissoc-present ::runtime/new-attributes))
        ;; A no-op spends no transaction ID.
        report    (if (empty? (:tx-data report))
                    report
                    (update report :db-after update :max-tx u/long-inc))]
    (cond-> report
      (seq new-attrs) (assoc :new-attributes new-attrs))))

(defn- handle-cas
  [report db store entity entities context]
  (let [[_ e a ov nv] entity
        e             (txcommon/entid-strict db e)
        _             (vld/validate-attr a entity)
        ov            (if (txcommon/ref? db a)
                        (txcommon/entid-strict db ov)
                        ov)
        nv            (if (txcommon/ref? db a)
                        (txcommon/entid-strict db nv)
                        nv)
        _             (vld/validate-val nv entity)
        multival?     (txcommon/multival? db a)
        datoms        (if (txcommon/resolver-index-active? db)
                        (txcommon/ea-datoms db e a)
                        (concatv
                          (.subSet ^SortedSet (:eavt db)
                                   (datom e a nil tx0) (datom e a nil txmax))
                          (txcommon/ea-datoms db e a)))]
    (vld/validate-cas-value multival? e a ov nv datoms)
    [(if multival?
       (transact-add report [:db/add e a nv] context)
       (transact-known-old-add
         report db store entity e a nv (first datoms) context))
     entities]))

(defn- refresh-patch-context
  [report context a old-value]
  (let [report (refresh-context report context)
        props  (get (:schema @context) a)]
    (vld/validate-patch-idoc-type (idx/value-type props) a)
    (vld/validate-patch-idoc-cardinality
      (identical? :db.cardinality/many (:db/cardinality props)) old-value a)
    report))

(defn- handle-patch-idoc
  [report db store _schema entity entities context]
  (let [argc (count entity)]
    (vld/validate-patch-idoc-arity argc entity (first entity))
    (let [[_ e a x y] entity
          [old-v ops] (if (= argc 5) [x y] [nil x])
          e           (txcommon/entid-strict db e)
          _           (vld/validate-attr a entity)
          report      (refresh-context report context)
          schema      (:schema @context)]
      (if-let [plan (when (and (nil? old-v)
                               ;; Entity binding can invoke host methods. A
                               ;; stale context cannot authorize the worker.
                               (plan/current? @context (i/schema store)
                                              (opts store)))
                      (compile/compile-patch-region @context nil e a ops))]
        (if (empty? ops)
          [report entities]
          (let [old-datom (txcommon/ea-first-datom db e a)
                before    (idx/datom-prepared-value old-datom)
                addition  (runtime/prepare-patch-addition
                            (:ctx plan) (first (:entries plan))
                            before (current-tx report))
                ;; Document normalization can invoke host methods. Retain the
                ;; demanded executor's existing context refresh point.
                report    (refresh-context report context)]
            ;; Ordered publication owns pending state, redundant-add evidence
            ;; and tuple queues; the compiled worker owns the patch value.
            [(apply-add report addition before context) entities]))
        ;; Only declined patches enter general type/cardinality, predicate,
        ;; uniqueness and timestamp handling. Preserve their validation order.
        (let [props (schema a)
              _     (vld/validate-patch-idoc-type (idx/value-type props) a)
              many? (txcommon/multival? db a)
              _     (vld/validate-patch-idoc-cardinality many? old-v a)
              ops   (or ops [])]
          (if (empty? ops)
            [(refresh-context report context) entities]
            (if many?
              (let [old-v'    (coreprep/correct-value-with-props
                                (opts store) props a old-v)
                    old-datom (txcommon/eav-first-datom db e a old-v' true)]
                (vld/validate-patch-idoc-old-value old-datom old-v a)
                (let [old-doc             (.-v ^Datom old-datom)
                      {:keys [doc paths]} (idoc/apply-patch old-doc ops)
                      report              (refresh-patch-context
                                            report context a old-v)]
                  (if (= old-doc doc)
                    [report entities]
                    (let [ent (with-meta [:db/add e a doc]
                                {:idoc/patch {:paths paths}})]
                      [(transact-add report ent context)
                       (cons [:db/retract e a old-doc] entities)]))))
              (let [old-datom           (txcommon/ea-first-datom db e a)
                    old-doc             (when old-datom (.-v ^Datom old-datom))
                    {:keys [doc paths]} (idoc/apply-patch (or old-doc {}) ops)
                    report
                    (refresh-patch-context report context a old-v)
                    ent
                    (with-meta [:db/add e a doc] {:idoc/patch {:paths paths}})]
                [(transact-known-old-add
                   report db store ent e a doc old-datom context)
                 entities]))))))))

(defn- handle-ensure
  [report entity entities]
  (vld/validate-ensure-arity (count entity) entity)
  (let [[_ pred & args] entity]
    (vld/validate-ensure-predicate pred entity)
    [(update report ::runtime/ensures conjv [pred args entity]) entities]))

(defn- handle-ref-tempid-value
  [report db tempids entity entities es tx-time context]
  (let [[op e a v] entity]
    (if-some [resolved (get tempids v)]
      [(update report ::runtime/value-tempids assoc resolved v)
       (cons [op e a resolved] entities)]
      (let [resolved (next-eid db)]
        [(-> (allocate-eid tx-time report v resolved context)
             (update ::runtime/value-tempids assoc resolved v))
         es]))))

(defn- handle-tempid-entity
  [initial-report report db _store tempids unique-identity? entity entities
   initial-es tx-time context]
  (let [[op e a v]    entity
        upserted-eid  (when unique-identity?
                        (txcommon/av-first-e db a v))
        allocated-eid (get tempids e)]
    (if (and upserted-eid
             allocated-eid
             (not= upserted-eid allocated-eid))
      (retry-with-tempid initial-report report initial-es e upserted-eid
                         tx-time)
      (let [eid (or upserted-eid allocated-eid (next-eid db))]
        [(if allocated-eid
           report
           (allocate-eid tx-time report e eid context))
         (cons [op eid a v] entities)]))))

(defn- handle-reverse-tempid-upsert
  [initial-report report entity _entities initial-es tx-time upserted-eid]
  (let [[_ e _ _]
        entity
        tempids (get (::runtime/reverse-tempids report) e)
        tempid  (u/find #(not (contains? (::runtime/upserted-tempids report) %))
                        tempids)]
    (vld/validate-upsert-conflict tempid e upserted-eid entity)
    (retry-with-tempid initial-report report initial-es tempid
                       upserted-eid tx-time)))

(defn- handle-tuple-attr
  [db _store schema entity report entities]
  (let [[_ e a v]   entity
        tuple-attrs (get-in schema [a :db/tupleAttrs])]
    (let [match? (and
                   (every? some? v)
                   (= (count tuple-attrs) (count v))
                   (every?
                     (fn [[tuple-attr tuple-value]]
                       (= tuple-value (txcommon/ea-first-v db e tuple-attr)))
                     (mapv vector tuple-attrs v)))]
      (vld/validate-tuple-direct-write
        match? (if match? entity (plan/operation-form entity))))
    [report entities]))

(defn- handle-tuple-ref-tempids
  [report _db _tempids entity entities vs tx-time context]
  (let [[op e a _] entity
        [report' v']
        (loop [report' report
               vs      vs
               v'      []]
          (if-let [[[tuple-type v] & vs] vs]
            (cond
              (not (identical? tuple-type :db.type/ref))
              (recur report' vs (conj v' v))

              (tx-id? v)
              (let [resolved (current-tx report')]
                (recur (allocate-eid tx-time report' v resolved context)
                       vs (conj v' resolved)))

              (txprep/tempid? v)
              ;; Each component must see allocations from earlier components.
              (if-some [resolved (get (:tempids report') v)]
                (recur report' vs (conj v' resolved))
                (let [resolved (next-eid (:db-after report'))
                      report'
                      (-> (allocate-eid tx-time report' v resolved context)
                          (update ::runtime/value-tempids assoc resolved v))]
                  (recur report' vs (conj v' resolved))))

              :else
              (recur report' vs (conj v' v)))
            [report' v']))]
    [report' (cons [op e a v'] entities)]))

(defn- tuple-slot-types
  [props]
  (or (:db/tupleTypes props)
      (when-let [t (:db/tupleType props)] (repeat t))))

(defn- tuple-ref-pending?
  [x]
  (or (tx-id? x)
      (txprep/tempid? x)))

(defn- resolve-known-tuple-refs
  "Resolve the ref slots an identity probe can see before execution: tempids
  allocated by earlier operations and idents. Returns the value and whether a
  ref slot is still pending, in which case no stored tuple can match it."
  [report db slot-types v]
  (if-not (sequential? v)
    [v false]
    (let [[v' pending?]
          (reduce
            (fn [[v' pending?] [t x]]
              (if (identical? t :db.type/ref)
                (cond
                  (tx-id? x)
                  [(conj v' x) true]

                  (txprep/tempid? x)
                  (if-some [resolved (get (:tempids report) x)]
                    [(conj v' resolved) pending?]
                    [(conj v' x) true])

                  (keyword? x)
                  [(conj v' (txcommon/entid-strict db x)) pending?]

                  :else
                  [(conj v' x) pending?])
                [(conj v' x) pending?]))
            [[] false]
            (map vector slot-types v))]
      [(if (= v' v) v v') pending?])))

(defn- handle-tuple-ref-idents
  [db entity vs]
  (let [[op e a _] entity
        v'         (mapv (fn [[tuple-type v]]
                           (if (and (identical? tuple-type :db.type/ref)
                                    (keyword? v))
                             (txcommon/entid-strict db v)
                             v))
                         vs)]
    [op e a v']))

(defn- handle-retract-value
  [report db _store entity entities context]
  (let [[_ e a v] entity]
    (if-some [e (txcommon/entid db e)]
      (let [v (if (txcommon/ref? db a)
                (txcommon/entid-strict db v)
                v)]
        (vld/validate-attr a entity)
        (vld/validate-val v entity)
        (if-some [old-datom (txcommon/eav-first-datom db e a v true)]
          [(transact-retract-datom report old-datom context) entities]
          [report entities]))
      [report entities])))

(defn- handle-retract-attribute
  [report db _store entity entities context]
  (let [[_ e a _] entity]
    (if-some [e (txcommon/entid db e)]
      (let [_          (vld/validate-attr a entity)
            stored     (txcommon/ea-datoms db e a)
            cached     (when-not (txcommon/resolver-index-active? db)
                         (vec (.subSet ^SortedSet (:eavt db)
                                       (datom e a nil tx0)
                                       (datom e a nil txmax))))
            report'    (reduce #(transact-retract-datom %1 %2 context)
                               report stored)
            report'    (reduce #(transact-retract-datom %1 %2 context)
                               report' cached)
            components (retract-components db stored)
            components (retract-components db components cached)]
        [report' (if (seq components)
                   (concat components entities)
                   entities)])
      [report entities])))

(defn- handle-retract-entity
  [report db _store entity entities context]
  (let [[_ e _ _] entity]
    (if-some [e (txcommon/entid db e)]
      (let [stored-e-datoms (vec (txcommon/e-datoms db e))
            cached-e-datoms
            (when-not (txcommon/resolver-index-active? db)
              (vec (.subSet ^SortedSet (:eavt db)
                            (datom e nil nil tx0) (datom e nil nil txmax))))
            v-datoms        (vec (txcommon/v-datoms db e))
            report'
            (reduce #(transact-retract-datom %1 %2 context)
                    report stored-e-datoms)
            report'
            (reduce #(transact-retract-datom %1 %2 context)
                    report' cached-e-datoms)
            report'
            (reduce #(transact-retract-datom %1 %2 context)
                    report' v-datoms)
            components      (retract-components db stored-e-datoms)
            components      (retract-components db components cached-e-datoms)]
        [report' (if (seq components)
                   (concat components entities)
                   entities)])
      [report entities])))

(defn- handle-map-entity
  ([initial-report report db entity entities initial-es tx-time resolution]
   (handle-map-entity
     initial-report report db entity entities initial-es tx-time
     resolution (volatile! (coreprep/make-prepare-ctx db))))
  ([initial-report report db entity entities initial-es tx-time resolution
    context]
   (handle-map-entity
     initial-report report db entity entities initial-es tx-time
     resolution context false))
  ([initial-report report db entity entities initial-es tx-time resolution
    context syntax-checked?]
   (let [old-eid (:db/id entity)
         ctx     (or @context (coreprep/make-prepare-ctx db))]
     (vld/validate-installed-callable-entity entity)
     (cond+
       (tx-id? old-eid)
       (let [id (current-tx report)]
         [(allocate-eid tx-time report old-eid id context)
          (cons (assoc entity :db/id id) entities)])

       (sequential? old-eid)
       (let [id (txcommon/entid-strict db old-eid)]
         [report (cons (assoc entity :db/id id) entities)])

       :let [[fields upserted-eid]
             (if resolution
               (txprep/resolve-identity-map db entity resolution
                                            syntax-checked?)
               (txprep/prepare-upsert-expansion db entity ctx))
             report (if resolution report (refresh-context report context))
             ctx (or @context ctx)]

       (some? upserted-eid)
       (let [tempids (:tempids report)]
         (if (and (txprep/tempid? old-eid)
                  (contains? tempids old-eid)
                  (not= upserted-eid (get tempids old-eid)))
           (retry-with-tempid initial-report report initial-es old-eid
                              upserted-eid tx-time)
           [(-> (allocate-eid tx-time report old-eid upserted-eid context)
                (update ::runtime/tx-redundant conjv
                        (datom upserted-eid nil nil tx0)))
            (concat (txprep/explode
                      db fields resolution ctx upserted-eid)
                    entities)]))

       (txprep/tempid? old-eid)
       (if (txprep/contains-nested-map? db fields resolution ctx)
         [report (concat (txprep/explode db fields nil ctx old-eid) entities)]
         (let [allocated-eid (get (:tempids report) old-eid)
               eid           (or allocated-eid (next-eid db))
               txs           (txprep/explode
                               db fields resolution ctx eid)]
           (if (.isEmpty ^List txs)
             [report entities]
             [(if allocated-eid
                report
                (allocate-eid tx-time report old-eid eid context))
              (concat txs entities)])))

       (or (number? old-eid)
           (nil? old-eid)
           (string? old-eid)
           (txprep/auto-tempid? old-eid))
       [report (concat (txprep/explode db fields nil ctx old-eid) entities)]

       :else
       (vld/validate-map-entity-id-syntax old-eid)))))

(defn- regular-attr?
  "An attribute that needs no identity, reference or tuple input resolution.
  Composite source attributes still use the shared tuple maintenance below."
  [props]
  (and (not (identical? (:db/valueType props) :db.type/ref))
       (not (identical? (:db/unique props) :db.unique/identity))
       (not (contains? props :db/tupleAttrs))
       (not (contains? props :db/tupleType))
       (not (contains? props :db/tupleTypes))))

(defn- regular-map?
  [schema entity]
  (let [eid (:db/id entity)]
    (and (or (txprep/tempid? eid)
             (and (integer? eid)
                  (not (neg? ^long eid))))
         (reduce-kv
           (fn [_ a v]
             (if (identical? a :db/id)
               true
               (let [props (schema a)]
                 (if (and (keyword? a)
                          (not= "db" (namespace a))
                          (not (txcommon/reverse-ref? a))
                          (or (regular-attr? props)
                              ;; Resolved reference values need no map
                              ;; expansion.
                              ;; Keep scalar operation dispatch on its existing
                              ;; path; unresolved/identity/tuple inputs still
                              ;; require the general resolver.
                              (and (identical? (:db/valueType props)
                                               :db.type/ref)
                                   (integer? v)
                                   (not (neg? ^long v))
                                   (not (identical? (:db/unique props)
                                                    :db.unique/identity))
                                   (not (contains? props :db/tupleAttrs))
                                   (not (contains? props :db/tupleType))
                                   (not (contains? props :db/tupleTypes))))
                          (not (identical? (:db/cardinality props)
                                           :db.cardinality/many))
                          (not (:db.attr/preds props)))
                   true
                   (reduced false)))))
           true entity))))

(defn- transact-regular-map
  "Feed a flat map directly to the shared add operation. Input forms requiring
  expansion or upsert retries remain in handle-map-entity; both paths use the
  same validation, pending indexes, retractions, and composite maintenance."
  [report entity tx-time context]
  (if (= 1 (count entity))
    report
    (let [old-eid    (:db/id entity)
          temporary? (txprep/tempid? old-eid)
          allocated  (when temporary? (get (:tempids report) old-eid))
          eid        (if temporary?
                       (or allocated (next-eid (:db-after report)))
                       old-eid)
          report     (if (and temporary?
                              (nil? allocated))
                       (allocate-eid tx-time report old-eid eid context)
                       report)]
      (reduce-kv
        (fn [report a v]
          (if (identical? a :db/id)
            report
            (let [ctx   @context
                  props (get (:schema ctx) a)]
              ;; The map gate checked attribute syntax and resolved references.
              ;; Materialize an operation only for a value error's context.
              (when (nil? v) (vld/validate-val v [:db/add eid a v]))
              (let [value  (coreprep/correct-value-with-props
                             (:opts ctx) props a v)
                    before @context
                    report (after-value-callbacks report props v context)]
                (transact-resolved-add
                  report (datom eid a value (current-tx report))
                  (if (identical? before @context)
                    props (get (:schema @context) a)) context)))))
        report entity))))

(defn- execute-map-operation
  "Expand a demanded map through allocation and upsert resolution.
  All generated work stays in the current cursor."
  [initial-report report entity entities initial-es tx-time context
   ordinary? implicit-ids?]
  (let [db     (:db-after report)
        schema (:schema @context)]
    (if (or ordinary? (regular-map? schema entity))
      (let [entity (if (and implicit-ids?
                            (not (contains? entity :db/id)))
                     (assoc entity :db/id (next-eid db))
                     entity)]
        (TxStep. (transact-regular-map report entity tx-time context) entities))
      (let [result (handle-map-entity
                     initial-report report db entity entities initial-es
                     tx-time nil context)]
        (if (or (instance? TxRetry result) (map? result))
          result
          (let [[report' entities'] result]
            (TxStep. report' entities')))))))

(defn- execute-operation
  ([initial-report report db store schema store-opts tempids op e a v entity
    entities initial-es tx-time context]
   (execute-operation
     initial-report report db store schema store-opts tempids op e a v
     entity entities initial-es tx-time context (schema a)))
  ([initial-report report db store schema store-opts tempids op e a v entity
    entities initial-es tx-time context props]
   (let [ref?             (identical? (:db/valueType props) :db.type/ref)
         unique-identity? (identical? (:db/unique props)
                                      :db.unique/identity)
         tuple-attr?      (contains? props :db/tupleAttrs)
         tuple-type?      (contains? props :db/tupleType)
         tuple-types?     (contains? props :db/tupleTypes)]
     (cond+
       (identical? op :db.fn/call)
       (let [result (txprep/handle-fn-call db entity)
             report (refresh-context report context)]
         [report (concat (txprep/prepare-tx-fn-result
                           db result tx-time @context) entities)])

       (identical? op :db/ensure)
       (handle-ensure report entity entities)

       (and (keyword? op)
            (not (txprep/builtin-fn? op)))
       (let [result (txprep/handle-custom-tx-fn db store entity)
             report (refresh-context report context)]
         [report (concat (txprep/prepare-tx-fn-result
                           db result tx-time @context) entities)])

       (and (txprep/tempid? e)
            (not (identical? op :db/add)))
       (vld/validate-tempid-op true op entity)

       (or (identical? op :db.fn/cas) (identical? op :db/cas))
       (handle-cas report db store entity entities context)

       (identical? op :db.fn/patchIdoc)
       (handle-patch-idoc report db store schema entity entities context)

       (tx-id? e)
       [(allocate-eid tx-time report e (current-tx report) context)
        (cons [op (current-tx report) a v] entities)]

       (and ref?
            (tx-id? v))
       [(allocate-eid tx-time report v (current-tx report) context)
        (cons [op e a (current-tx report)] entities)]

       (and ref?
            (txprep/tempid? v))
       (handle-ref-tempid-value report db tempids entity entities
                                (cons entity entities) tx-time context)

       (and ref?
            (sequential? v))
       (let [resolved (txcommon/entid-strict db v)]
         [report (cons [op e a resolved] entities)])

       :let [slot-types (when (and (or tuple-type? tuple-types?)
                                   (not (::runtime/internal (meta entity))))
                          (tuple-slot-types props))
             _          (when (and slot-types
                                   (not tuple-attr?)
                                   (some? v))
                          (vld/validate-tuple-value a props v entity))
             ;; Identity probes encode the tuple, so resolve what is known
             ;; now. A pending ref slot cannot match a stored tuple.
             [probe-v pending-ref?]
             (if (and slot-types
                      unique-identity?
                      (identical? op :db/add))
               (resolve-known-tuple-refs report db slot-types v)
               [v false])
             unique-identity? (and unique-identity?
                                   (not pending-ref?))
             entity (if (identical? probe-v v)
                      entity
                      (with-meta (assoc (vec (plan/operation-form entity)) 3
                                        probe-v)
                        (meta entity)))
             v probe-v]

       :let [identity-add? (and unique-identity?
                                (identical? op :db/add)
                                (or (txprep/tempid? e)
                                    (contains? (::runtime/reverse-tempids
                                                 report)
                                               e)))
             value (if identity-add?
                     (do
                       (vld/validate-attr a entity)
                       (vld/validate-val v entity)
                       (coreprep/correct-value-with-props
                         store-opts props a
                         (if ref? (txcommon/entid-strict db v) v)))
                     v)
             ;; Both upsert probes must see the value that will be stored.
             ;; Carry it forward so host coercion runs once per attempt.
             report (if identity-add?
                      (after-value-callbacks report props v context)
                      report)
             props (if identity-add? (get (:schema @context) a) props)
             entity (if (identical? v value)
                      entity
                      (with-meta (assoc (vec (plan/operation-form entity)) 3
                                        value)
                        (meta entity)))
             v value]

       (txprep/tempid? e)
       (handle-tempid-entity initial-report report db store tempids
                             unique-identity? entity entities initial-es
                             tx-time context)

       :let [upserted-eid (when (and
                                  unique-identity?
                                  (contains? (::runtime/reverse-tempids report)
                                             e)
                                  e)
                            (txcommon/av-first-e db a v))]

       (and upserted-eid
            (not= e upserted-eid))
       (handle-reverse-tempid-upsert initial-report report entity entities
                                     initial-es tx-time upserted-eid)

       (and tuple-attr?
            (not (::runtime/internal (meta entity))))
       (handle-tuple-attr db store schema entity report entities)

       :let [tuple-types (when (and (or tuple-type? tuple-types?)
                                    (not (::runtime/internal (meta entity))))
                           (or (:db/tupleTypes props)
                               (repeat (:db/tupleType props))))
             vs (when tuple-types
                  (partition 2 (interleave tuple-types v)))]

       (some #(and (identical? (first %) :db.type/ref)
                   (tuple-ref-pending? (second %))) vs)
       (handle-tuple-ref-tempids
         report db tempids entity entities vs tx-time context)

       (some #(and (identical? (first %) :db.type/ref)
                   (keyword? (second %))) vs)
       [report (cons (handle-tuple-ref-idents db entity vs) entities)]

       (identical? op :db/add)
       (TxStep. (transact-add report entity props store-opts context) entities)

       (and (identical? op :db/retract)
            (some? v))
       (handle-retract-value report db store entity entities context)

       (or (identical? op :db.fn/retractAttribute)
           (identical? op :db/retract))
       (handle-retract-attribute report db store entity entities context)

       (or (identical? op :db.fn/retractEntity)
           (identical? op :db/retractEntity))
       (handle-retract-entity report db store entity entities context)

       :else
       (vld/validate-tx-op op entity)))))

(defn- execute-bound-operation
  "Consume captured attribute proofs and indexed operands directly. Shared
  ordered operators retain uniqueness, tuple effects, allocation and retries."
  [initial-report report ^BoundOperation operation entities initial-es tx-time
   context]
  (let [db             (:db-after report)
        ctx            @context
        ^AttrInfo info (.-info operation)]
    (execute-operation
      initial-report report db (:store db) (:schema ctx) (:opts ctx)
      (:tempids report) (.-opcode operation) (.-entity operation)
      (.-attr operation) (.-value operation) operation entities
      initial-es tx-time context (when info (.-props info)))))

(defn execute-operation-form
  "Execute one demanded form, preserving operand and validation demand order."
  ([initial-report report source entities initial-es tx-time context]
   (execute-operation-form
     initial-report report source entities initial-es tx-time context false))
  ([initial-report report source entities initial-es tx-time context ordinary?]
   (let [db       (:db-after report)
         ctx      @context
         ;; Demand the first three operands before touching a lazy fourth.
         ;; Attribute hashing may itself invoke user code.
         [op e a] source
         props    (get (:schema ctx) a)]
     (if (or ordinary?
             (and (identical? op :db/add)
                  (integer? e)
                  (not (neg? ^long e))
                  (regular-attr? props)))
       (TxStep. (transact-add report source props (:opts ctx) context) entities)
       (let [[op e a v] source]
         (execute-operation
           initial-report report db (:store db) (:schema ctx) (:opts ctx)
           (:tempids report) op e a v source
           entities initial-es tx-time context))))))

(defn- transact-resolved-identity
  [initial-report report ^ResolvedIdentityAdd entity entities initial-es tx-time
   context]
  (let [e                              (.-e entity)
        ^IdentityResolution resolution (.-resolution entity)
        a                              (.-attr resolution)
        v                              (.-value resolution)
        db                             (:db-after report)
        owner
        (when (contains? (::runtime/reverse-tempids report) e)
          (txprep/identity-owner db resolution))]
    (if (and owner
             (not= e owner))
      (handle-reverse-tempid-upsert initial-report report [:db/add e a v]
                                    entities initial-es tx-time owner)
      (transact-resolved-add report (datom e a v (current-tx report))
                             (get (:schema @context) a) resolution context))))

(defn execute-independent-prefix
  "Apply an existing-EID scalar region to the live report via shared mutation.
  Declines before reads when epochs/bounds fail. The compiler excludes refs,
  uniqueness and tuple sources, so omitted no-ops cannot satisfy a new tempid."
  [report prefix context]
  (let [ctx      @context
        captured (:ctx prefix)
        bound    (::runtime/max-eid-before report)]
    (when (and (plan/current? captured (:schema ctx) (:opts ctx))
               bound
               (runtime/scalar-entities-within-bound?
                 (:entries prefix) bound 0))
      (let [datoms (runtime/execute-scalar-region
                     (:db-after report) (:entries prefix)
                     (:entity-reads prefix) (current-tx report) true)]
        (reduce (fn [report datom] (transact-report report datom context))
                report datoms)))))

(defn begin-tx-attempt
  "Create a fresh append buffer from the restart report, never a failed prefix."
  ([initial-report initial-es ordinary context]
   (begin-tx-attempt initial-report initial-es ordinary context false))
  ([initial-report initial-es ordinary context preserve-overlays?]
   (let [ctx            @context
         ordinary?      (some? ordinary)
         db             (:db-before initial-report)
         store          (:store db)
         ;; The owning writer supplies its current maximum. Preserve the
         ;; attempt boundary on the initial report so upsert retries reuse it.
         max-eid-before (max (long (:max-eid db))
                             (long (or (::runtime/max-eid-before initial-report)
                                       (init-max-eid store))))
         tuples?        (seq (:db.type/tuple (:rschema ctx)))
         initial-report'
         (-> initial-report
             (dissoc-present ::runtime/tx-retracted)
             (dissoc-present ::runtime/pending-attr-index)
             ;; Each retry owns a fresh append buffer. Complex
             ;; handlers and regular adds share it, and only the
             ;; finalized report exposes an immutable vector.
             (assoc
               :tx-data (doto (ArrayList. 32)
                          (.addAll ^Collection (:tx-data initial-report))))
             (assoc ::runtime/max-eid-before max-eid-before)
             (cond-> tuples?
               (assoc ::runtime/pending-attr-index (volatile! nil)))
             (cond-> ordinary? (assoc ::runtime/reference-free? true))
             (cond-> (and ordinary
                          (not (:stage-resolver? ordinary)))
               (assoc ::runtime/skip-resolver-index? true))
             (update :db-after
                     #(-> (if preserve-overlays? % (runtime/clear-tx-cache %))
                          (advance-max-eid max-eid-before))))]
     {:report           initial-report'
      :es               (when-not tuples? initial-es)
      :remaining        (when tuples? (seq initial-es))
      :root-boundaries? (boolean tuples?)})))

(defn resume-tx-attempt
  "Resume the exact live cursor and owned state within the same writer attempt.
  Restart report/input are separate anchors. Handoff does not initialize
  buffers,
  clear indexes, finalize a prefix, allocate a transaction ID or obtain a
  clock."
  [initial-report initial-es tx-time ordinary context program continuation]
  (let [ordinary?     (some? ordinary)
        implicit-ids? (:implicit-ids? ordinary)]
    (loop [report    (:report continuation)
           es        (:es continuation)
           remaining (:remaining continuation)
           prefix    (:prefix-plan continuation)]
      (let [ctx        @context
            schema     (:schema ctx)
            store-opts (:opts ctx)]
        (cond+
          prefix
          (let [cursor  (or (seq es) (seq remaining))
                report' (when (empty? (:tx-data initial-report))
                          (execute-independent-prefix report prefix context))]
            (if report'
              (let [tail (drop (:prefix-count continuation) cursor)]
                (recur report' (when-not (:root-boundaries? continuation) tail)
                       (when (:root-boundaries? continuation) tail) nil))
              (recur report es remaining nil)))

          (empty? es)
          ;; Finish all expansions of one input before deriving its tuples.
          ;; Empty queues need neither synthetic operations nor a handler
          ;; result.
          (cond
            (::runtime/queued-tuples report)
            (recur (dissoc report ::runtime/queued-tuples)
                   (seq (flush-tuples report schema)) remaining prefix)

            (seq remaining)
            (recur report (list (first remaining)) (next remaining) prefix)

            :else
            (let [finished (finalize-report report)]
              ;; Only the successful ordered attempt can vouch for the full
              ;; trace. A supplied prefix or an automatic creation timestamp
              ;; can enter the append buffer without going through with-datom.
              (cond-> finished
                (and (#{:ordered :ordered-program} (:strategy program))
                     (not (::runtime/skip-resolver-index? report))
                     (empty? (:tx-data initial-report))
                     (not (:auto-entity-time? store-opts))
                     (nil? (txcommon/scalar-pending-index)))
                (assoc ::runtime/staged-resolver-trace
                       [(:tx-data finished) (:db-after finished)
                        txcommon/*batch-prepare*]))))

          :let [[entity & entities] es]

          :let [db (:db-after report)]

          (map? entity)
          (let [result (execute-map-operation
                         initial-report report entity entities initial-es
                         tx-time context ordinary? implicit-ids?)]
            (if (instance? TxStep result)
              (recur (.-report ^TxStep result) (.-entities ^TxStep result)
                     remaining prefix)
              result))

          (instance? Datom entity)
          (let [^Datom source entity]
            (if (datom-added source)
              (recur (transact-add
                       report [:db/add (.-e source) (.-a source) (.-v source)
                               (d/datom-tx source)] context)
                     entities remaining prefix)
              (recur report
                     (cons [:db/retract (.-e source) (.-a source)
                            (.-v source)] entities)
                     remaining prefix)))

          (sequential? entity)
          (let [result (execute-operation-form
                         initial-report report entity entities initial-es
                         tx-time
                         context ordinary?)]
            (cond
              (instance? TxRetry result) result
              (instance? TxStep result)
              (recur (.-report ^TxStep result)
                     (.-entities ^TxStep result) remaining prefix)
              (map? result)              result
              :else
              (let [[report' es'] result]
                (recur report' es' remaining prefix))))

          (instance? ResolvedTuple entity)
          (recur (transact-resolved-tuple report schema store-opts entity
                                          context)
                 entities remaining prefix)

          (nil? entity)
          (recur report entities remaining prefix)

          (instance? ResolvedIdentityMap entity)
          (let [result (handle-map-entity
                         initial-report report db
                         (.-entity ^ResolvedIdentityMap entity)
                         entities initial-es tx-time
                         (.-resolution ^ResolvedIdentityMap entity) context
                         (.-syntax-checked? ^ResolvedIdentityMap entity))]
            (if (or (instance? TxRetry result) (map? result))
              result
              (let [[r' es'] result]
                (recur r' es' remaining prefix))))

          (instance? ResolvedIdentityAdd entity)
          (let [result (transact-resolved-identity
                         initial-report report entity
                         entities initial-es tx-time context)]
            (if (instance? TxRetry result)
              result
              (recur result entities remaining prefix)))

          (instance? BoundOperation entity)
          (let [result (execute-bound-operation
                         initial-report report entity entities initial-es
                         tx-time context)]
            (cond
              (instance? TxRetry result) result
              (instance? TxStep result)
              (recur (.-report ^TxStep result) (.-entities ^TxStep result)
                     remaining prefix)
              (map? result)              result
              :else
              (let [[report' es'] result]
                (recur report' es' remaining prefix))))

          (instance? BoundMap entity)
          (let [^BoundMap entity entity
                result
                (if (and (.-regular? entity)
                         (nil? (.-resolution entity)))
                  (TxStep.
                    (transact-regular-map report (.-data entity) tx-time
                                          context)
                    entities)
                  (handle-map-entity
                    initial-report report db (.-data entity) entities initial-es
                    tx-time (.-resolution entity) context
                    (.-syntax-checked? entity)))]
            (cond
              (instance? TxRetry result) result
              (instance? TxStep result)
              (recur (.-report ^TxStep result)
                     (.-entities ^TxStep result) remaining prefix)
              (map? result)              result
              :else
              (let [[report' es'] result] (recur report' es' remaining
                                                 prefix))))

          :else
          (vld/validate-tx-entity-type entity))))))

(defn- execute-tx-loop*
  [initial-report initial-es tx-time ordinary context program
   preserve-overlays?]
  (resume-tx-attempt
    initial-report initial-es tx-time ordinary context program
    (merge (begin-tx-attempt
             initial-report initial-es ordinary context preserve-overlays?)
           (when (instance? datalevin.db.tx.plan.TxPlan program)
             (select-keys program [:prefix-plan :prefix-count])))))

(defn- ordinary-form-flags
  [ctx infos entity implicit-ids?]
  (let [t      (class entity)
        plain? (plan/plain-map? entity)]
    (if (or plain? (identical? t clojure.lang.PersistentVector))
      (shared/ordinary-addition-flags
        ctx infos entity implicit-ids?
        (and plain?
             (txprep/auto-tempid? (:db/id entity))))
      ;; Preserve metadata access on an unsupported form at its demand
      ;; checkpoint.
      ;; Pure compiler analysis never invokes a host IMeta implementation.
      (let [_ (meta entity)] nil))))

(defn- distinct-ordinary-eas?
  "Prove that no addition can read another addition's pending E/A value.
  Allocated IDs can alias later explicit IDs, so they retain resolver staging."
  [entities]
  (let [entity      (if (vector? entities) (nth entities 0) (first entities))
        next-entity (if (vector? entities)
                      (nth entities 1 nil)
                      (second entities))
        e           (if (map? entity) (:db/id entity) (nth entity 1))]
    (and (integer? e)
         ;; Reject an ordinary replacement prefix before allocating proof state.
         (not (and (vector? entity)
                   (vector? next-entity)
                   (== (long e) (long (nth next-entity 1)))
                   (= (nth entity 2) (nth next-entity 2))))
         ;; One vector, or one map with distinct keys, needs no scratch set.
         (or (nil? next-entity)
             (let [seen (HashSet.)]
               (every?
                 (fn [entity]
                   (let [e (if (map? entity) (:db/id entity) (nth entity 1))]
                     (and (integer? e)
                          (if (map? entity)
                            (reduce-kv
                              (fn [_ a _]
                                (if (or (= a :db/id) (.add seen [(long e) a]))
                                  true (reduced false)))
                              true entity)
                            (.add seen [(long e) (nth entity 2)])))))
                 entities))))))

(defn- bind-ordinary-operands
  "Drive the established input demand and batch-staging integration around
  pure compiler eligibility. Only the runtime traverses prepared/lazy input."
  [entities collapse? ctx implicit-ids?]
  (when (and (seq entities)
             (shared/ordinary-analysis-enabled? ctx))
    (let [entity (first entities)
          infos  (HashMap.)]
      (when-some [initial-flags (ordinary-form-flags ctx infos entity
                                                     implicit-ids?)]
        (loop [es        (next entities)
               flags     (long initial-flags)
               ;; Each implicit-ID map denotes a distinct new entity.
               repeated? (and collapse?
                              (or (not (map? entity))
                                  (contains? entity :db/id)))]
          (if (seq es)
            (let [next-entity (first es)]
              (when-some [next-flags (if (identical? entity next-entity)
                                       initial-flags
                                       (ordinary-form-flags
                                         ctx infos next-entity implicit-ids?))]
                (recur (next es) (bit-or flags (long next-flags))
                       (and repeated?
                            (= entity next-entity)))))
            (let [entities    (if (and repeated?
                                       (next entities))
                                [entity]
                                entities)
                  has-unique? (bit-test flags 0)]
              (shared/ordinary-addition-proof
                entities flags
                ;; Batch indexes describe preceding requests too. Current
                ;; allocation/aliasing and batch state remain runtime facts.
                (not (and collapse?
                          (nil? txcommon/*batch-prepare*)
                          (not has-unique?)
                          (distinct-ordinary-eas? entities)))))))))))

(defn- repeated-flat-upserts?
  "Recognize value maps that precede a tempid's single identity definition.
  Identity-first requests already resolve in one pass and need no new plan."
  [entities identity?]
  (let [find-identity (fn [found a _] (or found (when (identity? a) a)))
        identity-map? #(and (plan/plain-map? %)
                            (reduce-kv find-identity nil %))]
    ;; Reject the common identity-first/value-map sequence without grouping.
    (when (some identity-map? (drop-while identity-map? entities))
      ;; Tempid grouping uses the same numeric equality as the report's maps.
      (loop [es         (seq entities)
             identities #{}
             values     #{}
             late?      false]
        (if-let [entity (first es)]
          (when (plan/plain-map? entity)
            (let [tempid (:db/id entity)]
              (if-let [a (reduce-kv find-identity nil entity)]
                (when (and (not (contains? identities tempid))
                           ;; Identity normalization cannot call user code
                           ;; before
                           ;; earlier values execute. Payloads retain live
                           ;; lookup.
                           (plan/inert-scalar-class? (get entity a)))
                  (recur (next es) (conj identities tempid) values
                         (or late? (contains? values tempid))))
                (recur (next es) identities
                       (if (and (not late?)
                                (not (contains? identities tempid)))
                         (conj values tempid) values)
                       late?))))
          late?)))))

(defn- bind-flat-upsert-forms
  "Preserve sequence demand and eligibility without native reads.
  Shared compiler form proofs determine stored-owner and syntax eligibility."
  [entities ctx compiled-identities]
  ;; :db/ident is implicit, but db-namespaced keys cannot enter this flat
  ;; path. Only identities that an eligible map can name justify the walk.
  (when (or compiled-identities
            (some #(not= "db" (namespace %))
                  (:db.unique/identity (:rschema ctx))))
    (let [schema       (:schema ctx)
          identity?    (or compiled-identities
                           #(identical? :db.unique/identity
                                        (:db/unique (schema %))))
          scalar-types plan/ordinary-scalar-types]
      (when (and (seq entities)
                 (not (:auto-entity-time? (:opts ctx)))
                 (empty? (:db.type/tuple (:rschema ctx)))
                 (every?
                   (fn [entity]
                     (and (map? entity)
                          (txprep/tempid? (:db/id entity))
                          (not-any? coll? (vals entity))
                          (every?
                            #(and (keyword? %)
                                  (or (= :db/id %) (not= "db" (namespace %))))
                            (keys entity))
                          (every? #(nil? (:db.attr/preds (schema %)))
                                  (keys entity))
                          (<= (count (filter identity? (keys entity))) 1)
                          (every?
                            (fn [[a v]]
                              (or (not (identity? a))
                                  (let [props (schema a)]
                                    (and (some? v)
                                         (not (coll? v))
                                         (contains? scalar-types
                                                    (:db/valueType props))
                                         (not= :db.cardinality/many
                                               (:db/cardinality props))
                                         (nil? (:db.attr/preds props))))))
                            entity)))
                   entities)
                 (or compiled-identities (some #(some identity? (keys %))
                                               entities)))
        (let [repeated?       (not= (count entities)
                                    (count (set (map :db/id entities))))
              eligible?       (or (not repeated?)
                                  (repeated-flat-upserts? entities identity?))
              ;; The same safety walk proves map syntax when every value is
              ;; non-nil. Preserve the ordinary execution-time error pass if
              ;; any map lacks that proof, including its validation order.
              proof
              (if eligible?
                (reduce
                  (fn [proof entity]
                    (let [flags (upsert/flat-upsert-map-proof
                                  ctx entity
                                  (and (plan/plain-map? entity)
                                       (txprep/auto-tempid? (:db/id entity))))]
                      (if (zero? (long flags)) (reduced 0)
                          (bit-and (long proof) (long flags)))))
                  3 entities)
                0)
              safe?           (bit-test (long proof) 0)
              syntax-checked? (bit-test (long proof) 1)]
          (when (and eligible?
                     (or safe? (next entities)))
            {:entities        entities :repeated? repeated? :safe? safe?
             :identity?       identity?
             :syntax-checked? syntax-checked?}))))))

(defn- resolve-flat-upsert-operands
  "Resolve an analyzed flat request under the writer. Native owners, live
  pending overlays and identity correction never enter the reusable proof."
  [db {:keys [entities repeated? safe? syntax-checked? identity?]} ctx]
  (let [store      (:store db)
        schema     (:schema ctx)
        ;; Only an active batch owns a pending prefix for the safe prepass.
        read-owner (when safe?
                     (when-let [preparation txcommon/*batch-prepare*]
                       (txcommon/av-owner-reader db preparation)))]
    (loop [es      (seq entities)
           tempids {}
           planned (transient [])]
      (if-let [entity (first es)]
        (if-let [a (first (filter identity? (keys entity)))]
          (let [v (try
                    (coreprep/correct-value-with-props
                      (if safe? (:opts ctx) (opts store))
                      (schema a) a (get entity a))
                    (catch RuntimeException error
                      ;; A new repeated-tempid plan must not move an
                      ;; invalid identity ahead of earlier value errors.
                      (if repeated? (reduced nil) (throw error))))]
            (when-not (and repeated?
                           (reduced? v))
              (let [stored     (when safe? (i/av-first-e store a v))
                    resolution (when safe? (IdentityResolution. a v stored))
                    eid        (if resolution
                                 (if read-owner (read-owner db a v stored)
                                   stored)
                                 (txcommon/av-first-e db a v))]
                (recur (next es)
                       (cond-> tempids eid (assoc (:db/id entity) eid))
                       (conj! planned
                              (if resolution
                                (ResolvedIdentityMap.
                                  entity resolution syntax-checked?)
                                entity))))))
          (recur (next es) tempids (conj! planned entity)))
        (cond-> {:tempids tempids
                 :entities (persistent! planned)
                 :stable-schema? safe?}
          ;; Host value conversions can change ownership before the
          ;; identity map executes. Its live lookup may rebind once.
          (and repeated?
               (not safe?)) (assoc :provisional-tempids? true))))))

(defn- resolve-late-upserts
  [db candidates]
  (persistent!
    (reduce (fn [tempids [tempid attr value]]
              (if-some [owner (txcommon/av-first-e db attr value)]
                (assoc! tempids tempid owner)
                tempids))
            (transient {}) candidates)))

(defn- request-late-upserts
  [initial-report program]
  (when-let [candidates (:late-upsert-candidates program)]
    (when (and (empty? (:tx-data initial-report))
               (empty? (:tempids initial-report)))
      candidates)))

(defn execute-tx-loop
  ([initial-report initial-es tx-time]
   (execute-tx-loop
     initial-report initial-es tx-time
     (coreprep/make-prepare-ctx (:db-before initial-report))))
  ([initial-report initial-es tx-time ctx]
   (execute-tx-loop initial-report initial-es tx-time ctx nil))
  ([initial-report initial-es tx-time ctx ordinary-plan]
   (execute-tx-loop initial-report initial-es tx-time ctx ordinary-plan false))
  ([initial-report initial-es tx-time ctx ordinary-plan program]
   (execute-tx-loop
     initial-report initial-es tx-time ctx ordinary-plan program nil))
  ([initial-report initial-es tx-time ctx ordinary-plan program supplied-plan]
   (let [;; A supplied prefix can already contain private allocations. New
         ;; AutoTempids mark the report when their entity ID is allocated.
         initial-report
         (if (and (not (::runtime/auto-tempids?
                        (meta (:tempids initial-report))))
                  (reduce-kv
                    (fn [_ k _]
                      (if (txprep/auto-tempid? k) (reduced true) false))
                    false (:tempids initial-report)))
           (update initial-report :tempids mark-auto-tempids)
           initial-report)
         overlay-source
         (when (and (nil? txcommon/*batch-prepare*)
                    (txcommon/resolver-index-active?
                      (:db-after initial-report)))
           (:db-after initial-report))
         db             (or overlay-source (:db-before initial-report))
         candidates     (request-late-upserts initial-report program)
         ordinary
         (if (some? ordinary-plan)
           (when ordinary-plan ordinary-plan)
           (when-not (::runtime/value-tempids initial-report)
             (bind-ordinary-operands
               initial-es
               (empty? (:tx-data initial-report)) ctx false)))
         ordinary       (when ordinary
                          (cond-> ordinary
                            overlay-source (assoc :stage-resolver? true)))
         plan
         (if (nil? supplied-plan)
           (when-not (or ordinary candidates)
             (when-let [analysis (bind-flat-upsert-forms initial-es ctx nil)]
               (resolve-flat-upsert-operands db analysis ctx)))
           supplied-plan)
         ctx            (if (and plan
                                 (not (:stable-schema? plan)))
                          (coreprep/make-prepare-ctx db) ctx)
         initial-es     (or (:entities ordinary) (:entities plan) initial-es)
         upserts        (if candidates
                          (resolve-late-upserts
                            (if (txcommon/resolver-index-active?
                                  (:db-after initial-report))
                              (:db-after initial-report) db)
                            candidates)
                          (:tempids plan))
         initial-report (if (seq upserts)
                          (cond-> (update initial-report :tempids merge upserts)
                            (not (:provisional-tempids? plan))
                            (update ::runtime/upserted-tempids merge upserts))
                          initial-report)]
     ;; All operations share one attempt-local holder. Only user callbacks can
     ;; replace its schema snapshot; it never becomes part of the report.
     (loop [initial-report initial-report
            ctx            ctx]
       (let [initial-report (cond-> initial-report
                              overlay-source
                              (update :db-after #(txcommon/copy-resolver-indexes
                                                   overlay-source %)))
             result
             (binding [txcommon/*resolver-index*
                       (:eavt (:db-after initial-report))]
               (txcommon/with-lookup-ref-cache
                 (:db-before initial-report)
                 (execute-tx-loop*
                   initial-report initial-es tx-time
                   ordinary (volatile! ctx) program
                   (boolean overlay-source))))]
         (if (instance? TxRetry result)
           (recur (.-report ^TxRetry result)
                  (coreprep/make-prepare-ctx (:db-before initial-report)))
           result))))))

(declare prepare-and-transact-tx-data)

(defn- assign-implicit-ids
  "Allocate private IDs in source order for this execution attempt."
  [entries {:keys [row-width implicit-offsets]}]
  (if (seq implicit-offsets)
    (let [width (long row-width)
          n     (count entries)
          k     (count implicit-offsets)]
      (loop [base 0
             j    0
             out  (transient entries)]
        (cond
          (= base n) (persistent! out)
          (= j k)    (recur (+ base width) 0 out)
          :else
          (let [i    (+ base (long (nth implicit-offsets j)))
                ^BoundMap entry
                (nth entries i)
                data (assoc (.-data entry) :db/id (txprep/auto-tempid))]
            (recur base (inc j)
                   (.assocN ^clojure.lang.ITransientVector out (int i)
                            (BoundMap. data (.-regular? entry) nil false)))))))
    entries))

(defn execute-bound-program
  "Run invocation-owned ordered instructions without source reconstruction.
  Generated tuple/cascade/identity work uses the same attempt continuation."
  [initial-report plan tx-time]
  (txcommon/materialize-pending-scalars! (:db-after initial-report))
  (let [layout  (:ordered-layout plan)
        entries (assign-implicit-ids (:entries plan) layout)
        ctx     (:ctx plan)
        upserts
        (when-let [identities (when-not (request-late-upserts
                                          initial-report plan)
                                (:flat-upsert-identities layout))]
          (when-let [analysis (bind-flat-upsert-forms
                                (mapv #(.-data ^BoundMap %) entries) ctx
                                identities)]
            (let [database
                  (if (txcommon/resolver-index-active?
                        (:db-after initial-report))
                    (:db-after initial-report) (:db-before initial-report))
                  resolved
                  (resolve-flat-upsert-operands database analysis ctx)]
              (assoc resolved :entities
                     (mapv
                       (fn [^BoundMap bound source]
                         (if (instance? ResolvedIdentityMap source)
                           (let [^ResolvedIdentityMap source source]
                             (BoundMap.
                               (.-entity source) (.-regular? bound)
                               (.-resolution source)
                               (.-syntax-checked? source)))
                           bound)) entries (:entities resolved))))))]
    ;; A declined bound program prepass is final for these instructions.
    (execute-tx-loop initial-report entries tx-time ctx false plan
                     (or upserts false))))

(defn execute-ordered-region
  "Execute original forms with an optional independent prefix proof.
  Preparation and private IDs belong to the current request attempt."
  [initial-report plan tx-time]
  (txcommon/materialize-pending-scalars! (:db-after initial-report))
  (prepare-and-transact-tx-data
    initial-report (:entries plan) tx-time (:ctx plan) plan))

(defn execute-dynamic-region
  "Execute demanded forms in the same preparation/attempt continuation.
  Callback results enter ahead of the untouched suffix under refreshed context."
  [initial-report program tx-time]
  (txcommon/materialize-pending-scalars! (:db-after initial-report))
  (prepare-and-transact-tx-data
    initial-report (:entries program) tx-time (:ctx program) program))

(defn prepare-and-transact-tx-data
  "Prove ordinary input before recursive preparation. The existing ordinary
  plan excludes unresolved references and callbacks, so only implicit map IDs
  remain. Lazy input retains its original expansion and realization order."
  ([initial-report initial-es tx-time ctx]
   (prepare-and-transact-tx-data initial-report initial-es tx-time ctx false))
  ([initial-report initial-es tx-time ctx program]
   (let [preflight?
         (and (identical? clojure.lang.PersistentVector (class initial-es))
              (not (::runtime/value-tempids initial-report)))
         ordinary
         (when (and preflight?
                    (not (:ordinary-preflight-declined? program)))
           (bind-ordinary-operands
             initial-es (empty? (:tx-data initial-report)) ctx true))]
     (if ordinary
       ;; This plan excludes reference resolution and identity retries. Implicit
       ;; maps can allocate during execution without creating private tempids.
       (execute-tx-loop
         initial-report (:entities ordinary) tx-time ctx ordinary program)
       (execute-tx-loop
         initial-report (txprep/prepare-entities
                          (:db-before initial-report) initial-es tx-time ctx)
         tx-time ctx (when preflight? false) program)))))
