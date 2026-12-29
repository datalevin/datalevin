;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.prepare
  "Transaction preparation."
  (:require
   [datalevin.constants :refer [e0 tx0 emax txmax]]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.interface :refer [ea-first-v]]
   [datalevin.prepare :as coreprep]
   [datalevin.datom :as d :refer [datom?]]
   [datalevin.udf :as udf]
   [datalevin.tx-group.failure :as failure]
   [datalevin.util :as u :refer [ cond+ raise]]
   [datalevin.validate :as vld])
  (:import
   [java.io Writer]
   [java.util ArrayList HashMap SortedSet]))

(defn- sf [^SortedSet s] (some #(when (d/datom-added %) %) s))

(def *last-auto-tempid
  (volatile! 0))

(declare resolve-predicate-udf)

(deftype AutoTempid [id]
  Object
  (toString [_] (str "#datalevin/AutoTempid [" id "]")))

(defmethod print-method AutoTempid [^AutoTempid id, ^Writer w]
  (.write w (str "#datalevin/AutoTempid "))
  (binding [*out* w]
    (pr [(.-id id)])))

(defn auto-tempid [] (AutoTempid. (vswap! *last-auto-tempid u/long-inc)))

(defn auto-tempid? ^Boolean [x] (instance? AutoTempid x))

(defn tempid?
  ^Boolean [x]
  (or (and (number? x)
           (neg? ^long x))
      (string? x)
      (auto-tempid? x)))

(declare assoc-auto-tempid)

(defn assoc-auto-tempids
  ([db entities]
   (assoc-auto-tempids db entities (coreprep/make-prepare-ctx db)))
  ([db entities ctx]
   (mapv #(assoc-auto-tempid db % ctx) entities)))

(defn assoc-auto-tempid
  ([db entity]
   (assoc-auto-tempid db entity (coreprep/make-prepare-ctx db)))
  ([db entity ctx]
   (let [refs (:db.type/ref (:rschema ctx))
         many (:db.cardinality/many (:rschema ctx))]
     (cond+
       (map? entity)
       (let [entity (if (contains? entity :db/id)
                      entity
                      (assoc entity :db/id (auto-tempid)))]
         ;; Scalar fields already have their final shape. Only rebuild entries
         ;; whose reference values can contain entities needing an implicit ID.
         (reduce-kv
           (fn [entity a v]
             (cond
               (contains? refs a)
               (assoc entity a (if (txcommon/multi-value? (contains? many a) v)
                                 (assoc-auto-tempids db v ctx)
                                 (assoc-auto-tempid db v ctx)))

               (txcommon/reverse-ref? a)
               (assoc entity a (if (sequential? v)
                                 (assoc-auto-tempids db v ctx)
                                 (assoc-auto-tempid db v ctx)))

               :else entity))
           entity entity))

       (not (sequential? entity))
       entity

       :let [[op e a v] entity]

       (and (= :db/add op)
            (contains? refs a))
       (if (txcommon/multi-value? (contains? many a) v)
         [op e a (assoc-auto-tempids db v ctx)]
         [op e a (assoc-auto-tempid db v ctx)])

       :else
       entity))))

(deftype IdentityResolution [attr value stored-eid])
(deftype ResolvedIdentityAdd [e resolution])

(defn identity-owner
  "Overlay current pending writes on a plan's native identity resolution."
  [db ^IdentityResolution resolution]
  (txcommon/av-first-e db (.-attr resolution) (.-value resolution)
                      (.-stored-eid resolution)))

(deftype UpsertFields [^objects slots ^long value-offset ^boolean flat?]
  ;; Each field stores its attribute, source value, and remaining insert value.
  ;; Nil in the insert column marks a fully resolved or empty identity field.
  clojure.lang.IKVReduce
  (kvreduce [_ f init]
    (loop [i   0
           acc init]
      (if (< i (alength slots))
        (let [v (aget slots (+ i value-offset))]
          (if (nil? v)
            (recur (+ i 3) acc)
            (let [result (f acc (aget slots i) v)]
              (if (reduced? result) @result (recur (+ i 3) result)))))
        acc))))

(defn- tuple-upsert-value
  "Resolve the ref slot idents of an identity tuple. Return nil while a slot
  holds a tempid: only execution knows its entity, and a pending entity cannot
  own a stored tuple."
  [db entity a props v]
  (let [types (or (:db/tupleTypes props)
                  (when-let [t (:db/tupleType props)] (repeat t)))]
    (if (and types
             (sequential? v)
             (or (:db/tupleType props)
                 (= (count types) (count v))))
      (reduce
        (fn [acc [t x]]
          (if (identical? t :db.type/ref)
            (cond
              (sequential? x)
              (vld/validate-tuple-ref-slot a x entity)

              (or (tempid? x)
                  (identical? x :db/current-tx))
              (reduced nil)

              (keyword? x)
              (conj acc (txcommon/entid-strict db x))

              :else
              (conj acc x))
            (conj acc x)))
        [] (map vector types v))
      v)))

(defn invalidate-predicates!
  "A schema change or a pending ident change can redirect a predicate."
  [ctx]
  (when-let [checks (::checks ctx)]
    (when (realized? checks)
      (.clear ^HashMap @checks))))

(defn predicate-context
  "Keep validators on the execution attempt, never on a reusable plan.
  Refreshing the schema discards validators but preserves the first flush."
  [ctx previous]
  (if-let [checks (::checks previous)]
    (do (invalidate-predicates! previous)
        (assoc ctx ::checks checks))
    (if (:db.attr/preds (:rschema ctx))
      (assoc ctx ::checks (delay
                            (txcommon/flush-batch-prepare!)
                            (HashMap.)))
      ctx)))

(defn validate-attr-preds!
  [db e a value props ctx]
  (if-let [checks (::checks ctx)]
    (let [^HashMap cache @checks
          validate
          (u/get-or-put! cache a
            (vld/attr-pred-validator
              a props (txcommon/udf-registry db)
              #(resolve-predicate-udf db % :db.attr/preds)))]
      (validate e value))
    ;; Standalone upsert resolution can run outside the transaction loop.
    (do (txcommon/flush-batch-prepare!)
        (vld/validate-attr-preds
          e a value props #(resolve-predicate-udf db % :db.attr/preds)))))

(defn- resolve-upsert-value
  [db entity ctx a v]
  (vld/validate-val v entity)
  (let [props (get (:schema ctx) a)
        value (if (identical? :db.type/ref (:db/valueType props))
                (when-not (or (tempid? v) (map? v))
                  (txcommon/entid db v))
                (when-some [v (tuple-upsert-value db entity a props v)]
                  (coreprep/correct-value-with-props
                    (:opts ctx) props a v)))]
    (when (some? value)
      (when-some [eid (txcommon/av-first-e db a value)]
        (when (:db.attr/preds props)
          (validate-attr-preds! db (:db/id entity) a value props ctx))
        eid))))

(defn- remaining-identity-values
  [db entity ctx owners a values]
  (let [remaining (reduce
                    (fn [insert v]
                      (if-some [eid (resolve-upsert-value db entity ctx a v)]
                        (do (vswap! owners assoc-in [a v] eid) insert)
                        (conj insert v)))
                    [] values)]
    (when (seq remaining)
      (if (and (vector? values)
               (not (contains? @owners a)))
        values remaining))))

(defn- scan-upsert-fields
  [db entity ctx idents]
  (let [many   (:db.cardinality/many (:rschema ctx))
        slots  (object-array (* 3 (count entity)))
        owners (volatile! {})
        flat?  (volatile! true)]
    (reduce-kv
      (fn [i a v]
        (vld/validate-attr a entity)
        (let [offset (int i)
              insert (cond
                       (not (contains? idents a))
                       (do (vld/validate-val v entity) v)

                       (txcommon/multi-value? (contains? many a) v)
                       (remaining-identity-values db entity ctx owners a v)

                       :else
                       (if-some [eid (resolve-upsert-value db entity ctx a v)]
                         (do (vswap! owners assoc a {v eid}) nil)
                         v))]
          ;; Straight scalar fields need only their eventual entity ID. Defer
          ;; collection and nested expansion until after identity predicates.
          (when (and @flat?
                     (not (identical? a :db/id))
                     (or (coll? v) (coll? insert) (txcommon/reverse-ref? a)))
            (vreset! flat? false))
          (aset slots offset a)
          (aset slots (inc offset) v)
          (aset slots (+ offset 2) insert)
          (+ offset 3)))
      0 entity)
    [slots @owners @flat?]))

(defn resolve-upserts
  "Return the fields to insert and the owners of resolving identity values."
  ([db entity] (resolve-upserts db entity (coreprep/make-prepare-ctx db)))
  ([db entity ctx]
   (if-let [idents (not-empty (:db.unique/identity (:rschema ctx)))]
     (let [[^objects slots owners flat?]
           (scan-upsert-fields
             db entity ctx idents)
           changed? (or (seq owners)
                        (loop [i 0]
                          (when (< i (alength slots))
                            (or (not (identical? (aget slots (inc i))
                                                 (aget slots (+ i 2))))
                                (recur (+ i 3))))))]
       [(if changed? (reduce-kv assoc {} (UpsertFields. slots 2 flat?)) entity)
        owners])
     [entity nil])))

(defn prepare-upsert-expansion
  "Capture expansion operands in the same walk that validates and resolves
  identities. The caller supplies the final entity ID and post-predicate
  schema."
  [db entity ctx]
  (if-let [idents (not-empty (:db.unique/identity (:rschema ctx)))]
    (let [[slots owners flat?] (scan-upsert-fields db entity ctx idents)]
      (if (seq owners)
        (let [eid    (vld/validate-upserts entity owners tempid?)
              fields (UpsertFields. slots 2 flat?)]
          ;; A filtered map built from {} emits in hash order once it crosses
          ;; the array-map threshold, even when the input is an ordered map.
          [(if (> (count entity) 8) (reduce-kv assoc {} fields) fields) eid])
        [(UpsertFields. slots 1 flat?) nil]))
    [entity nil]))

(defn resolve-identity-map
  "Resolve a flat map whose plan has validated its single scalar identity.
  Reuse proven map syntax; otherwise retain the original validation pass.
  Overlay the pending owner at execution time."
  ([db entity resolution] (resolve-identity-map db entity resolution false))
  ([db entity ^IdentityResolution resolution syntax-checked?]
   (when-not syntax-checked?
     (reduce-kv (fn [_ a v]
                  (vld/validate-attr a entity)
                  (vld/validate-val v entity))
                nil entity))
   (let [owner (identity-owner db resolution)]
     [(if owner (dissoc entity (.-attr resolution)) entity) owner])))

(def builtin-fn?
  #{:db.fn/call
    :db.fn/cas
    :db/cas
    :db.fn/patchIdoc
    :db/ensure
    :db/add
    :db/retract
    :db.fn/retractAttribute
    :db.fn/retractEntity
    :db/retractEntity})

(defn- lookup-installed-callable
  [db target]
  (when-not (udf/descriptor? target)
    (when-some [eid (txcommon/entid db target)]
      (let [store    (:store db)
            fun      (ea-first-v store eid :db/fn)
            udf-desc (ea-first-v store eid :db/udf)
            ident    (ea-first-v store eid :db/ident)]
        (when (and fun
                   udf-desc)
          (raise
            "Installed callable entity cannot have both :db/fn and :db/udf: "
                   target
                   {:error     :transact/syntax
                    :target    target
                    :entity-id eid}))
        {:eid eid :ident ident :fn fun :udf udf-desc}))))

(defn- lookup-tx-fn-value
  [_db store ident]
  (ea-first-v store ident :db/fn))

(defn- tx-udf-context
  [db kind]
  {:db        db
   :kind      kind
   :embedded? true
   :store     (:store db)})

(defn installed-udf-descriptor
  ([db target]
   (installed-udf-descriptor db nil target))
  ([db allowed target]
   (when-some [{:keys [ident udf]} (lookup-installed-callable db target)]
     (when udf
       (let [descriptor (udf/descriptor udf)]
         (vld/validate-installed-udf-ident
           ident descriptor [:db/udf target])
         (if allowed
           (udf/ensure-kind descriptor allowed)
           descriptor))))))

(defn resolve-predicate-udf
  "Resolve an installed or registered predicate. Omit :use for :db/ensure."
  [db pred use]
  (let [registry   (txcommon/udf-registry db)
        descriptor (or (installed-udf-descriptor db :predicate pred)
                       (udf/descriptor-or-registered
                         registry :predicate pred))
        context    (cond-> (tx-udf-context db :predicate)
                     use (assoc :use use))]
    (udf/materialize registry context descriptor)))

(defn- wrap-tx-udf
  [db descriptor]
  (let [registry   (txcommon/udf-registry db)
        descriptor (udf/ensure-kind descriptor :tx-fn)]
    (fn [db* & args]
      (let [callable (udf/materialize registry (tx-udf-context db* :tx-fn)
                                      descriptor)]
        (apply callable db* args)))))

(defn- resolve-installed-tx-callable
  [db target entity]
  (when-some [{:keys [udf] :as installed}
              (lookup-installed-callable db target)]
    (let [fun (:fn installed)]
      (cond
        fun
        (do
          (vld/validate-custom-tx-fn-value fun target entity)
          fun)

        udf
        (wrap-tx-udf db
                     (installed-udf-descriptor db :tx-fn target))

        :else
        nil))))

(defn- resolve-tx-callable
  [db target]
  (cond
    (fn? target)
    target

    (udf/descriptor? target)
    (wrap-tx-udf db target)

    :else
    (or (resolve-installed-tx-callable db target [:db.fn/call target])
        (if (txcommon/entid db target)
          (do
            (vld/validate-custom-tx-fn-value nil target [:db.fn/call target])
            nil)
          (wrap-tx-udf db
                       (udf/descriptor-or-registered
                         (txcommon/udf-registry db) :tx-fn target))))))

(defn handle-fn-call
  [db entity]
  (txcommon/flush-batch-prepare!)
  (let [[_ target & args] entity
        f                 (resolve-tx-callable db target)]
    (failure/with-user-body txcommon/*batch-prepare* (apply f db args))))

(defn handle-custom-tx-fn
  ([db store entity]
   (txcommon/flush-batch-prepare!)
   (let [op    (first entity)
         ident (or (:e (sf (.subSet
                             ^SortedSet (:avet db)
                             (d/datom e0 op nil tx0)
                             (d/datom emax op nil txmax))))
                   (txcommon/entid db op))]
     (vld/validate-custom-tx-fn-entity ident op entity)
     (let [fun  (or (resolve-installed-tx-callable db op entity)
                    (lookup-tx-fn-value db store ident))
           args (next entity)]
       (vld/validate-custom-tx-fn-value fun op entity)
       (failure/with-user-body txcommon/*batch-prepare* (apply fun db args)))))
  ([db store entity entities]
   (concat (handle-custom-tx-fn db store entity) entities)))

(defn- expand-multival?
  [ctx a vs]
  (and (or (txcommon/reverse-ref? a)
           (contains? (:db.cardinality/many (:rschema ctx)) a))
       (coll? vs)
       (not (map? vs))
       (not (and (= (count vs) 2)
                 (contains? (:db.unique/identity (:rschema ctx)) (first vs))))))

(defn contains-nested-map?
  "Whether explode will emit a nested entity map, without building operations.
   Opaque map values and maps inside lookup references remain ordinary values."
  ([db entity] (contains-nested-map? db entity nil))
  ([db entity resolution]
   (contains-nested-map? db entity resolution (coreprep/make-prepare-ctx db)))
  ([_db entity ^IdentityResolution resolution ctx]
   (and
     (not (and (instance? UpsertFields entity)
               (.-flat? ^UpsertFields entity)))
     (reduce-kv
       (fn [_ a vs]
         (if (and (not (identical? a :db/id))
                  (not (and resolution
                            (= a (.-attr resolution))))
                  ;; Most values cannot emit entity maps; avoid schema work for
                  ;; those before considering reference and cardinality rules.
                  (or (map? vs)
                      (and (coll? vs)
                           (reduce (fn [_ value]
                                     (if (map? value) (reduced true) false))
                                   false vs)))
                  (let [straight-a (if (txcommon/reverse-ref? a)
                                     (txcommon/reverse-ref a) a)]
                    (and (contains? (:db.type/ref (:rschema ctx)) straight-a)
                         (or (map? vs) (expand-multival? ctx a vs)))))
           (reduced true)
           false))
       false entity))))

(defn- add-exploded-value!
  [^ArrayList txs ref? eid a reverse? straight-a v]
  (.add txs
        (if (and ref?
                 (map? v))
          (assoc v (txcommon/reverse-ref a) eid)
          (if reverse?
            [:db/add v straight-a eid]
            [:db/add eid straight-a v]))))

(defn explode
  ([db entity] (explode db entity nil))
  ([db entity resolution]
   (explode db entity resolution (coreprep/make-prepare-ctx db)))
  ([db entity resolution ctx]
   (explode db entity resolution ctx (:db/id entity)))
  ([_db fields ^IdentityResolution resolution ctx eid]
   (let [capacity (if (instance? UpsertFields fields)
                    (quot (alength ^objects (.-slots ^UpsertFields fields)) 3)
                    (count fields))
         txs      (ArrayList. (int capacity))]
     (if (and (nil? resolution)
              (instance? UpsertFields fields)
              (.-flat? ^UpsertFields fields)
              (empty? (:db/tupleAttrs (:rschema ctx))))
       (reduce-kv (fn [^ArrayList txs a v]
                    (when-not (identical? a :db/id)
                      (.add txs [:db/add eid a v]))
                    txs)
                  txs fields)
       (let [tuple-txs (ArrayList.)]
         (reduce-kv
           (fn [_ a vs]
             (when-not (identical? a :db/id)
               (let [reverse?   (txcommon/reverse-ref? a)
                     straight-a (if reverse?
                                  (txcommon/reverse-ref a)
                                  a)
                     ref?
                     (contains? (:db.type/ref (:rschema ctx)) straight-a)
                     ^ArrayList target
                     (if (contains? (:db/tupleAttrs (:rschema ctx)) a)
                       tuple-txs
                       txs)]
                 (when reverse?
                   (vld/validate-reverse-ref-type
                     ref? a eid vs))
                 (cond
                   (and resolution
                        (= a (.-attr resolution)))
                   (.add target (ResolvedIdentityAdd. eid resolution))

                   (expand-multival? ctx a vs)
                   (doseq [v vs]
                     (add-exploded-value! target ref? eid a reverse? straight-a
                                          v))

                   :else
                   (add-exploded-value! target ref? eid a reverse? straight-a
                                        vs))))
             nil)
           nil
           fields)
         (.addAll txs tuple-txs)
         txs)))))

(def de-entity? (delay (resolve 'datalevin.entity/entity?)))
(def de-entity->txs (delay (resolve 'datalevin.entity/->txs)))

(defn expand-transactable-entity
  [entity]
  (if (@de-entity? entity)
    (@de-entity->txs entity)
    [entity]))

(defn update-entity-time
  [entity tx-time]
  (cond
    (map? entity)
    [(assoc entity :db/updated-at tx-time)]

    (sequential? entity)
    (let [[op e _ _] entity]
      (if (or (identical? op :db/retractEntity)
              (identical? op :db.fn/retractEntity)
              (identical? op :db/ensure)
              (identical? op :db.fn/call)
              (and (keyword? op)
                   (not (builtin-fn? op))))
        [entity]
        [entity [:db/add e :db/updated-at tx-time]]))

    (datom? entity)
    (let [e (d/datom-e entity)]
      [entity [:db/add e :db/updated-at tx-time]])

    (nil? entity)
    []

    :else
    (vld/validate-tx-entity-type entity)))

(defn prepare-entities
  ([db entities tx-time]
   (prepare-entities db entities tx-time (coreprep/make-prepare-ctx db)))
  ([db entities tx-time ctx]
   (let [aat #(assoc-auto-tempid db % ctx)
         uet #(update-entity-time % tx-time)]
     (sequence
       (if (:auto-entity-time? (:opts ctx))
         (comp (mapcat expand-transactable-entity)
               (map aat)
               (mapcat uet))
         (comp (mapcat expand-transactable-entity)
               (map aat)))
       entities))))

(defn prepare-tx-fn-result
  ([db entities tx-time]
   (prepare-tx-fn-result db entities tx-time (coreprep/make-prepare-ctx db)))
  ([db entities tx-time ctx]
   (if (:auto-entity-time? (:opts ctx))
     (prepare-entities db entities tx-time ctx)
     entities)))
