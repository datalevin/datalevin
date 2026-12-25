;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.compile.blind
  "Compile and bind blind inserts, including uniqueness and identity proofs."
  (:require
   [datalevin.db.tx.compile.scalar
    :refer [prepare-scalar-entity-read scalar-entity-read-min-attrs]]
   [datalevin.db.tx.compile.shared
    :refer [apply-conversion attribute-info! literal-many-values?
            literal-tempid-key operand-decline value-conversion]]
   [datalevin.db.tx.plan :as plan])
  (:import
   [datalevin.db.tx.plan AttrInfo BlindEntity BlindSource BlindTemplate]
   [datalevin.utl QueryKey$EquivSet QueryKey$KeySet]
   [clojure.lang MapEntry]
   [java.util Collection Collections HashMap HashSet List Set]
   [org.eclipse.collections.api.block HashingStrategy]
   [org.eclipse.collections.impl.set.strategy.mutable
    UnifiedSetWithHashingStrategy]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn blind-attr-info!
  "Apply the request's identity policy to one shared logical attribute binding."
  [infos schema tuple-source-attrs allow-unique? attr]
  (let [^AttrInfo info (attribute-info! infos schema tuple-source-attrs attr)]
    (when (and (some? (.-blind-kinds info))
               (or allow-unique?
                   (not (identical? :db.unique/identity
                                    (:db/unique (.-props info))))))
      info)))

(defn blind-unique-inline-value?
  "Conservatively reject values that can spill into the giants DB. Giant
  values include an allocated giant ID in their AVE key, so LMDB key equality
  cannot enforce their logical uniqueness."
  [textual? value]
  (if textual?
    ;; UTF-8 needs at most four bytes per UTF-16 code unit. This leaves ample
    ;; room below LMDB's 511-byte key limit for the AVG type/attribute prefix.
    (<= (count (str value)) 100)
    true))

(defn- immutable-blind-key? [value]
  (or (string? value) (instance? Long value) (keyword? value)
      (instance? Boolean value) (uuid? value)
      (identical? clojure.lang.Symbol (class value))))

(defn- blind-av-distinctness
  "Classify a bound list while checking storage equivalence. A mutable key
  makes the result valid only for this check."
  [^List avs classify?]
  (if (or (nil? avs) (<= (.size avs) 1))
    :distinct
    (let [seen (QueryKey$EquivSet.)]
      (loop [index      0
             immutable? classify?]
        (if (= index (.size avs))
          (if immutable? :immutable :distinct)
          (let [av (.get avs index)]
            (when (.add seen (plan/unique-av-key av))
              (recur (unchecked-inc index)
                     (and immutable?
                          (immutable-blind-key? (nth av 1)))))))))))

(deftype ^:private BlindUniqueAVProof [avs])

(defn proven-unique-avs? [avs proof]
  (and (instance? BlindUniqueAVProof proof)
       (identical? avs (.-avs ^BlindUniqueAVProof proof))))

(defn blind-unique-avs-distinct?
  "Reuse the binding check only for its exact immutable list of normalized AVs."
  ([avs] (boolean (blind-av-distinctness avs false)))
  ([avs proof]
   (or (proven-unique-avs? avs proof) (blind-unique-avs-distinct? avs))))

(defn collect-blind-unique-value!
  [^FastList unique-avs seen-avs set-capacity fuse-unique-inserts?
   ^AttrInfo info attr value]
  (let [unique? (some? (:db/unique (.-props info)))
        inline? (or (not unique?)
                    (blind-unique-inline-value? (.-textual? info) value))
        av      (when unique?
                  (if seen-avs [attr value] (MapEntry/create attr value)))]
    (if (and unique?
             (or (not inline?)
                 (and seen-avs
                      (let [^HashSet seen
                            (or @seen-avs
                                (vreset! seen-avs
                                         (HashSet. (int set-capacity))))]
                        (not (.add seen (plan/unique-av-key av)))))))
      false
      (do (when-not inline? (vreset! fuse-unique-inserts? false))
          (when av (.add unique-avs av))
          true))))

(def ^:private instant-hashing-strategy
  ;; Storage keys retain milliseconds, unlike asymmetric Date/Timestamp
  ;; equality and Timestamp's additional nanosecond precision.
  (reify HashingStrategy
    (computeHashCode [_ value] (Long/hashCode (long (inst-ms value))))
    (equals [_ left right] (== (long (inst-ms left)) (long (inst-ms right))))))

(defn blind-value-set
  "Reuse normalized many-value equivalence in request-owned deduplication
  scratch."
  [vt]
  (case vt
    :db.type/instant
    (UnifiedSetWithHashingStrategy. instant-hashing-strategy)
    (:db.type/double :db.type/float :db.type/bigdec)
    (QueryKey$EquivSet.)
    (if (or (nil? vt) (map? vt) (identical? vt :data)
            (identical? vt :db.type/bytes))
      (QueryKey$KeySet.)
      (HashSet.))))

(defn blind-identity-upsert-av
  "Prove one scalar identity AV from normalized entity operands and schema."
  [store-schema ^BlindEntity entity]
  (let [^FastList attrs (.-attrs entity)]
    (loop [i           0
           identity-av nil]
      (if (< i (.size attrs))
        (let [attr  (.get attrs i)
              value (.get attrs (unchecked-inc i))
              props (store-schema attr)]
          ;; Cardinality-many map values are additive and need exact EAV
          ;; membership checks. Leave those, and entities with ambiguous
          ;; identities or additional uniqueness constraints, to the general
          ;; transaction engine.
          (cond
            (identical? (:db/cardinality props) :db.cardinality/many)
            nil

            (identical? (:db/unique props) :db.unique/value)
            nil

            (identical? (:db/unique props) :db.unique/identity)
            (when-not identity-av
              (recur (+ i 2) [attr value]))

            :else
            (recur (+ i 2) identity-av)))
        identity-av))))

(defn blind-projection-attrs
  "Wide cardinality-one attributes whose existing values an upsert replaces."
  [^BlindEntity entity identity-attr]
  (let [^FastList attrs (.-attrs entity)]
    (when (>= (.size attrs) (* 2 (inc scalar-entity-read-min-attrs)))
      (loop [i             0
             attrs-to-read (transient #{})]
        (if (< i (.size attrs))
          (let [attr (.get attrs i)]
            (recur (+ i 2) (if (= attr identity-attr) attrs-to-read
                                (conj! attrs-to-read attr))))
          (persistent! attrs-to-read))))))

(defn blind-identity-entity-read
  [store-schema ^FastList entities identity-av]
  (when identity-av
    (when-let [attrs (blind-projection-attrs
                       (.get entities 0) (first identity-av))]
      (prepare-scalar-entity-read store-schema attrs))))

(def ^:private runtime-blind-value
  "A raw caller-bound operand. Its correction runs only during binding."
  ::runtime-blind-value)

(def ^:const attribute-decline :datalevin.db.tx.compile/blind-attribute-decline)
(def ^:const small-unique-decline :datalevin.db.tx.compile/small-unique-decline)

(defn- blind-multiple-values?
  "Distinguish additive many values from a single identity lookup operand."
  [many? identity-attrs value]
  (and many?
       (coll? value)
       (not (map? value))
       (not (and (= 2 (count value))
                 (contains? identity-attrs
                            (first value))))))

(defn- append-blind-source-value!
  [^FastList attrs attr value conversion]
  (.add attrs attr)
  (.add attrs value)
  (.add attrs conversion)
  true)

(defn compile-blind-attribute!
  [ctx ^FastList attrs ^AttrInfo info attr raw caller-bound? literal-proof]
  (let [vt             (.-value-type info)
        validate?      (:validate-data? (:opts ctx))
        many?          (identical? :db.cardinality/many
                                   (:db/cardinality (.-props info)))
        ref?           (identical? :db.type/ref vt)
        identity-attrs (:db.unique/identity (:rschema ctx))]
    (if (or caller-bound? (and literal-proof
                               (not @literal-proof)
                               (not ref?)))
      ;; Reference eligibility precedes all correction; other nested collections
      ;; stay undemanded until binding, in their original correction order.
      (when (or (not ref?)
                (if (blind-multiple-values? many? identity-attrs raw)
                  (every? plan/resolved-positive-ref? raw)
                  (plan/resolved-positive-ref? raw)))
        (append-blind-source-value! attrs attr raw runtime-blind-value))
      (let [start (when literal-proof (.size attrs))
            literal?
            (when-not (and many?
                           (literal-many-values? raw)
                           (= 2 (count raw))
                           (contains? identity-attrs (first raw)))
              (if (and many?
                       (literal-many-values? raw))
                (reduce
                  (fn [_ value]
                    (let [conversion (value-conversion validate? vt value
                                                       :blind)]
                      (if (identical? operand-decline conversion)
                        (reduced false)
                        (append-blind-source-value!
                          attrs attr value conversion))))
                  true raw)
                (let [conversion (value-conversion validate? vt raw :blind)]
                  (when-not (identical? operand-decline conversion)
                    (append-blind-source-value! attrs attr raw conversion)))))]
        ;; Runtime reference admission can demand lazy input or host IDs.
        ;; Leave it to the normal fallback after its full ID preflight.
        (if (or literal? (nil? literal-proof) ref?)
          literal?
          (do
            ;; An admitted caller can bind runtime values. Roll back only this
            ;; field's partial many expansion, then retain its undemanded input.
            (.removeRange attrs (int start) (.size attrs))
            (vreset! literal-proof false)
            (compile-blind-attribute! ctx attrs info attr raw true nil)))))))

(defn compile-blind-template
  "Build raw operands and shared metadata once, without correcting values.
  Literal probes prove inert IDs and values. Admission may retain annotated
  maps and opaque values for the caller's binding checkpoint."
  [ctx forms {:keys [caller-bound? allow-small-unique? literal-proof]}]
  (let [n               (if (and (counted? forms)
                                 (instance? Collection forms))
                          (.size ^Collection forms) 0)
        allow-identity? (or (not caller-bound?) allow-small-unique?
                            (>= (long (bounded-count 2 forms)) 2))
        infos           (HashMap.)
        tempids         (when-not caller-bound? (HashSet.))
        identity?       (volatile! false)
        fuse?           (volatile! true)
        sources         (:db/attrTuples (:rschema ctx))
        entries
        (reduce
          (fn [^FastList entries source]
            (if-not (if caller-bound?
                      (map? source)
                      (and (plan/plain-map? source)
                           (or literal-proof (nil? (meta source)))))
              (reduced nil)
              (let [tempid (:db/id source)
                    id?    (or caller-bound?
                               (not (contains? source :db/id))
                               (when-let [key (literal-tempid-key tempid)]
                                 (.add tempids key)))
                    attrs  (FastList.
                             (int (* 3 (- (count source)
                                          (if (and (not caller-bound?)
                                                   (contains? source :db/id))
                                            1
                                            0)))))]
                ;; The caller binder ignores map annotations. Retain its raw
                ;; operands without inspecting the annotation keys or values.
                (when (and literal-proof
                           (some? (meta source)))
                  (vreset! literal-proof false))
                (if (and id?
                         (reduce-kv
                           (fn [_ attr raw]
                             (if (identical? attr :db/id)
                               true
                               (if-let [^AttrInfo info
                                        (when (and (keyword? attr)
                                                   (pos? (count (name attr))))
                                          (blind-attr-info!
                                            infos (:schema ctx) sources
                                            allow-identity? attr))]
                                 (do
                                   (when-not (.-fuse-blind? info)
                                     (vreset! fuse? false))
                                   (when (identical? :db.unique/identity
                                                     (:db/unique
                                                       (.-props info)))
                                     (vreset! identity? true))
                                   (if (compile-blind-attribute!
                                         ctx attrs info attr raw caller-bound?
                                         literal-proof)
                                     true
                                     (reduced false)))
                                 (do
                                   (when literal-proof
                                     (vreset!
                                       literal-proof attribute-decline))
                                   (reduced false)))))
                           true source))
                  (doto entries (.add (BlindSource. source attrs)))
                  (reduced nil)))))
          (FastList. (int n)) forms)]
    (when entries (BlindTemplate. ctx entries infos @identity? @fuse?))))

(defn finish-blind-plan
  "Finalize all blind plans from the same normalized operands and AV proof."
  ([ctx infos entities avs has-many? fuse?]
   (finish-blind-plan ctx infos entities avs has-many? fuse? nil))
  ([ctx ^java.util.Map infos entities ^FastList avs has-many? fuse?
    layout]
   (let [n           (count entities)
         schema      #(.-props ^AttrInfo (.get infos %))
         auto-time?  (boolean (:auto-entity-time? (:opts ctx)))
         has-unique? (boolean (and avs
                                   (not (.isEmpty avs))))
         identity-av (when (and has-unique?
                                (not auto-time?)
                                (= 1 n))
                       (if layout
                         (when (:identity-attrs layout) (.get avs 0))
                         (blind-identity-upsert-av schema (first entities))))
         independent-identities?
         (boolean
           (and has-unique?
                (not auto-time?)
                (not has-many?)
                (= n (.size avs))
                (if layout
                  (some? (:identity-attrs layout))
                  (if (= 1 n) (some? identity-av)
                      (every? #(blind-identity-upsert-av schema %)
                              entities)))))]
     (when-let [distinctness (when (pos? n)
                               (blind-av-distinctness avs true))]
       ;; Each binder transfers its private list here. Only its read-only view
       ;; escapes, and each pair is an immutable vector or MapEntry.
       (let [proven-avs (when (identical? :immutable distinctness)
                          (Collections/unmodifiableList avs))]
         (cond-> (assoc (plan/->TxPlan ctx :blind entities nil)
                        :auto-entity-time? auto-time?
                        :has-unique? has-unique?
                        :has-many? has-many?
                        :fuse-unique-inserts? (and has-unique?
                                                   fuse?)
                        :unique-avs (or proven-avs avs)
                        :independent-identity-upserts? independent-identities?
                        :identity-upsert-av identity-av
                        :identity-upsert-reads (when independent-identities?
                                                 (:entity-reads layout))
                        :identity-upsert-read
                        (if layout
                          (when identity-av (first (:entity-reads layout)))
                          (blind-identity-entity-read
                            schema entities identity-av)))
           proven-avs
           (assoc :datalevin.db.tx.compile/unique-av-proof
                  (BlindUniqueAVProof. proven-avs))))))))

(defn- accept-bound-blind-value!
  "Prove one corrected value before emission. True emits, ::duplicate skips a
  nonunique many value, and nil declines. AV collection precedes deduplication."
  [avs seen-avs capacity fuse? ^AttrInfo info attr value ^Set seen]
  (when (and (not (identical? operand-decline value))
             (collect-blind-unique-value!
               avs seen-avs capacity fuse? info attr value))
    (if (and seen
             (not (.add seen value)))
      (when-not (:db/unique (.-props info)) ::duplicate)
      true)))

(defn- append-bound-blind-value!
  [^FastList attrs avs seen-avs capacity fuse? info attr value seen]
  (when-let [accepted (accept-bound-blind-value!
                        avs seen-avs capacity fuse? info attr value seen)]
    (when (true? accepted) (.add attrs attr) (.add attrs value))
    accepted))

(defn- lower-blind-template
  "Lower owned triples once using explicit correction and ID-admission hooks.
  Only a fresh private literal template may be consumed: its many values are
  already expanded, IDs proven distinct and triples compactable into pairs.
  Public binding preserves templates and the runtime correction checkpoints."
  [^BlindTemplate template check-unique-avs? valid-id? correct-value consume?]
  (let [ctx               (.-ctx template)
        ^FastList sources (.-entries template)
        ^HashMap infos    (.-infos template)
        auto-time?        (boolean (:auto-entity-time? (:opts ctx)))
        identity-attrs    (:db.unique/identity (:rschema ctx))
        entities          (FastList. (.size sources))
        tempids           (when-not consume? (HashSet.))
        avs               (FastList.)
        seen-avs          (when check-unique-avs? (volatile! nil))
        capacity          (Integer/valueOf
                            (int (max 1
                                      (inc (quot (* 4 (.size sources)) 3)))))
        fuse?             (volatile! (.-fuse? template))
        has-many?         (volatile! false)]
    (when (reduce
            (fn [_ ^BlindSource entry]
              (let [source              (.-source entry)
                    tempid              (:db/id source)
                    ^FastList raw-attrs (.-attrs entry)
                    attrs
                    (if consume?
                      raw-attrs
                      (FastList. (int (* 2 (quot (.size raw-attrs) 3)))))]
                (if (and (valid-id? source)
                         (loop [i        0
                                out      0
                                previous nil
                                seen     nil]
                           (if (< i (.size raw-attrs))
                             (let [attr           (.get raw-attrs i)
                                   raw            (.get raw-attrs (inc i))
                                   conversion     (.get raw-attrs (+ i 2))
                                   ^AttrInfo info (.get infos attr)
                                   props          (.-props info)
                                   many?
                                   (identical? :db.cardinality/many
                                               (:db/cardinality props))
                                   ^Set seen
                                   (when many?
                                     (if (identical? previous attr)
                                       seen
                                       (blind-value-set
                                         (.-value-type info))))
                                   multiple?
                                   (and (identical? runtime-blind-value
                                                    conversion)
                                        (blind-multiple-values?
                                          many? identity-attrs raw))
                                   values         (when multiple? (seq raw))]
                               (when (and many?
                                          (or (not multiple?) values))
                                 (vreset! has-many? true))
                               (if multiple?
                                 (when
                                     (reduce
                                       (fn [_ raw]
                                         (if (append-bound-blind-value!
                                               attrs avs seen-avs capacity
                                               fuse? info attr
                                               (correct-value
                                                 info attr source conversion
                                                 raw)
                                               seen)
                                           true (reduced false)))
                                       true values)
                                   (recur (+ i 3) out attr seen))
                                 (let [value (correct-value
                                               info attr source conversion raw)]
                                   (when-let [accepted
                                              (accept-bound-blind-value!
                                                avs seen-avs capacity
                                                fuse? info attr value
                                                seen)]
                                     (when (true? accepted)
                                       (if consume?
                                         ;; Both source slots have been read,
                                         ;; and
                                         ;; output never reaches an unread
                                         ;; triple.
                                         (do (.set attrs (int out) attr)
                                             (.set attrs (int (inc out)) value))
                                         (do (.add attrs attr)
                                           (.add attrs value))))
                                     (recur (+ i 3)
                                            (if (true? accepted)
                                              (+ out 2)
                                              out)
                                            attr seen)))))
                             (do (when consume?
                                   (.removeRange attrs (int out) (.size attrs))
                                   ;; Avoid retaining a large raw buffer after
                                   ;; substantial many-value deduplication.
                                   (.trimToSizeIfGreaterThanPercent attrs 0.5))
                                 true)))
                         ;; Runtime duplicate IDs retain the correction
                         ;; checkpoint.
                         (or consume? (nil? tempid) (.add tempids tempid)))
                  (do (when (or auto-time? (not (.isEmpty attrs)))
                        (.add entities (BlindEntity. tempid attrs)))
                      true)
                  (reduced false))))
            true sources)
      (finish-blind-plan
        ctx infos entities
        (when-not (.isEmpty avs) avs) @has-many? @fuse?))))

(defn bind-blind-template
  "Bind reusable raw operands without consuming them. Only compiler-private
  literal scratch can use in-place lowering; caller callbacks retain their
  order."
  [template check-unique-avs? valid-id? correct-value]
  (lower-blind-template
    template check-unique-avs? valid-id? correct-value false))

(defn lower-literal-blind-template
  [^BlindTemplate template check-unique-avs?]
  (let [validate? (:validate-data? (:opts (.-ctx template)))]
    (lower-blind-template
      template check-unique-avs? (constantly true)
      (fn [_ _ _ conversion raw]
        (apply-conversion validate? conversion raw)) true)))

(defn compile-blind-candidate
  [ctx forms {:keys [allow-small-unique? check-unique-avs?]
              :or   {check-unique-avs? true}} binding?]
  (when (and (identical? clojure.lang.PersistentVector (class forms))
             (nil? (meta forms))
             (pos? (count forms)))
    (let [literal-proof (when binding? (volatile! true))]
      (if-let [^BlindTemplate template
               (compile-blind-template ctx forms
                                       {:literal-proof literal-proof})]
        (cond
          (and (not allow-small-unique?)
               (= 1 (count forms))
               (.-identity? template))
          small-unique-decline
          (and literal-proof
               (not @literal-proof))
          template
          :else
          (lower-literal-blind-template template check-unique-avs?))
        (when (and literal-proof
                   (identical? attribute-decline @literal-proof))
          attribute-decline)))))

(defn compile-blind-region
  "Build new-map operands once, then correct, deduplicate and collect owned AVs.
  All eligibility and ID checks finish before correction starts."
  ([ctx forms] (compile-blind-region ctx forms {}))
  ([ctx forms options]
   (let [outcome (compile-blind-candidate ctx forms options false)]
     (when (instance? datalevin.db.tx.plan.TxPlan outcome) outcome))))
