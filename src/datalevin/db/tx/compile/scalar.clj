;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.compile.scalar
  "Compile scalar additions, aliases and entity read projections."
  (:require
   [datalevin.datom :as d]
   [datalevin.db.tx.compile.shared
    :refer [apply-conversion attribute-info! classify-ordinary-form
            literal-scalar-alias? literal-scalar-info mixed-tuple-ready?
            operand-decline ordinary-analysis-enabled? ordinary-unique-types
            positive-literal-id? scalar-value-info validation-decline
            value-conversion]]
   [datalevin.db.tx.plan :as plan]
   [datalevin.prepare
    :refer [canonical-scalar-value? inert-scalar-value?]])
  (:import
   [datalevin.datom Datom]
   [datalevin.db.tx.plan AttrInfo ScalarEntityRead]
   [java.util Collection HashMap HashSet Iterator]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private scalar-aliases-marker (Object.))

(defn- distinct-scalar-entity!
  "Prove E/A distinctness in compiler-owned scratch. Numeric IDs use primitive
  sets; symbolic operands retain their original pair hashing. Caller binding
  keeps its own existing HashSet proof."
  [^HashMap seen e attr]
  (if (instance? Long e)
    (let [owners (.get seen attr)]
      (cond
        (nil? owners)                  (do (.put seen attr e) true)
        (instance? LongHashSet owners) (.add ^LongHashSet owners
                                             (.longValue ^Long e))
        (== (.longValue ^Long owners)
            (.longValue ^Long e))          false
        :else
        (do (.put seen attr (doto (LongHashSet.)
                              (.add (.longValue ^Long owners))
                              (.add (.longValue ^Long e))))
            true)))
    (let [^HashSet aliases
          (or (.get seen scalar-aliases-marker)
              (let [aliases (HashSet.)]
                (.put seen scalar-aliases-marker aliases) aliases))]
      (.add aliases [e attr]))))

(defn- scalar-distinct-count
  "Count a proven raw prefix only when later operands require materialization."
  [seen]
  (cond
    (nil? seen) 0
    (instance? HashMap seen)
    (reduce
      (fn [n owners]
        (+ (long n)
           (if (instance? LongHashSet owners)
             (long (.size ^LongHashSet owners))
             (if (instance? HashSet owners)
               (long (.size ^HashSet owners))
               1))))
      0 (.values ^HashMap seen))
    :else       (.size ^HashSet seen)))

(defn append-scalar-candidate!
  "Append one raw operand after eligibility and optional distinctness checks."
  [^FastList candidates seen e attr value vt]
  (when (or (nil? seen)
            (if (instance? HashMap seen)
              (distinct-scalar-entity! seen e attr)
              (.add ^HashSet seen [e attr])))
    (when candidates
      (.add candidates e)
      (.add candidates attr)
      (.add candidates value)
      (.add candidates vt))
    e))

(defn collect-scalar-candidates
  "Compile scalar source structure into owned correction operands. Entity and
  attribute policies are explicit so caller binding preserves its demand/ID
  checkpoints without maintaining a second source walker."
  ([forms map-form? map-entity map-ready? append!]
   (collect-scalar-candidates
     forms map-form? map-entity map-ready? append! nil))
  ([forms map-form? map-entity map-ready? append! capacity]
   (collect-scalar-candidates
     forms map-form? map-entity map-ready? append! capacity nil))
  ([forms map-form? map-entity map-ready? append! capacity seen]
   (let [candidates (FastList. (int
                                 (or capacity
                                     (* 4 (if (and (counted? forms)
                                                   (instance? Collection forms))
                                            (long (.size ^Collection forms))
                                            0)))))
         forms      (seq forms)]
     (when forms
       (loop [es   forms
              seen seen]
         (if es
           (let [form (first es)]
             (cond
               (and (map-form? form)
                    (nil? (meta form))
                    (> (count form) 1))
               (when-let [e (map-entity (:db/id form))]
                 (let [remaining (next es)
                       ;; One map already has distinct attribute keys.
                       seen      (or seen (when remaining (HashSet.)))]
                   (when (and
                           (map-ready? e)
                           (reduce-kv
                             (fn [_ attr value]
                               (if (or
                                     (identical? attr :db/id)
                                     (and
                                       (keyword? attr)
                                       (pos? (count (name attr)))
                                       (not (plan/reverse-ref-attr? attr))
                                       (append!
                                         candidates seen e attr value true)))
                                 true
                                 (reduced false)))
                             true form))
                     (recur remaining seen))))

               (and (sequential? form)
                    (nil? (meta form))
                    (= 4 (count form))
                    (identical? :db/add (nth form 0)))
               (let [remaining        (next es)
                     [_ e attr value] form]
                 (when-let [eid (append! candidates seen e attr value false)]
                   (recur remaining (or seen
                                        (when remaining
                                          (doto (HashSet.)
                                            (.add [eid attr])))))))

               :else nil))
           candidates))))))

(def ^:const scalar-entity-read-min-attrs 8)

(defn prepare-scalar-entity-read
  [store-schema attributes]
  ;; Four-attribute projections cost more CPU on Linux. Keep narrow rows on
  ;; point reads and sort only the physical projection.
  (when (>= (count attributes) scalar-entity-read-min-attrs)
    (let [names (sort-by #(:db/aid (store-schema %)) attributes)]
      (ScalarEntityRead.
        (object-array names)
        (long-array (map #(:db/aid (store-schema %)) names))
        nil))))

(defn scalar-update-entity-reads
  ([store-schema entries]
   (scalar-update-entity-reads store-schema entries 0))
  ([store-schema entries entry-offset]
   (when (>= (count entries) scalar-entity-read-min-attrs)
     (let [widths (java.util.HashMap.)]
       (doseq [entry entries]
         (let [eid (nth entry entry-offset)]
           (.put widths eid (inc (long (or (.get widths eid) 0))))))
       ;; Count first: narrow entities need neither grouped entries nor an
       ;; attribute collection. Keep nil when all reads can use point seeks.
       (when-let [attributes
                  (reduce
                    (fn [attributes ^java.util.Map$Entry entry]
                      (let [width (long (.getValue entry))]
                        (if (>= width scalar-entity-read-min-attrs)
                          (assoc attributes (.getKey entry)
                                 (HashMap. (int width)))
                          attributes)))
                    nil (.entrySet widths))]
         (reduce (fn [i entry]
                   (when-let [^HashMap slots (get attributes
                                                  (nth entry entry-offset))]
                     (.put slots (nth entry (inc (long entry-offset))) i))
                   (inc (long i)))
                 0 entries)
         ;; Entity order and operand slots may differ even when the physical
         ;; read is identical. Sort the projection only once per attribute set.
         (reduce-kv
           (fn [layouts names group]
             (if-let [^ScalarEntityRead layout (prepare-scalar-entity-read
                                                 store-schema names)]
               (let [^objects names (.-names layout)
                     aids           (.-aids layout)
                     width          (alength names)]
                 (reduce (fn [layouts [eid ^HashMap slots]]
                           (let [positions (int-array width)]
                             (dotimes [j width]
                               (aset positions j
                                     (int (.get slots (aget names j)))))
                             (assoc layouts eid
                                    (ScalarEntityRead. names aids positions))))
                         layouts group))
               layouts))
           nil (group-by (fn [[_ ^HashMap slots]] (.keySet slots))
                         attributes)))))))

(defn scalar-operations-shape
  [forms]
  ;; Two repeated E/A operations belong to the ordered rule.
  (when-not (and (= 2 (count forms))
                 (let [a    (nth forms 0)
                       b    (nth forms 1)
                       attr (nth a 2)]
                   (and (keyword? attr)
                        (identical? attr (nth b 2))
                        (== (long (nth a 1)) (long (nth b 1))))))
    :scalar-operations))

(defn literal-scalar-shape
  "Recognize inert materialized literal forms without schema reads or scratch.
  The caller may carry this structural proof into compile-tx."
  [forms]
  (when (and (identical? clojure.lang.PersistentVector (class forms))
             (nil? (meta forms))
             (pos? (count forms)))
    (loop [i           0
           operations? true]
      (if (< i (count forms))
        (let [form (nth forms i)]
          (when (or (and (identical? clojure.lang.PersistentVector (class form))
                         (nil? (meta form))
                         (= 4 (count form))
                         (identical? :db/add (nth form 0))
                         (positive-literal-id? (nth form 1)))
                    (and (plan/plain-map? form)
                         (nil? (meta form))
                         (> (count form) 1)
                         (positive-literal-id? (:db/id form))))
            (recur (unchecked-inc i) (and operations?
                                          (not (map? form))))))
        (if operations?
          (scalar-operations-shape forms)
          :scalar)))))

(defn- canonical-scalar-alias?
  [ctx e]
  (or (keyword? e)
      (let [props (get (:schema ctx) (nth e 0))]
        (and (#{:db.unique/identity :db.unique/value} (:db/unique props))
             (contains? ordinary-unique-types (:db/valueType props))
             (canonical-scalar-value? (:validate-data? (:opts ctx))
                                      (:db/valueType props) (nth e 1))))))

(defn- alias-value-info
  "Share scalar eligibility and the independent tuple proof. Entity binding
  stays symbolic, and unsupported values cannot invoke callbacks here."
  [store-schema tuple-source-attrs ^HashMap infos attr value]
  (or (literal-scalar-info store-schema tuple-source-attrs attr value true
                           infos)
      (when (and (keyword? attr)
                 (pos? (count (name attr))))
        (let [^AttrInfo info (attribute-info!
                               infos store-schema tuple-source-attrs attr)]
          (when (and (.-independent-tuple? info)
                     (mixed-tuple-ready? info value))
            info)))))

(defn scalar-entity-operand
  [ctx e aliases?]
  (cond
    (positive-literal-id? e)              (if (instance? Long e)
                                            e
                                            (long e))
    (and aliases?
         (literal-scalar-alias? e)
         (canonical-scalar-alias? ctx e)) e))

(defn- scalar-entry-plan
  [ctx forms e attr value raw-operations? aliases?]
  (cond
    aliases?        (plan/->TxPlan ctx :scalar-aliases [[e attr value]] nil)
    raw-operations? (plan/->TxPlan ctx :scalar-operations forms nil)
    :else           (plan/->TxPlan ctx :scalar [[e attr value]] nil)))

(defn- scalar-operand-info
  [schema sources infos attr value references? aliases?]
  (if aliases?
    (alias-value-info schema sources infos attr value)
    (literal-scalar-info schema sources attr value references? infos)))

(defn- runtime-scalar-info
  "Prove runtime attribute eligibility without correcting a value. Leave opaque
  reference numbers and symbolic entities to the binding checkpoint."
  [schema sources infos attr value aliases? binding]
  (when binding
    (let [^AttrInfo info (when (and (not aliases?)
                                    (keyword? attr)
                                    (pos? (count (name attr))))
                           (attribute-info! infos schema sources attr))]
      (cond
        (or (nil? info)
            (and (identical? :db.type/ref (.-value-type info))
                 (not (inert-scalar-value? value))))
        (do (vreset! binding :source) nil)

        (scalar-value-info info value false)
        (do (vreset! binding :runtime) info)

        :else
        (do (vreset! binding :ineligible) nil)))))

(defn- singleton-candidates
  [e attr value vt]
  (doto (FastList. 4)
    (.add e) (.add attr) (.add value) (.add (or vt :data))))

(defn- compile-one-scalar
  [ctx forms raw-e attr value operation? allow-references? allow-coercion?
   aliases? binding]
  (when-let [e (scalar-entity-operand ctx raw-e aliases?)]
    (let [schema  (:schema ctx)
          sources (:db/attrTuples (:rschema ctx))
          infos   (when aliases? (HashMap.))]
      (if-let [^AttrInfo info (scalar-operand-info
                                schema sources infos attr value
                                allow-references? aliases?)]
        (let [vt         (.-value-type info)
              validate?  (:validate-data? (:opts ctx))
              conversion (when-not (and aliases?
                                        (identical? :db.type/tuple vt))
                           (value-conversion validate? vt value
                                             (when-not aliases? :scalar)))]
          (cond
            (nil? conversion)
            (scalar-entry-plan
              ctx forms e attr value
              (and operation?
                   (instance? Long raw-e)) aliases?)

            (identical? validation-decline conversion)
            (do
              (when binding
                (vreset! binding (singleton-candidates e attr value vt)))
              {:outcome :needs-writer :ctx ctx :input forms})

            :else
            (let [corrected (if allow-coercion?
                              (apply-conversion validate? conversion value)
                              operand-decline)]
              (if (identical? operand-decline corrected)
                (when (and binding
                           (not aliases?))
                  (vreset! binding (singleton-candidates e attr value vt))
                  nil)
                (scalar-entry-plan ctx forms e attr corrected false
                                   aliases?)))))
        (when-let [^AttrInfo info (runtime-scalar-info
                                    schema sources infos attr value
                                    aliases? binding)]
          (vreset!
            binding (singleton-candidates e attr value (.-value-type info)))
          nil)))))

(defn- correct-scalar-prefix!
  "Return the offset of the first declined conversion, or the end of the
  buffer."
  ^long [^FastList candidates correct-value]
  (loop [index 0]
    (if (< index (.size candidates))
      (if-let [vt (.get candidates (+ index 3))]
        (let [value (correct-value vt (.get candidates (+ index 2)))]
          (if (identical? operand-decline value)
            index
            (do (.set candidates (+ index 2) value)
                (recur (+ index 4)))))
        (recur (+ index 4)))
      index)))

(defn correct-scalar-candidates!
  "Lower saved conversion instructions in owned scratch. Nil instructions
  preserve values. The explicit decline marker is distinct from nil and false."
  [^FastList candidates correct-value]
  (when (= (.size candidates) (correct-scalar-prefix! candidates correct-value))
    true))

(defn- correct-literal-candidates!
  [^FastList candidates validate? binding]
  (let [end (correct-scalar-prefix!
              candidates #(apply-conversion validate? %1 %2))]
    (if (= end (.size candidates))
      true
      (when binding
        ;; The prefix is already corrected. Resume from the failed instruction
        ;; after checking the allocation floor at the binding checkpoint.
        (loop [i 3]
          (when (< i end)
            (.set candidates i nil)
            (recur (+ i 4))))
        (vreset! binding candidates)
        nil))))

(defn- materialize-scalar-prefix!
  "Copy a proven canonical prefix only when later operands need lowering.
  Eligibility and distinctness were already checked; no value work is repeated."
  [^FastList candidates forms n]
  (dotimes [i n]
    (let [form (nth forms i)]
      (.add candidates (nth form 1))
      (.add candidates (nth form 2))
      (.add candidates (nth form 3))
      (.add candidates nil))))

(defn- collect-explicit-candidates
  "Feed explicit additions directly to the scalar binder. Stamps stay in the
  original materialized forms until final projection, without a side buffer."
  [forms append!]
  (let [candidates (FastList. (int (* 4 (count forms))))
        seen       (when (> (count forms) 1) (HashMap.))]
    (when (reduce
            (fn [_ form]
              (if (cond
                    (identical? Datom (class form))
                    (and (d/datom-added form)
                         (append! candidates seen (.-e ^Datom form)
                                  (.-a ^Datom form) (.-v ^Datom form) false))
                    (plan/plain-map? form)
                    (and (> (count form) 1)
                         (reduce-kv
                           (fn [_ attr value]
                             (if (or (identical? attr :db/id)
                                     (append! candidates seen (:db/id form)
                                              attr value false))
                               true (reduced false)))
                           true form))
                    (and (sequential? form)
                         (<= 4 (count form) 5)
                         (identical? :db/add (nth form 0))
                         (or (= 4 (count form)) (nil? (nth form 4))
                             (positive-literal-id? (nth form 4))))
                    (append! candidates seen (nth form 1) (nth form 2)
                             (nth form 3) false))
                true (reduced false)))
            true forms)
      (when-not (.isEmpty candidates) candidates))))

(defn- explicit-candidate-entries
  "Project corrected operands with their source stamps and annotations. Map
  widths align the streams; eligibility and values are never analyzed again."
  [^FastList candidates forms refs rebuild-reference-vectors?]
  (loop [offset       0
         source-index 0
         remaining    0
         form         nil
         entries      (transient [])]
    (if (< offset (.size candidates))
      (let [same-source? (pos? remaining)
            form         (if same-source? form (nth forms source-index))
            source-index (if same-source? source-index (inc source-index))
            remaining    (if same-source?
                           remaining
                           (if (map? form) (dec (count form)) 1))
            e            (.get candidates offset)
            attr         (.get candidates (+ offset 1))
            value        (.get candidates (+ offset 2))
            rebuild?     (and rebuild-reference-vectors?
                              (contains? refs attr))
            tx           (cond
                           (identical? Datom (class form)) (d/datom-tx form)
                           (map? form)                     nil
                           (not rebuild?)
                           (when-some [tx (nth form 4 nil)] (long tx)))
            annotations  (when (and (not (map? form))
                                    (not (identical? Datom (class form)))
                                    (not rebuild?)) (meta form))]
        (recur (+ offset 4) source-index (dec remaining) form
               (conj! entries (if annotations
                                [e attr value tx annotations]
                                [e attr value tx]))))
      (persistent! entries))))

(defn compile-scalar-plan
  "Bind each source operand once. When admission supplies a binding cell, record
  either a structural decline or the operands that still need runtime
  correction."
  ([ctx forms shape allow-references? allow-coercion? aliases?]
   (compile-scalar-plan
     ctx forms shape allow-references? allow-coercion? aliases? nil))
  ([ctx forms shape allow-references? allow-coercion? aliases?
    explicit-rebuild?]
   (compile-scalar-plan
     ctx forms shape allow-references? allow-coercion? aliases?
     explicit-rebuild?
     nil))
  ([ctx forms shape allow-references? allow-coercion? aliases? explicit-rebuild?
    infos]
   (compile-scalar-plan ctx forms shape allow-references? allow-coercion?
                        aliases? explicit-rebuild? infos nil))
  ([ctx forms shape allow-references? allow-coercion? aliases? explicit-rebuild?
    infos binding]
   (when (and (seq forms)
              (not (:auto-entity-time? (:opts ctx))))
     (let [n          (count forms)
           form       (nth forms 0)
           explicit?  (some? explicit-rebuild?)
           operation? (and (sequential? form)
                           (= 4 (count form))
                           (nil? (meta form))
                           (identical? :db/add (nth form 0)))]
       (cond
         (and (nil? explicit-rebuild?)
              (= n 1)
              operation?)
         (compile-one-scalar ctx forms (nth form 1) (nth form 2) (nth form 3)
                             (identical? shape :scalar-operations)
                             allow-references? allow-coercion? aliases? binding)
         (and (nil? explicit-rebuild?)
              (= n 1)
              (plan/plain-map? form)
              (nil? (meta form))
              (= 2 (count form)))
         (let [^Iterator keys (.keyIterator ^clojure.lang.IMapIterable form)
               first-key      (.next keys)
               attr           (if (identical? :db/id first-key)
                                (.next keys)
                                first-key)]
           (compile-one-scalar
             ctx forms (:db/id form) attr (get form attr) false
             allow-references? allow-coercion? aliases? binding))
         :else
         (let [schema             (:schema ctx)
               sources            (:db/attrTuples (:rschema ctx))
               validate?          (:validate-data? (:opts ctx))
               ^HashMap infos     (or infos (HashMap.))
               canonical?         (volatile! true)
               rejected?          (volatile! false)
               coercible?         (volatile! true)
               first-attr
               (cond
                 operation?                            (nth form 2)
                 (and explicit?
                      (identical? Datom (class form))) (.-a ^Datom form)
                 (and explicit?
                      (sequential? form))    (nth form 2 nil))
               uniform-attr?
               (volatile!
                 (boolean (and first-attr
                               (or explicit? (not aliases?)))))
               resolved-entities? (when explicit? (volatile! true))
               raw-operations?
               (volatile! (and (not aliases?)
                               (identical? shape :scalar-operations)))
               append!
               (fn [candidates seen raw-e attr value map-form?]
                 (let [retained? (and @canonical?
                                      @raw-operations?)]
                   (when (and @uniform-attr?
                              (not (identical? attr first-attr)))
                     (vreset! uniform-attr? false))
                   (when (and @raw-operations?
                              (or map-form?
                                  (not (instance? Long raw-e))))
                     (vreset! raw-operations? false))
                   (when-let [e (if map-form?
                                  raw-e
                                  (scalar-entity-operand ctx raw-e aliases?))]
                     (when (and resolved-entities?
                                @resolved-entities?
                                (not (instance? Long e)))
                       (vreset! resolved-entities? false))
                     (let [pure (scalar-operand-info
                                  schema sources infos attr value
                                  allow-references? aliases?)]
                       (when-let [^AttrInfo info
                                  (or pure
                                      (runtime-scalar-info
                                        schema sources infos
                                        attr value aliases? binding))]
                         (let [vt     (.-value-type info)
                               conversion
                               (cond
                                 (not pure) operand-decline
                                 (and aliases?
                                      (identical? :db.type/tuple vt))
                                 nil
                                 :else (value-conversion
                                         validate? vt value
                                         (when-not aliases? :scalar)))
                               ready? (nil? conversion)]
                           (when-not ready?
                             (when @canonical? (vreset! canonical? false))
                             (when (identical? validation-decline conversion)
                               (vreset! rejected? true))
                             (when (or (identical? operand-decline conversion)
                                       (identical? validation-decline
                                                   conversion))
                               (vreset! coercible? false)))
                           (let [retain? (and @canonical?
                                              @raw-operations?)]
                             (when (and retained?
                                        (not retain?))
                               (materialize-scalar-prefix!
                                 candidates forms
                                 (scalar-distinct-count seen)))
                             (or (append-scalar-candidate!
                                   (when-not retain? candidates)
                                   seen e attr value
                                   (when-not ready? (or vt :data)))
                                 (when binding
                                   (vreset! binding :duplicate)
                                   nil)))))))))]
           (when-let [candidates
                      (if explicit?
                        (collect-explicit-candidates forms append!)
                        (collect-scalar-candidates
                          forms plan/plain-map?
                          #(scalar-entity-operand ctx % aliases?)
                          (constantly true) append! (when @raw-operations? 0)
                          (when (and (not aliases?)
                                     (> n 1)) (HashMap.))))]
             (cond
               (and @rejected?
                    (not (and binding
                              (identical? :runtime @binding))))
               (do
                 (when binding (vreset! binding candidates))
                 {:outcome :needs-writer :ctx ctx :input forms})
               (and (not @canonical?)
                    (not (and allow-coercion?
                              @coercible?)))
               (do
                 (when (and binding
                            (not aliases?))
                   (vreset! binding candidates))
                 nil)
               :else
               (when (or @canonical?
                         (correct-literal-candidates!
                           candidates validate? (when-not aliases? binding)))
                 (if (and @canonical?
                          @raw-operations?)
                   (plan/->TxPlan
                     ctx :scalar-operations forms
                     ;; Distinct E/A plus one attribute implies one
                     ;; operand per entity, so no wide read is useful.
                     (when-not @uniform-attr?
                       (scalar-update-entity-reads
                         #(.-props ^AttrInfo (.get infos %)) forms 1)))
                   (let [entries
                         (if explicit?
                           (explicit-candidate-entries
                             candidates forms
                             (:db.type/ref (:rschema ctx)) explicit-rebuild?)
                           (plan/scalar-candidate-entries candidates))
                         bind-aliases?
                         (and aliases?
                              (not (and resolved-entities?
                                        @resolved-entities?)))]
                     (plan/->TxPlan
                       ctx (if bind-aliases? :scalar-aliases :scalar) entries
                       (when-not (or bind-aliases? @uniform-attr?)
                         (scalar-update-entity-reads
                           #(.-props ^AttrInfo (.get infos %))
                           entries))))))))))))))

(defn compile-scalar-region
  "Compile the protected literal scalar region using the shared operand
  builder."
  ([ctx forms] (compile-scalar-region ctx forms (literal-scalar-shape forms)))
  ([ctx forms shape] (compile-scalar-region ctx forms shape false))
  ([ctx forms shape allow-references?]
   (when (#{:scalar :scalar-operations} shape)
     (compile-scalar-plan ctx forms shape allow-references? false false))))

(defn compile-explicit-additions
  "Normalize materialized additions directly into independent scalar operands.
  Reference preprocessing can discard vector stamps/annotations; Datoms retain
  theirs. Correction still follows complete eligibility and distinctness."
  [ctx forms infos]
  (let [ordinary
        (when (ordinary-analysis-enabled? ctx)
          (reduce (fn [_ form]
                    (let [result (classify-ordinary-form ctx infos form)]
                      (if (identical? :ordinary result) result
                        (reduced result))))
                  :ordinary forms))
        rebuild-reference-vectors? (not (identical? :ordinary ordinary))
        prepared
        (compile-scalar-plan
          ctx forms :scalar-aliases true true true
          rebuild-reference-vectors? infos)]
    (if (instance? datalevin.db.tx.plan.TxPlan prepared)
      (assoc prepared :explicit-tx? true)
      (when (identical? :dynamic-non-ordinary ordinary) ordinary))))
