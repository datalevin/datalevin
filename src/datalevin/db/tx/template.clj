;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.template
  "Immutable parameterized write programs and pure, execution-local binding."
  (:require
   [datalevin.db.tx.compile.mixed :as mixed]
   [datalevin.db.tx.compile.ordered :as ordered]
   [datalevin.db.tx.compile.prepared :as rows]
   [datalevin.db.tx.compile.scalar :as scalar]
   [datalevin.db.tx.compile.shared :as shared]
   [datalevin.db.tx.compile.upsert :as upsert]
   [datalevin.db.tx.plan :as plan]
   [datalevin.prepare :as coreprep]
   [datalevin.prepared :as prepared])
  (:import
   [datalevin.db.tx.plan AttrInfo BlindSource BoundMap BoundOperation
    MixedInsert
    ScalarMapRows ScalarSequence TxParam WriteOp]
   [java.util ArrayList HashMap HashSet LinkedHashSet]
   [org.eclipse.collections.api.block.procedure.primitive LongIntProcedure]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongIntHashMap]))

(defn parameter [key]
  (when-not (keyword? key)
    (throw (ex-info "Transaction parameter names must be keywords"
                    {:error :prepared/parameter-name})))
  (TxParam. key))

(defn compatible?
  [captured current]
  (plan/current? captured (:schema current) (:opts current)))

(defn- literal-vector?
  [value]
  (or (identical? clojure.lang.PersistentVector (class value))
      (identical? clojure.lang.APersistentVector$SubVector (class value))))

(defn- literal-list?
  [value]
  (or (identical? clojure.lang.PersistentList (class value))
      (identical? clojure.lang.PersistentList$EmptyList (class value))))

(defn- metadata-literal?
  "Inspect eager literal data only, including metadata on nested literals."
  [value]
  (cond
    (nil? value) true
    (plan/plain-map? value)
    (and (metadata-literal? (meta value))
         (reduce-kv
           (fn [_ key child]
             (if (and (metadata-literal? key)
                      (metadata-literal? child))
               true (reduced false)))
           true value))
    (or (literal-vector? value) (literal-list? value)
        (identical? clojure.lang.PersistentHashSet (class value)))
    (and (metadata-literal? (meta value))
         (every? metadata-literal? value))
    (rows/prepared-literal? value)
    (or (not (identical? clojure.lang.Symbol (class value)))
        (metadata-literal? (meta value)))
    :else        false))

(defn validate-definition-metadata!
  "Metadata is sealed literal data, never a parameter substitution site."
  [metadata]
  (when-not (metadata-literal? metadata)
    (throw
      (ex-info (clojure.core/str
                 "Prepared definition metadata cannot contain parameters, "
                 "lazy sequences or host objects")
               {:error :prepared/metadata})))
  metadata)

(declare substitution)

(defn- substitutions
  [value parameters]
  (validate-definition-metadata! (meta value))
  (if (plan/plain-map? value)
    (do
      (when-not (every?
                  (fn [key]
                    (when (rows/prepared-literal? key)
                      (validate-definition-metadata! (meta key))
                      true)) (keys value))
        (throw
          (ex-info "Prepared definition map keys must be literal scalars"
                   {:error :prepared/definition-key})))
      (reduce-kv
        (fn [out key child]
          (if-let [run (substitution child parameters)]
            (assoc out key run) out))
        nil value))
    (loop [i   0
           out nil]
      (if (< i (count value))
        (recur (inc i) (if-let [run (substitution (nth value i) parameters)]
                         (assoc out i run) out))
        out))))

(defn- substitute [value children]
  (fn [input]
    (reduce-kv (fn [out key run] (assoc out key (run input))) value children)))

(defn- substitution
  "Return code only for parameterized subtrees. Literal leaves need neither
  nodes nor constant functions; the original container retains their identity."
  [value ^LinkedHashSet parameters]
  (cond
    (instance? TxParam value)
    (let [key (.-key ^TxParam value)]
      (.add parameters key)
      #(get % key))

    (or (identical? clojure.lang.PersistentHashSet (class value))
        (identical? clojure.lang.PersistentTreeSet (class value))
        (literal-list? value))
    (do
      (validate-definition-metadata! (meta value))
      (doseq [child value]
        (when (substitution child parameters)
          (throw
            (ex-info "Bind a parameterized set or list as one parameter value"
                     {:error :prepared/parameter-container}))))
      nil)

    (or (plan/plain-map? value) (literal-vector? value))
    (when-let [children (substitutions value parameters)]
      (substitute value children))

    :else
    (do
      (when (identical? clojure.lang.Symbol (class value))
        (validate-definition-metadata! (meta value)))
      nil)))

(defn- expression
  [value parameters]
  (let [runs  (substitutions value parameters)
        child (fn [key literal]
                {:run (or (get runs key) (constantly literal))})]
    {:run      (if runs (substitute value runs) (constantly value))
     ;; Only the operation root needs binders for each operand. Descendant
     ;; containers retain code solely along paths containing parameters.
     :children (if (plan/plain-map? value)
                 (reduce-kv
                   (fn [out key value] (assoc out key (child key value)))
                   {} value)
                 (mapv #(child % (nth value %)) (range (count value))))}))

(defn- fields-for
  "Retain a field's binder and proof when another family accepts the same
  attribute. Copy only fields whose eligibility proof actually changes."
  [ctx infos fields strategy]
  (reduce-kv
    (fn [out i [a value info]]
      (let [proof (rows/prepared-write-attribute ctx infos a strategy)]
        (if (identical? info proof)
          out
          (assoc out i [a value proof]))))
    fields fields))

(defn- compile-operation
  [ctx source infos capture-infos?]
  (let [source          (if (instance? WriteOp source) (:source source) source)

        _
        (when-not (or (plan/plain-map? source) (literal-vector? source))
          (throw
            (ex-info
              "A prepared transaction operation must be a map or vector"
              {:error :prepared/operation-shape})))

        parameters      (LinkedHashSet.)
        compiled        (expression source parameters)
        children        (:children compiled)
        map?            (plan/plain-map? source)
        add?            (and (vector? source)
                             (<= 4 (count source) 5)
                             (identical? :db/add (nth source 0)))
        cas?            (and (vector? source)
                             (= 5 (count source))
                             (#{:db.fn/cas :db/cas} (nth source 0)))
        retract?        (and (vector? source)
                             (<= 3 (count source) 4)
                             (identical? :db/retract (nth source 0)))
        clear?
        (and (vector? source)
             (= 3 (count source))
             (identical? :db.fn/retractAttribute (nth source 0)))
        ordered?        (or cas? retract? clear?)
        kind
        (cond
          map?     (if (or (not (contains? source :db/id))
                           (instance? TxParam (:db/id source))
                           (shared/literal-tempid-key (:db/id source)))
                     :blind
                     (if (or (shared/positive-literal-id? (:db/id source))
                             (vector? (:db/id source))) :scalar :dynamic))
          add?     :scalar
          ordered? :scalar-program
          :else    :dynamic)
        fields
        (cond
          map?     (mapv
                     (fn [[attr _]]
                       [attr (:run (get children attr))
                        (rows/prepared-write-attribute ctx infos attr kind)])
                     (remove #(identical? :db/id (key %)) source))
          add?     [[(nth source 2) (:run (nth children 3))
                     (rows/prepared-write-attribute
                       ctx infos (nth source 2) kind)]]
          ordered? [[(nth source 2)
                     (if cas? (:run (nth children 4)) (constantly nil))
                     (let [^AttrInfo info (rows/prepared-write-attribute
                                            ctx infos (nth source 2)
                                            :scalar-program)]
                       (when (and info
                                  (.-typed? info)) info))]]
          :else    [])
        mixed-form?
        (and (nil? (meta source))
             (or (and map?
                      (> (count source) (if (contains? source :db/id) 1 0)))
                 (and add?
                      (= 4 (count source)))))
        mixed-fields
        (when mixed-form? (fields-for ctx infos fields :mixed))
        mixed?
        (and mixed-form?
             (every? #(some? (nth % 2)) mixed-fields))
        program-fields
        (if (or map? add?) (fields-for ctx infos fields :scalar-program) fields)
        references?
        (some
          (fn [[_ _ ^AttrInfo info]]
            (and info
                 (identical? :db.type/ref (.-value-type info)))) program-fields)
        program?
        (and (or map? add? ordered?)
             (seq program-fields)
             (shared/prepared-write-metadata? (meta source))
             ;; Reference-add preprocessing can discard stamps and
             ;; annotations. Keep that checkpoint on the raw route.
             (or (not references?) (not add?)
                 (and (= 4 (count source))
                      (nil? (meta source))))
             (every? (fn [[_ _ ^AttrInfo info]] (and info
                                                     (.-typed? info)))
                     program-fields))
        ordered-definition
        (when (and
                (vector? source)
                (shared/prepared-write-metadata? (meta source))
                (case (nth source 0 nil)
                  :db/add                 (<= 4 (count source) 5)
                  :db/retract             (<= 3 (count source) 4)
                  (:db/cas :db.fn/cas)    (= 5 (count source))
                  :db.fn/retractAttribute (= 3 (count source))

                  (:db/retractEntity :db.fn/retractEntity) (= 2 (count source))
                  false))
          (when-let [definition (ordered/prepared-ordered-operation
                                  ctx infos (nth source 0) (nth source 2 nil))]
            (let [^AttrInfo info (:info definition)]
              (when (or (not add?)
                        (not (and
                               info
                               (identical? :db.type/ref (.-value-type info))))
                        (and (= 4 (count source))
                             (nil? (meta source))))
                (assoc definition :arity (count source)
                       :annotations (meta source)
                       :entity (:run (nth children 1))
                       :value (or (:run (nth children 3 nil))
                                  (constantly nil))
                       :extra (or (:run (nth children 4 nil))
                                  (constantly nil)))))))
        ordered-map-definition
        (when map? (ordered/prepared-ordered-map ctx infos source))
        kind
        (if (and (not= :dynamic kind)
                 (every? #(some? (nth % 2)) fields)
                 (shared/prepared-write-metadata? (meta source))) kind
          :dynamic)
        attribute-infos (when capture-infos? (into {} infos))]
    (plan/->WriteOp
      ctx source (:run compiled) (vec parameters) kind
      (if map? (or (:run (get children :db/id)) (constantly nil))
          (when (or add? ordered?) (:run (nth children 1))))
      fields (when (and add?
                        (= 5 (count source))) (:run (nth children 4)))
      (when (or add? cas?) (meta source))
      (cond cas? :cas retract? :retract clear? :clear :else :add)
      (when (or cas? retract?) (or (:run (nth children 3 nil))
                                   (constantly nil)))
      (boolean program?) program-fields (boolean references?)
      ordered-definition ordered-map-definition
      (when (or ordered-definition ordered-map-definition) attribute-infos)
      (boolean mixed?) mixed-fields attribute-infos)))

(defn prepare-operation
  "Compile immutable constants and schema proofs. Compatible operations retain
  their identity across programs; bound parameter values are never retained.
  Metadata is constant literal data and cannot contain parameter markers."
  [ctx source]
  (if (and (instance? WriteOp source)
           (compatible? (:ctx source) ctx))
    source
    (compile-operation ctx source (HashMap.) true)))

(defn- merge-operation-infos [operations field]
  ;; Shared operations often contribute the identical immutable map. Retain it
  ;; directly; all other cases use the ordinary map merge.
  (reduce (fn [out operation]
            (let [infos (field operation)]
              (cond (nil? infos) out
                    (nil? out) infos
                    (identical? out infos) out
                    :else (merge out infos)))) nil operations))

(defn- field-infos [operations field]
  (reduce
    (fn [out operation]
      (reduce (fn [out [attr _ info]] (if info (assoc out attr info) out))
              out (field operation)))
    {} operations))

(defn- late-upsert-layout
  [ctx operations]
  (let [extended? (boolean (seq (:db.type/tuple (:rschema ctx))))]
    (when (and (or extended?
                   (some #(or (:ordered-definition %)
                              (:upsert-many? (:ordered-map-definition %)))
                         operations))
               (every? (fn [{:keys [ordered-definition ordered-map-definition]}]
                         (if ordered-map-definition
                           (some? (:upsert-fields ordered-map-definition))
                           (and (:upsert-kind ordered-definition)
                                (= 4 (:arity ordered-definition))
                                (nil? (:annotations ordered-definition)))))
                       operations)
               ;; Private implicit IDs cannot be referenced by an earlier form.
               (some #(or (:upsert-identity? (:ordered-map-definition %))
                          (= :identity (:upsert-kind (:ordered-definition %))))
                     operations))
      {:extended? extended?})))

(defn- ordered-layout
  "Capture the instruction shape repeated by every bound row."
  [ctx operations]
  {:row-width (count operations)
   :late-upserts (late-upsert-layout ctx operations)
   :implicit-offsets
   (into [] (keep-indexed (fn [i op]
                            (when (:implicit? (:ordered-map-definition op)) i)))
         operations)
   :flat-upsert-identities
   (when (and (seq (:db.unique/identity (:rschema ctx)))
              (empty? (:db.type/tuple (:rschema ctx)))
              (every? :ordered-map-definition operations))
     (not-empty
       (set (for [{:keys [fields ordered-infos]} operations
                  [attr] fields
                  :let [^AttrInfo info (get ordered-infos attr)]
                  :when (identical? :db.unique/identity
                                    (:db/unique (.-props info)))]
              attr))))})

(defn- fixed-scalar-layout [operations infos batch?]
  (when (and (not batch?)
             (every?
               (fn [op]
                 (let [source (:source op)]
                   (shared/positive-literal-id?
                     (if (map? source)
                       (:db/id source)
                       (nth source 1 nil)))))
               operations))
    (let [entries  (into []
                         (mapcat
                           (fn [op]
                             (let [source (:source op)
                                   e      (long (if (map? source)
                                                  (:db/id source)
                                                  (nth source 1)))]
                               (map (fn [[a]] [e a nil]) (:fields op)))))
                         operations)
          sequence (plan/scalar-sequence entries)]
      {:sequence-layout sequence
       :dependent?      (< (.-slot-count ^ScalarSequence sequence)
                           (count entries))
       :entity-reads    (scalar/scalar-update-entity-reads
                          #(.-props ^AttrInfo (get infos %)) entries)})))

(defn prepare-template
  "Compose immutable operations. A batch repeats this program for every input
  row; its length is independent of the number of execution rows."
  [ctx operations {:keys [batch?]}]
  (when-not (and (literal-vector? operations)
                 (seq operations))
    (throw
      (ex-info "A prepared transaction requires a nonempty operation vector"
               {:error :prepared/program-shape})))
  (let [metadata   (validate-definition-metadata! (meta operations))
        parameters (LinkedHashSet.)
        scratch    (volatile! nil)
        operations
        (if (= 1 (count operations))
          (let [operation (prepare-operation ctx (nth operations 0))]
            (.addAll parameters ^java.util.Collection (:params operation))
            [operation])
          (mapv
            (fn [operation]
              (let [operation (if (and (instance? WriteOp operation)
                                       (compatible? (:ctx operation) ctx))
                                operation
                                (compile-operation
                                  ctx operation
                                  (or @scratch (vreset! scratch (HashMap.)))
                                  false))]
                (.addAll parameters ^java.util.Collection (:params operation))
                operation)) operations))
        operations
        (if-let [table @scratch]
          (let [infos (into {} table)]
            (mapv
              (fn [operation]
                (if (nil? (:mixed-infos operation))
                  (assoc operation :mixed-infos infos
                         :ordered-infos
                         (when (or (:ordered-definition operation)
                                   (:ordered-map-definition operation))
                           infos))
                  operation))
              operations))
          operations)
        kinds      (set (map :kind operations))
        mixed?
        (and (nil? metadata)
             (every? :mixed? operations)
             (or (some
                   (fn [{:keys [source]}]
                     (and (map? source)
                          (or (not (contains? source :db/id))
                              (instance? TxParam (:db/id source))
                              (shared/literal-tempid-key (:db/id source)))))
                   operations)
                 (some
                   (fn [op]
                     (some
                       #(identical? :db.type/tuple
                                    (.-value-type ^AttrInfo (nth % 2)))
                       (:mixed-fields op)))
                   operations)))
        extended?
        (and mixed?
             (some
               (fn [op] (some #(#{:db.type/ref :db.type/tuple}
                                (.-value-type ^AttrInfo (nth % 2)))
                             (:mixed-fields op)))
               operations))
        strategy
        (cond
          (and (nil? metadata)
               (contains? kinds :scalar-program)
               (every? :program? operations))
          :scalar-program

          (and (nil? metadata)
               (not mixed?)
               (some :references? operations)
               (every? :program? operations))
          :scalar-program

          (and (= 1 (count kinds))
               (nil? metadata)
               (not (contains? kinds :dynamic))
               (not extended?))
          (first kinds)
          mixed? :mixed
          (and (nil? metadata)
               (every?
                 #(or (:ordered-definition %)
                      (:ordered-map-definition %))
                 operations))
          :ordered-program
          :else  :dynamic)
        infos
        (field-infos
          operations (if (= :scalar-program strategy) :program-fields :fields))
        fixed
        (when (#{:scalar :scalar-program} strategy)
          (fixed-scalar-layout operations infos batch?))
        ordered-blind-fallback?
        (and (= :blind strategy)
             (every? :ordered-map-definition operations)
             (some #(and (instance? AttrInfo %)
                         (:db/unique (.-props ^AttrInfo %)))
                   (vals infos)))
        blind-layouts
        (when (= :blind strategy)
          (mapv #(rows/canonical-blind-layout ctx (:fields %))
                operations))]
    (cond-> (plan/->WriteTemplate
              ctx operations (vec parameters) (boolean batch?) strategy
              (boolean (some #(or (:tx %) (:annotations %)) operations))
              metadata infos fixed
              (when (= :scalar-program strategy)
                (into #{}
                      (keep (fn [[a ^AttrInfo info]]
                              (when (identical? :db.type/ref
                                                (.-value-type info))
                                a)))
                      infos))
              (when mixed? (merge-operation-infos operations :mixed-infos))
              (merge-operation-infos operations :ordered-infos)
              ordered-blind-fallback?
              (= 1 (count infos))
              (boolean
                (some #(identical? :db.unique/identity
                                   (:db/unique (.-props ^AttrInfo %)))
                      (vals infos)))
              (every? #(.-fuse-blind? ^AttrInfo %) (vals infos)))
      (or (= :ordered-program strategy) ordered-blind-fallback?)
      (assoc :ordered-layout (ordered-layout ctx operations))
      (= :scalar strategy)
      (assoc :typed-scalar? (every? #(.-typed? ^AttrInfo %) (vals infos)))
      (and (seq blind-layouts)
           (every? some? blind-layouts))
      (assoc ::direct-blind-layout
             {:inline? (and (= 1 (count operations))
                            (:inline? (first blind-layouts)))
              :upsert-columns (:upsert-columns (first blind-layouts))
              :fields (mapv :fields blind-layouts)
              :identity-attrs (when (every? :identity-attr blind-layouts)
                                (mapv :identity-attr blind-layouts))
              :entity-reads (if (some :entity-read blind-layouts)
                              (mapv :entity-read blind-layouts) [])}))))

(defn input-rows
  "Validate only parameter structure. Values, including lazy/host objects,
  remain untouched until the normal admission and correction checkpoint."
  [template input]
  (let [rows (if (:batch? template) input [input])]
    (when-not (vector? rows)
      (throw
        (ex-info
          "Prepared transaction batches require a vector of parameter maps"
          {:error :prepared/input-shape})))
    (doseq [row rows]
      (when-not (plan/plain-map? row)
        (throw
          (ex-info
            "Prepared transaction inputs require plain parameter maps"
            {:error :prepared/input-shape})))
      (doseq [key (:params template)]
        (when-not (contains? row key)
          (throw
            (ex-info
              "Missing prepared transaction parameter"
              {:error :prepared/missing-parameter :parameter key})))))
    rows))

(defn materialize
  "Instantiate original forms only for ordinary execution or a writer
  rejection."
  [template rows]
  (with-meta
    (into []
          (mapcat (fn [row] (map #((:expression %) row)
                                 (:operations template))))
          rows)
    (:metadata template)))

(defn request-input
  [template rows]
  (plan/->PreparedTxInput (delay (materialize template rows))))

(defn- bindings
  [template rows append!]
  (reduce (fn [_ row]
            (if (reduce (fn [_ op] (if (append! op row) true (reduced false)))
                        true (:operations template))
              true (reduced false)))
          true rows))

(defn- bind-blind
  [template rows]
  (if-let [layout (::direct-blind-layout template)]
    (if (= 1 (count (:operations template)))
      (rows/bind-flat-blind-rows template rows layout nil)
      (rows/bind-prepared-blind-rows template rows layout))
    (let [ctx     (:ctx template)
          sources (FastList.)
          seen    (HashSet.)
          infos   (HashMap. ^java.util.Map (:infos template))]
      (when (bindings
              template rows
              (fn [op row]
                (let [e         ((:entity op) row)
                      explicit? (contains? (:source op) :db/id)
                      attrs     (FastList.)]
                  (and (or (not explicit?)
                           (when-let [key (shared/literal-tempid-key e)]
                             (.add seen key)))
                       (reduce
                         (fn [_ [a value ^AttrInfo info]]
                           (if (rows/append-prepared-blind!
                                 ctx attrs info a (value row))
                             true
                             (reduced false)))
                         true (:fields op))
                       (do
                         (.add sources (BlindSource. (if explicit?
                                                       {:db/id e}
                                                       {}) attrs))
                         true)))))
        (rows/finish-prepared-blind
          ctx sources infos (:identity? template) (:fuse? template))))))

(defn- bind-mixed
  [template rows]
  (let [ctx          (:ctx template)
        infos        (HashMap. ^java.util.Map (:mixed-infos template))
        entries      (ArrayList.)
        tempids      (HashSet.)
        updates      (HashSet.)
        corrections? (volatile! false)
        inserts?     (volatile! false)
        required-eid (long-array 1)
        typed?       (volatile! true)]
    (when (and (not (:auto-entity-time? (:opts ctx)))
               (bindings
                 template rows
                 (fn [op row]
                   (let [e      ((:entity op) row)
                         fields (:mixed-fields op)]
                     (if (shared/positive-literal-id? e)
                       (let [e (long e)]
                         (when (reduce
                                 (fn [_ [a value _]]
                                   (if-let [^AttrInfo info
                                            (mixed/append-mixed-update!
                                              ctx infos updates entries
                                              e a (value row) corrections?)]
                                     (do
                                       (when-not (.-typed? info)
                                         (vreset! typed? false))
                                       true)
                                     (reduced false)))
                                 true fields)
                           (aset required-eid 0 (max (aget required-eid 0) e))
                           true))
                       (when (and
                               (map? (:source op))
                               (or
                                 (not (contains? (:source op) :db/id))
                                 (when-let [key (shared/literal-tempid-key e)]
                                   (.add tempids key))))
                         (let [attrs (object-array (* 3 (count fields)))]
                           (dotimes [i (count fields)]
                             (let [[a value info] (nth fields i)
                                   offset         (* 3 i)]
                               (aset attrs offset a)
                               (aset attrs (inc offset) (value row))
                               (aset attrs (+ offset 2) info)))
                           (when (mixed/mixed-insert-values-ready?
                                   ctx attrs tempids corrections?)
                             (.add entries (MixedInsert. e attrs))
                             (vreset! inserts? true) true))))))))
      (mixed/finish-mixed-plan
        ctx infos updates entries corrections? @inserts? (aget required-eid 0)
        @typed?))))

(defn- bind-scalar-program
  "Bind ordered scalar operations without creating source forms. Match values
  remain uncorrected; only fully proven addition operands enter correction."
  [template rows]
  (let [ctx          (:ctx template)
        candidates   (FastList.)
        entries      (volatile! (transient []))
        required-eid (long-array 1)
        aliases?     (volatile! false)
        resolve?     (volatile! false)]
    (when (and
            (not (:auto-entity-time? (:opts ctx)))
            (bindings
              template rows
              (fn [op row]
                (let [raw-e     ((:entity op) row)
                      e         (rows/prepared-program-entity ctx raw-e)
                      opcode    (:opcode op)
                      raw-match (when-let [f (:match op)] (f row))
                      tx        (when-let [f (:tx op)] (f row))]
                  (when e
                    (if (instance? Long e)
                      (aset required-eid 0
                            (max (aget required-eid 0) (.longValue ^Long e)))
                      (do (vreset! aliases? true) (vreset! resolve? true))))
                  (and e
                       (not (and (map? (:source op))
                                 (keyword? raw-e)))
                       (or (nil? tx) (shared/positive-literal-id? tx))
                       (reduce
                         (fn [_ [attr value info]]
                           (let [offset    (.size candidates)
                                 reference?
                                 (identical? :db.type/ref
                                             (.-value-type ^AttrInfo info))
                                 raw-value (when (#{:add :cas} opcode)
                                             (value row))
                                 match
                                 (if reference?
                                   (when (some? raw-match)
                                     (rows/prepared-program-reference
                                       ctx raw-match))
                                   raw-match)
                                 new-value
                                 (when reference?
                                   (rows/prepared-program-reference
                                     ctx raw-value))]
                             (if (and
                                   (if reference?
                                     (if (= :cas opcode)
                                       (some? match)
                                       (or (nil? raw-match) (some? match)))
                                     (rows/prepared-scalar-match?
                                       ctx info match (= :cas opcode)))
                                   (or (#{:retract :clear} opcode)
                                       (if reference?
                                         new-value
                                         (rows/append-prepared-scalar!
                                           ctx info candidates nil e attr
                                           raw-value))))
                               (do
                                 (when (and reference?
                                            (some #(and (some? %)
                                                        (not
                                                          (instance? Long %)))
                                                  [match new-value]))
                                   (vreset! resolve? true))
                                 (vswap! entries conj!
                                         [e attr opcode match
                                          (if reference? new-value offset)
                                          (some-> tx long) (:annotations op)
                                          (if reference? new-value raw-value)])
                                 true)
                               (reduced false))))
                         true (:program-fields op))))))
            (rows/correct-prepared-scalars! ctx candidates))
      (let [reference-attrs (:reference-attrs template)
            entries
            (mapv
              (fn [[e a opcode match operand tx annotations raw-value]]
                [e a opcode match
                 (when-not (#{:retract :clear} opcode)
                   (if (contains? reference-attrs a)
                     operand
                     (.get candidates (+ (long operand) 2))))
                 tx annotations raw-value])
              (persistent! @entries))
            ^ScalarSequence fixed
            (get-in template [:fixed-layout :sequence-layout])
            operands
            (cond
              @aliases? (ScalarSequence. entries nil 0)
              fixed     (ScalarSequence.
                          entries (.-slots fixed) (.-slot-count fixed))
              :else     (plan/scalar-sequence entries))]
        (cond-> (plan/->TxPlan ctx :scalar-program operands nil)
          (not @resolve?) (plan/with-scalar-eid-bound (aget required-eid 0))
          @resolve? (assoc :resolve-ids? true
                           :deferred-entity-resolution? @aliases?
                           :reference-attrs reference-attrs))))))

(defn- bind-ordered-program
  "Own prepared instructions while retaining current-operation correction,
  live lookup ownership, tuple boundaries and shared retry responsibilities."
  [template rows]
  (let [ctx     (:ctx template)
        infos   (HashMap. ^java.util.Map (:ordered-infos template))
        entries (volatile! (transient []))
        layout  (:ordered-layout template)
        upserts (when-let [late-upserts (:late-upserts layout)]
                  (upsert/late-upsert-analysis (:extended? late-upserts)))]
    (when (bindings
            template rows
            (fn [operation row]
              (if-let [definition (:ordered-map-definition operation)]
                (let [entity ((:expression operation) row)]
                  (when (ordered/prepared-ordered-map-operands?
                          ctx infos entity definition upserts)
                    (vswap! entries conj!
                            (BoundMap.
                              entity
                              (some? (shared/ordinary-addition-flags
                                       ctx infos entity true false))
                              nil false)) true))
                (let [{:keys [opcode attr info arity annotations entity value
                              extra]
                       :as   definition}
                      (:ordered-definition operation)
                      e     (entity row)
                      value (value row)
                      extra (extra row)]
                  (when (ordered/prepared-ordered-operands?
                          ctx infos definition e value extra upserts)
                    (vswap! entries conj!
                            (BoundOperation.
                              opcode e attr
                              value extra info arity annotations))
                    true)))))
      (let [candidates (upsert/finish-late-upserts upserts)]
        (cond-> (assoc (plan/->TxPlan ctx :ordered-program
                                      (persistent! @entries) nil)
                       :ordered-layout layout)
          candidates (assoc :late-upsert-candidates candidates))))))

(defn bind-template
  "Create an execution-owned plan using compiled metadata and fresh operands.
  Declines precede effectful correction; the original materialized program is
  retained for the ordinary admission/retry path."
  [template rows]
  (case (:strategy template)
    :scalar          (rows/bind-prepared-scalar-rows template rows)
    :blind           (or (bind-blind template rows)
                         (when (:ordered-blind-fallback? template)
                           (bind-ordered-program template rows)))
    :mixed           (bind-mixed template rows)
    :scalar-program  (bind-scalar-program template rows)
    :ordered-program (bind-ordered-program template rows)
    nil))

(def ^:dynamic *automatic-observer*
  "Optional request-level observer of automatic :compiled, :hit and :declined
  decisions. No changing input is retained by a compiled template."
  nil)

(defn- automatic-container?
  [forms]
  (or (identical? FastList (class forms))
      (and (identical? clojure.lang.PersistentVector (class forms))
           (nil? (meta forms)))))

(defn- automatic-first
  [forms]
  (when (automatic-container? forms)
    (if (identical? FastList (class forms))
      (when-not (.isEmpty ^FastList forms) (.get ^FastList forms 0))
      (nth forms 0 nil))))

(defn- automatic-map-kind [row]
  (if-not (contains? row :db/id)
    :blind
    (let [e (:db/id row)]
      (cond
        (instance? Long e) (let [id (.longValue ^Long e)]
                             (cond (pos? id) :scalar
                                   (neg? id) :blind))
        (string? e)        :blind))))

(defn- automatic-add? [row]
  (and (identical? clojure.lang.PersistentVector (class row))
       (nil? (meta row))
       (= 4 (count row))
       (identical? :db/add (nth row 0))))

(defn automatic-key
  "Describe only an eager first row's operation/attribute layout. Values are
  excluded from hashing, and the binder proves the remaining rows match."
  [forms]
  (let [row (automatic-first forms)]
    (cond
      (and (plan/plain-map? row)
           (nil? (meta row))
           (every? keyword? (keys row)))
      (when-let [kind (automatic-map-kind row)]
        (when (> (count row) (if (contains? row :db/id) 1 0))
          [:map kind (vec (keys row))]))

      (automatic-add? row)
      (let [attr   (nth row 2)
            entity (nth row 1)]
        (when (and (keyword? attr)
                   (instance? Long entity)
                   (pos? (.longValue ^Long entity))
                   (or (= 1 (count forms))
                       (let [second-row (nth forms 1)]
                         (and (automatic-add? second-row)
                              (= attr (nth second-row 2))))))
          [:add attr])))))

(defn- automatic-map-key-matcher [names]
  (let [size (count names)
        step (fn [index attr _]
               (if (and (keyword? attr)
                        (= attr (nth names index)))
                 (inc (long index)) (reduced -1)))]
    (fn [row]
      (and (plan/plain-map? row)
           (nil? (meta row))
           (= size (count row))
           (= size (reduce-kv step 0 row))))))

(defn- automatic-row-matcher [key]
  (if (identical? :map (nth key 0))
    (let [kind       (nth key 1)
          same-keys? (automatic-map-key-matcher (nth key 2))]
      (fn [row] (and (same-keys? row)
                     (= kind (automatic-map-kind row)))))
    (let [attr (nth key 1)]
      (fn [row]
        (and (identical? clojure.lang.PersistentVector (class row))
             (nil? (meta row))
             (= 4 (count row))
             (identical? :db/add (nth row 0))
             (= attr (nth row 2)))))))

;; Constructed only for eligible schema fields. The cached descriptors and
;; accessors can therefore be used with any invocation matching this shape.
(defrecord ^:private ScalarMapTemplate
  [ctx strategy fields entity field-count attributes canonical-step same-keys?
   read-layout])

(defn- prepare-automatic-scalar-map
  [ctx names]
  (let [columns (mapv (fn [attr]
                        (when-not (identical? :db/id attr)
                          [attr attr (rows/prepared-write-attribute
                                      ctx nil attr :scalar)]))
                      names)
        fields  (filterv some? columns)]
    (when (rows/canonical-binding-fields? fields)
      (let [attributes (mapv first fields)
            validate?  (:validate-data? (:opts ctx))
            canonical-step
            (fn [index attr value]
              (let [index (long index)]
                (if (and (keyword? attr)
                         (= attr (nth names index))
                         (or (identical? :db/id attr)
                             (let [^AttrInfo info (nth (nth columns index) 2)]
                               (coreprep/canonical-scalar-value?
                                 validate? (.-value-type info) value))))
                  (unchecked-inc index)
                  (reduced -1))))]
        (->ScalarMapTemplate
          ctx :scalar-map fields :db/id (count fields) (object-array attributes)
          canonical-step
          (automatic-map-key-matcher names)
          (rows/scalar-map-layout (:schema ctx) attributes))))))

(defn- bind-scalar-map-row
  [^ScalarMapTemplate template ^long width row]
  (when (and (plan/plain-map? row)
             (nil? (meta row))
             (= width (count row)))
    (if (= width (reduce-kv (.-canonical-step template) 0 row))
      row
      ;; Prove every key before looking up or replacing values.
      (when ((.-same-keys? template) row)
        (reduce (fn [out [attr value-of info]]
                  (let [raw   (value-of row)
                        value (rows/prepared-scalar-value (.-ctx template)
                                                          info raw)]
                    (cond
                      (identical? shared/operand-decline value) (reduced nil)
                      (identical? raw value) out
                      :else (assoc out attr value))))
                row (.-fields template))))))

(defn- prepare-automatic-template
  [ctx key]
  (when-not (:auto-entity-time? (:opts ctx))
    (if (and (identical? :map (nth key 0))
             (identical? :scalar (nth key 1)))
      (prepare-automatic-scalar-map ctx (nth key 2))
      (let [map?     (identical? :map (nth key 0))
            kind     (if map? :blind :scalar)
            operations
            (if map?
              [(apply array-map
                      (mapcat (fn [name] [name (parameter name)]) (nth key 2)))]
              (let [operation
                    (prepare-operation
                      ctx [:db/add (parameter ::entity) (nth key 1)
                           (parameter ::value)])]
                [(assoc operation :entity #(nth % 1)
                        :fields [[(nth key 1)
                                  #(nth % 3)
                                  (nth (first (:fields operation)) 2)]])]))
            template (prepare-template ctx operations {:batch? true})]
        ;; The flat binder needs a direct layout. Vector, IDOC and custom
        ;; fields can pass the scalar check without providing one.
        (when (and (= kind (:strategy template))
                   (if (= :blind kind)
                     (::direct-blind-layout template)
                     (rows/canonical-binding-fields?
                       (:fields (first (:operations template))))))
          (assoc template ::row-matches? (automatic-row-matcher key)))))))

(defn- scalar-map-read-ids
  "The storage projection accepts nil at positions with no read. Each repeated
  entity needs its stored values only at its first occurrence."
  [^longs eids slot-bases ^LongIntHashMap positions]
  (if slot-bases
    (let [ids (object-array (alength eids))]
      (.forEachKeyValue positions
                        (reify LongIntProcedure
                          (value [_ eid first-row]
                            (aset ^objects ids first-row (Long/valueOf eid)))))
      ids)
    eids))

(defn- bind-automatic-scalar-map
  [^ScalarMapTemplate template forms]
  (let [rows      (shared/snapshot-request forms)
        size      (count rows)
        eids      (long-array size)
        positions (when (> size 1) (LongIntHashMap. (int size)))
        fields    (long (.-field-count template))
        row-width (inc fields)
        entity    (.-entity template)]
    ;; Matching rows have the same distinct, nonempty attribute set. Their
    ;; entity IDs alone prove that no entity/attribute pair is repeated.
    (when (pos? size)
      (loop [index      0
             max-eid    0
             bound-rows rows
             slot-bases nil
             next-base  1]
        (if (< index size)
          (let [original (nth rows index)]
            (when-let [row (bind-scalar-map-row template row-width original)]
              (let [e (entity row)]
                (when (and (instance? Long e)
                           (pos? (.longValue ^Long e)))
                  (let [e          (.longValue ^Long e)
                        _          (aset eids index e)
                        first-row  (if positions
                                     (long (.getIfAbsentPut positions e
                                                            (int index)))
                                     index)
                        bound-rows (if (identical? original row) bound-rows
                                       (assoc bound-rows index row))
                        max-eid    (max max-eid e)]
                    (if (= first-row index)
                      (recur (unchecked-inc index) max-eid bound-rows slot-bases
                             next-base)
                      (let [^ints bases (or slot-bases (int-array size))
                            existing    (aget bases first-row)
                            base        (if (zero? existing) (int next-base)
                                          existing)]
                        (aset bases first-row base)
                        (aset bases index base)
                        (recur (unchecked-inc index) max-eid bound-rows bases
                               (if (zero? existing) (+ next-base fields)
                                 next-base)))))))))
          (let [layout (.-read-layout template)]
            (plan/->TxPlan
              (.-ctx template) (if slot-bases :scalar-map-sequence :scalar-map)
              (ScalarMapRows. bound-rows eids max-eid (.-attributes template)
                              layout
                              (when layout
                                (scalar-map-read-ids eids slot-bases positions))
                              slot-bases (dec next-base))
              nil)))))))

(defn- bind-automatic-template
  [template forms]
  (case (:strategy template)
    :blind
    (rows/bind-flat-blind-rows template forms
                               (::direct-blind-layout template)
                               (::row-matches? template))
    :scalar
    (rows/bind-scalar-operations
      (:ctx template) forms
      (nth (first (:fields (first (:operations template)))) 2)
      (::row-matches? template))
    :scalar-map
    (bind-automatic-scalar-map template forms)
    nil))

(defn automatic-plan
  "Cache templates and unsupported layouts for the captured schema and options.
  Bind each invocation's rows afresh, returning nil for ordinary fallback."
  [registry ctx forms key]
  (when key
    (let [cached   (locking registry (.get ^java.util.Map registry key))
          hit?     (and cached
                        (compatible? (:ctx cached) ctx))
          entry
          (if hit? cached
              (locking registry
                (let [cached (.get ^java.util.Map registry key)]
                  (if (and cached
                           (compatible? (:ctx cached) ctx)) cached
                      (prepared/remember!
                        registry key (or (prepare-automatic-template ctx key)
                                         {:ctx ctx
                                          :strategy ::unsupported}))))))
          template (when-not (identical? ::unsupported (:strategy entry)) entry)
          outcome  (when template (bind-automatic-template template forms))]
      (when *automatic-observer*
        (*automatic-observer* (if outcome (if hit? :hit :compiled) :declined)
                              template))
      outcome)))
