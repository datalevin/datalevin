;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.fused-aggregate
  "Streaming scan/expression/group reduction for proven-distinct native rows."
  (:require
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.parser :as parser]
   [datalevin.query.aggregate :as aggregate]
   [datalevin.query.execute.column-join :as join]
   [datalevin.query.execute.column-scan :as column-scan]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.ordered-aggregate :as ordered-plan]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.sampling :as sampling]
   [datalevin.query.optimizer.parallel :as parallel-plan]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.resolve :as resolve]
   [datalevin.query.resolve.binding :refer [project-row!]]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as relation]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.metadata :as metadata]
   [datalevin.storage.scan :as scan]
   [datalevin.util :as u])
  (:import
   [datalevin.cpp EavColumns EavProjection$DoubleCell]
   [datalevin.db DB]
   [datalevin.storage Store]
   [datalevin.parser Aggregate BindScalar Constant FindRel FindScalar
    Function Pattern PlainSymbol Predicate SrcVar Variable]
   [datalevin.utl GroupedAggregate OrderedAggregate
    OrderedAggregate$OrderViolation]
   [java.util.function Consumer ToIntBiFunction ToIntFunction]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *enabled?*
  "Enable the native scan/expression/aggregate alternative."
  true)
(def ^:dynamic *min-input*
  "Minimum estimated qualifying entities before a full EAV walk is considered."
  4096)
(def ^:dynamic *min-scan-fraction*
  "Minimum estimated coverage of the anchor population and stored entities.
  Entity-ID offsets and gaps do not add work to a native EAV walk."
  0.5)

(def ^:dynamic *compile-rows?*
  "Specialize filters and arithmetic for large fused hash aggregations."
  true)

(def ^:dynamic *compile-columns?*
  "Specialize the scan loop when a complete projection is available."
  true)

(def ^:dynamic *compile-min-input*
  "Minimum estimated qualifying rows to amortize JVM class generation."
  65536)

(def ^:dynamic *direct-updates?*
  "Pass computed doubles directly to the grouped reducer when eligible."
  true)

(def ^:dynamic *primitive-inputs?*
  "Decode projected non-key doubles into worker-local primitive cells."
  true)

(def ^:dynamic *columnar-min-input*
  "Avoid building retained column groups for small inputs."
  65536)

(def ^:dynamic *max-groups*
  "Conservative product of grouping attribute domains admitted by this scan."
  256)

(def ^:private pure-functions
  '#{+ - * / inc dec = == not= < <= > >= and or})

(def ^:private total-comparisons '#{= not= < <= > >=})

(defn- scalar?
  [x]
  (or (nil? x) (string? x) (keyword? x) (boolean? x) (integer? x)
      (float? x) (uuid? x)(decimal? x) (ratio? x) (char? x)))

(defn- pure-expression?
  [bound expression]
  (cond
    (symbol? expression) (contains? bound expression)
    (list? expression)   (and (contains? pure-functions (first expression))
                              (every? #(pure-expression? bound %)
                                      (rest expression)))
    :else                (scalar? expression)))

(defn- expression-arguments
  [clause]
  ;; Specialization changes parsed arguments while source metadata can retain
  ;; the original input symbols. Nested arithmetic remains inside Constants.
  (mapv #(if (instance? Constant %) (:value %) (:symbol %)) (:args clause)))

(defn- total-row-program?
  "The ordinary row-program check has already admitted the operands. Avoid
  ordered speculation for calls that can fail while a group is incomplete."
  [clauses]
  (letfn [(total-call? [[f & args]]
            (and (or (#{'and 'or} f) (and (total-comparisons f)
                                          (seq args)))
                 (every? #(or (not (list? %)) (total-call? %)) args)))]
    (every? #(total-call? (cons (get-in % [:fn :symbol])
                                (expression-arguments %)))
            clauses)))

(defn- clause-output
  [clause]
  (when (instance? Function clause)
    (when (and (instance? BindScalar (:binding clause))
               (instance? Variable (get-in clause [:binding :variable])))
      (get-in clause [:binding :variable :symbol]))))

(defn- schedule-row-clauses
  "Order row clauses by dataflow, as native planning evaluates them: each
  ready predicate before any ready arithmetic, so a filter runs before a
  call that could fail on the rows it removes. Ready clauses of one kind
  commute, so their relative order is immaterial. Clauses that never become
  ready stay last, and the caller then declines the program."
  [clauses base-vars]
  (loop [available (set base-vars)
         todo      (vec clauses)
         ordered   []]
    (let [ready (filter #(every? available
                                 (shape/collect-vars (expression-arguments %)))
                        todo)]
      (if (seq ready)
        (let [clause (or (first (filter #(instance? Predicate %) ready))
                         (first ready))]
          (recur (cond-> available
                   (clause-output clause) (conj (clause-output clause)))
                 (into [] (remove #(identical? clause %)) todo)
                 (conj ordered clause)))
        (into ordered todo)))))

(defn- row-program
  [scheduled columns context]
  (loop [clauses    (seq scheduled)
         columns    columns
         operations []]
    (if-let [clause (first clauses)]
      (let [f      (get-in clause [:fn :symbol])
            args   (expression-arguments clause)
            output (clause-output clause)]
        (when (and (or (instance? Predicate clause) output)
                   (or (contains? pure-functions f)
                       (shape/numeric-choice? f args))
                   (every? #(pure-expression? (set (keys columns)) %)
                           (if (= f 'get) (rest args) args))
                   (or (nil? output) (not (contains? columns output))))
          (let [call  (resolve/-call-fn
                        context
                        (relation/relation! columns (FastList.)) f args)
                index (when output (count columns))]
            (recur (next clauses)
                   (if output (assoc columns output index) columns)
                   (conj operations [index call])))))
      {:columns columns :operations operations :program-clauses scheduled})))

(def ^:private row-compiler
  (delay (requiring-resolve 'datalevin.query.execute.row-jvm/compile-row)))

(defn- double-inputs
  [{:keys [scan-columns program-columns program-types aggregate-columns
           aggregate-operations materialization]}]
  (when (and *primitive-inputs?*
             *direct-updates?*
             (#{:full :selective} (:mode materialization)))
    (let [pairs    (map vector aggregate-columns aggregate-operations)
          group    (for [[col op] pairs :when (= op GroupedAggregate/KEY)] col)
          eligible (apply disj (set scan-columns) group)]
      (not-empty (into #{} (for [[v col] program-columns
                                 :when (and (= :double (program-types v))
                                            (eligible col))]
                             col))))))

(defn- lower-rows
  [{:keys [summary program-columns program-clauses program-types columns]
    :as plan}
   context]
  (when (and *compile-rows?*
             (or (:join plan) (:column-only? plan)
                 (pos? (long (:expressions summary))))
             (<= (long *compile-min-input*) (long (:estimated-input summary)))
             (nil? (:prepare-call context))
             (not (u/graal?)))
    (let [forms (mapv (fn [clause]
                        (let [out (clause-output clause)
                              f   (get-in clause [:fn :symbol])]
                          [out (get columns out)
                           (apply list f (expression-arguments clause))]))
                      program-clauses)]
      ;; The ordinary resolver gives static Var bindings precedence over
      ;; row slots. Only specialize unambiguous column references.
      (when (or (resolve/server-safe-resolver?)
                (not-any? #(some? (resolve/resolve-sym %))
                          (shape/collect-vars (mapv last forms))))
        (let [direct (when *direct-updates?*
                       (assoc plan :double-inputs (double-inputs plan)))]
          (ir/row-plan program-columns program-types forms direct))))))

(defn- column-filters
  [{:keys [program-clauses program-columns program-types entity-value?
           scan-columns]}]
  (let [slot (fn [v]
               (when-let [index (program-columns v)]
                 (when (<= 1 index (alength ^ints scan-columns))
                   (if entity-value? index (dec (long index))))))]
    (column-scan/filters slot program-types program-clauses false)))

(defn- aggregate-plan
  [parsed columns entity]
  (let [elements (parser/find-elements (:qfind parsed))
        retained (req/basis parsed)
        plans
        (mapv
          (fn [element]
            (cond
              (instance? Variable element)
              (when-some [index (get columns (:symbol element))]
                [index GroupedAggregate/KEY])
              (and (instance? Aggregate element)
                   (instance? PlainSymbol (:fn element))
                   (= 1 (count (:args element)))
                   (instance? Variable (first (:args element))))
              (when-let [op ({'sum   GroupedAggregate/SUM
                              'avg   GroupedAggregate/AVG
                              'count GroupedAggregate/COUNT}
                             (get-in element [:fn :symbol]))]
                (when-some [index (get columns
                                       (get-in element [:args 0 :symbol]))]
                  [index op])))) elements)]
    (when (and (contains? retained entity)
               (set/subset? retained (set (keys columns)))
               (every? some? plans))
      {:aggregate-columns    (int-array (map first plans))
       :aggregate-operations (int-array (map second plans))
       :witness-slots        (into #{} (map (comp columns :symbol))
                                   (:qwith parsed))
       ;; Counting rows and proving their identity do not read the entity value.
       :entity-value?
       (or (some #(and (zero? (long (first %)))
                       (not= GroupedAggregate/COUNT (second %))) plans)
           (some #(= entity %)
                 (tree-seq sequential? seq
                           (mapcat expression-arguments
                                   (remove #(instance? Pattern %)
                                           (:qwhere parsed))))))})))

(defn- small-group-domain?
  [parsed fields database schema]
  (let [attributes (into {} (map (juxt :variable :attr)) fields)
        choices    (into #{}
                         (keep (fn [clause]
                                 (when (and (instance? Function clause)
                                            (shape/numeric-choice?
                                              (get-in clause [:fn :symbol])
                                              (expression-arguments clause)))
                                   (clause-output clause))))
                         (:qwhere parsed))
        groups     (filter #(instance? Variable %)
                           (parser/find-elements (:qfind parsed)))
        lmdb       (.-lmdb ^Store (.-store ^DB database))]
    (loop [groups  (seq groups)
           product (long 1)]
      (if-let [group (first groups)]
        (let [v      (:symbol group)
              budget (quot (long *max-groups*) product)
              n      (if-let [attr (attributes v)]
                       (scan/bounded-attribute-cardinality
                         lmdb schema attr budget)
                       (if (choices v) 2 0))]
          (when (and (pos? n)
                     (<= n budget))
            (recur (next groups) (* product n))))
        true))))

(defn- numeric-type
  [types expression]
  (cond
    (symbol? expression)  (types expression)
    (double? expression)  :double
    (integer? expression) :long
    (seq? expression)
    (let [[op & args] expression
          kinds       (map #(numeric-type types %) args)]
      (when (and (#{'+ '- '* '/ 'inc 'dec} op)
                 (every? #{:double :long} kinds))
        (cond (some #{:double} kinds) :double
              (not= op '/)            :long)))))

(defn- program-types [fields schema input-vars values entity]
  (let [kinds  {:db.type/double :double
                :db.type/long   :long
                :db.type/string :string}
        types  (into {entity :long}
                     (map (fn [{:keys [variable attr]}]
                            [variable (kinds (:db/valueType (schema attr)))]))
                     fields)]
    (into types (map (fn [var value]
                       [var (if (string? value)
                              :string (numeric-type {} value))])
                     input-vars values))))

(defn- parallel-aggregates?
  [parsed types clauses]
  ;; Floating aggregates allow reassociation; keep exact numeric towers and
  ;; overflow-sensitive integer sums on their existing serial path.
  (let [types (reduce
                (fn [types clause]
                  (if (instance? Function clause)
                    (assoc types (get-in clause [:binding :variable :symbol])
                           (numeric-type
                             types (cons (get-in clause [:fn :symbol])
                                         (expression-arguments clause))))
                    types)) types clauses)]
    (every? #(or (not (instance? Aggregate %))
                 (= 'count (get-in % [:fn :symbol]))
                 (= :double (types (get-in % [:args 0 :symbol]))))
            (parser/find-elements (:qfind parsed)))))

(defn- scalar-coverage
  "Minimum retained fraction for a compiled scalar scan. Indexed plans can
  use dense lookups too. SF1 range trials favored the index below 15%,
  and up to 20% when a scan also needs an EAV suffix."
  [^Store store fields ^long population ^double estimate]
  (when (and *compile-rows?*
             *direct-updates?*
             (not (u/graal?))
             (<= (long *compile-min-input*) population)
             (<= (long *columnar-min-input*) population)
             (<= (* 0.15 population) estimate))
    (let [minimum (if (< estimate (* 0.20 population)) 1.0 0.75)]
      (when (columns/available? (.-column-pool store) (.-lmdb store)
                                (mapv :attr fields) minimum)
        minimum))))

(defn- plan-scan
  [{:keys [parsed-q rels] :as context} database ^Store store anchor estimate]
  (let [scalar     (instance? FindScalar (:qfind parsed-q))
        schema     (db/-schema database)
        inputs     (rest (:qin parsed-q))
        input-vars (mapv #(get-in % [:variable :symbol]) inputs)
        input-set  (set input-vars)
        fields
        (into [] (comp (filter #(instance? Pattern %))
                       (map #(column-scan/scan-field schema %)))
                 (:qwhere parsed-q))]
    (when (and (<= 1 (count fields) 32)
               (every? some? fields)
               (apply = (map :entity fields))
               (apply distinct? (concat (map :variable fields)
                                        [(:entity (first fields))] input-vars))
               (apply distinct? (map :attr fields))
               (every? #(and (= 1 (count (:tuples %)))
                             (every? input-set (keys (:attrs %)))) rels))
      (let [population-size (long (i/a-size store (:attr anchor)))
            size            (if scalar population-size estimate)
            min-coverage    (when scalar
                              (scalar-coverage store fields population-size
                                               estimate))
            total           (when-not scalar
                              (max population-size
                                   (sampling/estimated-entity-count
                                     (.-lmdb ^Store store))))
            fields          (sort-by :aid fields)
            aids            (mapv :aid fields)
            entity          (:entity (first fields))
            variables
            (into [entity] (concat (map :variable fields) input-vars))
            columns         (zipmap variables (range))
            values
            (mapv #(resolve/context-resolve-val context %) input-vars)
            clauses
            (remove #(instance? Pattern %) (:qwhere parsed-q))]
        (when (and (if scalar
                     (and min-coverage
                          (nil? (:prepare-call context))
                          (some #(instance? Function %) clauses))
                     (and (pos? (long total))
                          (<= (double *min-scan-fraction*)
                              (/ (double size) (double total)))))
                   (< (long (peek aids)) Integer/MAX_VALUE)
                   (<= (inc (- (long (peek aids)) (long (first aids)))) 4096)
                   (every? scalar? values))
          (when-some [program (row-program
                                (schedule-row-clauses clauses variables)
                                columns context)]
            (when-let [aggregate (aggregate-plan
                                   parsed-q (:columns program) entity)]
              (let [small?  (small-group-domain?
                              parsed-q fields database schema)
                    ordered (when (and (not small?)
                                       (total-row-program? clauses))
                              (ordered-plan/plan
                                parsed-q fields database schema size))]
                (when (or small? ordered)
                  (let [snapshot (i/schema-snapshot store)]
                    (when (= schema (:schema snapshot))
                      (let [types
                            (program-types fields schema input-vars values
                                           entity)
                            materialization
                            (scan/entity-materialization-plan
                              (.-lmdb ^Store store) schema (:attr anchor)
                              (count fields) population-size)
                            string-cache
                            (when (#{:full :selective} (:mode materialization))
                              (scan/string-value-cache-plan
                                schema (mapv :attr fields)
                                (fn [attr]
                                  (db/cached-string-capacity
                                    store attr
                                    #(scan/string-value-cache-capacity
                                       (.-lmdb ^Store store) schema attr)))))]
                        (when (or (nil? ordered)
                                  (#{:full :selective}
                                    (:mode materialization)))
                          (merge
                            aggregate program
                            {:database                database
                             :schema                  schema
                             :aids                    (int-array aids)
                             :ordered-aggregation     ordered
                             :materialization         materialization
                             :string-cache-capacities (:capacities string-cache)
                             :column-layout
                             (when (and (<= (long *columnar-min-input*)
                                            (double size))
                                        (#{:full :selective}
                                          (:mode materialization)))
                               (columns/layout
                                 schema (mapv :attr fields)
                                 (:capacities string-cache)
                                 (:entity-value? aggregate)))
                             :min-coverage            min-coverage
                             :schema-revision         (:revision snapshot)
                             :scan-columns
                             (int-array (map columns (map :variable fields)))
                             :input-columns
                             (int-array (map columns input-vars))
                             :input-values            values
                             :program-columns         columns
                             :program-types           types
                             :parallel?
                             (and (#{:full :selective} (:mode materialization))
                                  (or ordered
                                      (parallel-aggregates?
                                        parsed-q types clauses)))
                             :summary
                             {:operator              :fused-aggregate :scan :eav
                              :aggregation           (if ordered :ordered :hash)
                              :attributes            (mapv :attr fields)
                              :eav-materialization   materialization
                              :string-value-cache    (:summary string-cache)
                              :expressions
                              (count (filter #(instance? Function %) clauses))
                              :estimated-input       size
                              :retained-input-tuples 0
                              :scratch-width
                              (count (:columns program))}}))))))))))))))

(defn- join-program
  "Price fact comparisons against the index. The IR keeps residual filters
  in scheduled order and validates their operands after the join."
  [{:keys [parsed-q] :as context} database schema
   {:keys [attrs vars types join entity clauses pattern-vars]} rows]
  (let [columns   (zipmap vars (range))
        slots     (zipmap (take (count attrs) (rest vars)) (range))
        scheduled (schedule-row-clauses clauses vars)
        tests     (keep #(column-scan/comparison slots types %) scheduled)
        stores    (filter #(instance? Function %) scheduled)
        kinds     (if (:multi? join) types (assoc types (:payload join) :long))]
    (when (and (not-any? pattern-vars (keep clause-output stores))
               (cost/broad-column-scan?
                 database {:attrs attrs :filters tests} rows))
      (when-let [program (row-program scheduled columns context)]
        (when-let [aggregate (aggregate-plan parsed-q (:columns program)
                                             entity)]
          (let [plan (merge program aggregate
                            {:database database :schema schema
                             :join join
                             :program-columns columns
                             :program-types kinds
                             :summary
                             {:operator :fused-aggregate :access :column-join
                              :aggregation :hash :attributes attrs
                              :build-path (:path join) :estimated-input rows
                              :expressions (count stores)
                              :retained-input-tuples 0}})
                row  (lower-rows plan context)]
            (when-let [physical (ir/physical-plan row plan)]
              (when-let [{:keys [loads build-slots]} (ir/analyze physical)]
                {:database database :schema schema :physical-ir physical
                 :columns (:columns program)
                 :aggregate-columns (:aggregate-columns aggregate)
                 :witness-slots (:witness-slots aggregate)
                 ;; :with preserves pair identity without reading its value.
                 :build-entity? (boolean
                                  (some #(= 0 (build-slots (:slot %))) loads))
                 :summary (:summary plan)}))))))))

(defn- join-groups?
  "Limit the product of key domains before allocating aggregate state.
  Build entity IDs have no attribute cardinality bound here."
  [lmdb schema groups {:keys [join attrs vars]}]
  (let [{:keys [outputs path payload]} join
        fields (into (zipmap (rest vars) attrs)
                     (if outputs
                       (map vector (map first (rest outputs)) (rest path))
                       [[payload (peek path)]]))]
    (and (<= (count groups) 2)
         (loop [[group & more] groups
                budget         (long *max-groups*)]
           (if group
             (when-let [attr (fields group)]
               (let [n (scan/bounded-attribute-cardinality
                         lmdb schema attr budget)]
                 (and (<= 1 n budget)
                      (recur more (quot budget n)))))
             true)))))

(defn- plan-join
  "Use a unique lookup path or expand a proven-distinct pair of entities."
  [{:keys [parsed-q rels prepare-call] :as context} database ^Store store
   elements]
  (when (and *compile-columns?*
             *compile-rows?*
             *direct-updates?*
             join/*enabled?*
             (nil? prepare-call)
             (empty? rels)
             (= 1 (count (:qin parsed-q)))
             (seq (:entries @(.-column-pool store)))
             (or (some #(#{'sum 'avg} (get-in % [:fn :symbol])) elements)
                 (seq (:qwith parsed-q)))
             (db/standalone-local-kv database))
    (let [schema (db/-schema database)
          lmdb   (.-lmdb store)
          groups (mapv :symbol (filter #(instance? Variable %) elements))
          path   (join/input parsed-q schema)
          inputs (if path [path] (join/expansions parsed-q schema))]
      (some
        (fn [{:keys [attrs join] :as input}]
          (columns/with-input
            (.-column-pool store) store lmdb attrs false
            (fn [_ _ ^long rows _]
              (when (and (<= (long *min-input*) rows)
                         (<= (long *compile-min-input*) rows)
                         (join/worthwhile? database join rows)
                         (join-groups? lmdb schema groups input))
                (join-program context database schema input rows)))))
        inputs))))

(defn plan
  "Admit a broad scan or a column join feeding a reduction."
  [{:keys [parsed-q sources rules access-plans] :as context}]
  (let [find-spec (:qfind parsed-q)
        scalar    (instance? FindScalar find-spec)]
    (when (and *enabled?*
               (or scalar (instance? FindRel find-spec))
               (empty? rules)
               (empty? access-plans)
               (= 1 (count sources)))
      (let [elements (parser/find-elements find-spec)
            database (get sources '$)]
        (when (and (instance? DB database)
                   (some parser/aggregate? elements)
                   (if scalar
                     (#{'sum 'avg 'count}
                      (get-in (first elements) [:fn :symbol]))
                     (some #(instance? Variable %) elements)))
          (let [anchor (some #(first (:steps %))
                             (ffirst (vals (:plan context))))
                size   (:mcount anchor)
                store  (.-store ^DB database)
                inputs (:qin parsed-q)]
            (when (and (instance? Store store)
                       (or (not scalar)
                           (seq (:entries @(.-column-pool ^Store store)))))
              (let [source   (first inputs)
                    variable (:variable source)]
                (when (and (instance? BindScalar source)
                           (instance? SrcVar variable)
                           (= '$ (:symbol variable))
                           (every? #(and (instance? BindScalar %)
                                         (instance? Variable (:variable %)))
                                   (next inputs))
                           (not (db/pending-tx-cache? database))
                           (not (lmdb/writing? (.-lmdb ^Store store))))
                  (or (when (and (number? size)
                                 (<= (double *min-input*) (double size))
                                 (or (not scalar) (:attr anchor)))
                        (plan-scan context database store anchor size))
                      (plan-join context database store elements)))))))))))

(defn- fold-range
  [{:keys [database aids scan-columns schema-revision entity-value?
           materialization string-cache-capacities projection]}
   entity-range row consume!]
  (binding [scan/*selective-materialization?*
            (= :selective (:mode materialization))]
    (let [lmdb  (.-lmdb ^Store (.-store ^DB database))
          read! (fn [bounds consume ids?]
                  (scan/fold-entity-rows
                    lmdb aids scan-columns row consume parallel/check!
                    schema-revision ids? string-cache-capacities bounds))
          ids?  (boolean entity-value?)]
      (if projection
        (columns/fold projection entity-range row consume!
                      parallel/check! ids? read!)
        (read! entity-range consume! ids?)))))

(defn- reduce-range
  [{:keys [columns input-columns input-values aggregate-columns
           aggregate-operations operations row-plan projector]
    :as plan}
   entity-range]
  (let [projector   (force projector)
        inputs      (:double-inputs row-plan)
        accumulator (GroupedAggregate. aggregate-columns aggregate-operations)
        row         (object-array (count columns))
        operations  (object-array operations)
        fallback    (fn [^objects row]
                      (when (project-row! operations row)
                        (.add accumulator row)))
        consume!
        (cond
          (instance? ToIntBiFunction projector)
          (fn [^objects row]
            (when (neg? (.applyAsInt ^ToIntBiFunction projector row
                                     accumulator))
              ;; Only a guard miss needs boxed cells for the evaluator.
              (doseq [col inputs]
                (let [cell (aget row (int col))]
                  (when (instance? EavProjection$DoubleCell cell)
                    (aset row (int col)
                          (Double/valueOf
                            (.-value ^EavProjection$DoubleCell cell))))))
              (fallback row)))
          projector
          (fn [^objects row]
            (case (.applyAsInt ^ToIntFunction projector row)
              1 (.add accumulator row)
              0 nil
              (fallback row)))
          :else fallback)]
    (doseq [col inputs]
      (aset row (int col) (EavProjection$DoubleCell.)))
    (dotimes [i (count input-values)]
      (aset row (aget ^ints input-columns i) (nth input-values i)))
    (when (fold-range plan entity-range row consume!) accumulator)))

(defn- reduce-ordered-range
  [{:keys [columns aggregate-columns aggregate-operations operations]
    :as plan}
   {:keys [entity-range lower upper]} keep-group?]
  (let [rows    (FastList.)
        accumulator
        (OrderedAggregate.
          aggregate-columns aggregate-operations lower upper
          (reify Consumer
            (accept [_ row]
              (when (or (nil? keep-group?) (keep-group? row))
                          (.add rows (vec (aclone ^objects row)))))))
        consume (if (seq operations)
                  (let [program (object-array operations)]
                    (fn [row]
                      (when (project-row! program row) (.add accumulator row))))
                  #(.add accumulator %))]
    (when (fold-range plan entity-range (object-array (count columns)) consume)
      (.finish accumulator)
      {:rows        rows :input-tuples (.inputCount accumulator)
       :group-count (.groupCount accumulator)})))

(defn- columns-enabled? [{:keys [database column-layout]}]
  (let [^Store store (.-store ^DB database)]
    (and column-layout
         (pos? (long (or (:limit @(.-column-pool store)) 0)))
         (not (lmdb/writing? (.-lmdb store)))
         (not (db/pending-tx-cache? database)))))

(defn- execute-ordered
  [context {:keys [database summary ordered-aggregation schema-revision
                   program-clauses program-columns]
            :as   plan}]
  (let [lmdb         (.-lmdb ^Store (.-store ^DB database))
        participants (parallel-plan/participants
                       (:estimated-input summary)
                       parallel-plan/*scan-rows-per-worker*)
        parsed       (:parsed-q context)
        keep-group?  (aggregate/compile-having
                       (:qhaving parsed) (parser/find-elements (:qfind parsed)))
        run-range
        (fn [projection bounds]
          (let [program (row-program program-clauses program-columns context)]
            (reduce-ordered-range
              (assoc plan :projection projection
                     :operations (:operations program))
              bounds keep-group?)))
        rtx          (i/get-rtx lmdb)]
    (try
      ;; Check before decoding partition keys, not only before projecting rows.
      ;; Metadata reads share the coordinator's pinned thread-local snapshot.
      (when (= schema-revision (metadata/schema-revision lmdb))
        (if-let [ranges (ordered-plan/partitions
                          lmdb ordered-aggregation participants)]
          (let [store    (.-store ^DB database)
                snapshot (parallel/snapshot-id rtx)
                run      (fn [projection]
                           (parallel/map-read
                             lmdb snapshot #(run-range projection %) ranges))
                [partials report]
                (if (columns-enabled? plan)
                  (columns/run (.-column-pool ^Store store) store snapshot
                               (mapv :entity-range ranges) plan run)
                  [(run nil)])
                ;; A worker may see a newer commit. Discard every partial and
                ;; retry serially under the coordinator's still-pinned snapshot.
                partials (if (and (seq partials)
                                  (every? some? partials))
                           partials
                           [(reduce-ordered-range plan {} keep-group?)])]
            (when (every? some? partials)
              (let [result {:rows            (into [] (mapcat :rows) partials)
                            :input-tuples    (reduce
                                               + (map :input-tuples partials))
                            :group-count     (reduce
                                               + (map :group-count partials))
                            :partitions      (count partials)
                            :retained-groups (count partials)
                            :having-applied? true}]
                (assoc context :rels [] :late-clauses []
                       :fused-aggregation result
                       :fused-aggregation-plan
                       (merge
                         (cond-> summary report (assoc :columnar report))
                         (dissoc result :rows)
                         {:aggregation     :ordered :order-verified true
                          :group-attribute (:attribute ordered-aggregation)
                          :order-sampled-entities
                          (:sampled-entities ordered-aggregation)})))))
          {:fallback :unordered-boundaries}))
      (catch OrderedAggregate$OrderViolation _ {:fallback :unordered-input})
      (finally (i/return-rtx lmdb rtx)))))

(defn- block-plan
  "Only a complete, leased projection can replace the row program."
  [context {:keys [row-plan] :as plan} {:keys [sources parts]}]
  (when (and *compile-columns?*
             sources
             (every? (fn [^EavColumns part] (= (.size part) (.count part)))
                     (vals parts)))
    (let [row (or row-plan
                  (lower-rows (assoc plan :column-only? true) context))]
      (when-let [physical (ir/physical-plan row plan)]
        (pipeline/prepare physical sources (vals parts))))))

(defn- run-partitions
  "Choose the loop once per lease. Only the row evaluator needs private
  expression scratch space in each worker."
  [context {:keys [program-clauses program-columns projection] :as plan}
   lmdb snapshot ranges parallel?]
  (let [kernel (block-plan context plan projection)
        read!  (cond
                 kernel
                 #(pipeline/scan kernel (get (:parts projection) %)
                                 parallel/check!)
                 parallel?
                 (fn [bounds]
                   (let [prog (row-program program-clauses program-columns
                                           context)]
                     (reduce-range (assoc plan :operations (:operations prog))
                                   bounds)))
                 :else #(reduce-range plan %))
        rows   (if parallel?
                 (parallel/map-read lmdb snapshot read! ranges)
                 [(read! nil)])]
    (if (and kernel rows)
      (with-meta rows (:report kernel))
      rows)))

(defn- scan-ranges
  [context {:keys [database min-coverage schema-revision] :as plan}
   participants]
  (let [store    (.-store ^DB database)
        lmdb     (.-lmdb ^Store store)
        pool     (.-column-pool ^Store store)
        parallel? (< 1 (long participants))
        enabled? (columns-enabled? plan)]
    (cond
      (and min-coverage
           (not enabled?)) nil
      (or parallel? enabled?)
      (let [rtx (i/get-rtx lmdb)]
        (try
          (let [snapshot (parallel/snapshot-id rtx)
                ranges   (if parallel?
                           (scan/entity-ranges lmdb participants)
                           [nil])
                run      #(run-partitions context (assoc plan :projection %)
                                          lmdb snapshot ranges parallel?)
                [partials report]
                (if (and enabled?
                         (= schema-revision (metadata/schema-revision lmdb)))
                  (columns/run pool store snapshot ranges plan run)
                  (when-not min-coverage [(run nil)]))]
            (cond
              (and (seq partials)
                   (every? some? partials))
              [partials (merge report (meta partials))]
              ;; A scalar miss must return to the indexed plan.
              min-coverage nil
              :else [[(reduce-range plan nil)]]))
          (finally (i/return-rtx lmdb rtx))))
      :else [[(reduce-range plan nil)]])))

(defn- join-ranges [plan]
  (join/with-build plan
    (fn [kernel lookup parts rows mode]
      (let [out (pipeline/join kernel parts lookup parallel/check!)]
        [[out] (assoc (:report kernel) :mode :reuse :rows rows
                      :build-source mode)]))))

(defn execute
  "Consume borrowed rows into private aggregate states, then combine them.
  Snapshot mismatches fall back to a single scan; schema mismatches return nil."
  [context {:keys [summary parallel?]
            :as   plan}]
  (if (:ordered-aggregation plan)
    (execute-ordered context plan)
    (let [joined?   (some? (:physical-ir plan))
          {:keys [adds double-inputs] :as row}
          (when-not joined? (lower-rows plan context))
          plan      (cond-> plan
                      row
                      (assoc :row-plan row
                             :projector (delay (@row-compiler row)))
                      (and row
                           (:column-layout plan))
                      (assoc :column-filters (column-filters plan)))
          summary   (cond-> summary
                      (or row joined?) (assoc :row-execution :jvm)
                      double-inputs
                      (assoc :primitive-inputs (count double-inputs))
                      (or adds joined?) (assoc :direct-updates true))
          participants
          (if parallel?
            (parallel-plan/participants
              (:estimated-input summary) parallel-plan/*scan-rows-per-worker*)
            1)
          [partials report]
          (if joined?
            (join-ranges plan)
            (when (or (nil? (:min-coverage plan)) adds)
              (scan-ranges context plan participants)))
          summary (cond-> summary
                    report (assoc :columnar report)
                    (:pipeline report)
                    (assoc :row-execution (:pipeline report)
                           :direct-updates true))]
      (when (and (seq partials)
                 (every? some? partials))
        (let [^GroupedAggregate accumulator (first partials)
              _      (doseq [part (rest partials)] (.merge accumulator part))
              result {:rows         (mapv vec (.results accumulator))
                      :input-tuples (.inputCount accumulator)
                      :group-count  (.groupCount accumulator)
                      :partitions   (count partials)}]
          (assoc context :rels [] :late-clauses []
                 :fused-aggregation result
                 :fused-aggregation-plan
                 (merge summary (dissoc result :rows))))))))
