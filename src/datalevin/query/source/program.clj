;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.program
  "Compile captured regions into shared, materialized plan steps. Scoped
  calls execute complete child regions once and join their projected results
  back to the original outer witnesses. No alternate Datalog interpreter."
  (:refer-clojure :exclude [run!])
  (:require
   [datalevin.inline :as inl]
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.join :as join]
   [datalevin.parser :as parser]
   [datalevin.query.access :as query-access]
   [datalevin.query.access.dependency :as dependency]
   [datalevin.query.execute :as execute]
   [datalevin.query.execute.result :as result]
   [datalevin.query.plan :as plan]
   [datalevin.query.resolve :as resolve]
   [datalevin.query.source.access :as access]
   [datalevin.query.source.arithmetic :as arithmetic]
   [datalevin.query.source.collection :as collection]
   [datalevin.query.source.contract :refer [by-variable]]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.cursor :as cursor]
   [datalevin.query.source.context :as context]
   [datalevin.query.source.diagnostics :as diagnostics]
   [datalevin.query.source.expression :as expression]
   [datalevin.query.source.extrema :as extrema]
   [datalevin.query.source.input-program :as input-program]
   [datalevin.query.source.key-demand :as key-demand]
   [datalevin.query.source.fragment :as fragment]
   [datalevin.query.source.grouped :as grouped]
   [datalevin.query.source.inputs :as inputs]
   [datalevin.query.source.native :as native]
   [datalevin.query.source.normalize :as normalize]
   [datalevin.query.source.native-plan :as native-plan]
   [datalevin.query.source.native-rules :as native-rules]
   [datalevin.query.source.planning :as planning]
   [datalevin.query.source.partial-aggregate :as partial-aggregate]
   [datalevin.query.source.region :as region]
   [datalevin.query.source.relational :as relational]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.scope :as scope]
   [datalevin.query.source.session :as session]
   [datalevin.query.source.semijoin :as semijoin]
   [datalevin.query.source.site-join :as site-join]
   [datalevin.query.source.value :as value :refer [ensure! fail! unsupported!]]
   [datalevin.relation :as relation]
   [datalevin.rules :as rules]
   [datalevin.spill :as spill]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.parser Constant DefaultSrc FindColl FindRel FindScalar FindTuple
    Function Not Pattern Predicate RuleExpr SrcVar Variable]
   [datalevin.utl QueryKey QueryKey$KeySet]
   [java.util AbstractList List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- fail-program!
  [runtime compilation error]
  (let [error (rt/redacted-error
                runtime (or (:phase (ex-data error))
                            :execution)
                error)]
    (control/cancel!
      (:control runtime) (control/reason (ex-data error)))
    (try
      ((:close compilation))
      (catch Throwable secondary
        (.addSuppressed ^Throwable error secondary)))
    (throw error)))

(defn- child-id [branch] (if (map? branch) (:region-id branch) branch))

(defn- canonical
  [variables check!]
  (vec (sort #(access/compare-keys %1 %2 check!) variables)))

(defn- column [v t nullable?] {:variable v :type t :nullable? nullable?})

(defn- merge-column
  [a b]
  (cond
    (nil? a)                b
    (= (:type a) (:type b)) (update b :nullable? #(and % (:nullable? a)))
    (= :data (:type a))     b
    (= :data (:type b))     a
    :else                   (column (:variable b) :data (and (:nullable? a)
                                                             (:nullable? b)))))

(defn- add-columns
  [schema columns]
  (reduce #(update %1 (:variable %2) merge-column %2) schema columns))

(defn- reserve!
  [runtime ^long rows bytes]
  (let [ctl       (:control runtime)
        maximum   (long (:retained-bytes (control/limits ctl)))
        attempted (value/add-charge
                    (long (:retained-bytes (control/usage ctl))) bytes)]
    (control/check-active! ctl)
    (when (or (> rows Integer/MAX_VALUE)
              (not (value/at-most? attempted maximum)))
      (fail! :query-source/limit :reserve
             {:category :retained-bytes :maximum maximum :attempted attempted}))
    (control/reserve! ctl {:retained-bytes bytes})))

(defn- containers!
  [runtime ^long rows ^long width]
  (reserve!
    runtime rows
    (value/add-charge (+ 2048 (* 128 width))
                      (value/multiply-charge rows (+ 192 (* 32 width))))))

(defn- checked-list
  [check! ^List tuples]
  (proxy [AbstractList] []
    (size [] (check!) (.size tuples))
    (get [i] (check!) (.get tuples i))))

(defn- boundary-variables
  "Retain future join/equality variables as well as explicit requirements.
  This projects bags only; it never deduplicates witnesses or enters a scope."
  [operators terminal]
  (let [used (mapv
               (fn [{:keys [kind value]}]
                 (let [interface (if (= :access kind)
                                   (get-in value [:path :options])
                                   value)]
                   (into #{}
                         (map :variable)
                         (into (:requires interface) (:columns interface)))))
               operators)]
    (vec (rest (reverse (reductions into terminal (reverse used)))))))

(defn- joined!
  [runtime check! left right]
  (join/hash-join-bounded left right
                          {:check!   check!
                           :reserve! #(reserve! runtime %1 %2)
                           :retain!  #(rt/retain! runtime %)
                           :release! control/release!}))

(defrecord ^:private StepFactory [in cols build]
  plan/IStepFactory
  (-instantiate-step [_ input-cols] (build input-cols)))

(defrecord ^:private MaterializedStep [in cols execute]
  plan/IStep
  (-type [_] :scoped)
  (-execute [_ _ tuples] (execute tuples))
  (-execute-pipe [_ _ _ _] (unsupported!))
  (-sample [_ _ _] (unsupported!))
  (-explain [_ _] "Shared scoped operation"))

(defn- collection-factory [runtime check! {:keys [columns relation] :as spec}]
  (let [variables (mapv :variable columns)]
    (->StepFactory #{} variables
      (fn [input-cols]
        (->MaterializedStep
          (set input-cols) (into input-cols (remove (set input-cols)) variables)
          (fn [tuples]
            (check!)
            (collection/check! runtime (:database spec))
            (:tuples (joined! runtime check!
                       (relation/relation! (zipmap input-cols (range)) tuples)
                              relation))))))))

(defn- rule-factory [runtime check! node spec]
  (let [variables (mapv :variable (:columns spec))]
    (->StepFactory (set (map :variable (:requires spec))) variables
      (fn [input-cols]
        (let [_         (rt/retain!
                          runtime
                          (containers! runtime 0
                                       (+ (count input-cols)
                                          (count (:args node)))))
              positions (native-rules/select-inputs spec node input-cols)
              _         (reset! (:selected-inputs spec) positions)
              output-cols
              (into input-cols (remove (set input-cols)) variables)]
          (->MaterializedStep (set input-cols) output-cols
            (fn [^List tuples]
              (check!)
              (if (.isEmpty tuples) (FastList.)
                  (let [table  (if-let [id (:rule-reference spec)]
                                 (native-rules/reference!
                                   runtime (conj id positions) node input-cols
                                   tuples)
                                 ((:solve! spec) positions input-cols tuples))
                        result (native-rules/call! runtime check! node table
                                                   positions)
                        result (joined! runtime check!
                                 (relation/relation! (zipmap input-cols (range))
                                                     tuples) result)]
                    (ensure! (= output-cols
                                (mapv key (sort-by val (:attrs result))))
                             :execution)
                    (:tuples result))))))))))

(defn- negation-factory [runtime check! {:keys [requires program]}]
  (let [variables (mapv :variable requires)]
    (->StepFactory (set variables) []
      (fn [input-cols]
        (->MaterializedStep (set input-cols) input-cols
          (fn [^List tuples]
            (check!)
            (if (.isEmpty tuples) (FastList.)
                (let [output-token (volatile! nil)]
                  (try
                    (let [result
                          (rt/with-workspace runtime [(:runtime program)]
                            (fn [workspace]
                              (rt/retain! workspace
                                (reserve! workspace (.size tuples)
                                  (value/add-charge
                                    (+ 2048 (* 128 (count variables)))
                                    (value/multiply-charge (.size tuples)
                                      (+ 512 (* 64 (count variables)))))))
                              (let [outer (relation/relation!
                                            (zipmap input-cols (range)) tuples)
                                    input (relation/project-distinct
                                            (assoc outer :tuples
                                                   (checked-list check! tuples))
                                            variables)
                                    body  ((:run! program) input)
                                    ;; A not-join local may have the same
                                    ;; spelling
                                    ;; as an outer column. Only its declared
                                    ;; join
                                    ;; variables participate in subtraction.
                                    bad   (assoc body :attrs
                                                 (select-keys (:attrs body)
                                                              variables))]
                                (ensure! (or (.isEmpty ^List (:tuples body))
                                             (= (set variables)
                                                (set (keys (:attrs bad)))))
                                         :execution)
                                (join/subtract-rel-bounded outer bad
                                  {:check! check!
                                   :reserve! #(reserve! workspace %1 %2)
                                   ;; Transfer the output lease after the child
                                   ;; workspace releases its temporary
                                   ;; resources.
                                   :retain! #(vreset! output-token %)
                                   :release! control/release!}))))]
                      (rt/retain! runtime @output-token)
                      (:tuples result))
                    (catch Throwable e
                      (when-let [token @output-token] (control/release! token))
                      (throw e)))))))))))

(defn- pure-spec [node schema check!]
  (let [args      (:args node)
        f         (get-in node [:fn :symbol])
        variables (into #{} (keep #(when (instance? Variable %) (:symbol %)))
                        args)
        ;; A local predicate consumes bindings, including nulls, before a fact
        ;; can narrow their schema. Possible fact outputs are not its inputs.
        inputs    (mapv #(column % :data true) (canonical variables check!))]
    (when-not (expression/flat-scalar? node)
      (unsupported!))
    (cond
      (instance? Predicate node)
      {:requires inputs
       :columns (if (and (= 'some? f)
                         (= 1 (count args))
                         (instance? Variable (first args)))
                  [(column (:symbol (first args)) :data false)] [])}
      (instance? Function node)
      (let [arg       (first args)
            copy?     (and (#{'identity 'ground} f)
                           (= 1 (count args)))
            variable  (get-in node [:binding :variable :symbol])
            tuple     (:bindings (:binding node))
            variables (mapv #(get-in % [:variable :symbol]) tuple)]
        (cond
          (and copy?
               (instance? Constant arg)
               (vector? (:value arg))
               (instance? datalevin.parser.BindTuple (:binding node))
               (= (count tuple) (count (:value arg)) (count (set variables)))
               (every? #(instance? datalevin.parser.BindScalar %) tuple))
          {:requires []
           :columns (mapv (fn [v x] (column v (value/inferred-type x) (nil? x)))
                          variables (:value arg))}
          (nil? variable) (unsupported!)
          :else
          {:requires (if (and copy?
                              (instance? Variable arg))
                       [(assoc (or (schema (:symbol arg))
                                   (column (:symbol arg) :data true)) :nullable?
                               true)] inputs)
           :columns [(cond
                       (not copy?) (column variable :data false)
                       (instance? Constant arg)
                       (column variable (value/inferred-type (:value arg))
                               false)
                       :else (assoc (or (schema (:symbol arg))
                                        (column variable :data true))
                                    :variable variable :nullable? false))]}))
      :else (unsupported!))))

(defn- pure-factory [runtime check! node spec literal-output]
  (let [exports (mapv :variable (:columns spec))]
    (->StepFactory (set (map :variable (:requires spec))) exports
      (fn [input-cols]
        (let [output-cols (into input-cols (remove (set input-cols)) exports)
              attrs       (zipmap input-cols (range))
              form        (parser/source node)
              temporary   (when literal-output
                            (loop []
                              (check!)
                              (let [v (gensym "?literal_result__")]
                                (if (contains? attrs v) (recur) v))))
              forms
              (if temporary
                ;; Keep function nil filtering and predicate equality in
                ;; the existing resolver. The temporary never crosses
                ;; this scalar step's public column layout.
                [(assoc form 1 temporary)
                 [(list '= literal-output temporary)]]
                [form])]
          (->MaterializedStep (set input-cols) output-cols
            (fn [tuples]
              (check!)
              (let [^List tuples
                    tuples
                    token    (containers! runtime
                                          (if temporary (*' 2 (.size tuples))
                                            (.size tuples))
                                          (+ (count output-cols)
                                             (if temporary 1 0)))
                    success? (volatile! false)]
                (try
                  (let [context  {:rels [(relation/relation!
                                           attrs (checked-list check! tuples))]
                                  :sources {} :rules {}
                                  :prepare-call (partial expression/prepare-call
                                                         runtime)}
                        resolved (reduce resolve/resolve-clause context forms)
                        result   (reduce #(joined! runtime check! %1 %2)
                                         (:rels resolved))
                        ^List rows
                        (:tuples result)
                        output   (FastList. (.size rows))]
                    (dotimes [i (.size rows)]
                      (check!)
                      (let [^objects row (.get rows i)]
                        (.add output
                              (object-array
                                (mapv #(aget row (int (get (:attrs result) %)))
                                      output-cols)))))
                    (rt/retain! runtime token)
                    (vreset! success? true)
                    output)
                  (finally (when-not @success?
                             (control/release! token))))))))))))

(defn- branch-input! [runtime check! boundary branch input-cols ^List tuples]
  (let [columns  (:inputs branch)
        width    (count columns)
        renamed? (#{:rule :grouped-query} (:kind boundary))
        token    (containers! runtime (.size tuples) width)
        success? (volatile! false)]
    (try
      (let [seen   (QueryKey$KeySet.)
            output (FastList.)
            attrs  (zipmap input-cols (range))]
        (dotimes [i (.size tuples)]
          (check!)
          (let [^objects outer (.get tuples i)
                routed?        (every? (fn [[v x]]
                                         (or (not (contains? attrs v))
                                             (QueryKey/equals
                                               x (aget outer (int (attrs v))))))
                                       (:restore branch))]
            (when routed?
              (let [values
                    (mapv (fn [{:keys [variable type nullable?]}]
                            (check!)
                            (let [[tag actual] (get (:arguments branch)
                                                    variable)
                                  source       (if renamed? actual variable)
                                  x
                                  (if (contains? (:bindings branch) variable)
                                    (get (:bindings branch) variable)
                                    (do (ensure! (and (or (not renamed?)
                                                          (= :var tag))
                                                      (contains?
                                                        attrs source))
                                                 :execution)
                                        (aget outer (int (attrs source)))))]
                              (ensure! (if (nil? x) nullable?
                                         (value/matches-type? type x check!))
                                       :execution)
                              x)) columns)]
                (when (.add seen values)
                  (.add output (object-array values)))))))
        (rt/retain! runtime token)
        (vreset! success? true)
        (relation/relation! (zipmap (map :variable columns) (range)) output))
      (finally (when-not @success? (control/release! token))))))

(defn- scope-factory [runtime check! boundary run-region]
  (->StepFactory (set (map :variable (:inputs boundary)))
                 (mapv :variable (:columns boundary))
    (fn [input-cols]
      (let [output-cols (into input-cols (remove (set input-cols))
                              (map :variable (:columns boundary)))]
        (->MaterializedStep (set input-cols) output-cols
          (fn [tuples]
            (check!)
            (scope/check! runtime boundary)
            (let [results
                  (mapv (fn [branch]
                          (let [input (branch-input! runtime check!
                                                     boundary branch
                                                     input-cols tuples)]
                            {:region-id (:region-id branch)
                             :relation (run-region (:region-id branch)
                                                   input)}))
                        (filterv (complement :empty?)
                                 (:branches boundary)))
                  result (scope/finish! runtime boundary results)
                  outer  (relation/relation! (zipmap input-cols (range)) tuples)
                  result (joined! runtime check! outer result)]
              (ensure! (= output-cols (mapv key (sort-by val (:attrs result))))
                       :execution)
              (:tuples result))))))))

(declare finish-relation!)

(defn- grouped-factory [runtime check! site run-region branch]
  (let [variables (:outputs site)
        child     (first (:branches site))]
    (->StepFactory (set (map second (vals (:arguments branch)))) variables
      (fn [input-cols]
        (->MaterializedStep
          (set input-cols) (into input-cols (remove (set input-cols)) variables)
          (fn [outer]
            (check!)
            (if (.isEmpty ^List outer)
              outer
              (let [seed   (if branch (branch-input! runtime check! site branch
                                                     input-cols outer)
                               (relation/relation!
                                 {} (doto (FastList.) (.add (object-array 0)))))
                    rows   (finish-relation! runtime (:query site)
                                             (run-region child seed) nil)
                    _      (rt/retain!
                             runtime
                             (containers! runtime (count rows)
                                          (count variables)))
                    tuples (FastList. (count rows))]
                (doseq [row rows] (check!) (.add tuples (object-array row)))
                (:tuples (joined! runtime check!
                           (relation/relation! (zipmap input-cols (range))
                                               outer)
                           (relation/relation! (zipmap variables (range))
                                               tuples)))))))))))

(defn- conditional-group [runtime check! site parent child schema run-region]
  (when-let [{:keys [inner outer]} (grouped/lookup-key site parent child
                                                       schema)]
    (let [branch {:region-id (:region-id child) :inputs [inner]
                  :arguments {(:variable inner) [:var (:variable outer)]}}]
      {:columns [outer] :branches [(:region-id child)]
       :build (fn [inputs]
                {:inputs inputs :branches [branch]
                 :step (grouped-factory runtime check! site run-region
                                        branch)})})))

(defn- core-schema [region native-specs initial produced check!]
  (if (empty? (:core-clauses region))
    (with-meta initial {:constant-constraints []})
    (let [operations
          (mapv (fn [{:keys [node path]}]
                  (check!)
                  (let [native? (or (instance? Pattern node)
                                    (instance? RuleExpr node)
                                    (instance? Not node))
                        spec    (if native? (get native-specs path)
                                  (pure-spec node {} check!))
                        arg     (first (:args node))
                        copied  (when (and (instance? Function node)
                                           (#{'identity 'ground}
                                             (get-in node [:fn :symbol]))
                                           (= 1 (count (:args node)))
                                           (instance? Variable arg))
                                  [(:symbol arg)
                                   (get-in node [:binding :variable :symbol])])]
                    {:node node :native? native? :spec spec :copied copied}))
                (:core-clauses region))
          literal? (:literal-vars region)
          outputs  (mapcat #(get-in % [:spec :columns]) operations)
          replaced (set/difference
                     (set/intersection (set (keys (:bindings region)))
                                      (set (map :variable outputs)))
                     produced literal?)
          ;; Keep type evidence until propagation finishes. A conflicting pair
          ;; must not become an unknown that a later producer can narrow again.
          add-column
          (fn [evidence {:keys [variable type nullable?]}]
            (check!)
            (update evidence variable
              (fn [before]
                {:types (cond-> (or (:types before) #{})
                          (not= :data type) (conj type))
                 :nullable? (and nullable?
                                 (get before :nullable? true))})))
          evidence (reduce add-column {} (vals (apply dissoc initial replaced)))
          evidence (reduce add-column evidence (remove #(literal? (:variable %))
                                                       outputs))
          copies   (keep (fn [{:keys [copied]}]
                           (when (and copied
                                      (not (literal? (second copied))))
                             copied)) operations)
          propagate
          (fn [evidence]
            (loop [known evidence]
              (check!)
              (let [next (reduce (fn [known [from to]]
                                   (check!)
                                   (update-in known [to :types] into
                                              (get-in known
                                                      [from :types])))
                                 known copies)]
                (if (= known next) known (recur next)))))
          evidence (propagate evidence)
          ;; A caller binding can seed its own copy cycle. Keep that type when
          ;; no independent body producer has supplied type evidence for it.
          evidence (propagate (reduce add-column evidence
                                (keep
                                  #(when (empty? (get-in evidence [% :types]))
                                    (get initial %)) replaced)))
          schema   (into {} (map (fn [[v {:keys [types nullable?]}]]
                                   [v (column v (if (= 1 (count types))
                                                  (first types) :data)
                                              nullable?)])) evidence)
          constraints
          (into (vec (mapcat #(get-in % [:spec :constant-constraints])
                             operations))
            (mapcat (fn [{:keys [node native? spec]}]
                      (filter #(literal? (:variable %))
                        (:columns (if native? spec
                                    (pure-spec node schema check!))))))
                operations)]
      (with-meta schema {:constant-constraints constraints}))))

(defn- schemas [compiled native-specs root-columns check!]
  (reduce
    (fn [schemas r]
      (let [id       (:region-id r)
            initial  (if (= id (:root-region compiled))
                       (by-variable root-columns)
                         (into {} (map #(vector % (column % :data true)))
                               (:input-vars r)))
            fact-columns
            (concat (mapcat :columns (:patterns r))
                    (mapcat #(get-in native-specs
                                     [(:path %) :columns])
                            (:core-clauses r)))
            produced (set (map :variable fact-columns))
            initial  (add-columns initial fact-columns)
            ;; A known constraint does not change the type of a body producer.
            ;; Its compatibility is checked at the captured scope boundary.
            initial  (reduce-kv (fn [schema v x]
                                  (if (contains? produced v) schema
                                      (assoc schema v
                                             (column v (value/inferred-type x)
                                                     (nil? x)))))
                                initial (:bindings r))
            initial
            (reduce
              (fn [schema site]
                (if (= :grouped-query (:kind site))
                  (add-columns schema
                               (grouped/columns
                                 site (get schemas (first (:branches site)))))
                  (let [branches
                        (mapv (fn [branch]
                                (let [body (get schemas (child-id branch))]
                                  (if (= :rule (:kind site))
                                    (reduce (fn [m [v [tag actual]]]
                                              (if (= :var tag)
                                                (update m actual merge-column
                                                        (assoc
                                                          (or (body v)
                                                              (column v :data
                                                                      true))
                                                          :variable actual)) m))
                                            {} (:arguments branch))
                                    (add-columns body
                                      (map
                                        (fn [[v _]] (column v :keyword false))
                                        (get-in compiled
                                                [:regions (child-id branch)
                                                 :patterns 0 :restore]))))))
                              (filter #(get-in compiled
                                               [:regions (child-id %) :live?])
                                      (:branches site)))
                        outputs
                        (mapv (fn [v]
                                (let [cs (mapv #(or (get % v) (get schema v)
                                                    (column v :data true))
                                               branches)]
                                  (column v
                                          (if
                                            (and (seq cs)
                                                 (apply = (map :type cs)))
                                            (:type (first cs)) :data)
                                          (boolean (some :nullable? cs)))))
                              (canonical (:exports site) check!))]
                    (add-columns schema outputs)))) initial
              (filter #(and (= id (:parent-region %))
                            (not= :negation (:kind %))) (:sites compiled)))
            final    (core-schema r native-specs initial produced check!)]
        (assoc schemas id final))) {} (reverse (:regions compiled))))

(defn- branch-output [id schema]
  {:region-id id :columns (vec (vals schema))
   :constant-constraints (:constant-constraints (meta schema))})

(defn- core-seeds!
  "Prove caller columns independently of a scoped child's outputs. Ready
  native/local producers and scalar steps can run before the scoped call;
  possible mapped outputs and sibling scope exports cannot seed themselves."
  [runtime check! compiled id native-specs inputs]
  (if-not (some #(and (= id (:parent-region %)) (seq (:branches %)))
                (:sites compiled)) inputs
    (let [region (nth (:regions compiled) id)
          nodes  (:core-clauses region)
          width  (count (:available-vars region))]
      ;; The returned column vector survives the temporary proof workspace.
      ;; Keep its container lease with the compilation until cleanup.
      (rt/retain! runtime (containers! runtime 1 width))
      (rt/with-workspace runtime
        (fn [workspace]
          ;; Bound all retained proof maps/queues before iterative propagation.
          (rt/retain! workspace
                      (containers! workspace (inc (count nodes))
                                   (+ width (count nodes))))
          (loop [known   (by-variable inputs)
                 pending nodes]
            (check!)
            (let [[columns pending progressed?]
                  (reduce
                    (fn [[known pending progressed?]
                         {:keys [node path] :as entry}]
                      (check!)
                      (let [spec     (if (or (instance? Pattern node)
                                             (instance? RuleExpr node)
                                             (instance? Not node))
                                       (get native-specs path)
                                       (pure-spec node known check!))
                            extended (when
                                       (and spec
                                            (every? #(dependency/supplies?
                                                      (known (:variable %)) %)
                                                    (:requires spec)))
                                       (dependency/extend-columns
                                         known (:columns spec)))]
                        (if extended [extended pending true]
                            [known (conj pending entry) progressed?])))
                    [known [] false] pending)]
              (if (and progressed?
                       (seq pending)) (recur columns pending)
                  (mapv columns (canonical (keys columns) check!))))))))))

(defn- scope-required-vars [site region-inputs]
  (if (= :rule (:kind site))
    (into #{} (mapcat (fn [branch]
                       (keep (fn [v]
                               (let [[tag name] (get (:arguments branch) v)]
                                 (when (= :var tag) name)))
                         (set/union (:required-inputs branch)
                                    (get region-inputs (child-id branch))))))
      (:branches site))
    (into (set (:required-inputs site))
          (mapcat #(get region-inputs (child-id %))) (:branches site))))

(defn- region-inputs!
  "Carry body dependencies through scoped calls. Local producers can satisfy
  them; a possible caller binding becomes required only when the body needs it."
  [runtime check! compiled native-specs all-schemas]
  (reduce
    (fn [inputs r]
      (check!)
      (assoc inputs (:region-id r)
        (rt/with-workspace runtime
          (fn [workspace]
            (let [sites (filter #(= (:region-id r) (:parent-region %))
                                (:sites compiled))
                  _     (rt/retain!
                          workspace
                          (containers! workspace
                                       (+ (count sites)
                                          (count (:core-clauses r))
                                          (count (:patterns r)))
                                       (count (:available-vars r))))
                  operations
                  (into (mapv (fn [{:keys [node path]}]
                                (check!)
                                (let [spec (if (or (instance? Pattern node)
                                                   (instance? RuleExpr node)
                                                   (instance? Not node))
                                             (get native-specs path)
                                             (pure-spec
                                               node
                                               (get all-schemas (:region-id r))
                                               check!))]
                                  {:requires (set
                                               (map :variable (:requires spec)))
                                   :columns (set
                                              (map :variable
                                                   (:columns spec)))}))
                              (:core-clauses r))
                    (concat (map #(hash-map :requires #{} :columns
                                            (set (map :variable (:columns %))))
                                 (:patterns r))
                            (map #(hash-map :requires
                                            (scope-required-vars % inputs)
                                           :columns (if (= :negation (:kind %))
                                                      #{} (:exports %)))
                                 sites)))]
              (loop [required #{}]
                (check!)
                (let [[known pending]
                      (loop [known   (into required (keys (:bindings r)))
                             pending operations]
                        (check!)
                        (if-let [ready (some
                                         #(when (set/subset? (:requires %)
                                                             known) %) pending)]
                          (recur (into known (:columns ready))
                                 (filterv #(not (identical? ready %)) pending))
                          [known pending]))
                      missing
                      (set/difference (into #{} (mapcat :requires)
                                            pending) known)
                      roots (set/difference missing (into #{} (mapcat :columns)
                                                          pending))
                      next  (into required
                                  (set/intersection (:input-vars r)
                                                    (if (seq roots) roots
                                                      missing)))]
                  (if (= required next) required (recur next)))))))))
    {} (reverse (:regions compiled))))

(defn- with-region-inputs! [runtime check! compiled native-specs all-schemas f]
  ;; Only scoped calls consume these dependencies. Their map is planning
  ;; scratch: no inferred input map survives in an executable operator.
  (if-not (some #(seq (:branches %)) (:sites compiled))
    (f {})
    (let [token (containers! runtime (count (:regions compiled))
                  (reduce + 0 (map #(count (:input-vars %))
                                   (:regions compiled))))]
      (try (f (region-inputs! runtime check! compiled native-specs all-schemas))
           (finally (control/release! token))))))

(defn- scope-parent-columns [site schema known-inputs child-schemas
                             region-inputs check!]
  (let [actual   (by-variable known-inputs)
        required (scope-required-vars site region-inputs)
        needed
        (if (= :rule (:kind site))
          (set/union required (set/intersection (:exports site)
                                                (set (keys actual))))
          (set/union required
                     (set/intersection (:exports site)
                                       (set (map :variable known-inputs)))
                     (into #{}
                           (mapcat #(set/difference (:exports site)
                                                    (set
                                                      (keys
                                                        (get child-schemas
                                                             (child-id %))))))
                           (:branches site))))]
    ;; Required inputs may wait for a preceding fact or explicit null filter.
    ;; An optional caller seed cannot require its own future body output type.
    (mapv #(or (when (contains? required %) (schema %)) (actual %) (schema %)
               (column % :data true))
      (canonical needed check!))))

(defn- conditional-union
  "Capture optional typed interfaces for a flat positive external union.
  Potential caller outputs are alternatives, never seeds. The selected
  dependency schedule must supply every chosen key before execution."
  [runtime check! compiled parent site boundary branch-outputs run-region]
  (let [root      (nth (:regions compiled) parent)
        ids       (mapv child-id (:branches site))
        children  (mapv #(nth (:regions compiled) %) ids)
        peers     (filterv #(= parent (:parent-region %)) (:sites compiled))
        constant? (fn [{:keys [node]}]
                    (and (instance? Function node)
                         (#{'ground 'identity} (get-in node [:fn :symbol]))
                         (= 1 (count (:args node)))
                         (instance? Constant (first (:args node)))
                         (some? (:value (first (:args node))))))
        eligible? (and (empty? (:path root))
                       (= :union (:kind site))
                       (empty? (:inputs boundary))
                       (empty? (:required-inputs site))
                       (<= 1 (count ids) 8)
                       (not-any? #(some #{(:parent-region %)} ids)
                                 (:sites compiled))
                       (every? #(and (seq (:patterns %))
                                     (= 1
                                        (count (set (map :source-symbol
                                                         (:patterns %)))))
                                     (every? constant? (:core-clauses %)))
                               children))]
    (when eligible?
      (let [outside (into (into (:input-vars root)
                                (mapcat #(map :variable (:columns %)))
                                (:patterns root))
                          (mapcat :exports) (remove #(= (:path %) (:path site))
                                                    peers))
            keys    (into []
                      (keep (fn [v]
                              (let [columns (mapv
                                              #(some
                                                (fn [c]
                                                  (when (= v (:variable c)) c))
                                                    (mapcat :columns
                                                            (:patterns %)))
                                              children)
                                    c       (first columns)]
                                (when (and (contains? outside v)
                                           (every? some? columns)
                                           (not= :data (:type c))
                                           (every? #(= (:type c) (:type %))
                                                   columns))
                                  (assoc c :nullable? false)))))
                      (canonical (:exports site) check!))]
        (when (<= 1 (count keys) 3)
          {:columns keys :branches ids
           :build (fn [inputs]
                    (let [b (scope/interfaces! runtime compiled
                                               (:site-index boundary) inputs
                                               branch-outputs)]
                      {:inputs (:inputs b)
                       :step (scope-factory runtime check! b run-region)
                       :branches (mapv #(select-keys % [:region-id :inputs])
                                       (:branches b))}))})))))

(defn- boundary-factory [runtime check! boundary run-region]
  (if (= :negation (:kind boundary))
    (let [branch    (first (:branches boundary))
          variables (mapv :variable (:inputs boundary))
          program   {:runtime runtime
                     :run! (fn [input]
                             (if (:empty? branch)
                               (relation/relation! (zipmap variables (range))
                                                   (FastList.))
                               (run-region (:region-id branch) input)))}]
      (negation-factory runtime check! {:requires (:inputs boundary)
                                        :program program}))
    (scope-factory runtime check! boundary run-region)))

(defn- caller-bindings? [compiled]
  (and (some #(= :rule (:kind %)) (:sites compiled))
       (some (fn [site]
               (let [id      (:parent-region site)
                     outside (into
                               (into #{} (mapcat #(map :variable (:columns %)))
                                     (get-in compiled [:regions id :patterns]))
                               (mapcat :exports)
                               (filter #(and (= id (:parent-region %))
                                             (not= (:path site) (:path %)))
                                 (:sites compiled)))]
                 (seq (set/intersection outside (:exports site)))))
             (:sites compiled))))

(defn- scope-bindings
  [runtime check! compiled native-specs index site schema all-schemas
   region-inputs
   branch-outputs boundary run-region]
  (let [id            (:parent-region site)
        region-inputs (select-keys region-inputs
                                   (map child-id (:branches site)))
        potential     (scope-parent-columns site schema (vec (vals schema))
                                            all-schemas region-inputs check!)
        maximal       (scope/interfaces! runtime compiled index potential
                                         branch-outputs)
        columns       (:inputs maximal)]
    (rt/retain!
      runtime
      (containers! runtime (inc (count region-inputs))
                   (+ (count columns)
                      (long (reduce + 0 (map count (vals region-inputs)))))))
    {:boundary maximal
     :columns columns :optional? (not= (set (map :variable columns))
                                       (set (map :variable (:inputs boundary))))
     :build (fn [inputs selected]
              (let [seeds  (core-seeds! runtime check! compiled id native-specs
                                        inputs)
                    parent (scope-parent-columns site schema seeds all-schemas
                                                 region-inputs check!)
                    parent (vals (merge (by-variable selected)
                                        (by-variable parent)))
                    b
                    (scope/interfaces! runtime compiled index
                      (vec (sort #(access/compare-keys (:variable %1)
                                                       (:variable %2) check!)
                                 parent)) branch-outputs)]
                {:boundary b :step (boundary-factory runtime check! b
                                                     run-region)}))}))

(defrecord ^:private Program [runtime compilation planned root input regions
                              state runner])

(defn- witness-comparison [runtime inputs returned node]
  (let [operand        (fn [{v :symbol}]
                         ;; Ordinary access unifies shared cells, then uses the
                         ;; returned representation when applying residuals.
                         (if-some [i (returned v)]
                           (fn [_ row] (nth row i))
                           (let [i (int (inputs v))]
                             (fn [^objects outer _] (aget outer i)))))
        [left right]   (mapv operand (:args node))
        compare-values (resolve/resolve-pred (get-in node [:fn :symbol]) {})]
    (fn [outer row]
      (control/check-active! (:control runtime))
      (compare-values (left outer row) (right outer row)))))

(defn- witness-lookup [runtime region core input-cols operators]
  ;; Subtraction observes only the correlation keys of a negative body.
  ;; A single keyed access followed by row comparisons needs no materialized
  ;; provider relation. All other selected schedules keep their normal steps.
  (when (= :negative (peek (:path region)))
    (let [[first-op & residual]
          operators
          access  (:value first-op)
          options (get-in access [:path :options])
          method  (get-in access [:path :implementation])
          nodes   (into {} (map (fn [{:keys [path node]}] [(core path) node]))
                        (:core-clauses region))
          preds   (mapv #(when (= :core (:kind %))
                          (nodes (get-in % [:value :id]))) residual)]
      (when (and (= :access (:kind first-op))
                 (seq (:requires options))
                 (inl/implements-protocol? cursor/IWitnessLookup method)
                 (= (set input-cols) (:required-vars region))
                 (seq preds)
                 (every? #(and (instance? Predicate %)
                               (#{'= 'not= '< '<= '> '>=}
                                 (get-in % [:fn :symbol]))
                               (= 2 (count (:args %)))
                               (every? (fn [arg] (instance? Variable arg))
                                       (:args %))) preds))
        (let [inputs   (zipmap input-cols (range))
              returned (zipmap (map :variable (:columns options)) (range))
              step
              (->MaterializedStep (set input-cols) input-cols
                (fn [tuples]
                  (let [checks (mapv #(witness-comparison
                                       runtime inputs returned %) preds)]
                    (cursor/-matching-inputs! method access input-cols
                                              tuples
                      (fn [outer row] (every? #(% outer row) checks))))))]
          [input-cols [step]
           [{:operator-id 0 :kind :witness-lookup :inputs input-cols
             :outputs input-cols
             :source (:source-symbol options)
             :alternative-id (:alternative-id options)
             :covers (:covers options)
             :predicates (mapv #(get-in % [:fn :symbol]) preds)}]])))))

(defn- operator-description [compiled native-specs region-id paths index
                             {:keys [kind value]} inputs outputs]
  (let [path (get paths (:id value))
        node (:node (some #(when (= path (:path %)) %)
                          (get-in compiled [:regions region-id :core-clauses])))
        site (some #(when (= path (:path %)) %) (:sites compiled))
        options
        (get-in value [:path :options])]
    (cond-> {:operator-id index :kind (if (= :access kind) :access
                                       (cond
                                         (:collection? (get native-specs path))
                                         :collection
                                         (instance? Pattern node) :native
                                         (instance? RuleExpr node) :rule
                                         (instance? Not node) :negation
                                         (instance? Function node) :function
                                         (instance? Predicate node) :predicate
                                         :else (:kind site)))
             :inputs inputs :outputs outputs}
      (= :core kind) (assoc :core-id (:id value) :path path)
      (:union-estimate value) (assoc :binding-inputs (:binding-inputs value))
      (= :access kind) (assoc :source (:source-symbol options) :alternative-id
                              (:alternative-id options)
                             :covers (:covers options))
      (or (instance? Function node) (instance? Predicate node))
      (assoc :function (get-in node [:fn :symbol])))))

(defn- terminal-query! [compiled]
  (let [parsed (:parsed compiled)
        constants
        (get-in compiled [:regions (:root-region compiled) :bindings])]
    (let [aggregate? (fn [element]
                       (and (parser/aggregate? element)
                            (#{'count 'count-distinct 'sum 'avg 'min 'max}
                              (get-in element [:fn :symbol]))
                            (= 1 (count (:args element)))
                            (instance? Variable (first (:args element)))))]
      (doseq [element (parser/find-elements (:qfind parsed))]
        (when-not (or (instance? Variable element) (aggregate? element))
          (unsupported!)))
      (doseq [predicate (:qhaving parsed)]
        (when-not
          (and (expression/scalar-functions (get-in predicate [:fn :symbol]))
               (every? #(or (instance? Constant %) (aggregate? %)
                            ;; A grouping value, read from its find column.
                            (and (instance? Variable %)
                                 (some (fn [element]
                                         (and (instance? Variable element)
                                              (= (:symbol element)
                                                 (:symbol %))))
                                       (parser/find-elements
                                         (:qfind parsed)))))
                       (:args predicate)))
          (unsupported!))))
    (when (and (not (or (instance? FindRel (:qfind parsed))
                       (instance? FindColl (:qfind parsed))))
               (or (:qlimit parsed) (:qoffset parsed)))
      (unsupported!))
    (reduce (fn [parsed key]
              (let [x (get parsed key)
                    x (if (symbol? x) (get constants x ::missing) x)]
                (ensure! (or (nil? x) (= -1 x)
                             (and (integer? x)
                                  (<= (if (= key :qlimit) 1 0) x
                                      Long/MAX_VALUE)))
                         :execution)
                (assoc parsed key x))) parsed [:qlimit :qoffset])))

(defn- input! [runtime check! compiled input-columns input-tuples]
  (let [root       (:root-region compiled)
        constants  (get-in compiled [:regions root :bindings])
        supplied   (by-variable input-columns)
        columns
        (into input-columns
          (map (fn [v] (column v (value/inferred-type (get constants v))
                               (nil? (get constants v)))))
          (canonical (set/difference (set (keys constants))
                                     (set (keys supplied))) check!))
        _
        (ensure! (set/subset? (set (map :variable columns))
                             (get-in compiled [:regions root :input-vars]))
                 :execution)
        tuples     (FastList.)
        source     (if (nil? input-tuples) (do (ensure! (empty? input-columns)
                                                        :execution)
                                             [[]]) input-tuples)
        input-vars (mapv :variable input-columns)
        read-item! (inputs/item-reader source)]
    (loop []
      (check!)
      (when-let [[tuple] (read-item!)]
        (rt/retain! runtime (containers! runtime 1 (count columns)))
        (let [row    (inputs/tuple-row (:control runtime) input-vars tuple)
              values (mapv (fn [{:keys [variable type nullable?]}]
                             (let [x (if (contains? row variable)
                                       (get row variable)
                                       (get constants variable))]
                               (ensure! (if (nil? x) nullable?
                                          (value/matches-type? type x check!))
                                        :execution)
                               x)) columns)]
          (rt/retain-copy! runtime values)
          (.add tuples (object-array (value/owned-copy values check!))))
        (recur)))
    {:columns columns :relation
       (relation/relation! (zipmap (map :variable columns) (range)) tuples)}))

(defn- boundaries! [runtime check! compiled native-specs root-columns]
  (let [all-schemas (schemas compiled native-specs root-columns check!)
        boundaries  (volatile! [])]
    (with-region-inputs! runtime check! compiled native-specs all-schemas
      (fn [region-inputs]
        (letfn [(region! [id inputs]
                  (check!)
                  (let [schema (add-columns (get all-schemas id) inputs)
                        seeds  (core-seeds! runtime check! compiled id
                                            native-specs inputs)]
                    (doseq [[index site] (map-indexed vector (:sites compiled))
                            :when (and (= id (:parent-region site))
                                       (seq (:branches site)))]
                      (if (= :grouped-query (:kind site))
                        (region! (first (:branches site)) [])
                        (let [parent
                              (scope-parent-columns site schema seeds
                                                    all-schemas
                                                    region-inputs check!)
                              outputs  (mapv
                                         (fn [b]
                                           (branch-output (child-id b)
                                                          (get all-schemas
                                                               (child-id b))))
                                         (:branches site))
                              boundary (scope/interfaces! runtime compiled index
                                                          parent outputs)]
                          (vswap! boundaries conj boundary)
                          (doseq [branch (:branches boundary)
                                  :when (not (:empty? branch))]
                            (region! (:region-id branch)
                                     (:inputs branch))))))))]
          (when (get-in compiled [:regions (:root-region compiled) :live?])
            (region! (:root-region compiled) root-columns))
          @boundaries)))))

(defn- prune-empty-collections! [runtime compilation specs]
  ;; Unlike a provider estimate, a complete owned local match is an exact
  ;; no-fact proof for every possible upstream binding. Propagate it before
  ;; typed dependency selection, including through native rule/union scopes.
  (let [compiled  (:compiled compilation)
        empty-ids (into #{}
                    (keep (fn [r]
                            (when (some (fn [{:keys [path]}]
                                          (let [spec (get specs path)]
                                            (and (:collection? spec)
                                                 (.isEmpty
                                                   ^List
                                                   (get-in spec [:relation
                                                                 :tuples])))))
                                        (:core-clauses r)) (:region-id r))))
                        (:regions compiled))]
    (if (empty? empty-ids) compilation
        (do
          (rt/retain!
            runtime (containers! runtime (count (:regions compiled)) 4))
          (planning/refine! runtime
            (assoc compilation :compiled
                   (update compiled :regions
                     #(mapv
                       (fn [r] (cond-> r (contains? empty-ids (:region-id r))
                                 (assoc :empty? true))) %)))
            [])))))

(defn- compile-program!
  "Compile captured regions and real typed input tuples into executable shared
  steps. This is the revised internal compiler, not a caller-supplied interface
  fixture. Scalar predicates/functions and positive rule/union/attribute sites
  use existing engine operators. Negation uses shared bounded subtraction;
  external fact bodies remain regions in the same acquired source sessions.
  Unsupported core operators reject before
  acquisition. Local collections use controlled shared pattern emission.
  Native initializations use the existing planner and the explicit controlled
  storage boundary within the caller's pinned views."
  [runtime compilation input-columns input-tuples snapshots prepared-input]
  (ensure! (and (identical? (:control runtime)
                            (get-in compilation [:runtime :control]))
                (= (:query-id runtime) (get-in compilation
                                               [:runtime :query-id])))
           :execution)
  (let [runtime      (:runtime compilation)
        compiled     (:compiled compilation)
        root         (:root-region compiled)
        runner       (atom nil)
        state        (atom :compiling)
        program-id   (diagnostics/program! runtime)
        check!       #(do (control/check-active! (:control runtime))
                          (ensure! (not= :closed @state) :execution))
        run-region
        (fn [id input] (check!) (ensure! @runner :execution) (@runner id input))
        _
        (rt/own! runtime #(do (reset! state :closed) (reset! runner nil)))
        _            (terminal-query! compiled)
        _
        (extrema/validate-ignore-nil! runtime compiled
                                      (get-in compilation
                                              [:prepared
                                               :ignore-nil-extrema]))
        entries
        (into {} (map (juxt :symbol identity)) (:entries compilation))
        compile-body!
        (fn [parsed context body-rules bindings columns]
          (let [body (planning/capture! runtime
                                        (filterv :native (:entries compilation))
                                        parsed body-rules
                       bindings (set (map :variable columns)) nil context)
                program
                (compile-program! runtime body columns
                                  (when (seq columns) []) snapshots
                                  nil)]
            {:runtime (:runtime program)
             :compiled (get-in program [:compilation :compiled])
             :core-specs (:core-specs program)
             :run! (fn [seeds]
                     (check!)
                     (ensure! (= :ready @(:state program)) :execution)
                     (if (get (:regions program) (:root program))
                       (@(:runner program) (:root program)
                         (or seeds (:input program)))
                       (relation/relation! {} (FastList.))))}))
        native-specs
        (into {} (for [r (:regions compiled)
                       {:keys [node path literal-terms]} (:core-clauses r)
                       :when (or (instance? Pattern node)
                                 (instance? RuleExpr node) (instance? Not node))
                       :let [source   (:source node)
                             source   (if (or (nil? source)
                                              (instance? DefaultSrc source))
                                        (:default-source r) (:symbol source))
                             database (:native (get entries source))]]
                   [path (assoc (cond
                                  (instance? Not node)
                                  (let [variables
                                        (canonical
                                          (::region/negation-inputs
                                            (meta node)) check!)
                                        columns (mapv #(column % :data true)
                                                      variables)
                                        parsed  (parser/map->Query
                                                  {:qfind (parser/->FindRel
                                                            (mapv
                                                              parser/->Variable
                                                              variables))
                                                   :qin []
                                                   :qwhere (:clauses node)})
                                        context {:default-source source
                                                 :rule-relations
                                                   (or (:rule-relations
                                                         compiled) {})
                                                 :literal-vars
                                                   (::region/negation-literals
                                                     (meta node))}]
                                    {:requires columns :columns []
                                     :negation? true
                                     :program (compile-body!
                                                parsed context (:rules compiled)
                                                (select-keys (:bindings r)
                                                             variables)
                                                columns)})
                                  (instance? RuleExpr node)
                                  (or (native-rules/reference-spec
                                        compiled node source)
                                      (native-rules/prepare!
                                        runtime (:entries compilation)
                                        (:rules compiled) node source
                                        (fn [pattern source]
                                          (let [database
                                                (:native (get entries source))]
                                            (if (collection/owned? database) #{}
                                              (into #{} (map :variable)
                                                (:requires
                                                  (native-plan/spec!
                                                    runtime snapshots database
                                                    pattern []))))))
                                        (fn [parsed context body-rules columns]
                                          (compile-body! parsed context
                                                         body-rules {}
                                                         columns))))
                                  :else
                                  (if (collection/owned? database)
                                    (collection/spec! runtime database node)
                                    (native-plan/spec! runtime snapshots
                                                       database node
                                                       literal-terms)))
                                :database database :source-symbol source
                                :region-id (:region-id r)
                                :selected-inputs (when (instance? RuleExpr node)
                                                   (atom nil)))]))
        compilation  (prune-empty-collections! runtime compilation native-specs)
        compiled     (:compiled compilation)
        input
        (or prepared-input (input! runtime check! compiled input-columns
                                   input-tuples))
        ;; An ordinary invocation's complete owned input is an exact empty
        ;; proof, even when an empty column has no narrow type. Body templates
        ;; use placeholder rows during compilation and receive real seeds later.
        compilation  (if (and prepared-input
                              (.isEmpty ^List
                                        (get-in input [:relation :tuples])))
                       (planning/refine! runtime
                         (update-in compilation [:compiled :regions root] assoc
                                    :empty? true) [])
                       compilation)
        compiled     (:compiled compilation)
        root-columns (:columns input)
        proofs
        (boundaries! runtime check! compiled native-specs root-columns)
        compilation  (planning/refine! runtime compilation proofs)
        _            (doseq [proof proofs] ((:close proof)))
        caller-bindings?
        (caller-bindings? compiled)
        tables       (volatile! nil)
        planned
        (planning/plan! runtime (assoc compilation :root-input-rows
                                       (.size ^List
                                              (get-in input
                                                      [:relation :tuples])))
          (fn [runtime compiled]
              (let [all-schemas (schemas compiled native-specs root-columns
                                         check!)
                    interfaces  (atom {})]
                (with-region-inputs! runtime check! compiled native-specs
                                     all-schemas
                  (fn [region-inputs]
                    (letfn [(region! [id inputs]
                              (check!)
                              (let [r     (nth (:regions compiled) id)
                                    schema
                                    (add-columns (get all-schemas id)
                                                 inputs)
                                    seeds (core-seeds! runtime check! compiled
                                                       id native-specs inputs)
                                    core  (volatile! {})
                                    operators
                                    (volatile! [])
                                    add!  (fn [path requires columns step]
                                            (let [op-id (count @operators)
                                                  op    (access/core-operator!
                                                          runtime id op-id
                                                          requires columns #{}
                                                          step)]
                                              (vswap! core assoc path op-id)
                                              (vswap! operators conj op)))]
                                (doseq [{:keys [node path]} (:core-clauses r)]
                                  (let [native?
                                        (or
                                          (instance? Pattern node)
                                          (instance? RuleExpr node)
                                          (instance? Not node))
                                        spec
                                        (if native?
                                          (get native-specs path)
                                          (pure-spec node schema check!))
                                        output
                                        (get-in
                                          node
                                          [:binding :variable :symbol])
                                        literal-output
                                        (when
                                          (contains?
                                            (:literal-vars r)
                                            output)
                                          output)
                                        spec
                                        (if literal-output
                                          (->
                                            spec
                                            (update
                                              :requires
                                              #(conj
                                                 (filterv
                                                   (fn [c]
                                                     (not=
                                                       literal-output
                                                       (:variable c)))
                                                   %)
                                                 (column
                                                   literal-output
                                                   :data
                                                   true)))
                                            (assoc :columns []))
                                          spec)
                                        factory
                                        (cond
                                          (:negation? spec)
                                          (negation-factory
                                            runtime
                                            check!
                                            spec)

                                          (:collection? spec)
                                          (collection-factory
                                            runtime
                                            check!
                                            spec)

                                          (or
                                            (:rule-reference spec)
                                            (:native-rule-program
                                              spec))
                                          (rule-factory
                                            runtime
                                            check!
                                            node
                                            spec)

                                          native?
                                          (native-plan/factory!
                                            runtime
                                            snapshots
                                            (:database spec)
                                            node
                                            spec
                                            (:core-clauses r)
                                            (:bindings r)
                                            check!
                                            #(joined!
                                               runtime
                                               check!
                                               %1
                                               %2))

                                          :else
                                          (pure-factory
                                            runtime
                                            check!
                                            node
                                            spec
                                            literal-output))]
                                    (add! path (:requires spec)
                                          (:columns spec)
                                          (cond-> factory
                                            (and (not native?)
                                                 (#{'identity 'ground}
                                                   (get-in node
                                                           [:fn :symbol])))
                                            (assoc :scalar-estimate
                                                   :at-most-one)))))
                                (doseq [[index site]
                                        (map-indexed vector (:sites compiled))
                                        :when (= id (:parent-region site))]
                                  (if (= :grouped-query (:kind site))
                                    (let [child-id (first (:branches site))]
                                      (region! child-id [])
                                      (add! (:path site) []
                                            (grouped/columns
                                              site (get all-schemas child-id))
                                            (cond->
                                              (grouped-factory
                                                runtime check! site run-region
                                                nil)
                                              (= 1 (count (:sites compiled)))
                                              (assoc :conditional-group
                                                (conditional-group
                                                  runtime check! site r
                                                  (nth (:regions compiled)
                                                       child-id)
                                                  (get all-schemas child-id)
                                                  run-region)))))
                                    (let [parent   (scope-parent-columns
                                                     site schema seeds
                                                     all-schemas region-inputs
                                                     check!)
                                          branch-outputs
                                          (mapv (fn [b]
                                                  (let [id (child-id b)]
                                                    (branch-output
                                                      id
                                                      (get all-schemas id))))
                                                (:branches site))
                                          boundary (scope/interfaces!
                                                     runtime compiled index
                                                     parent branch-outputs)
                                          bindings (when caller-bindings?
                                                     (scope-bindings
                                                       runtime check! compiled
                                                       native-specs index site
                                                       schema
                                                       all-schemas
                                                       region-inputs
                                                       branch-outputs boundary
                                                       run-region))
                                          captured (or (:boundary bindings)
                                                       boundary)]
                                      (doseq [branch (:branches captured)
                                              :when (get-in compiled
                                                            [:regions
                                                             (:region-id
                                                               branch)
                                                             :live?])]
                                        (region! (:region-id branch)
                                                 (:inputs branch)))
                                      (add! (:path site) (:inputs boundary)
                                            (if (= :negation (:kind site)) []
                                              (:columns boundary))
                                            (cond->
                                              (boundary-factory
                                                runtime check! boundary
                                                run-region)
                                              bindings
                                              (assoc :scope-bindings
                                                     (dissoc bindings
                                                             :boundary))
                                              (not= :negation (:kind site))
                                              (assoc :conditional-union
                                                (conditional-union
                                                  runtime check! compiled id
                                                  site boundary
                                                  branch-outputs
                                                  run-region)))))))
                                (swap! interfaces assoc id
                                       {:inputs inputs :operators @operators
                                        :core @core})))]
                      (when (:live? (nth (:regions compiled) root))
                        (region! root root-columns))
                      (vreset! tables @interfaces)
                      @interfaces))))))
        schedules    (planning/schedules runtime planned)
        _
        (when (:diagnostics runtime)
          (let [groups       (:groups planned)
                descriptions (session/explain! runtime groups)
                entries      (into {} (map (juxt :symbol identity))
                                   (:entries compilation))]
            (diagnostics/sources! runtime
              (mapv (fn [description]
                      (let [descriptor (:descriptor
                                         (entries (:source description)))]
                        (assoc description :definition-id
                               (:definition-id descriptor)
                          :definition-fingerprint
                               (:definition-fingerprint descriptor)
                          :scope-id (get-in descriptor [:scope :id]))))
                    descriptions))))
        demand       (some :key-demand schedules)
        build-executable
        (fn [schedules program-id]
        (into {}
              (map (fn [schedule]
                     (let [id   (:region-id schedule)
                           inputs
                           (or (:input-columns schedule)
                               (get-in @tables [id :inputs]))
                           operators
                           (:operators schedule)
                           _    (rt/retain!
                                  runtime
                                  (reserve!
                                    runtime
                                    0
                                    (+
                                      2048
                                      (*
                                        512
                                        (long
                                          (reduce
                                            +
                                            (count operators)
                                            (map
                                              (fn
                                                [{:keys [kind value]}]
                                                (let
                                                  [o
                                                   (if (= :access kind)
                                                     (get-in
                                                       value
                                                       [:path :options])
                                                     value)]
                                                  (+
                                                    (count (:requires o))
                                                    (count (:columns o)))))
                                              operators)))))))
                           live (boundary-variables operators
                                                    (get-in compiled
                                                            [:regions id
                                                             :required-vars]))
                           paths
                           (when (:diagnostics runtime)
                             (into {} (map (fn [[path id]] [id path]))
                                   (get-in @tables [id :core])))
                           [cols steps descriptions]
                           (or (witness-lookup runtime
                                               (get-in compiled [:regions id])
                                               (get-in @tables [id :core])
                                               (mapv :variable inputs)
                                               operators)
                               (reduce (fn [[cols steps descriptions]
                                            [index {:keys [kind value]
                                                    :as operator}]]
                                     (let [step
                                           (if (= :access kind)
                                             (plan/access-step
                                               (:expr value)
                                               (:path value)
                                               (query-access/complete-demand
                                                 :exact
                                                 nil)
                                               (:bounds value)
                                               (:work value)
                                               cols)
                                             (let [step (:step value)]
                                               (if
                                                 (inl/implements-protocol?
                                                   plan/IStepFactory
                                                   step)
                                                 (plan/-instantiate-step
                                                   step
                                                   cols)
                                                 step)))
                                           step
                                           (if
                                             (and
                                               (= :access kind)
                                               (seq
                                                 (get-in
                                                   value
                                                   [:path
                                                    :options
                                                    :requires])))
                                             (let [cols (filterv
                                                          (nth
                                                            live
                                                            index)
                                                          (:cols step))]
                                               (assoc
                                                 step
                                                 :cols cols
                                                 :out  (set cols)))
                                             step)]
                                       [(:cols step) (conj steps step)
                                        (cond-> descriptions
                                          (:diagnostics runtime)
                                          (conj (operator-description
                                                  compiled native-specs id
                                                  paths index operator cols
                                                  (:cols step))))]))
                                   [(mapv :variable inputs) [] []]
                                       (map-indexed vector operators)))
                           _    (when (:diagnostics runtime)
                                  (diagnostics/region!
                                    runtime
                                    (assoc (access/explain! runtime schedule)
                                     :program-id program-id :operators
                                           descriptions)))]
                       [id {:inputs (mapv :variable inputs) :cols cols
                            :steps steps}]))) schedules))
        executable   (build-executable schedules program-id)
        demand-id    (when demand (diagnostics/program! runtime))
        demand-executable
        (when demand (build-executable (:schedules demand)
                                       demand-id))
        make-runner
        (fn [executable program-id]
        (fn [id input]
        (check!)
        (let [{:keys [inputs cols steps]} (get executable id)]
          (ensure!
            (and inputs
                 (= inputs (mapv key (sort-by val (:attrs input)))))
            :execution)
          (let [tuples (loop [tuples (:tuples input)
                              index  0]
                         (check!)
                         (if (= index (count steps)) tuples
                             (let [started
                                   (when
                                     (get-in runtime
                                             [:diagnostics
                                              :intermediate?])
                                     (System/nanoTime))
                                   result (plan/-execute (nth steps index) nil
                                                         tuples)]
                               (check!)
                               (when started
                                 (diagnostics/operator! runtime program-id id
                                                        index
                                   (.size ^List tuples) (.size ^List result)
                                                        (- (System/nanoTime)
                                                           (long started))))
                               (recur result (inc index)))))]
            (relation/relation! (zipmap cols (range)) tuples)))))
        normal-run   (make-runner executable program-id)
        demand-run   (when demand (make-runner demand-executable demand-id))]
      (reset! runner normal-run)
      (reset! state :ready)
      (assoc (->Program runtime compilation planned root (:relation input)
                        executable state runner)
             :program-id program-id
             :key-demand (when demand
                           (assoc demand
                             :qualify! (fn [input] (reset! runner demand-run)
                                         (demand-run root input))
                             :fallback! (fn [] (reset! runner normal-run)
                                          (normal-run root (:relation input)))))
             :native-extrema (extrema/prepare! runtime compilation
                                               (:groups planned))
             :ignore-nil-extrema (get-in compilation
                                         [:prepared :ignore-nil-extrema])
             :core-specs (into {} (map (fn [[path spec]]
                                        [path
                                         (if-let [selected (:selected-inputs
                                                             spec)]
                                           (-> spec (dissoc :selected-inputs)
                                               (assoc :selected-input-positions
                                                      @selected)) spec)]))
                               native-specs))))

(defn compile!
  "Compile a captured region graph and typed input rows into shared steps.
  All failed construction, including final step assembly, unwinds immediately."
  ([runtime compilation input-columns input-tuples]
   (compile! runtime compilation input-columns input-tuples {}))
  ([runtime compilation input-columns input-tuples snapshots]
   (ensure! (and (identical? (:control runtime)
                             (get-in compilation [:runtime :control]))
                 (= (:query-id runtime) (get-in compilation
                                                [:runtime :query-id])))
            :execution)
   (try (compile-program! runtime compilation input-columns input-tuples
                          snapshots nil)
        (catch Throwable e (fail-program! (:runtime compilation) compilation
                                          e)))))

(defn execute!
  "Execute a compiled region graph once, with no replay of its external paths.
  Return an owned internal Relation; public result shaping runs before cleanup."
  [runtime program]
  (ensure! (and (instance? Program program)
                (identical? (:control runtime)
                            (get-in program [:runtime :control]))
                (= (:query-id runtime) (get-in program [:runtime :query-id]))
                (= :planned @(get-in program [:compilation :state]))
                (compare-and-set! (:state program) :ready :running))
           :execution)
  (control/check-active! (:control runtime))
  (try
    (if (get (:regions program) (:root program))
      (if-let [demand (:key-demand program)]
        (key-demand/run! (:runtime program) demand
          (:qualify! demand) (:fallback! demand))
        (@(:runner program) (:root program) (:input program)))
      (relation/relation! {} (FastList.)))
    (catch Throwable e (fail-program! (:runtime program) (:compilation program)
                                      e))
    (finally (compare-and-set! (:state program) :running :finished))))

(defn- finish-relation!
  "Apply the same witness projection and grouping to derived and public rows.
  Only a public result has a terminal program and consumes the result quota."
  [runtime parsed rel public-program]
  (let [find     (:qfind parsed)
        all-vars (into (vec (parser/find-vars find)) (map :symbol)
                       (:qwith parsed))
        check!   #(control/check-active! (:control runtime))
        ^List tuples
        (:tuples rel)
        n        (.size tuples)
        width    (count all-vars)
        ;; Projection, set indexes, group keys/lists, return maps and window
        ;; vectors are all sized before invoking their shared constructors.
        ;; Measured over 590k rows, their peak, garbage included, stays under
        ;; this per row for every shape but one group per row; values are
        ;; charged as rows are owned.
        token    (reserve! runtime n
                   (value/add-charge (+ 8192 (* 512 width))
                     (value/multiply-charge n (+ 512 (* 64 width)))))
        _        (rt/retain! runtime token)
        collected
        (spill/new-spillable-set nil {:spill-threshold Long/MAX_VALUE
                                      :initial-capacity n})
        context  {:rels [(assoc rel :tuples (checked-list check! tuples))]
                  :sources {} :rules {}}
        _        (doseq [^objects tuple (result/-collect context all-vars)]
                   (check!) (.cons ^clojure.lang.IPersistentCollection collected
                                   (vec tuple)))
        context
        (assoc context :result-set collected :terminal-collected-symbols
               all-vars)
        scalar-row?
        (volatile! false)
        post-process
        (fn [find return-map tuples ordered?]
          (check!)
          (when (instance? FindScalar find)
            (vreset! scalar-row? (boolean (seq tuples))))
          (cond
            (and return-map
                 (instance? FindRel find))
            (result/tuples->return-map
              return-map tuples {:spill-threshold Long/MAX_VALUE} ordered?)
            (and return-map
                 (instance? FindTuple find))
            (first (result/tuples->return-map return-map [(first tuples)]
                                              {:spill-threshold
                                                 Long/MAX_VALUE}))
            :else (execute/-post-process find return-map tuples)))
        process  (execute/result-processor parsed
                   {:check! check!
                    :wrap-aggregate #(extrema/wrap runtime
                                                   (:native-extrema
                                                     public-program)
                                                   (:ignore-nil-extrema
                                                     public-program) %1
                                      (arithmetic/wrap-aggregate runtime %1 %2))
                    :prepare-call (partial expression/prepare-call runtime)
                    :post-process post-process})
        raw      (process parsed context)
        ;; Rows are charged one by one but reserved in chunks.
        owner    (if public-program (:result-owner runtime runtime) runtime)
        charge!  (rt/chunked-charger owner #(rt/retain! owner %))
        own-row! (fn [row]
                   (check!)
                   (if public-program
                     (charge! row true)
                     (do (charge! row)
                         (value/owned-copy row check!))))]
    (check!)
    (let [result
          (cond
            (instance? FindScalar find)
            (when @scalar-row? (first (own-row! [raw])))
            (instance? FindTuple find) (when (some? raw) (own-row! raw))
            (instance? FindColl find) (mapv #(first (own-row! [%])) raw)
            (set? raw) (into (spill/new-spillable-set
                               nil {:spill-threshold Long/MAX_VALUE
                                    :initial-capacity n})
                             (map own-row!) raw)
            :else (mapv own-row! raw))]
      (charge!)
      result)))

(defn result!
  "Finish an executed query and own all public values before closing its
  sessions."
  [runtime program]
  (ensure! (and (instance? Program program)
                (identical? (:control runtime)
                            (get-in program [:runtime :control]))
                (= (:query-id runtime) (get-in program [:runtime :query-id])))
           :execution)
  (try
   (let [rel    (execute! runtime program)
         parsed (terminal-query! (get-in program [:compilation :compiled]))]
     (finish-relation! (:runtime program) parsed rel program))
   (catch Throwable e (fail-program! (:runtime program) (:compilation program)
                                     e))))

(defn run!
  "Compile and finish a captured query inside native read views pinned for the
  entire invocation. No borrowed native context may escape this callback."
  [runtime compilation input-columns input-tuples]
  (ensure! (and (identical? (:control runtime)
                            (get-in compilation [:runtime :control]))
                (= (:query-id runtime) (get-in compilation
                                               [:runtime :query-id])))
           :execution)
  (try
    (native/with-views (filter db/db? (keep :native (:entries compilation)))
      (fn [snapshots]
        (result! runtime (compile! runtime compilation input-columns
                                   input-tuples snapshots))))
    (catch Throwable e (fail-program! (:runtime compilation) compilation e))))

(defn- compile-locals!
  "Plan extracted scalar clauses before opening a cursor. The fetched
  relation supplies the actual input rows when the program runs."
  [runtime parsed fetched]
  (let [columns (mapv #(column % :data true) fetched)
        body    (planning/capture! runtime [] parsed [] {} (set fetched) nil)
        program (compile! runtime body columns [])]
    (fn [rows]
      (rt/retain! runtime (containers! runtime (count rows) (count fetched)))
      (let [tuples (FastList. (count rows))]
        (doseq [row rows]
          (control/check-active! (:control runtime))
          (.add tuples (object-array row)))
        (result! runtime (assoc-in program [:input :tuples] tuples))))))

(defn- placed-relation!
  [runtime compilation input snapshots execute? check! reduction]
  (let [join!   #(joined! runtime check! %1 %2)
        finish! (fn
                  ([q r] (finish-relation! runtime q r {}))
                  ([q r ordering]
                    (finish-relation! runtime q r {:native-extrema ordering})))]
    (if (seq (get-in compilation [:prepared :native-extrema]))
      (site-join/try-plan! runtime compilation input execute? join! finish!
        (fn [groups remaining]
          (let [ordinary (-> compilation (assoc :acquired-groups groups)
                             (update-in [:prepared :planning] merge remaining))
                program  (compile-program! runtime ordinary nil nil snapshots
                                           (select-keys
                                             input [:columns :relation]))]
            (when execute? (result! runtime program)))))
      (or (partial-aggregate/try-plan! runtime compilation input execute?
                                       finish!)
          (semijoin/try-plan! runtime compilation input execute? join! finish!)
          (site-join/try-plan! runtime compilation input execute? join! finish!
                               nil)
          (let [capture
                (fn [rt entries query in]
                  (planning/capture! rt entries query [] (:bindings in)
                                     (set (map :variable (:columns in))) nil))
                compile-branch
                (fn [query in] (capture runtime (:entries in) query in))
                compile-prefix
                (fn [prefix-runtime shape in run?]
                  (let [prefix  (capture prefix-runtime (:native-entries shape)
                                         (:prefix-query shape) in)
                        program (compile-program! prefix-runtime prefix nil nil
                                                  snapshots
                                                  (select-keys
                                                    in
                                                    [:columns :relation]))]
                    (when run? (execute! prefix-runtime program))))]
            (or (fragment/try-union! runtime compilation input execute?
                                     compile-prefix compile-branch)
                (fragment/try-anti! runtime compilation input execute?
                                    compile-prefix compile-branch)
                (fragment/try-local-functions! runtime compilation input
                                               execute? compile-prefix
                                               compile-branch compile-locals!)
                (fragment/try! runtime compilation input snapshots execute?
                               compile-prefix reduction)))))))

;; A non-recursive rule call kept as its own scope is planned apart from its
;; caller: its sources serve dependent lookups for the caller's bindings
;; instead of joining the caller's fragments. When native planning's
;; expansion removes every call, plan the rule-free query it yields instead,
;; so relational delegation and fragments apply. Queries that keep any call
;; keep their rule scopes unchanged.
(defn- inline-rules!
  [runtime check! prepared]
  (let [input   (dissoc prepared :raw-rules)
        parsed  (:parsed input)
        where   (:qorig-where parsed)
        raw     (:raw-rules prepared)
        inlined (when (seq raw) (rules/inline-calls raw where))]
    (if (or (nil? inlined) (= inlined where))
      input
      (let [_     (rt/retain-copy! runtime inlined)
            where (:where (normalize/normalize runtime {:where inlined}
                                               check!))]
        (assoc input
               :parsed (assoc parsed :qorig-where where
                              :qwhere (input-program/parse!
                                        parser/parse-where where))
               :rules [])))))

(def ^:private semijoin-key
  "Key values a pre-aggregation driver found for the query it runs: only
  rows with these values can join the rest of the original query."
  :datalevin.query.source/semijoin-values)

(defn- prepare-query!
  [runtime query options explain-options check!]
  (rt/retain! runtime (rt/charge-metadata! runtime options :context))
  (rt/retain-copy! runtime options)
  (let [options (value/owned-copy options check!)
        query   (value/query-form query check!)
        _       (rt/retain-copy! runtime query)
        query   (value/owned-copy query check!)
        parsed  (input-program/parse!
                  #(parser/parse-query (normalize/normalize runtime % check!))
                  query)
        aliases (into #{} (keep #(when (instance? SrcVar (:variable %))
                                   (get-in % [:variable :symbol])))
                      (:qin parsed))
        session-options (session/invocation-options! runtime options aliases)]
    (when (some? explain-options)
      (rt/retain!
        runtime (rt/charge-metadata! runtime explain-options :explain))
      (when-not (value/plain-map? explain-options)
        (fail! :query-source/invalid :explain))
      (when-not (every? #{:run? :intermediate-counts?} (keys explain-options))
        (fail! :query-source/unsupported :explain))
      (when-not (every? boolean? (vals explain-options))
        (fail! :query-source/invalid :explain)))
    [parsed session-options query]))

(defn- with-program-views
  [runtime compilation f]
  (if-let [snapshots (::snapshots runtime)]
    (f snapshots)
    (native/with-views (filter db/db? (keep :native (:entries compilation)))
      f)))

(defn with-shared-sources!
  "Acquire the original groups once for pricing and all selected stages.
  All parts and probes of the rewrite share one estimation allowance."
  [runtime {:keys [compilation] :as captured} f]
  (with-program-views runtime compilation
    (fn [snapshots]
      (let [[owner borrowed] (session/share! runtime (:prepared compilation))
            sources          (into {} (map (juxt :symbol identity))
                                   (get-in captured [:input :entries]))]
        (f (assoc owner
                  ::input-program/sources sources
                  ::snapshots snapshots
                  ::estimate (relational/estimator owner (:planning borrowed)))
           (assoc-in captured [:compilation :prepared] borrowed))))))

(defn- capture-query!
  [runtime query arguments options explain-options]
  (let [check!  #(control/check-active! (:control runtime))
        [parsed session-options form]
        (prepare-query! runtime query options explain-options check!)
        runtime (cond-> (dissoc runtime :diagnostics)
                  explain-options
                  (assoc :diagnostics
                         (diagnostics/start!
                           runtime (get explain-options
                                        :intermediate-counts? true))))]
    (binding [rt/*runtime* runtime]
      (let [prepared (input-program/prepare!
                       runtime parsed arguments #(joined! runtime check! %1 %2))
            input    (inline-rules! runtime check! prepared)
            compilation
            (planning/capture! runtime (:entries input) (:parsed input)
                               (:rules input) (:bindings input)
                               (set (map :variable (:columns input)))
                               session-options)]
        {:form form :prepared prepared :input input :compilation compilation
         :diagnostics (:diagnostics runtime)}))))

(defn- finish-stage!
  [runtime {:keys [explain-options with-result?]} parsed result operators]
  (if (nil? explain-options)
    result
    (let [rows (:result-rows (control/usage (:control runtime)))
          plan (diagnostics/finish!
                 runtime (get explain-options :run? false) rows
                 (merge {:storage :memory :spill-policy :reject
                         :distinct :find-and-with :result :retained
                         :grouping (boolean
                                     (some parser/aggregate?
                                           (parser/find-elements
                                             (:qfind parsed))))}
                        operators))]
      ;; Intermediate rows never become part of the public explanation.
      (if with-result? [plan result] plan))))

(defn- execute-placed!
  [runtime {:keys [compilation input]} mode snapshots execute?]
  (let [check!      #(control/check-active! (:control runtime))
        reduction   (:reduction mode)
        ;; Ordinary placement can spend only what rewrite pricing left.
        compilation
        (if-let [estimate (::estimate runtime)]
          (update-in compilation [:prepared :planning] merge (estimate))
          compilation)
        delegated   (placed-relation! runtime compilation input snapshots
                                      execute? check! reduction)
        independent (:independent-driver delegated)]
    (when (:streamed delegated)
      (vreset! (:streamed reduction) true))
    (if (and delegated
             (not independent))
      (finish-stage! runtime mode (:parsed input) (:result delegated)
                     {:relational-fragment? (boolean (:fragment? delegated))})
      (let [compilation (cond-> compilation
                          independent
                          (assoc-in [:prepared :planning :independent-driver]
                                    independent))
            program     (compile-program! runtime compilation nil nil snapshots
                                          (select-keys input
                                                       [:columns :relation]))
            result      (when execute? (result! runtime program))]
        (finish-stage!
          runtime mode (:parsed input) result
          (when (:explain-options mode)
            (cond-> {:replay-spools :none
                     :empty-input? (.isEmpty ^List (get-in program
                                                           [:input :tuples]))
                     :join-indexes :bounded-hash}
              (:key-demand program)
              (assoc :key-demand
                     (key-demand/explanation (:key-demand program))))))))))

(defn- run-delegated!
  [runtime delegation {:keys [explain-options reduction] :as mode}]
  (let [result
        (when (or (nil? explain-options) (:run? explain-options))
          (if (and reduction
                   (relational/stream? delegation))
            (let [{:keys [rf init streamed]} reduction
                  acc (relational/reduce! runtime delegation rf init)]
              (vreset! streamed true)
              acc)
            (relational/run! runtime delegation)))]
    (finish-stage! runtime mode (:parsed delegation) result
                   {:relational? true})))

(defn price-stage!
  "Negotiate and price a delegated aggregate without opening a cursor.
  The selected stage runs the exact plan in its original workspace."
  [runtime query arguments explain-options]
  (ensure! (::snapshots runtime) :execution)
  (let [estimate (::estimate runtime)
        {:keys [estimate-max-requests estimate-budget-ms]} (estimate)]
    (when (and (pos? (long estimate-max-requests))
               (pos? (long estimate-budget-ms)))
      (let [{:keys [input compilation diagnostics]}
            (capture-query! runtime query arguments (get query :query-source {})
                            explain-options)
            runtime (assoc runtime :diagnostics diagnostics)]
        (binding [rt/*runtime* runtime]
          (when-let [plan (relational/plan! runtime compilation input)]
            (when-let [hint (estimate (:group plan) plan)]
              {:estimate hint
               :execute (fn []
                          (binding [rt/*runtime* runtime]
                            (run-delegated!
                              runtime plan {:explain-options explain-options
                                            :with-result? true})))})))))))

(defn run-captured!
  "Place a captured query through the ordinary relational, fragment and
  region planners. The same path serves the root and generated stages."
  [runtime {:keys [input compilation diagnostics] :as captured}
   {:keys [explain-options reduction] :as mode}]
  (let [runtime  (assoc runtime :diagnostics diagnostics)
        execute? (or (nil? explain-options) (:run? explain-options))]
    (binding [rt/*runtime* runtime]
      (if-let [delegation
               (relational/plan!
                 runtime compilation
                 (cond-> input
                   reduction              (assoc :reduce? true)
                   (semijoin-key runtime) (assoc semijoin-key
                                                 (semijoin-key runtime))))]
        (run-delegated! runtime delegation mode)
        (with-program-views runtime compilation
          #(execute-placed! runtime captured mode % execute?))))))

(defn stage!
  "Run an internal plan stage on the owner's control, sources and views.
  Only its output reservations survive the stage's workspace."
  ([runtime query arguments] (stage! runtime query arguments nil))
  ([runtime query arguments mode]
   (ensure! (::snapshots runtime) :execution)
   (let [stage (assoc runtime :result-owner runtime :cleanup (atom []))]
     (rt/with-workspace stage
       (fn [child]
         (let [captured (capture-query! child query arguments
                                        (get query :query-source {})
                                        (:explain-options mode))]
           (run-captured! child captured mode)))))))

(defn with-query!
  "Admit an invocation and pass the captured root to its planner. The
  capture owns the inputs, descriptors and cleanup stack for all stages."
  [runtime query arguments options explain-options f]
  (let [child   (assoc runtime :cleanup (atom []))
        primary (volatile! nil)
        active  (volatile! child)
        close   (rt/own! runtime
                  #(let [held (reverse @(:cleanup child)) error (volatile! nil)]
                     (reset! (:cleanup child) [])
                     (doseq [f held]
                       (try (f) (catch Throwable e
                                  (if-let [first-error @error]
                                    (.addSuppressed ^Throwable first-error e)
                                    (vreset! error e)))))
                     (when-let [e @error] (throw e))))]
    (try
      (let [{:keys [runtime options deadline]}
            (context/open! child query options)]
        (vreset! active runtime)
        (binding [timeout/*deadline* deadline]
          (rt/with-runtime-context runtime
            (fn [child]
              (let [captured (capture-query! child query arguments options
                                             explain-options)]
                (f child captured))))))
      (catch Throwable e
        (let [e     (rt/active-error @active e)
              error (rt/redacted-error @active (or (:phase (ex-data e)) :inputs)
                                       e)]
          (vreset! primary error)
          (control/cancel! (:control child)
                           (control/reason (ex-data error)))
          (throw error)))
      (finally
        (try (close)
             (catch Throwable e
               (if-let [error @primary]
                 (.addSuppressed ^Throwable error e)
                 (let [error     (rt/redacted-error child :close e)
                       cancelled (try (control/check-active! (:control child))
                                   nil
                                      (catch Throwable active
                                        (rt/redacted-error
                                          child (or (:phase (ex-data active))
                                                    :execution) active)))]
                   (throw (if cancelled (doto ^Throwable cancelled
                                          (.addSuppressed error))
                            error))))))))))

(defn query!
  "Compile and execute one query through the ordinary placement pipeline."
  ([runtime query arguments] (query! runtime query arguments nil))
  ([runtime query arguments options]
   (query! runtime query arguments options nil))
  ([runtime query arguments options reduction]
   (with-query! runtime query arguments options nil
     #(run-captured! %1 %2 {:reduction reduction}))))

(defn explain!
  "Plan or execute a query, returning an owned, redacted explanation."
  ([runtime query arguments explain-options]
   (explain! runtime query arguments explain-options nil))
  ([runtime query arguments explain-options options]
   (let [explain (if (nil? explain-options) {} explain-options)]
     (with-query! runtime query arguments options explain
       #(run-captured! %1 %2 {:explain-options explain})))))
