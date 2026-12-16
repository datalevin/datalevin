(ns ^:no-doc datalevin.rules.fusion
  "Evaluate a suffix of scalar bindings over a completed rule join."
  (:require
   [datalevin.db :as db]
   [datalevin.query.group :as group]
   [datalevin.query.resolve.binding :as binding]
   [datalevin.query.resolve.context :as context]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]
   [datalevin.rules.clause :as clause]
   [datalevin.rules.edge :as edge]
   [datalevin.rules.invariant :as invariant]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.db DB]
   [datalevin.utl GroupedAggregate QueryKey$KeySet]
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn scalar?
  [form]
  (and (shape/function-clause? form)
       (= 2 (count form))
       (shape/binding-var? (second form))
       (let [[op & args] (first form)]
         (and (some shape/binding-var? args)
              (if (= 'get op)
                (and (= 2 (count args))
                     (map? (first args))
                     (every? boolean? (keys (first args)))
                     (shape/binding-var? (second args)))
                (and (#{'+ '- '* '/ '< '<= '> '>= 'inc 'dec} op)
                     (every? #(or (number? %) (shape/binding-var? %))
                             args)))))))

(defn- integer-key?
  [rel var]
  (when-let [i (get (:attrs rel) var)]
    (or (r/rel-empty rel)
        (group/distinct-witness? (:tuples rel) (long i) timeout/*deadline*))))

(defn- keyed-call?
  [ctx entity form]
  (when (and (seq? form)
             (clause/rule-call? ctx form)
             (not (shape/clause-source form)))
    (let [[rule & args] form
          head          (rest (ffirst (get (:rules ctx) rule)))
          columns       (zipmap args head)]
      (and (= (count args) (count head) (count columns))
           (every? shape/binding-var? args)
           (contains? columns entity)
           (integer-key? (get (:rule-rels ctx) rule) (columns entity))))))

(defn- edge-key
  "A native reference fact is unique on its endpoints. Joining only
  functions of its entity preserves that key and the integer witness."
  [ctx body projection]
  (let [db       qu/*implicit-source*
        patterns (filter shape/variable-eav-pattern? body)
        [e a v]  (first patterns)
        retained (set projection)]
    (when (and (= 1 (count patterns))
               (not= e v)
               (retained e)
               (retained v)
               (instance? DB db)
               (not (db/pending-tx-cache? db))
               (= :db.type/ref (get-in (db/-schema db) [a :db/valueType]))
               (not-any? #(#{e v} (second %)) (filter scalar? body))
               (every? #(keyed-call? ctx e %)
                       (remove #(or (shape/variable-eav-pattern? %)
                                    (scalar? %))
                               body)))
      (.indexOf ^List projection e))))

(defn- keyword-witness?
  [body var]
  (let [uses (filter #(contains? (shape/collect-vars %) var) body)
        form (first uses)]
    (and (= 1 (count uses))
         (shape/function-clause? form)
         (= 2 (count form))
         (= var (second form))
         (= 'ground (ffirst form))
         (= 2 (count (first form)))
         (keyword? (second (first form))))))

(defn edge-keys
  "For each proven edge key, record the integer witness position in the
  contribution. The same proof can establish disjointness across branches."
  [ctx branches inputs]
  (when (:rule-call-fn ctx)
    (mapv #(edge-key ctx (rest %1) %2) branches inputs)))

(defn disjoint?
  [branches inputs witnesses]
  (when (= 2 (count branches))
    (some (fn [^long i]
            (when-let [k (get witnesses i)]
              (let [j (- 1 i)]
                (keyword-witness? (rest (branches j)) (get (inputs j) k)))))
          [0 1])))

(defn project!
  "Copy selected cells into an owned or borrowed output row."
  [^objects tuple ^ints indexes ^objects row]
  (dotimes [i (alength indexes)]
    (aset row i (aget tuple (aget indexes i))))
  row)

(defn- program
  [ctx inputs forms outputs]
  (loop [columns (zipmap inputs (range))
         pending forms
         ops     []]
    (if-let [[[op & args] var] (first pending)]
      (when (and (not (contains? columns var))
                 (every? columns (filter shape/binding-var? args)))
        (let [i    (count columns)
              call ((:rule-call-fn ctx) ctx {:attrs columns} op args)]
          (recur (assoc columns var i) (next pending) (conj ops [i call]))))
      (when (every? columns outputs)
        [(object-array ops) (int-array (map columns outputs))]))))

(def ^:private compiler
  (delay (requiring-resolve 'datalevin.rules.suffix-jvm/compile-loop)))

(def ^:dynamic *observe-loop*
  "Optional diagnostic for each batch executed by a compiled suffix."
  nil)

(def ^:dynamic *compile-singletons?*
  "Pass singleton inputs to grouped scalar loops as batch arguments."
  true)

(def ^:private ^:const min-loop-bindings 1048576)

;; A retained relation amortizes validation and avoids a per-round product.
(def ^:private ^:const min-invariant-bindings 32768)

(defn- large-loop? [limit forms rel facts]
  (and (<= 3 (count forms) 32)
       (let [minimum (if (invariant/retained? facts rel)
                       min-invariant-bindings
                       min-loop-bindings)]
         (<= (inc (quot (dec minimum) (long limit)))
             (* (min 8 (count forms)) (.size ^List (:tuples rel)))))))

(defn- singleton-inputs
  "A product with disjoint one-row relations preserves the driving rows,
  their order and their keys. Project only visible cells of each singleton."
  [rels {:keys [limit facts]} forms]
  (let [one?        #(= 1 (.size ^List (:tuples %)))
        [rel extra] (remove one? rels)]
    (when (and rel
               (nil? extra)
               (large-loop? limit forms rel facts))
      (loop [more   (filter one? rels)
             values {}]
        (if-let [{:keys [attrs tuples]} (first more)]
          (when (and (not-any? (:attrs rel) (keys attrs))
                     (not-any? #(contains? values %) (keys attrs)))
            (let [^objects row (first tuples)]
              (recur (next more)
                     (into values (update-vals attrs #(aget row (int %)))))))
          [rel values])))))

(defn loop-planner
  "Compile at most once per stage in a bounded invocation. Estimate binding
  evaluations across rounds, crediting at most eight per row so even long
  chains have enough loop iterations for JVM warmup. Check binding identity
  since equal literals can have different numeric types."
  [limit ops & [facts rules]]
  (let [stage (volatile! nil)]
    (fn [rel forms outputs captures]
      (let [attrs (:attrs rel)]
        (when (and (large-loop? limit forms rel facts)
                   (<= (count outputs) 64)
                   (<= (+ (count attrs) (count captures)) 64))
          (let [names (set (keys captures))
                input (when (invariant/retained? facts rel) rel)
                plan
                (or @stage
                    (vreset!
                      stage
                      {:input    input
                       :inputs   (keys attrs)
                       :captures names
                       :forms    forms
                       :outputs  outputs
                       :run      (@compiler attrs forms outputs
                                            (first (:tuples rel))
                                            ops captures (:tuples input)
                                            (when input (:arrays @facts))
                                            rules)}))]
            (when (and (identical? input (:input plan))
                       (every? attrs (:inputs plan))
                       (= (:captures plan) names)
                       (= outputs (:outputs plan))
                       (= (count forms) (count (:forms plan)))
                       (every? true? (map identical? forms (:forms plan))))
              (:run plan))))))))

(defn- run-rows!
  [rel inputs outputs [^objects operations ^ints indexes]
   ^GroupedAggregate sink run captures]
  (let [^List tuples (:tuples rel)
        columns      (int-array (vals (:attrs rel)))
        row          (object-array (+ (count inputs) (alength operations)))
        width        (alength indexes)
        borrowed     (when sink (object-array width))
        seen         (when-not sink (QueryKey$KeySet.))
        rows         (when-not sink (FastList.))
        deadline     timeout/*deadline*
        step
        (fn [tuple]
          (project! tuple columns row)
          (when (binding/project-row! operations row)
            (if sink
              (.add sink (project! row indexes borrowed))
              (let [out (project! row indexes (object-array width))]
                (when (.add seen (r/wrap-array out))
                  (.add rows out))))))]
    ;; Guard misses see the same batch values as the compiled loop.
    (when captures
      (doseq [i (range (alength columns) (count inputs))]
        (aset row i (captures (nth inputs i)))))
    (if run
      (do
        (when *observe-loop* (*observe-loop* run rel))
        (run tuples (:attrs rel) #(timeout/assert-time-left deadline)
             sink step captures))
      (dotimes [i (.size tuples)]
        (timeout/assert-time-left deadline)
        (step (.get tuples i))))
    (when rows
      (r/with-unique-key (r/relation! (zipmap outputs (range)) rows) outputs))))

(defn- evaluate-suffix
  [joined suffix outputs resolve-fn eval-branch sink edge-key]
  (let [vars   (shape/collect-fn-arg-vars (rest (ffirst suffix)))
        rels   (:rels joined)
        choose (:suffix (:rule-loop joined))
        [rel captures]
        (when (every? #(some (:attrs %) vars) rels)
          (or (when (and sink
                         choose
                         *compile-singletons?*
                         (next rels))
                (singleton-inputs rels (:rule-loop joined) suffix))
              [(second (context/rel-prod-by-attrs joined vars)) nil]))
        attrs  (:attrs rel)
        inputs (if captures
                 (into (vec (keys attrs)) (keys captures))
                 (keys attrs))
        plan   (when rel (program joined inputs suffix outputs))]
    (if plan
      (let [target (when (and sink
                              (or edge-key
                                  (r/unique-on? rel (filter attrs outputs))
                                  (integer-key? rel (last outputs))))
                     sink)
            run    (when (and target
                              choose)
                     (choose rel suffix outputs captures))]
        (run-rows! rel inputs outputs plan target run captures))
      (eval-branch joined suffix outputs resolve-fn))))

(defn evaluate
  "Only fuse fresh bindings when the first call consumes all relations.
  Resume the ordinary evaluator at the suffix if the layout is unsuitable.
  A nil result means the reducer has already consumed every contribution."
  [ctx forms outputs resolve-fn eval-branch [sink edge-key]]
  (let [n (if (and (:rule-call-fn ctx)
                   (empty? (:rels ctx))
                   (seq outputs)
                   (apply distinct? outputs))
            (count (take-while scalar? (rseq forms)))
            (int 0))]
    (if (and (<= (if sink 1 2) n)
             (< n (count forms)))
      (let [split  (- (count forms) n)
            prefix (subvec forms 0 split)
            suffix (subvec forms split)
            inputs (when edge-key (edge/inputs ctx prefix suffix outputs))
            start  (when (and inputs
                              (program ctx inputs suffix outputs))
                     (resolve-fn ctx (first prefix)))]
        (when-not (and start
                       (edge/try-run! ctx (first (:rels start)) prefix suffix
                                      outputs resolve-fn sink))
          (let [slot   (:facts (:rule-loop ctx))
                joined (cond
                         start (reduce resolve-fn start (subvec prefix 1))
                         (and slot
                              sink
                              *compile-singletons?*
                              (<= 3 n 32))
                         (invariant/resolve-prefix slot ctx prefix outputs
                                                   resolve-fn)
                         :else (reduce resolve-fn ctx prefix))]
            (evaluate-suffix joined suffix outputs resolve-fn eval-branch
                             sink edge-key))))
      (eval-branch ctx forms outputs resolve-fn))))
