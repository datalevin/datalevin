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
    (some (fn [i]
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

(defn- run-rows!
  [rel inputs outputs [^objects operations ^ints indexes]
   ^GroupedAggregate sink]
  (let [^List tuples (:tuples rel)
        columns      (int-array (map (:attrs rel) inputs))
        row          (object-array (+ (count inputs) (alength operations)))
        width        (alength indexes)
        borrowed     (when sink (object-array width))
        seen         (when-not sink (QueryKey$KeySet.))
        rows         (when-not sink (FastList.))
        deadline     timeout/*deadline*]
    (dotimes [i (.size tuples)]
      (timeout/assert-time-left deadline)
      (project! (.get tuples i) columns row)
      (when (binding/project-row! operations row)
        (if sink
          (.add sink (project! row indexes borrowed))
          (let [out (project! row indexes (object-array width))]
            (when (.add seen (r/wrap-array out))
              (.add rows out))))))
    (when rows
      (r/with-unique-key (r/relation! (zipmap outputs (range)) rows) outputs))))

(defn evaluate
  "Only fuse fresh bindings when the first call consumes all relations.
  Resume the ordinary evaluator at the suffix if the layout is unsuitable.
  A nil result means the reducer has already consumed every contribution."
  [ctx forms outputs resolve-fn eval-branch [sink edge-key]]
  (let [n (when (and (:rule-call-fn ctx)
                     (empty? (:rels ctx))
                     (seq outputs)
                     (apply distinct? outputs))
            (count (take-while scalar? (rseq forms))))]
    (if (and n
             (<= (if sink 1 2) n)
             (< n (count forms)))
      (let [split  (- (count forms) n)
            prefix (subvec forms 0 split)
            suffix (subvec forms split)
            joined (reduce resolve-fn ctx prefix)
            vars   (shape/collect-fn-arg-vars (rest (ffirst suffix)))
            rels   (:rels joined)
            rel    (when (every? #(some (:attrs %) vars) rels)
                     (second (context/rel-prod-by-attrs joined vars)))
            inputs (keys (:attrs rel))
            plan   (when rel (program joined inputs suffix outputs))]
        (if plan
          (run-rows!
            rel inputs outputs plan
            (when (and sink
                       (or edge-key
                           (r/unique-on? rel outputs)
                           (integer-key? rel (last outputs))))
              sink))
          (eval-branch joined suffix outputs resolve-fn)))
      (eval-branch ctx forms outputs resolve-fn))))
