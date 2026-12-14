(ns ^:no-doc datalevin.rules.aggregate
  "Normalize and reduce completed groups in batch queries and rule rounds."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.rules.clause :as clause]
   [datalevin.rules.fusion :as fusion]
   [datalevin.rules.order :as order]
   [datalevin.rules.paired :as paired]
   [datalevin.rules.relation :as rel]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.utl GroupedAggregate QueryKey$KeySet]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- inputs
  [{{:keys [required free with]} :vars}]
  (mapv #(first (dp/-find-vars %)) (concat required free with)))

(defn normalize
  "Give the caller one column per output. Keep the contributor projection
  for each branch separate, including repeated inputs and private witnesses."
  [branches parsed]
  (let [{:keys [required free]} (:vars (first parsed))
        elements (concat required free)
        ops      (mapv #(get-in % [:fn :symbol]) elements)
        columns  (mapv #(if (dp/aggregate? %) (gensym "?result") (:symbol %))
                       elements)
        head     (with-meta (apply list (ffirst (first branches)) columns)
                   {::clause/required-count (count required)})
        plan     {:ops ops :inputs (mapv inputs parsed)}]
    (with-meta (mapv #(into [head] (rest %)) branches)
      {::clause/aggregate plan})))

(defn- required-seeds
  "Project only required inputs. Preserve correlations within an outer row,
  including repeated arguments. The remaining caller bindings apply later."
  [context args vars]
  (let [pairs     (mapv vector vars args)
        constants (remove #(shape/free-var? (second %)) pairs)]
    (into
      (if (seq constants)
        [(r/relation! (zipmap (map first constants) (range))
                      (doto (FastList.)
                        (.add (object-array (map second constants)))))]
        [])
      (keep
        (fn [outer]
          (let [bound (filterv #(and (shape/free-var? (second %))
                                     (contains? (:attrs outer) (second %)))
                               pairs)]
            (when (seq bound)
              (let [projection
                    (rel/project-rule-result outer (map second bound))]
                (r/dedupe-rel
                  (rel/rename-rel-attrs projection (map first bound))))))))
      (:rels context))))

(def ^:private operations
  {nil GroupedAggregate/KEY
   'sum GroupedAggregate/SUM
   'avg GroupedAggregate/AVG
   'count GroupedAggregate/COUNT})

(defn- contribute!
  "Branch results are distinct. Check the full aligned projection, including
  witnesses, when two branches could contribute the same row."
  [rel projection ^QueryKey$KeySet seen ^GroupedAggregate groups]
  (let [idxs  (int-array (map (:attrs rel) projection))
        width (alength idxs)
        copy? (not= (seq idxs) (range width))]
    (doseq [^objects tuple (:tuples rel)]
      (timeout/assert-time-left)
      (let [row (if copy?
                  (fusion/project! tuple idxs (object-array width))
                  tuple)]
        (when (or (nil? seen) (.add seen (r/wrap-array row)))
          (.add groups row))))))

(defn- add-branches!
  [context branches args inputs eval-branch resolve-fn groups]
  (let [n     (clause/required-count branches)
        local (select-keys context [:sources :rules :rules-deps :rule-rels
                                    :rule-call-fn :rule-loop])
        keys  (when (zero? n)
                (fusion/edge-keys local branches inputs))
        seen  (when (and (next branches)
                         (not (fusion/disjoint? branches inputs keys)))
                (QueryKey$KeySet.))]
    (dotimes [i (count branches)]
      (let [body       (rest (branches i))
            projection (inputs i)
            seeds      (if (pos? n)
                         (required-seeds context args (take n projection))
                         [])
            ctx        (assoc local :rels seeds)
            vars       (vec (distinct projection))
            forms      (if (::paired/ordered (meta branches))
                         (vec body)
                         (order/reorder-clauses body ctx))
            sink       (when (and (nil? seen)
                                  (= vars projection))
                         [groups (get keys i)])
            rel
            (fusion/evaluate ctx forms vars resolve-fn eval-branch sink)]
        (when rel (contribute! rel projection seen groups))))))

(defn evaluate
  "Union distinct contributions before grouping. Apply constants, repeated
  arguments and caller joins only to the completed output relation."
  [context branches args eval-branch resolve-fn]
  (let [{:keys [ops inputs]} (clause/aggregate-plan branches)
        columns (rest (ffirst branches))
        groups  (GroupedAggregate. (int-array (range (count ops)))
                                   (int-array (map operations ops)))
        output  (FastList.)]
    (add-branches! context branches args inputs eval-branch resolve-fn groups)
    (doseq [row (.results groups)]
      (timeout/assert-time-left)
      (.add output row))
    (rel/map-rule-result (r/relation! (zipmap columns (range)) output)
                         columns args)))
