(ns ^:no-doc datalevin.rules.aggregate
  "Normalize and reduce completed groups in batch queries and rule rounds."
  (:require
   [datalevin.built-ins :as built-ins]
   [datalevin.parser :as dp]
   [datalevin.query.group :as group]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.rules.clause :as clause]
   [datalevin.rules.order :as order]
   [datalevin.rules.relation :as rel]
   [datalevin.timeout :as timeout]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.utl QueryKey$KeySet]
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

(defn- contributions
  [context branches args inputs eval-branch resolve-fn]
  (let [n     (clause/required-count branches)
        rows  (FastList.)
        ;; eval-branch already projects a distinct relation. Only the union
        ;; can introduce duplicate contributions.
        seen  (when (next branches) (QueryKey$KeySet.))
        local (select-keys context [:sources :rules :rules-deps :rule-rels])]
    (doseq [[[_ & body] projection] (map vector branches inputs)]
      (let [seeds (if (pos? n)
                    (required-seeds context args (take n projection))
                    [])
            ctx   (assoc local :rels seeds)
            vars  (vec (distinct projection))
            rel   (eval-branch ctx (order/reorder-clauses body ctx)
                               vars resolve-fn)
            idxs  (int-array (map (:attrs rel) projection))
            width (alength idxs)]
        (doseq [^objects tuple (:tuples rel)]
          (timeout/assert-time-left)
          (let [row (object-array width)]
            (dotimes [i width]
              (aset row i (aget tuple (aget idxs i))))
            (when (or (nil? seen)
                      (.add ^QueryKey$KeySet seen (r/wrap-array row)))
              (.add rows row))))))
    rows))

(defn evaluate
  "Union distinct contributions before grouping. Apply constants, repeated
  arguments and caller joins only to the completed output relation."
  [context branches args eval-branch resolve-fn]
  (let [{:keys [ops inputs]} (clause/aggregate-plan branches)
        [name & columns] (ffirst branches)
        _       (when-not (= (count args) (count columns))
                  (raise "Arity mismatch for aggregate rule " name
                         {:error :query/where :args args}))
        rows    (contributions context branches args inputs eval-branch
                               resolve-fn)
        check!  (when timeout/*deadline* timeout/assert-time-left)
        plans   (mapv #(when % [(built-ins/aggregates %) [] check!]) ops)
        keys    (int-array (keep-indexed #(when-not %2 %1) ops))
        output  (FastList.)
        finish
        (fn [bucket]
          (let [row (object-array (count ops))]
            (dotimes [i (count ops)]
              (aset row i
                    (if-let [plan (plans i)]
                      (group/compute-aggregate plan bucket i)
                      (aget ^objects (first bucket) i))))
            row))]
    (doseq [row (group/reduce-groups rows keys check! finish)]
      (.add output row))
    (rel/map-rule-result (r/relation! (zipmap columns (range)) output)
                         columns args)))
