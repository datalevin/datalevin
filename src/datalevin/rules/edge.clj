(ns ^:no-doc datalevin.rules.edge
  "Plan a reference scan with unique rule lookups and a grouped consumer."
  (:require
   [datalevin.query.shape :as shape]
   [datalevin.rules.clause :as clause]
   [datalevin.timeout :as timeout])
  (:import
   [java.util List]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]))

(def ^:dynamic *compile-joins?*
  "Enable compiled probes within bounded aggregate stages."
  true)

(def ^:dynamic *observe-join*
  "Optional diagnostic receiving the compiled loop and input size."
  nil)

(def ^:private ^:const min-probes 65536)

(def ^:private compiler
  (delay (requiring-resolve 'datalevin.rules.suffix-jvm/compile-join)))

(defn inputs
  "Only called after the edge-key proof. Require the edge first and no
  shared variables other than its source. Extra equalities need a full join."
  [ctx prefix suffix outputs]
  (let [[[e _ v :as edge] & calls] prefix]
    (when (and *compile-joins?*
               (:rule-loop ctx)
               (shape/variable-eav-pattern? edge)
               (<= 1 (count calls) 8)
               (<= (count suffix) 32)
               (<= (count outputs) 64)
               (every? #(and (clause/rule-call? ctx %)
                             (zero? (clause/required-count
                                      (get (:rules ctx) (first %)))))
                       calls))
      (let [vars (into [e v] (comp (mapcat rest) (remove #{e})) calls)]
        (when (and (<= (count vars) 64)
                   (apply distinct? vars))
          vars)))))

(defn- index-rows
  "The key proof has already checked integer types and uniqueness."
  [rel entity deadline]
  (let [^List rows (:tuples rel)
        column     (int ((:attrs rel) entity))
        table      (LongObjectHashMap. (.size rows))]
    (dotimes [i (.size rows)]
      (when (zero? (bit-and i 4095)) (timeout/assert-time-left deadline))
      (let [^objects row (.get rows i)]
        (.put table (long (aget row column)) row)))
    table))

(defn- preserves-order?
  "The ordinary hash join probes the left side on ties. Prove that even
  after filtering, at least as many rows survive as the largest later
  build. Stop once we have enough witnesses, before updating any groups."
  [^List rows column tables deadline]
  (let [n      (dec (count tables))
        sizes  (map #(.size ^LongObjectHashMap %) (rest tables))
        target (long (reduce max 0 sizes))]
    (loop [i    0
           hits 0]
      (cond
        (>= hits target) true
        (= i (.size rows)) false
        :else
        (let [key (long (aget ^objects (.get rows i) (int column)))
              hit (loop [j 0]
                    (if (= j n)
                      true
                      (when (.containsKey ^LongObjectHashMap (tables j) key)
                        (recur (inc j)))))]
          (when (zero? (bit-and i 4095)) (timeout/assert-time-left deadline))
          (recur (inc i) (if hit (inc hits) hits)))))))

(defn- stage-loop
  [stage join suffix outputs]
  (let [plan (or @stage
                 (vreset! stage {:join join :forms suffix :outputs outputs
                                 :run (@compiler join suffix outputs)}))]
    (when (and (= join (:join plan))
               (= outputs (:outputs plan))
               (= (count suffix) (count (:forms plan)))
               (every? true? (map identical? suffix (:forms plan))))
      (:run plan))))

(defn try-run!
  "Use fresh build tables each round. Decline before consuming any rows
  if the ordinary join might visit contributions in a different order."
  [ctx edge prefix suffix outputs resolve-fn sink]
  (let [{:keys [join limit]} (:rule-loop ctx)
        ^List rows           (:tuples edge)
        size                 (count rows)
        entity               (ffirst prefix)
        calls                (subvec prefix 1)]
    (when (and (>= size 4096)
               (>= (* size (count calls))
                   (inc (quot (dec min-probes) (long limit)))))
      (let [builds (mapv #(first (:rels (resolve-fn ctx %))) calls)
            layout {:entity entity
                    :ops (:ops (:rule-loop ctx))
                    :layouts (into [(:attrs edge)] (map :attrs) builds)}]
        (when (every? #(<= 1 (count (:tuples %)) size) builds)
          (when-let [run (stage-loop join layout suffix outputs)]
            (let [deadline timeout/*deadline*
                  tables   (mapv #(index-rows % entity deadline) builds)
                  column   ((:attrs edge) entity)]
              (when (preserves-order? rows column tables deadline)
                (when *observe-join* (*observe-join* run size))
                (run rows tables #(timeout/assert-time-left deadline) sink)
                true))))))))
