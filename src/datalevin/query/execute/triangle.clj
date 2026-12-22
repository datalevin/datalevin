;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.triangle
  "Intersect triangle edges and join paths in cyclic queries."
  (:require
   [datalevin.query.execute.result :as result]
   [datalevin.query.execute.triangle-index :as index]
   [datalevin.query.optimizer.cyclic :as cyclic]
   [datalevin.query.optimizer.generic-join :as generic]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.resolve :as resolve]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.spill :as sp]
   [datalevin.util :as u])
  (:import
   [clojure.lang IPersistentCollection]
   [datalevin.utl GenericJoin GenericJoin$Probe]
   [java.util List]
   [java.util.function Consumer Predicate]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:dynamic *enabled?* true)

(def ^:dynamic *push-domains?* true)

(defn indexed-plan [context]
  (when *enabled?*
    (cyclic/indexed-plan (assoc context ::cyclic/push-domains?
                                *push-domains?*))))

(defn plan [context]
  (when *enabled?*
    (cyclic/plan (assoc context ::cyclic/push-domains? *push-domains?*))))

(def ^:private objects-class (class (object-array 0)))

(defn- add-edge!
  [^LongObjectHashMap graph ^long from ^long to]
  (let [^LongHashSet neighbors
        (or (.get graph from)
            (let [s (LongHashSet. 2)]
              (.put graph from s)
              s))]
    (.add neighbors to)))

(defn- index-edges!
  "Return the number of distinct edges or nil to retry the ordinary plan.
  Accept simple pair vectors and object arrays in collection sources."
  [rows forward reverse-edges]
  (loop [xs    (seq rows)
         n     0
         edges 0]
    (when (zero? (bit-and n 4095)) (parallel/check!))
    (if xs
      (let [row (first xs)]
        (when (and (or (vector? row) (instance? objects-class row))
                   (= 2 (count row)))
          (let [a (nth row 0)
                b (nth row 1)]
            (when (and (int? a)
                       (int? b))
              (let [new? (if forward
                           (add-edge! forward a b)
                           (add-edge! reverse-edges b a))]
                (when (and new?
                           forward
                           reverse-edges)
                  (add-edge! reverse-edges b a))
                (recur (next xs) (inc n) (if new? (inc edges) edges)))))))
      edges)))

(defn- collector
  [^IPersistentCollection rows [i j k]]
  (fn [a b c]
    (let [values [a b c]]
      (.cons rows (object-array [(values i) (values j) (values k)])))))

(defn- build-graphs
  "Scan each relation once, building only the requested directions."
  [context {:keys [lmdb aids sizes]} steps]
  ;; Limit initial allocation when many edges may share one key.
  (let [graphs (into {} (for [[label :as step] (distinct steps)
                              :let [n (min 16384 (long (get sizes label 0)))]]
                          [step (LongObjectHashMap. (int n))]))]
    (loop [remaining (distinct (map first steps))
           edges     0]
      (if-let [label (first remaining)]
        (let [graph   (graphs [label false])
              inverse (graphs [label true])
              n       (if lmdb
                        (index/visit-edges
                          lmdb (aids label)
                          (fn [a b]
                            (when graph (add-edge! graph a b))
                            (when inverse (add-edge! inverse b a))))
                        (index-edges! (get-in context [:sources label])
                                      graph inverse))]
          (when n
            (recur (next remaining) (+ edges (long n)))))
        [edges graphs]))))

(defn- hash-join
  [context {:keys [attrs relations domain] :as plan} cycle? emit]
  (let [[ab bc ac] (or attrs relations)
        steps      [[ab false] [bc false] [ac cycle?]]]
    (when-let [[edges graphs] (build-graphs context plan steps)]
      (let [[driver forward closing] (mapv graphs steps)
            levels [[(GenericJoin$Probe. -1 driver)
                     (GenericJoin$Probe. -1 closing)]
                    [(GenericJoin$Probe. 0 driver)]
                    [(GenericJoin$Probe. 1 forward)
                     (GenericJoin$Probe. 0 closing)]]
            sink   (when emit
                     (reify Consumer
                       (accept [_ row]
                         (let [^longs xs row]
                           (emit (aget xs 0) (aget xs 1) (aget xs 2))))))]
        [edges (GenericJoin/execute levels 3 sink domain -1 nil
                                    parallel/check!)]))))

(defn- finish
  "Publish the complete tuple set or the count of distinct assignments."
  [context report symbols rows n]
  (let [done (assoc context :rels [] :late-clauses [])]
    (if rows
      ;; Both traversals emit exactly one tuple per visible assignment.
      (assoc done :result-set (result/indexed-unique-result-set rows)
             :terminal-collected-symbols symbols
             :triangle-join-plan report)
      (assoc done :fused-aggregation-plan report
             :fused-aggregation
             {:input-tuples n :rows (if (pos? (long n)) [[n]] [])}))))

(defn- comparisons [context rel checks]
  (let [compile-pred (fn [[[f & args]]]
                       (resolve/-call-fn context rel f args))]
    (apply every-pred (map compile-pred checks))))

(def ^:dynamic *compile-paths?* true)

(def ^:private compile-path
  (delay (requiring-resolve 'datalevin.query.compare-jvm/path-predicate)))

(defn- path-test [context order checks]
  (when (seq checks)
    (let [cols  (zipmap order (range))
          vars  (shape/collect-vars checks)
          depth (long (apply max (map cols vars)))
          pred  (when (and *compile-paths?*
                           (not (u/graal?))
                           (nil? (:prepare-call context))
                           (or (resolve/server-safe-resolver?)
                               (not-any? resolve/resolve-sym vars)))
                  (@compile-path cols checks))]
      [depth
       (or pred
           (let [accept (comparisons context (r/relation! cols []) checks)
                 row    (object-array (inc depth))]
             (reify Predicate
               (test [_ values]
                 (dotimes [i (alength row)]
                   (aset row i (Long/valueOf (aget ^longs values i))))
                 (boolean (accept row))))))])))

(defn- execute-generic
  [context {:keys [directions symbols summary domain pair?] :as choice}]
  (when-let [[edges indexes] (build-graphs context choice directions)]
    (let [{:keys [levels columns order paths]}
          (generic/prepare choice indexes)
          rows  (when (= :generic-join (:operator summary))
                  (sp/new-spillable-vector))
          [depth pred] (path-test context order (:path-filters summary))
          n     (if paths
                  (GenericJoin/joinPaths (first paths) (second paths)
                                         (boolean pair?) rows parallel/check!)
                  (GenericJoin/execute
                    levels (count symbols)
                    (when rows (GenericJoin/project columns rows))
                    domain (or depth -1) pred parallel/check!))
          info  (cond-> (assoc summary :edge-count edges :variable-order order
                               :assignments n
                               :adjacency-count (count indexes))
                  paths (assoc :path-lengths (mapv count paths)))]
      (finish context info symbols rows n))))

(defn- subgraph-collector
  "Compile comparisons with the ordinary resolver. Only matching triples
  need storage. The scratch tuple is private to this traversal."
  [context rel checks]
  (let [append (sp/spill-vector-appender (:tuples rel))]
    (if (seq checks)
      (let [accept? (comparisons context rel checks)
            row     (object-array 3)]
        (fn [a b c]
          (aset row 0 a)
          (aset row 1 b)
          (aset row 2 c)
          (when (accept? row) (append (aclone row)))))
      (fn [a b c] (append (object-array [a b c]))))))

(defn- execute-subgraph
  "Pass distinct triangle bindings to the ordinary binary join and filter
  operators. Run the entire fragment on the same reader."
  [context {:keys [symbols columns residual summary]} visit]
  (let [[checks more] (split-with shape/scalar-comparison-predicate? residual)
        rows          (sp/new-spillable-vector)
        rel           (r/relation! (zipmap symbols columns) rows)
        emit          (subgraph-collector context rel checks)]
    (when-let [[edges n] (visit emit)]
      (let [report (assoc summary :edge-count edges :triangles n
                          :retained-tuples (count rows))
            start  (assoc context :rels [rel] :late-clauses []
                          :triangle-join-plan report)]
        (reduce resolve/resolve-clause start more)))))

(defn- execute-terminal
  [context {:keys [summary symbols columns]} visit]
  (let [out  (when (= :triangle-join (:operator summary))
               (sp/new-spillable-vector))
        emit (when out (collector out columns))]
    (when-let [[edges n] (visit emit)]
      (let [report (assoc summary :edge-count edges :triangles n)]
        (finish context report symbols out n)))))

(defn- visitor [context {:keys [summary access] :as choice}]
  (let [cycle? (= :cycle (:orientation summary))]
    (if (= access :postings)
      #(index/execute choice cycle? %)
      #(hash-join context choice cycle? %))))

(defn- vertex-domain
  "Resolve an independent selector once, on the same reader."
  [context {:keys [selector summary]}]
  (let [selected (reduce resolve/resolve-clause context selector)
        rel      (first (:rels selected))
        ^List xs (:tuples rel)
        ids      (LongHashSet.)]
    (when (seq xs)
      (let [col (int (get (:attrs rel) (:domain-variable summary)))]
        (dotimes [i (.size xs)]
          (when (zero? (bit-and i 1023)) (parallel/check!))
          (.add ids (long (aget ^objects (.get xs i) col))))))
    ids))

(defn- execute-at [context {:keys [residual selector] :as plan}]
  (let [choice (if selector
                 (let [ids (vertex-domain context plan)]
                   (-> plan
                       (assoc :domain ids)
                       (assoc-in [:summary :domain-size]
                                 (.size ^LongHashSet ids))))
                 plan)]
    (cond
      (:incidence choice) (execute-generic context choice)
      residual (execute-subgraph context choice (visitor context choice))
      :else (execute-terminal context choice (visitor context choice)))))

(defn execute [context {:keys [lmdb] :as choice}]
  (parallel/check!)
  (let [run    #(execute-at context choice)
        result (if lmdb (index/on-snapshot choice run) (run))]
    (parallel/check!)
    result))
