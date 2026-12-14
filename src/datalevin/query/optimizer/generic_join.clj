;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.generic-join
  "Choose a connected order for a cyclic join of binary relations."
  (:require
   [datalevin.query.optimizer.triangle :as triangle]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.shape :as shape])
  (:import
   [datalevin.utl GenericJoin$Probe]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:dynamic *strategy*
  "Use :force to bypass cost gates, :off to disable generic joins."
  :auto)

(defn- incidence
  "Each step leads from the neighboring variable to the current one."
  [edges]
  (reduce (fn [graph [a b label]]
            (-> graph
                (update a (fnil conj []) [b [label true]])
                (update b (fnil conj []) [a [label false]])))
          {} edges))

(defn- connected? [graph vars]
  (loop [todo [(first vars)]
         seen #{}]
    (if-let [v (peek todo)]
      (if (seen v)
        (recur (pop todo) seen)
        (let [neighbors (keep (comp vars first) (graph v))]
          (recur (into (pop todo) neighbors) (conj seen v))))
      (= seen vars))))

(defn pattern
  "Require a connected projection, unless both endpoints can be found
  by following the two arms of a simple cycle."
  [symbols edges]
  (let [graph (incidence edges)
        vars  (set (keys graph))
        live  (set symbols)
        ring? (every? #(= 2 (count %)) (vals graph))
        pair? (and ring?
                   (= 2 (count symbols))
                   (not (connected? graph live)))]
    (when (and (seq live)
               (= (count live) (count symbols))
               (every? vars live)
               (every? shape/binding-var? vars)
               (every? (fn [[v links]]
                         (let [neighbors (set (map first links))]
                           (and (not (neighbors v))
                                (<= 2 (count neighbors)))))
                       graph)
               (connected? graph vars)
               (or pair? (connected? graph live)))
      {:incidence graph
       :ring?     ring?
       :pair?     pair?
       :symbols   symbols
       :summary   {:access    :hash
                   :variables (count vars)
                   :patterns  (count edges)
                   :projected (count live)}})))

(defn choice
  "Budget both directions of each distinct relation or reference attribute."
  [pattern sizes]
  (let [steps (vec (for [label (keys sizes)
                         back? [false true]]
                     [label back?]))]
    (when (triangle/fits? sizes steps)
      (-> pattern
          (assoc :directions steps :sizes sizes)
          (assoc-in [:summary :input-rows] (reduce + (vals sizes)))))))

(defn- functional-seed
  "An edge entity with two single-valued references determines both
  endpoints. Bind it before expanding either endpoint's other neighbors."
  [{:keys [incidence symbols]} many? sizes]
  (let [live  (set symbols)
        links (fn [v]
                ;; The incoming probe is reversed for an outgoing reference.
                (for [[u [attr back?]] (incidence v)
                      :when (and back?
                                 (live u)
                                 (not (many? attr)))]
                  [u attr]))]
    (->> (for [v symbols
               :let [refs (links v)]
               :when (and (< 1 (count (set (map first refs))))
                          (< 1 (count (set (map second refs)))))]
           [v (apply min (map (comp sizes second) refs))])
         (sort-by second)
         ffirst)))

(defn indexed-choice
  "Leave functional chains and highly asymmetric inputs to indexed probes."
  [pattern props sizes]
  (let [many? #(= :db.cardinality/many (:db/cardinality (props %)))
        rows  (vals sizes)]
    (when (or (= :force *strategy*)
              (and (<= (apply max rows) (* 8 (apply min rows)))
                   (some many? (keys sizes))))
      (when-let [selected (choice pattern sizes)]
        (-> selected
            (assoc :seed (functional-seed pattern many? sizes))
            (update :summary assoc :index :ave
                    :attributes (vec (keys sizes))))))))

(defn- reverse-step [[label back?]] [label (not back?)])

(defn- rank
  "Bind shared variables first to leave independent choices for counting.
  Once started prefer more bound neighbors and then smaller candidate sets."
  [links positions degrees domains]
  (let [bound (keep (fn [[v step]] (when (positions v) step)) links)]
    [(- (count bound))
     (if (empty? positions) (- (count links)) 0)
     (if (seq bound)
       (apply min (map degrees bound))
       (apply min (map (comp domains reverse-step second) links)))
     (- (count links))]))

(defn- probes
  "Bound neighbors supply adjacency lists. Each unbound edge restricts the
  variable to its source domain, even before its other end is assigned."
  [links positions indexes]
  (let [bound   (for [[neighbor step] links
                      :let [i (positions neighbor)]
                      :when i]
                  [i step])
        ;; Every bound list is already a subset of its target domain.
        covered (set (map (comp reverse-step second) bound))
        domains (for [[neighbor step] links
                      :let [domain (reverse-step step)]
                      :when (not (or (positions neighbor) (covered domain)))]
                  [-1 domain])]
    (mapv (fn [[i step]] (GenericJoin$Probe. i (indexes step)))
          (distinct (concat bound domains)))))

(defn- next-variable
  [pending incidence positions degrees domains]
  (second
    (reduce (fn [[best :as prior] v]
              (let [score (rank (incidence v) positions degrees domains)]
                (if (or (nil? best) (neg? (compare score best)))
                  [score v]
                  prior)))
            nil pending)))

(defn- path-work
  "Count two-hop paths through a middle variable by summing products of
  its two incident degrees."
  [indexes [[_ a] [_ b]]]
  (let [^LongObjectHashMap xs (indexes (reverse-step a))
        ^LongObjectHashMap ys (indexes (reverse-step b))
        it (.longIterator (.keySet xs))]
    (loop [cost 0]
      (if (.hasNext it)
        (let [k (.next it)
              ^LongHashSet left  (.get xs k)
              ^LongHashSet right (.get ys k)]
          (parallel/check!)
          (recur (if right (+ cost (* (.size left) (.size right))) cost)))
        cost))))

(defn- walk
  "Follow a degree-two component from start until returning to it."
  [graph start]
  (loop [prev  nil
         v     start
         order []
         steps []]
    (let [[u step] (first (remove #(= prev (first %)) (graph v)))
          order    (conj order v)
          steps    (conj steps (reverse-step step))]
      (if (= u start)
        [order steps]
        (recur v u order steps)))))

(defn- cycle-start [incidence symbols indexes]
  (let [cost (update-vals incidence #(path-work indexes %))
        size (fn [[_ step]]
               (.size ^LongObjectHashMap (indexes (reverse-step step))))
        rank (fn [v]
               (let [links (incidence v)]
                 [(reduce + (map (comp cost first) links))
                  (apply min (map size links))]))]
    (first (sort-by rank symbols))))

(defn- split-paths
  [{:keys [symbols incidence pair?]} indexes]
  (let [start (if pair?
                (first symbols)
                (cycle-start incidence symbols indexes))
        [order steps] (walk incidence start)
        split (if pair?
                (.indexOf ^java.util.List order (second symbols))
                (quot (count steps) 2))
        [a b] (split-at split steps)]
    {:order order
     :paths [(mapv indexes a)
             (mapv (comp indexes reverse-step) (reverse b))]}))

(defn- variable-plan
  "Choose the order once the actual index cardinalities are known. Bind all
  output variables first so hidden completions need only a single witness."
  [{:keys [symbols incidence sizes seed]} indexes]
  (let [domains (update-vals indexes #(.size ^LongObjectHashMap %))
        degrees (into {} (for [[step n] domains]
                           [step (/ (double (sizes (first step))) (max 1 n))]))
        hidden  (filterv (complement (set symbols)) (keys incidence))]
    (loop [pending   symbols
           order     []
           positions {}
           levels    []]
      (parallel/check!)
      (if (seq pending)
        (let [v     (or (when (empty? order) seed)
                        (next-variable pending incidence positions
                                       degrees domains))
              depth (count order)]
          (recur (if (= (inc depth) (count symbols))
                   hidden
                   (filterv #(not= v %) pending))
                 (conj order v)
                 (assoc positions v depth)
                 (conj levels (probes (incidence v) positions indexes))))
        {:order   order
         :levels  levels
         :columns (int-array (map positions symbols))}))))

(defn prepare
  "Only independent paths may collapse intermediate assignments. Keep
  filters and projected interiors in the ordinary intersection loop."
  [{:keys [pair? ring? summary selector incidence symbols] :as choice} indexes]
  (if (or pair?
          (and ring?
               (<= 4 (count incidence))
               (not selector)
               (empty? (:path-filters summary))
               (= :generic-count (:operator summary))
               (= (count incidence) (count symbols))))
    (split-paths choice indexes)
    (variable-plan
      (cond-> choice
        (and ring?
             (not (:seed choice))
             (= (count symbols) (count incidence)))
        (assoc :seed (cycle-start incidence symbols indexes)))
      indexes)))
