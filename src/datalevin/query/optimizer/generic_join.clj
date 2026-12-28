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
   [datalevin.query.shape :as shape]
   [datalevin.timeout :as timeout])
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

(defn- functional-order
  "A source and its single-valued references may cover every edge. Then
  all remaining variables are independent and the order is known before
  the scan. Otherwise prefer a source that binds multiple endpoints."
  [{:keys [incidence symbols ring? checks]} many? sizes]
  (let [live   (set symbols)
        full?  (and (not ring?)
                    (empty? checks)
                    (= (count symbols) (count incidence)))
        links  (fn [v]
                 (for [[u [attr back?]] (incidence v)
                       :when (and back?
                                  (live u)
                                  (not (many? attr)))]
                   [u attr]))]
    (->> (for [v symbols
               :let [refs (links v)]
               :when (seq refs)
               :let [prefix (into [v] (distinct) (map first refs))
                     bound  (set prefix)
                     tail   (remove bound symbols)
                     fixed? (and full?
                                 (every? (fn [x]
                                           (every? (comp bound first)
                                                   (incidence x)))
                                         tail))]
               :when (or fixed?
                         (and (< 2 (count prefix))
                              (< 1 (count (set (map second refs))))))]
           [(if fixed? 0 1) (apply min (map (comp sizes second) refs))
            (if fixed? (into prefix tail) [v])])
         (sort-by #(subvec % 0 2))
         first
         peek)))

(defn- orient
  "For a fixed order, only the earlier-to-later adjacency is probed."
  [{:keys [incidence] :as pattern} order]
  (if (next order)
    (let [pos   (zipmap order (range))
          steps (for [[v links] incidence
                      [u step] links
                      :when (< (long (pos u)) (long (pos v)))]
                  step)]
      (assoc pattern :fixed-order order :directions (vec (distinct steps))))
    (assoc pattern :seed (first order))))

(defn indexed-choice
  "Leave functional chains and highly asymmetric inputs to indexed probes."
  [pattern props sizes]
  (let [many? #(= :db.cardinality/many (:db/cardinality (props %)))
        rows  (vals sizes)]
    (when (or (= :force *strategy*)
              (and (<= (long (apply max rows)) (* 8 (long (apply min rows))))
                   (some many? (keys sizes))))
      (when-let [selected (choice pattern sizes)]
        (-> selected
            (orient (functional-order pattern many? sizes))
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
    (loop [cost 0
           i    0]
      (if (.hasNext it)
        (let [k (.next it)
              ^LongHashSet left  (.get xs k)
              ^LongHashSet right (.get ys k)]
          (timeout/check-every! i timeout/medium-mask (parallel/check!))
          (recur (if right (+ cost (* (.size left) (.size right))) cost)
                 (inc i)))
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

(defn- cycle-start [incidence symbols indexes cost]
  (let [size (fn [[_ step]]
               (.size ^LongObjectHashMap (indexes (reverse-step step))))
        rank (fn [v]
               (let [links (incidence v)]
                 [(reduce + (map (comp cost first) links))
                  (apply min (map size links))]))]
    (first (sort-by rank symbols))))

(defn- split-paths
  "For odd cycles, meet at the more expensive of the two midpoints.
  That variable is intersected instead of expanding paths through it."
  [{:keys [symbols incidence pair?]} indexes cost]
  (let [start (if pair?
                (first symbols)
                (cycle-start incidence symbols indexes cost))
        [order steps] (walk incidence start)
        n     (count steps)
        split (if pair?
                (long (.indexOf ^java.util.List order (second symbols)))
                (quot n 2))
        flip? (and (not pair?)
                   (odd? n)
                   (< (long (cost (order split)))
                      (long (cost (order (inc split))))))
        steps (if flip? (map reverse-step (rseq steps)) steps)
        [a b] (split-at split steps)]
    {:order (if flip? (into [start] (reverse (next order))) order)
     :paths [(mapv indexes a)
             (mapv (comp indexes reverse-step) (reverse b))]}))

(defn- variable-plan
  "Choose the order once the actual index cardinalities are known. Bind all
  output variables first so hidden completions need only a single witness."
  [{:keys [symbols incidence sizes seed fixed-order]} indexes]
  (let [domains (update-vals indexes #(.size ^LongObjectHashMap %))
        degrees (into {} (for [[step n] domains]
                           [step (/ (double (sizes (first step)))
                                    (max 1 (long n)))]))
        hidden  (filterv (complement (set symbols)) (keys incidence))]
    (loop [pending   symbols
           order     []
           positions {}
           levels    []]
      (parallel/check!)
      (if (seq pending)
        (let [depth (count order)
              v     (or (get fixed-order depth)
                        (when (zero? depth) seed)
                        (next-variable pending incidence positions
                                       degrees domains))]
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
  "Collapse independent paths when there is fanout to reduce. One-to-one
  inputs can follow the ordinary intersection order without pricing splits
  or accumulating path multiplicities."
  [{:keys [pair? ring? summary selector incidence symbols sizes]
    :as choice} indexes]
  (parallel/check!)
  (let [branch? (and ring?
                     (= (count symbols) (count incidence))
                     (some (fn [[[label _] graph]]
                             (< (.size ^LongObjectHashMap graph)
                                (long (sizes label))))
                           indexes))
        cost    (when branch?
                  (update-vals incidence #(path-work indexes %)))]
    (if (or pair?
            (and branch?
                 (<= 4 (count incidence))
                 (not selector)
                 (empty? (:path-filters summary))
                 (= :generic-count (:operator summary))))
      (split-paths choice indexes cost)
      (variable-plan
        (cond-> choice
          (and branch?
               (not (:seed choice)))
          (assoc :seed (cycle-start incidence symbols indexes cost)))
        indexes))))
