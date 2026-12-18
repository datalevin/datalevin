;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.direct-ir
  "Programs for native lookups and bounded queries. Literal values,
  attribute IDs and leased readers remain in the invocation.")

(defn point [{:keys [identity projections find-type]}]
  {:input     {:op :unique-lookup :attribute identity}
   :operators (mapv (fn [{:keys [attr value]}]
                      {:op :eav :attr attr :v value}) projections)
   :sink      {:op :project :format find-type
               :outputs (mapv :value projections)}})

(defn- fields? [steps]
  (and (seq steps)
       (every? #(and (= :eav (:op %))
                     (keyword? (:attr %))
                     (symbol? (:v %))) steps)
       (= (count steps) (count (set (map :v steps))))))

(defn- lookup [{:keys [input operators sink]}]
  (when (and (keyword? (:attribute input))
             (fields? operators)
             (= :project (:op sink))
             (#{:relation :tuple} (:format sink))
             (= (mapv :v operators) (:outputs sink)))
    {:kernel :point-lookup-projection
     :projections (mapv (fn [{:keys [attr v]}] {:attr attr :value v})
                        operators)}))

(defn- term [x] (if (symbol? x) x :literal))

(defn- walk [{:keys [index op e attr v]}]
  {:op (or index op) :e (term e) :attr attr :v (term v)})

(defn- walk-outputs [bound steps]
  (loop [live bound
         todo (seq steps)]
    (if todo
      (let [{:keys [op e v attr]} (first todo)
            [in out]               (if (= op :eav) [e v] [v e])]
        (when (and (keyword? attr)
                   (#{:ave :eav} op)
                   (or (symbol? in) (= :literal in))
                   (or (symbol? out) (= :literal out))
                   (or (= :literal in) (contains? live in)))
          (recur (if (symbol? out) (conj live out) live) (next todo))))
      live)))

(defn- window? [{:keys [limit offset]}]
  (and (pos-int? limit)
       (nat-int? offset)))

(defn bound-limit [{:keys [bindings steps find limit offset]}]
  {:input     {:op :bound-keys :variables (set (keys bindings))}
   :operators (mapv walk steps)
   :sink      {:op :distinct-window :outputs find :limit limit :offset offset}})

(defn- distinct-window [{:keys [input operators sink]}]
  (let [bound (:variables input)
        out   (:outputs sink)]
    (when (and (set? bound)
               (every? symbol? bound)
               (seq operators)
               (= :distinct-window (:op sink))
               (window? sink)
               (vector? out)
               (seq out))
      (when-let [live (walk-outputs bound operators)]
        (when (every? live out)
          {:kernel :bound-limit :find out :indexes (mapv :op operators)})))))

(defn bound-top-k
  [{:keys [bound entity leading direction attrs outputs limit offset]}]
  {:input     {:op :ranked-relation :variables bound :entity entity
               :leading leading :direction direction}
   :operators (mapv (fn [a v] {:op :eav :attr a :v v}) attrs outputs)
   :sink      {:op :tie-complete-window :limit limit :offset offset}})

(defn- ranked-relation [{:keys [input operators sink]}]
  (let [{:keys [variables entity leading direction]} input]
    (when (and (set? variables)
               (every? symbol? variables)
               (variables entity)
               (variables leading)
               (#{:asc :desc} direction)
               (fields? operators)
               (not-any? variables (map :v operators))
               (= :tie-complete-window (:op sink))
               (window? sink))
      {:kernel :bound-top-k :attrs (mapv :attr operators)
       :outputs (mapv :v operators) :leading leading :direction direction})))

(defn minima [roots]
  {:input     {:op :ordered-witnesses}
   :operators (mapv (fn [{:keys [e v attr steps]}]
                      {:op :first-match :e e :v v :attr attr
                       :steps (mapv walk steps)}) roots)
   :sink      {:op :minima :outputs (mapv :v roots)}})

(defn- minimum? [{:keys [op attr e v steps]}]
  (and (= :first-match op)
       (keyword? attr)
       (symbol? e)
       (symbol? v)
       (not= e v)
       (vector? steps)
       (seq steps)
       (walk-outputs #{e v} steps)))

(defn- witnesses [{:keys [operators sink]}]
  (when (and (seq operators)
             (every? minimum? operators)
             (= :minima (:op sink))
             (= (mapv :v operators) (:outputs sink)))
    {:kernel :ordered-minimum :walks (mapv :steps operators)}))

(defn ordered-range
  [{:keys [attr fields direction projection strict? offset limit]}]
  {:input     {:op :ordered-index :attribute attr :direction direction
               :strict? strict?}
   :operators (mapv #(hash-map :op :eav :attr %) fields)
   :sink      {:op :ordered-page :outputs projection
               :offset (or offset 0) :limit limit}})

(defn- ordered-page [{:keys [input operators sink]}]
  (let [outputs (:outputs sink)
        width   (+ 2 (count operators))]
    (when (and (keyword? (:attribute input))
               (#{:asc :desc} (:direction input))
               (boolean? (:strict? input))
               (every? #(and (= :eav (:op %))
                             (keyword? (:attr %))) operators)
               (= :ordered-page (:op sink))
               (window? sink)
               (vector? outputs)
               (seq outputs)
               (every? #(and (nat-int? %)
                             (< (long %) width)) outputs))
      {:kernel :ordered-range :projection outputs
       :fields (mapv :attr operators)})))

(defn analyze [{:keys [input operators] :as program}]
  (when (vector? operators)
    (case (:op input)
      :unique-lookup (lookup program)
      :bound-keys (distinct-window program)
      :ranked-relation (ranked-relation program)
      :ordered-witnesses (witnesses program)
      :ordered-index (ordered-page program)
      nil)))
