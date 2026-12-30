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

(defn- simple-point
  [{:keys [identity projections find-type lookup entity comparison]}]
  {:input     (case lookup
                :entity {:op :entity-lookup}
                :value  {:op :value-lookup :entity entity
                         :attribute (:attr (first projections))}
                {:op :unique-lookup :attribute identity})
   :operators (if (= lookup :value)
                []
                (mapv (fn [{:keys [attr value]}]
                        (cond-> {:op :eav :attr attr :v value}
                          comparison (assoc :comparison comparison)))
                      projections))
   :sink      {:op :project :format find-type
               :outputs (mapv :value projections)}})

(defn point [{:keys [lookup identity entity batch steps checks find-type
                     projections columns params] :as shape}]
  (if (= lookup :bound)
    {:input     {:op :bound-projection :entity entity
                 :attribute identity :batch batch :columns columns
                 :key-column (:column (first params))}
     :operators (mapv #(assoc % :op :eav) steps)
     :sink      {:op :project :format find-type
                 :checks (mapv #(assoc %1 :column (:column %2))
                               checks (next params))
                 :outputs (mapv :value projections)}}
    (simple-point shape)))

(defn- bound-fields [entity operators]
  (reduce
    (fn [fields {:keys [op e attr v] :as field}]
      (if (and (= :eav op)
               (keyword? attr)
               (or (= e entity)
                   (contains? fields e))
               (or (nil? v)
                   (and (symbol? v)
                        (not= entity v)
                        (not (contains? fields v)))))
        (if v (assoc fields v field) fields)
        (reduced nil)))
    {} operators))

(defn- bound-projection [{:keys [input operators sink]}]
  (let [{:keys [entity attribute batch columns key-column]} input
        {:keys [format checks outputs]} sink
        visible (cond-> (if (vector? columns) (set columns) #{})
                  attribute (conj entity))]
    (when-let [fields (bound-fields entity operators)]
      (when (and (or (symbol? entity) (= :literal entity))
                 (or (nil? attribute) (keyword? attribute))
                 (seq operators)
                 (vector? columns)
                 (every? symbol? columns)
                 (= (count columns) (count (set columns)))
                 (not-any? fields columns)
                 (case batch
                   nil (and (empty? columns)
                            (nil? key-column))
                   :posting (and (keyword? attribute)
                                 (empty? columns)
                                 (nil? key-column))
                   :collection (and (= 1 (count columns))
                                    (= 0 key-column))
                   :relation (get columns key-column)
                   false)
                 (= :project (:op sink))
                 (vector? outputs)
                 (seq outputs)
                 (every? #(or (visible %) (fields %)) outputs)
                 (or (= :relation format)
                     (and (= :collection format)
                          (= 1 (count outputs)))
                     (and (nil? batch)
                          (or (= :tuple format)
                              (and (= :scalar format)
                                   (= 1 (count outputs))))))
                 (vector? checks)
                 (every? #(and (fields (:v %))
                               (= (:after %) (:e (fields (:v %))))
                               (or (nil? (:column %))
                                   (get columns (:column %)))
                               (#{'< '<= '> '>= '= 'not=} (:comparison %)))
                         checks))
        {:kernel :point-lookup-projection :steps operators :checks checks
         :entity entity :columns columns :key-column key-column
         :projections (mapv (fn [v] {:value v :attr (:attr (fields v))})
                            outputs)}))))

(defn- fields? [steps]
  (and (seq steps)
       (every? #(and (= :eav (:op %))
                     (keyword? (:attr %))
                     (symbol? (:v %))) steps)
       (= (count steps) (count (set (map :v steps))))))

(defn- lookup [{:keys [input operators sink]}]
  (let [{:keys [op attribute entity]} input
        {:keys [format outputs]}      sink
        comparison                    (:comparison (first operators))]
    (when (and (= :project (:op sink))
               (or (#{:relation :tuple} format)
                   (and (#{:scalar :collection} format)
                        (= 1 (count outputs))))
               (or (= op :entity-lookup)
                   (keyword? attribute)))
      (when-let [fields
                 (if (= op :value-lookup)
                   (when (and (empty? operators)
                              (symbol? entity)
                              (= [entity] outputs))
                     [{:attr attribute :value entity}])
                   (when (and (fields? operators)
                              (or (not-any? #(contains? % :comparison)
                                            operators)
                                  (and (= 1 (count operators))
                                       (#{'< '<= '> '>= '= 'not=} comparison)))
                              (= (mapv :v operators) outputs))
                     (mapv (fn [{:keys [attr v]}] {:attr attr :value v})
                           operators)))]
        (cond-> {:kernel :point-lookup-projection :projections fields}
          comparison (assoc :comparison comparison))))))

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
      (:unique-lookup :entity-lookup :value-lookup) (lookup program)
      :bound-projection (bound-projection program)
      :bound-keys (distinct-window program)
      :ranked-relation (ranked-relation program)
      :ordered-witnesses (witnesses program)
      :ordered-index (ordered-page program)
      nil)))
