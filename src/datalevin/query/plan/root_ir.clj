;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.root-ir
  "Invocation-independent wiring for native query roots. Components,
  expressions and residuals refer to the current invocation by position."
  (:require
   [datalevin.query.plan.index-ir :as index])
  (:import
   [datalevin.utl GroupedAggregate]))

(defn components [plan]
  (let [sources (mapv (fn [[src traces]] [src (count traces)]) plan)]
    {:input     {:op :native-components :sources sources}
     :operators (vec (for [[src n] sources
                           i       (range n)]
                       {:op :execute-component :source src :component i}))
     :sink      {:op :collapse-relations}}))

(defn ordinary [{:keys [plan result-set merged-datoms? late-clauses]}]
  (cond
    (= #{} result-set)
    {:input {:op :empty} :operators [] :sink {:op :empty-result}}

    merged-datoms?
    (let [n (count late-clauses)]
      {:input     {:op :merged-datoms :clauses n}
       :operators (mapv #(hash-map :op :resolve-clause :position %) (range n))
       :sink      {:op :collapse-relations}})

    :else (components plan)))

(defn- merged-datoms [{:keys [input operators sink]}]
  (let [n (:clauses input)]
    (when (and (nat-int? n)
               (= n (count operators))
               (= {:op :collapse-relations} sink)
               (every? #(= :resolve-clause (:op %)) operators)
               (= (range n) (map :position operators)))
      {:kernel :merged-datoms :positions (mapv :position operators)})))

(defn- schedule [{:keys [input operators sink]}]
  (let [sources (:sources input)]
    (when (and (vector? sources)
               (every? #(and (vector? %)
                             (= 2 (count %))
                             (symbol? (first %))
                             (nat-int? (second %))) sources)
               (= (count sources) (count (set (map first sources))))
               (= {:op :collapse-relations} sink)
               (= operators
                  (for [[src n] sources
                        i       (range n)]
                    {:op :execute-component :source src :component i})))
      {:kernel :conventional :components operators})))

(def ^:private aggregate-ops
  {GroupedAggregate/KEY   :key
   GroupedAggregate/SUM   :sum
   GroupedAggregate/AVG   :avg
   GroupedAggregate/COUNT :count})

(defn fused
  [{:keys [program-columns operations aggregate-columns aggregate-operations]}]
  {:input     {:op :entity-rows :width (count program-columns)}
   :operators (mapv (fn [[slot _]]
                      (if slot {:op :assign :slot slot} {:op :filter}))
                    operations)
   :sink      {:op :group-aggregate
               :outputs (mapv (fn [op slot] [(aggregate-ops op) slot])
                              aggregate-operations aggregate-columns)}})

(defn- slot? [width i]
  (and (nat-int? i)
       (< (long i) (long width))))

(defn- entity-rows [{:keys [input operators sink]}]
  (when (pos-int? (:width input))
    (loop [todo  (seq operators)
           width (long (:width input))]
      (if todo
        (case (:op (first todo))
          :filter (recur (next todo) width)
          :assign (when (= width (:slot (first todo)))
                    (recur (next todo) (inc width)))
          nil)
        (let [outputs (:outputs sink)]
          (when (and (= :group-aggregate (:op sink))
                     (vector? outputs)
                     (seq outputs)
                     (every? #(and (vector? %)
                                   (= 2 (count %))
                                   (#{:key :sum :avg :count} (first %))
                                   (slot? width (second %))) outputs))
            {:kernel :fused-aggregate :outputs outputs}))))))

(defn graph [{:keys [symbols columns residual incidence summary access]}]
  {:input     (cond-> {:op :edge-relations
                       :algorithm (if incidence :generic :triangle)
                       :variables symbols}
                access (assoc :access access)
                (:domain-variable summary)
                (assoc :domain-variable (:domain-variable summary)))
   :operators (cond-> []
                columns (conj {:op :permute :slots columns})
                residual (conj {:op :resolve :clauses (count residual)}))
   :sink      {:op (if (#{:triangle-count :generic-count} (:operator summary))
                     :count-assignments :emit-assignments)}})

(defn- edges [{:keys [input operators sink]}]
  (let [{:keys [variables algorithm access domain-variable]} input
        [projection residual] operators
        triangle?             (= :triangle algorithm)
        rows?                 (= :emit-assignments (:op sink))]
    (when (and (vector? variables)
               (seq variables)
               (every? symbol? variables)
               (= (count variables) (count (set variables)))
               (or (nil? access)
                   (and triangle?
                        (#{:hash :postings} access)))
               (or (nil? domain-variable)
                   (and (not residual)
                        (some #{domain-variable} variables)))
               (or rows? (= :count-assignments (:op sink)))
               (if triangle?
                 (and (= 3 (count variables))
                      (= :permute (:op projection))
                      (vector? (:slots projection))
                      (= 3 (count (:slots projection)))
                      (= #{0 1 2} (set (:slots projection)))
                      (or (nil? domain-variable)
                          (and access
                               (= (if (= :hash access) 0 1)
                                  (get (zipmap variables (:slots projection))
                                       domain-variable))))
                      (or (= 1 (count operators))
                          (and rows?
                               (= 2 (count operators))
                               (= :resolve (:op residual))
                               (pos-int? (:clauses residual)))))
                 (and (= :generic algorithm)
                      (empty? operators))))
      {:kernel :graph :symbols variables :columns (:slots projection)
       :access access :domain-variable domain-variable
       :rows? rows? :algorithm algorithm})))

(defn neighbors [choice]
  {:input     {:op :neighbor-rows :width (:width choice)}
   :operators [(assoc (select-keys choice [:node-col :id-col :edge-col
                                            :partition-col])
                      :op :exclude-adjacent)]
   :sink      {:op :count-neighbors}})

(defn- neighbor-rows [{:keys [input operators sink]}]
  (let [width (:width input)
        {:keys [node-col id-col edge-col partition-col] :as step}
        (first operators)
        slots (cond-> (set [node-col id-col edge-col])
                partition-col (conj partition-col))]
    (when (and (#{2 3 4} width)
               (= 1 (count operators))
               (= :exclude-adjacent (:op step))
               (= :count-neighbors (:op sink))
               (not= edge-col node-col)
               (not= edge-col id-col)
               (= (set (range width)) slots)
               (or (nil? partition-col)
                   (not (contains? (set [node-col id-col edge-col])
                                   partition-col))))
      {:kernel :shared-neighbor-count :layout (dissoc step :op)})))

(defn references [{:keys [ref-attr owner-attr columns] :as plan}]
  {:input     {:op :reference-domain :source (index/domain plan)}
   :operators [{:op :reference-frequency :attribute ref-attr}
               {:op :owner-lookup :attribute owner-attr}]
   :sink      {:op :group-aggregate :outputs [[:key 2] [:count] [:sum 1]]}
   :columns   (:physical-ir columns)})

(defn- reference-domain [{:keys [input operators sink]}]
  (let [[ref owner] operators
        source      (:source input)]
    (when (and (= :entity-domain (:kernel (index/analyze source)))
               (= 2 (count operators))
               (= :reference-frequency (:op ref))
               (= :owner-lookup (:op owner))
               (every? (comp keyword? :attribute) operators)
               (= {:op :group-aggregate :outputs [[:key 2] [:count] [:sum 1]]}
                  sink))
      {:kernel :grouped-reference :domain source})))

(defn posting [method {:keys [columns key-slot attr value test need hidden]}]
  {:input {:op :posting-input :columns columns}
   :operators [{:op method :key-slot key-slot :attribute attr
                :value value :test test}]
   :sink {:op need :hidden hidden}})

(defn- posting-input [{:keys [input operators sink]}]
  (let [vars (:columns input)
        {:keys [op key-slot attribute value test]} (first operators)]
    (when (and (= 1 (count operators))
               (#{:indexed :hash :empty} op)
               (vector? vars)
               (seq vars)
               (every? symbol? vars)
               (symbol? value)
               (apply distinct? value vars)
               (slot? (count vars) key-slot)
               (keyword? attribute)
               (vector? test)
               (= 2 (count test))
               (contains? '#{< <= > >=} (first test))
               (int? (second test))
               (or (= #{} (:hidden sink))
                   (and (not= :existence (:op sink))
                        (= #{value} (:hidden sink))))
               (#{:existence :multiplicity :bindings} (:op sink)))
      {:kernel :posting :method op})))

(defn analyze [{:keys [input operators sink] :as program}]
  (when (vector? operators)
    (case (:op input)
      :empty (when (and (empty? operators)
                        (= {:op :empty-result} sink))
               {:kernel :empty})
      :posting-input (posting-input program)
      :merged-datoms (merged-datoms program)
      :native-components (schedule program)
      :entity-rows (entity-rows program)
      :edge-relations (edges program)
      :neighbor-rows (neighbor-rows program)
      :reference-domain (reference-domain program)
      nil)))
