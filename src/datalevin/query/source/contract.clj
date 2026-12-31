;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.contract
  "Shared v2 request fields and type, column and pattern validation."
  (:require
   [datalevin.query.shape :as shape]
   [datalevin.query.source.value :as v :refer [ensure! fail! fields!]]))

(def context-keys
  [:spi-version :features :query-id :authorization :consistency :control
   :limits])

(defn- nonempty-string? [x] (and (string? x)
                                 (pos? (count x))))

(defn type!
  ([t] (type! t nil))
  ([t check!]
   (ensure! (v/portable? t check!) :descriptor)
   (if (keyword? t)
     (ensure! (v/scalar-types t) :descriptor)
     (case (:kind t)
       :tuple
       (do (fields! t #{:kind :elements} #{} :descriptor)
           (ensure! (and (vector? (:elements t))
                         (seq (:elements t)))
                    :descriptor)
           (run! #(type! % check!) (:elements t)))
       :custom
       (do (fields! t #{:kind :name :version :fingerprint} #{:parameters}
                    :descriptor)
           (ensure! (and (qualified-keyword? (:name t))
                         (pos-int? (:version t))
                         (nonempty-string? (:fingerprint t))
                         (or (not (contains? t :parameters))
                             (and (v/plain-map? (:parameters t))
                                  (v/portable? (:parameters t) check!))))
                    :descriptor))
       (fail! :query-source/invalid :descriptor)))
   t))

(defn- column!
  [column check!]
  (fields! column #{:type :nullable? :variable} #{} :descriptor)
  (type! (:type column) check!)
  (ensure! (and (boolean? (:nullable? column))
                (shape/free-var? (:variable column)))
           :descriptor))

(defn binding-columns!
  "Validate the nonempty ordered typed inputs of a dependent access. This pure
  helper does not admit a source descriptor or negotiate an SPI revision."
  ([columns] (binding-columns! columns nil))
  ([columns check!]
   (ensure! (and (vector? columns)
                 (seq columns)
                 (v/portable? columns check!))
            :batch)
   (doseq [column columns] (column! column check!))
   (ensure! (= (count columns) (count (set (map :variable columns))))
            :batch)
   columns))

(defn columns!
  "Planning allows an empty layout. Dependent bindings must be nonempty."
  [columns check!]
  (ensure! (vector? columns) :planning)
  (when (seq columns) (binding-columns! columns check!))
  columns)

(defn by-variable [columns]
  (into {} (map (juxt :variable identity)) columns))

(defn pattern-contract!
  ([contract] (pattern-contract! contract nil))
  ([contract check!]
   (case (:kind contract)
     :eav (do
            (fields! contract #{:kind :attributes} #{} :descriptor)
            (ensure! (and (v/plain-map? (:attributes contract))
                          (seq (:attributes contract))) :descriptor)
            (doseq [[attribute types] (:attributes contract)]
              (ensure! (keyword? attribute) :descriptor)
              (fields! types #{:entity-type :value-type} #{} :descriptor)
              (type! (:entity-type types) check!)
              (type! (:value-type types) check!)))
     (fail! :query-source/invalid :descriptor))
   contract))

(defn- term!
  [term check!]
  (when check! (check!))
  (ensure!
    (and (vector? term)
         (case (first term)
           :var    (and (= 2 (count term))
                        (shape/free-var? (second term)))
           :const  (and (= 2 (count term))
                        (try (v/value-charge
                               (second term)
                               (when check! (fn [_] (check!)))) true
                             (catch clojure.lang.ExceptionInfo _
                               (when check! (check!))
                               false)))
           :ignore (= 1 (count term))
           false)) :clauses))

(defn pattern-columns
  ([descriptor clause] (pattern-columns descriptor clause nil))
  ([descriptor clause check!]
   (let [contract (:pattern-contract descriptor)
         terms    (:terms clause)]
     (ensure! (vector? terms) :clauses)
     (run! #(term! % check!) terms)
     (case (:kind contract)
       :eav (do
              (ensure! (= 3 (count terms)) :clauses)
              (let [[tag attribute] (nth terms 1)
                    types           (get (:attributes contract) attribute)]
                (when-not (and (= :const tag)
                               types)
                  (fail! :query-source/unsupported :clauses
                         {:clause-id (:id clause)}))
                [{:type (:entity-type types) :nullable? false}
                 {:type :keyword :nullable? false}
                 {:type (:value-type types) :nullable? false}]))
       (fail! :query-source/unsupported :clauses)))))

(defn descriptors
  "Index captured source descriptors by alias."
  [entries]
  (into {} (map (juxt :symbol :descriptor)) entries))

(defn scoped-patterns
  "Attach each pattern's resolved source to its provider clause."
  [patterns]
  (mapv (fn [{:keys [clause source-symbol]}]
          (assoc clause :source-symbol source-symbol))
        patterns))

(defn consistent-types
  "Return one logical type per variable, or nil on disagreement. Validate
  every pattern even when a previous equality rules out delegation."
  [descriptors patterns]
  (let [types
        (reduce
          (fn [types {:keys [source-symbol terms] :as pattern}]
            (let [columns (pattern-columns (descriptors source-symbol) pattern)]
              (reduce (fn [types [[kind v] {:keys [type]}]]
                        (if (= kind :var)
                          (assoc types v (if (= type (get types v type))
                                           type ::mixed))
                          types))
                      types (map vector terms columns))))
          {} patterns)]
    (when-not (some #{::mixed} (vals types)) types)))

(defn variables
  [clause]
  (into #{} (keep #(when (= :var (first %)) (second %)))
        (or (:terms clause) (:args clause))))

(defn clause-variables [clauses]
  (into #{} (mapcat variables) clauses))

(defn connected-patterns?
  "Can all patterns be reached from the first through shared variables?"
  [patterns]
  (let [[initial & others] (map variables patterns)]
    (loop [known     initial
           remaining others]
      (or (empty? remaining)
          (let [{linked true rest false}
                (group-by #(boolean (some known %)) remaining)]
            (and (seq linked)
                 (recur (reduce into known linked) rest)))))))

(defn pattern-source-info
  "The captured descriptor for a normal or regional pattern."
  [request pattern]
  (if-let [sources (:datalevin.query.source/region-sources request)]
    (or (some #(when (= (:symbol %) (:source-symbol pattern)) (:descriptor %))
              sources)
        (fail! :query-source/invalid :planning))
    (:source-descriptor request)))
