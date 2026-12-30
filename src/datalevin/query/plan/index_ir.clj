;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.index-ir
  "Index instructions use logical attributes. Neither storage IDs nor
  predicates, cursors or live domains belong in a physical plan."
  (:require
   [datalevin.constants :as c])
  (:import
   [java.util Date]))

(def ^:private kinds
  {:db.type/long :long :db.type/ref :ref
   :db.type/string :string :db.type/instant :instant})

(defn- ave [schema attr bounds]
  {:op :ave-scan :attribute attr :type (kinds (:db/valueType (schema attr)))
   :bounds bounds})

(defn counts [schema attr sink]
  {:input (ave schema attr :all) :operators [] :sink sink})

(defn- endpoint [[_ value]]
  (if (instance? Date value) (.getTime ^Date value) value))

(defn domain
  "Collect the entities inside one inclusive scalar interval."
  [{:keys [schema date-attr window]}]
  (when (every? #(= :closed (first %)) window)
    {:input (ave schema date-attr (mapv endpoint window))
     :operators [] :sink {:op :entity-domain}}))

(defn references
  "Choose the access instruction after the optimizer sees the domain.
  Slot zero is a root in that domain. Slot one counts its incoming facts."
  [source {:keys [schema ref-attr owner-attr]} choice ordered?]
  (let [window (get-in choice [:scan-range :window])
        access (case (:access choice)
                 :scan (ave schema ref-attr
                            (if (= c/v0 (second (first window)))
                              :all (mapv endpoint window)))
                 :lookup {:op :eav-lookup :attribute ref-attr
                          :entity 0 :type :ref})]
    {:input {:op :entity-domain :source source}
     :operators [{:op :reference-frequency :access access :slot 1 :type :long}
                 {:op :eav-lookup :entity 0 :attribute owner-attr
                  :type :ref :slot 2 :ordered? ordered?}]
     :sink {:op :group-aggregate :outputs [[:key 2] [:count] [:sum 1]]}}))

(defn- interval? [bounds]
  (and (vector? bounds)
       (= 2 (count bounds))
       (every? int? bounds)
       (<= (long (first bounds)) (long (second bounds)))))

(defn- analyze-ave
  [{:keys [input operators sink]}]
  (let [{:keys [attribute type bounds]} input]
    (when (and (= :ave-scan (:op input))
               (keyword? attribute)
               (empty? operators)
               (nil? (:weight sink)))
      (case (:op sink)
        :entity-domain
        (when (and (#{:long :instant} type)
                   (interval? bounds))
          {:kernel :entity-domain :scan input})
        :group-aggregate
        (when (and (= :all bounds)
                   (#{:long :ref :string} type))
          (let [outputs (:outputs sink)]
            (cond
              (= [[:key 0] [:count]] outputs)
              {:kernel :posting-counts :scan input}
              (= [[:count-distinct 0]] outputs)
              {:kernel :distinct-keys :scan input})))
        nil))))

(defn- analyze-references
  [{:keys [input operators sink]}]
  (let [source (analyze-ave (:source input))
        scan   (:scan source)
        [freq owner] operators
        access  (:access freq)
        lookup? (= :eav-lookup (:op access))]
    (when (and (= :entity-domain (:kernel source))
               (= 2 (count operators))
               (= :reference-frequency (:op freq))
               (= :long (:type freq))
               (= 1 (:slot freq))
               (= :ref (:type access) (:type owner))
               (keyword? (:attribute access))
               (keyword? (:attribute owner))
               (= :eav-lookup (:op owner))
               (= 0 (:entity owner))
               (= 2 (:slot owner))
               (boolean? (:ordered? owner))
               (if lookup?
                 (and (= 0 (:entity access))
                      (not (:ordered? owner)))
                 (and (= :ave-scan (:op access))
                      (or (= :all (:bounds access))
                          (interval? (:bounds access)))))
               (= {:op :group-aggregate :outputs [[:key 2] [:count] [:sum 1]]}
                  sink))
      {:kernel (if lookup? :reference-lookup :reference-scan)
       :scan scan :access access :owner owner})))

(defn- scalar [schema {:keys [attribute type]}]
  (let [props (get schema attribute)]
    (when (and (integer? (:db/aid props))
               (not (:db/noindex props))
               (not= :db.cardinality/many (:db/cardinality props))
               (= type (kinds (:db/valueType props))))
      props)))

(defn- window [{:keys [bounds type]}]
  (if (= :all bounds)
    [[:closed c/v0] [:closed c/vmax]]
    (mapv #(vector :closed (if (= :instant type) (Date. (long %)) %))
          bounds)))

(defn bind-index
  "Resolve typed attributes against the pinned schema before opening
  readers. The entity domain is shared by the fact and root tests."
  [schema {:keys [kernel scan access owner]}]
  (when-let [props (scalar schema scan)]
    (case kernel
      :entity-domain {:date props :window (window scan)}
      (:posting-counts :distinct-keys)
      {:attribute (:attribute scan) :type (:type scan)}
      (:reference-scan :reference-lookup)
      (when-let [ref (scalar schema access)]
        (when (scalar schema owner)
          (cond-> {:reference ref :ref-attr (:attribute access)
                   :owner-attr (:attribute owner) :ordered? (:ordered? owner)}
            (= :reference-scan kernel) (assoc :scan-window (window access)))))
      nil)))

;; Tuple instructions are parameterized. Values, ranges and predicate
;; functions stay in the invocation, including on a cached plan.
(defn initial [{:keys [attr vars know-e? val range pred]}]
  (let [value? (< 1 (count vars))]
    (if know-e?
      {:op :eav-point :attribute attr
       :mode (cond value? :value (some? val) :match :else :exists)
       :predicate? (and value? (some? pred))}
      {:op :ave-scan :attribute attr
       :bounds (cond (some? val) :equal range :ranges :else :all)
       :predicate? (and (nil? val) (some? pred))
       :value? (and (nil? val) value?)})))

(defn scan-ranges [{:keys [bounds]} {:keys [val range]}]
  (case bounds
    :all [[[:closed c/v0] [:closed c/vmax]]]
    :equal [[[:closed val] [:closed val]]]
    :ranges range))

(defn merge-lookup [{:keys [index attrs-v]}]
  (let [fields
        (if (some (comp :pred second) attrs-v)
          (mapv (fn [[attr opts :as field]]
                  (if (:pred opts)
                    [attr (assoc opts :pred :bound)]
                    field))
                attrs-v)
          attrs-v)]
    {:op :eav-lookup :entity index :fields fields}))

(defn bind-fields
  "Bind each predicate by position. An attribute can occur several times."
  [{:keys [fields]} {:keys [attrs-v]}]
  (if (identical? fields attrs-v)
    fields
    (mapv (fn [[attr opts :as field] [_ args]]
            (if (:pred opts)
              [attr (assoc opts :pred (:pred args))]
              field))
          fields attrs-v)))

(defn value-lookup [{:keys [index attr var fidx posting-guard
                            posting-guard-index]}]
  (cond-> {:op :ave-lookup :attribute attr :value index
           :entity (cond (int? var) :bound fidx fidx :else :append)}
    (and posting-guard
         (not (int? var))
         (nil? fidx))
    (assoc :guard {:attribute posting-guard
                   :value (or posting-guard-index index)})))

(defn cursor [attr direction]
  {:input {:op :ave-scan :attribute attr :direction direction :bounds :seek}
   :operators [] :sink {:op :cursor}})

(defn- slot? [^long width slot]
  (and (nat-int? slot)
       (< (long slot) width)))

(defn- projection? [width slots]
  (and (vector? slots)
       (seq slots)
       (every? #(slot? width %) slots)))

(defn- probe-layout?
  "Retained slots select original probe columns in their original order."
  [width {:keys [input-width retained fixed-input?]}]
  (if retained
    (and (not fixed-input?)
         (pos-int? input-width)
         (projection? input-width retained)
         (= width (count retained))
         (apply < retained))
    (= width input-width)))

(defn- join-width
  "A hash join keeps the probe prefix and appends non-key build slots.
  A semijoin only tests membership and retains the input layout."
  [width {:keys [op input-width build-width keys access] :as inst}]
  (when (and (vector? keys)
             (seq keys))
    (if (= op :semi-join)
      (when (and (= width input-width)
                 (nil? (:retained inst))
                 (or (#{:scan :index} access)
                     (and (= :distinct-index access)
                          (= 1 (count keys))))
                 (projection? width keys))
        width)
      (when (and (probe-layout? width inst)
                 (pos-int? build-width)
                 (every? #(and (vector? %)
                               (= 2 (count %))
                               (slot? width (first %))
                               (slot? build-width (second %)))
                         keys)
                 (apply distinct? (map first keys))
                 (apply distinct? (map second keys)))
        (+ (long width) (- (long build-width) (count keys)))))))

(defn- next-width
  "Lookups preserve the input prefix. An existence test appends nothing."
  [^long width {:keys [op entity fields attribute value guard comparison
                       args outputs] :as inst}]
  (or
    (case op
      (:hash-join :semi-join) (join-width width inst)
      :tuple-filter
      (when (and (contains? '#{= not= < <= > >=} comparison)
                 (vector? args)
                 (seq args)
                 (every? #(or (= :bound %) (slot? width %)) args))
        width)
      :project-distinct
      (when (and (projection? width outputs)
                 (apply distinct? outputs))
        (count outputs))
      :eav-lookup
      (when (and (slot? width entity)
                 (seq fields)
                 (every? (fn [[attr {:keys [pred fidx]}]]
                           (and (keyword? attr)
                                (or (nil? pred) (= :bound pred))
                                (or (nil? fidx) (slot? width fidx))))
                         fields))
        (+ width (count (remove (comp :skip? second) fields))))
      :ave-lookup
      (when (and (keyword? attribute)
                 (slot? width value)
                 (or (nil? guard)
                     (and (= :append entity)
                          (keyword? (:attribute guard))
                          (slot? width (:value guard)))))
        (case entity
          :append (inc width)
          :bound width
          (when (slot? width entity) width)))
      nil)
    (reduced nil)))

(defn- analyze-tuples
  [{:keys [input operators sink]}]
  (let [{:keys [op attribute mode predicate? value? bounds]} input
        width
        (case op
          :tuple-input
          (when (pos-int? (:width input)) (:width input))
          :ave-scan
          (when (and (boolean? value?)
                     (#{:all :equal :ranges} bounds)
                     (or (not= :equal bounds)
                         (not (or value? predicate?))))
            (if value? 2 1))
          :eav-point
          (case mode
            :value 2
            (:exists :match) (when-not predicate? 1)
            nil)
          nil)]
    (when (and width
               (or (= :tuple-input op)
                   (and (keyword? attribute)
                        (boolean? predicate?))))
      (when-let [n (reduce next-width width operators)]
        (when (or (= :tuples (:op sink))
                  (projection? n (:outputs sink)))
          {:kernel :index-tuples :width n})))))

(defn analyze [{:keys [input operators sink] :as plan}]
  (case (:op sink)
    (:tuples :project-distinct) (analyze-tuples plan)
    :cursor (when (and (= :ave-scan (:op input))
                       (= :seek (:bounds input))
                       (keyword? (:attribute input))
                       (#{:asc :desc} (:direction input))
                       (empty? operators))
              {:kernel :ave-cursor :scan input})
    (case (:op input)
      :ave-scan (analyze-ave plan)
      :entity-domain (analyze-references plan)
      nil)))
