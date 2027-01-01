;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.bound-projection
  "Plan projections rooted at supplied entities or an indexed value.
  Each field has one producer. Bound fanout on the execution reader."
  (:require
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.admission :as admission]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.lookup :as lookup]
   [datalevin.query.optimizer.memo.choice :as mc]
   [datalevin.query.optimizer.options :as o]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.shape :as shape]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.db DB]
   [java.util List]
   [datalevin.parser BindColl BindScalar BindTuple Constant DefaultSrc
    Pattern Placeholder Predicate SrcVar Variable]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn- scalar [binding]
  (when (and (instance? BindScalar binding)
             (instance? Variable (:variable binding)))
    (:symbol (:variable binding))))

(defn- arguments-at [i binding]
  (if (instance? BindColl binding)
    (let [item (:binding binding)]
      (if (instance? BindTuple item)
        (map-indexed (fn [j b]
                       [(scalar b) {:arg i :batch :relation :column j}])
                     (:bindings item))
        [[(scalar item) {:arg i :batch :collection :column 0}]]))
    [[(scalar binding) {:arg i}]]))

(defn- arguments [[source & bindings]]
  (when (and (instance? BindScalar source)
             (instance? SrcVar (:variable source))
             (= '$ (:symbol (:variable source)))
             (<= (count (filter #(instance? BindColl %) bindings)) 1))
    (let [args (mapcat arguments-at (range 1 (inc (count bindings))) bindings)]
      (when (and (every? first args)
                 (= (count args) (count (set (map first args)))))
        (into {} args)))))

(defn- parameter [args term]
  (cond
    (instance? Variable term) (args (:symbol term))
    (instance? Constant term) {:literal (:value term)}))

(defn- field [args clause]
  (let [[e a v :as terms] (:pattern clause)
        entity            (cond
                            (instance? Variable e) (:symbol e)
                            (instance? Constant e) :literal)]
    (when (and (instance? Pattern clause)
               (instance? DefaultSrc (:source clause))
               (= 3 (count terms))
               entity
               (instance? Constant a)
               (keyword? (:value a))
               (or (instance? Variable v)
                   (instance? Constant v)
                   (instance? Placeholder v)))
      {:e entity :attr (:value a) :v (:symbol v)
       :entity-key (parameter args e) :value-key (parameter args v)})))

(def ^:private reversed
  '{< >, <= >=, > <, >= <=, = =, not= not=})

(defn- comparison [args predicate]
  (let [[a b :as terms] (:args predicate)
        op              (:symbol (:fn predicate))
        swap?           (parameter args a)
        v               (if swap? b a)
        rhs             (or swap? (parameter args b))]
    (when (and (= 2 (count terms))
               (reversed op)
               (instance? Variable v)
               (not (args (:symbol v)))
               rhs
               (not= :collection (:batch rhs)))
      {:v (:symbol v) :comparison (if swap? (reversed op) op) :rhs rhs})))

(defn- anchor [fields]
  (let [entities (distinct (keep #(when (:entity-key %)
                                    [(:e %) (:entity-key %)]) fields))
        values   (filterv :value-key fields)]
    (cond
      (and (= 1 (count entities))
           (empty? values))
      (let [[e key] (first entities)]
        {:entity e :key key :fields fields})

      (and (empty? entities)
           (= 1 (count values)))
      (let [{:keys [e attr value-key] :as seed} (first values)]
        {:entity e :key value-key :identity attr
         :fields (remove #(identical? seed %) fields)}))))

(defn- ordered-fields [entity fields]
  ;; Reading a reference makes its target available for the next scan.
  (loop [live #{entity}
         todo (group-by :e fields)
         out  []]
    (if (empty? todo)
      out
      (when-let [e (some live (keys todo))]
        (let [group (todo e)]
          (when (= (count group) (count (set (map :attr group))))
            (recur (into live (keep :v) group)
                   (dissoc todo e)
                   (into out (map #(select-keys % [:e :attr :v])) group))))))))

(defn- projection [args seed checks outputs format arity]
  (let [{:keys [entity key fields identity]} seed
        steps    (ordered-fields entity fields)
        produced (vec (keep :v steps))
        producer (into {} (map (juxt :v clojure.core/identity)) steps)
        params   (into [key] (map :rhs) checks)
        batch    (:batch key)
        columns  (->> args (filter (comp :batch val))
                      (sort-by (comp :column val)) (mapv first))
        visible  (cond-> (into (set produced) columns)
                   identity (conj entity))]
    (when (and (seq steps)
               (= (count produced) (count (set produced)))
               (not-any? #{entity} produced)
               (every? visible outputs)
               (every? #(producer (:v %)) checks)
               (= (set (vals args)) (set (filter :arg params)))
               (or (empty? columns)
                   (and batch
                        (#{:relation :collection} format))))
      {:lookup :bound :entity entity :identity identity :batch batch
       :arity arity :params params :find-type format :columns columns
       :steps steps
       ;; Both operands are available as soon as this entity is scanned.
       ;; Preserve parameter order even when the scans run in another order.
       :checks (mapv (fn [{:keys [v] :as check}]
                       (assoc (dissoc check :rhs) :after (:e (producer v))))
                     checks)
       :projections (mapv (fn [v] {:value v :attr (:attr (producer v))})
                          outputs)})))

(defn recognize [{:keys [qin qwhere]} outputs format]
  (when (and (seq qwhere)
             (= (count outputs) (count (set outputs)))
             (every? #(or (instance? Pattern %)
                          (instance? Predicate %)) qwhere))
    (when-let [args (arguments qin)]
      (let [{patterns false tests true} (group-by #(instance? Predicate %)
                                                  qwhere)
            fields (mapv #(field args %) patterns)
            checks (mapv #(comparison args %) tests)]
        (when (and (every? some? fields)
                   (every? some? checks))
          (when-let [seed (anchor fields)]
            (projection args seed checks outputs format (count qin))))))))

(defn- functional-fields? [{:keys [entity steps checks]} schema]
  (let [refs  (disj (set (map :e steps)) entity)
        longs (set (map :v checks))]
    (every?
      (fn [{:keys [v attr]}]
        (let [{:db/keys [aid cardinality valueType]} (schema attr)]
          (and aid
               (not= :db.cardinality/many cardinality)
               (or (not (refs v))
                   (= :db.type/ref valueType))
               (or (not (longs v))
                   (= :db.type/long valueType)))))
      steps)))

(defn usable-schema? [{:keys [identity] :as shape} schema]
  (and (or (nil? identity)
           (:db/unique (schema identity)))
       (functional-fields? shape schema)))

(defn exact-key? [props value]
  (let [type (:db/valueType props)]
    (case type
      :db.type/string  (string? value)
      :db.type/keyword (keyword? value)
      :db.type/uuid    (uuid? value)
      :db.type/ref     false
      (lookup/exact-index-key? type value))))

(defn entity-key? [schema value]
  (or (and (instance? Long value)
           (pos? (long value)))
      (and (shape/lookup-ref? value)
           (let [props (schema (first value))]
             (and (:db/unique props)
                  (exact-key? props (second value)))))))

(defn parameter-value [inputs {:keys [arg literal]}]
  (if arg (nth inputs arg) literal))

(defn usable-input? [{:keys [params batch identity columns]} schema inputs]
  (let [key    (parameter-value inputs (first params))
        props  (schema identity)
        valid? (if identity
                 #(exact-key? props %)
                 #(entity-key? schema %))]
    (and (every? #(or (:batch %)
                      (instance? Long (parameter-value inputs %)))
                 (next params))
         (if batch
           ;; Keep large domains in the costed scan/probe competition.
           (and (vector? key)
                (< (count key) lookup/merged-eav-lookup-threshold)
                (if (= batch :collection)
                  (every? valid? key)
                  (let [col (:column (first params))
                        rhs (keep :column (next params))]
                    (every? (fn [row]
                              (and (vector? row)
                                   (= (count columns) (count row))
                                   (valid? (nth row col))
                                   (every? #(instance? Long (nth row %)) rhs)))
                            key))))
           (valid? key)))))

;; A functional projection visits at most one row per field and seed.
(def ^:private ^:const posting-field-limit 1024)

(defn- posting-projection
  "An indexed equality can supply a small batch for a functional join.
  Check its size on this reader, even for a previously prepared query."
  [{:keys [identity entity steps find-type params] :as shape}
   database schema inputs]
  (when (and (#{:relation :collection} find-type)
             (some #(not= entity (:e %)) steps)
             (o/enabled? :posting-projection?)
             (nil? mc/*select-plan*)
             (nil? pricing/*profile*))
    (let [props (schema identity)
          key   (parameter-value inputs (first params))]
      (when (and (:db/aid props)
                 (not (:db/unique props))
                 (not (:db/noindex props))
                 (= (:db/valueType props) (lookup/inline-key-type key))
                 (usable-input? shape schema inputs)
                 (functional-fields? shape schema))
        (when-some [n (lookup/scan-size database :posting-projection
                                        [nil identity key] 1)]
          (when (<= (long n) (quot posting-field-limit (count steps)))
            (assoc shape :batch :posting :rows n)))))))

;; Cap both intermediate lists together, before projection or distinctness.
;; Pricing may decline much earlier, even when the output is small.
(def ^:private ^:const chain-row-limit 2048)

(defn- degree-bound
  "An EAV list count bounds any one attribute without walking the list."
  ^long [database eid]
  (long (i/e-size (.-store ^DB database) eid)))

(defn- path-bound [database ^List mids many?]
  (let [n (.size mids)]
    (if-not many?
      n
      (when (allowance/admit! :positions :reference-chain n)
        (loop [i 0
               paths 0]
          (if (= i n)
            paths
            (let [mid (aget ^objects (.get mids i) 0)
                  cap (degree-bound database mid)]
              (when (<= cap (- chain-row-limit n paths))
                (recur (inc i) (+ paths cap))))))))))

(defn- reference-chain
  [{:keys [entity steps checks params find-type] :as shape}
   database schema inputs]
  (let [[a b] steps]
    (when (and (= :relation find-type)
               (= 2 (count steps))
               (empty? checks)
               (= entity (:e a))
               (= (:v a) (:e b))
               (:v b)
               (o/enabled? :reference-chain?)
               (every? #(let [props (schema (:attr %))]
                          (and (:db/aid props)
                               (= :db.type/ref (:db/valueType props))))
                       steps))
      (let [eid   (parameter-value inputs (first params))
            attr  (:attr a)
            many? #(= :db.cardinality/many (:db/cardinality (schema %)))]
        (when (and (instance? Long eid)
                   (pos? (long eid))
                   (admission/positions? database :reference-chain
                                         {:attributes [attr (:attr b)]} 1))
          (timeout/assert-time-left)
          (let [bound (if (many? attr) (degree-bound database eid) 1)]
            ;; Bound the first materialization before reading any edges.
            (when (and (< bound lookup/merged-eav-lookup-threshold)
                       (allowance/admit! :positions :reference-chain bound))
              (let [mids (db/probe-tuples database [eid attr nil])]
                (when-some [paths (path-bound database mids (many? (:attr b)))]
                  (assoc shape :chain {:intermediates (count mids)
                                       :path-bound paths}))))))))))

(defn bounded-projection
  "Recheck data-dependent candidates on every ordinary and prepared call."
  [{:keys [lookup identity batch] :as shape} database schema inputs]
  (when (and (= :bound lookup)
             (nil? batch)
             (not (allowance/constrained?)))
    (if identity
      (posting-projection shape database schema inputs)
      (reference-chain shape database schema inputs))))
