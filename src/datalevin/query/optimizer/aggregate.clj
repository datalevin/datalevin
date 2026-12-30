;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.aggregate
  "Prove aggregate input identity and choose bounded group and count paths."
  (:require
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.plan.columns :as cols]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.scan :as scan])
  (:import
   [datalevin.parser Pattern PlainSymbol Variable]
   [datalevin.storage Store]))

(def exact-count-types
  ;; Query tuple keys and count-distinct use different equality for decimal
  ;; scale, signed zero and some generic values. Only admit uniform native
  ;; domains where both equality relations agree.
  #{:db.type/long :db.type/ref :db.type/string :db.type/keyword
    :db.type/symbol :db.type/uuid :db.type/boolean :db.type/instant})

(defn scalar-group-demand
  "A terminal scalar run can feed groups when it produces the complete
  find/with basis. Leave deferred consumers their ordinary relation."
  [{:keys [parsed-q post-top-k-enrichment result-set]} columns]
  (when (and parsed-q
             (nil? post-top-k-enrichment)
             (nil? result-set))
    (let [elements (dp/find-elements (:qfind parsed-q))]
      (when (some dp/aggregate? elements)
        (let [basis (req/basis parsed-q)]
          (when (every? #(contains? columns %) basis)
            {:elements elements :basis basis}))))))

(defn distinct-count-plan
  "Find built-in counts whose group and value cover the complete find/with
  identity. Defer native type checks until the current sources are available;
  prepared queries may run against a different schema on their next call."
  [parsed-q]
  (let [elements (dp/find-elements (:qfind parsed-q))]
    (when (and (some #(= 'count-distinct (get-in % [:fn :symbol]))
                     elements)
               (empty? (:qwith parsed-q))
               (every? #(or (instance? Variable %) (dp/aggregate? %))
                       elements))
      (let [consumer (req/result parsed-q)
            groups   (:group-by consumer)
            inputs   (:basis consumer)
            patterns (filterv #(instance? Pattern %) (:qwhere parsed-q))]
        (into []
              (keep-indexed
                (fn [index element]
                  (when (and (dp/aggregate? element)
                             (instance? PlainSymbol (:fn element))
                             (= 'count-distinct (get-in element [:fn :symbol]))
                             (= 1 (count (:args element)))
                             (instance? Variable (first (:args element))))
                    (let [variable (:symbol (first (:args element)))]
                      (when (set/subset? inputs (conj groups variable))
                        {:index index :variable variable
                         :patterns patterns})))))
              elements)))))

(defn- native-value-domain?
  [sources variable patterns]
  (some
    (fn [{:keys [source pattern]}]
      (let [[_ attr value] pattern
            database       (get sources (or (:symbol source) '$))]
        (and (= variable (:symbol value))
             (db/db? database)
             (contains? exact-count-types
                        (get-in (db/-schema database)
                                [(:value attr) :db/valueType])))))
    patterns))

(defn minimum-var
  "The input variable of a built-in, unary MIN."
  [element]
  (when (dp/aggregate? element)
    (let [{f :fn args :args} element]
      (when (and (instance? PlainSymbol f)
                 (= 'min (:symbol f))
                 (= 1 (count args))
                 (instance? Variable (first args)))
        (:symbol (first args))))))

(def ^:dynamic *local-minimum-min-rows*
  "Minimum estimated terminal rows for range-local MIN. Nil disables the rule."
  32768)

(defn plan-local-minima
  "Large terminal joins may return a witness per minimum from each partition.
   The ordinary aggregate combines those witnesses using the original layout."
  [{:keys [parsed-q plan sources] :as context}]
  (let [elements (dp/find-elements (:qfind parsed-q))]
    (or
      (when (and *local-minimum-min-rows*
                 (minimum-var (first elements)))
        (let [components (get plan '$)
              stage      (peek (first components))]
          (when (and (= 1 (count plan))
                     (= 1 (count components))
                     (>= (long (or (:size stage) 0))
                         (long *local-minimum-min-rows*))
                     (not-any? seq [(:rels context) (:late-clauses context)
                                    (:access-plans context) (:qwith parsed-q)
                                    (:qhaving parsed-q)])
                     (not-any? some? [(:aggregate-enrichment context)
                                      (:post-top-k-enrichment context)
                                      (:qorder parsed-q) (:qlimit parsed-q)
                                      (:qoffset parsed-q)]))
            (let [variables (mapv minimum-var elements)
                  patterns  (filterv #(instance? Pattern %) (:qwhere parsed-q))]
              ;; Only regroup comparisons over a known, uniformly ordered
              ;; domain.
              (when (every? #(and % (native-value-domain? sources % patterns))
                            variables)
                (assoc context :local-minimum-vars
                       (vec (distinct variables))))))))
      context)))

(defn simplify-distinct-counts
  "Select ordinary count over the existing distinct find projection. Retain
  element positions and all other aggregate contracts, including HAVING."
  [elements candidates sources]
  (when-let [selected
             (seq (filter
                    #(native-value-domain? sources (:variable %) (:patterns %))
                    candidates))]
    {:elements (reduce
                 (fn [elements {:keys [index]}]
                   (update-in elements [index :fn] assoc :symbol 'count))
                 (vec elements) selected)
     :rewrites (mapv #(-> (select-keys % [:index :variable])
                          (assoc :from 'count-distinct :to 'count
                                 :proof :distinct-find-input))
                     selected)}))

(defn group-domain-fits?
  "Bound the group product for scans and column builds. Reserve the
  overflow key too. A declined field cannot certify a small domain."
  [database schema groups fields binary limit]
  (loop [[group & more] groups
         left           (long limit)]
    (if group
      (when (pos? left)
        (let [attr (get fields group)
              n    (cond
                     attr
                     (when (and (< left Long/MAX_VALUE)
                                (evidence/admit-positions?
                                  database :aggregate-domain
                                  {:attribute attr :limit left} (inc left)))
                       (let [lmdb (.-lmdb ^Store (:store database))]
                         (allowance/record! :aggregate-domain :domain-count)
                         (scan/bounded-attribute-cardinality
                           lmdb schema attr left)))
                     (contains? binary group) 2)]
          (and n
               (<= 1 (long n) left)
               (recur more (quot left (long n))))))
      true)))

(def ^:const count-key-limit 4096)

(defn single-entity?
  "Scalar scans require a single entity variable. Both lookup chains and
  pair expansions require at least two. Each generator still validates
  every field against the schema."
  [parsed]
  (let [entities (into #{}
                       (comp (filter #(instance? Pattern %))
                             (map #(get-in % [:pattern 0 :symbol])))
                       (:qwhere parsed))]
    (= 1 (count entities))))

(defn scan-choices
  "The domain proof and the order sample are independent. Share the
  immutable row program, keeping partitioning local to the ordered plan."
  [small? ordered base]
  (cond-> []
    small? (conj base)
    (and ordered
         (#{:full :selective} (get-in base [:materialization :mode])))
    (conj (-> base
              (assoc :ordered-aggregation ordered :parallel? true)
              (assoc-in [:summary :aggregation] :ordered)))))

(defn count-accesses
  "For few groups, seek once per AVE key. A wide domain can cost more
  seeks than a single scan of warm columns. Fixed-width distinct keys
  need only one range count."
  [database schema {:keys [attrs groups tests]} estimate]
  (let [^Store store (:store database)
        attr         (first attrs)
        pool         (.-column-pool store)]
    (cond-> []
      (and (= 1 (count attrs))
           (empty? tests)
           (or (and (empty? groups)
                    (not= :db.type/string (:db/valueType (schema attr))))
               (when-some [keys (evidence/distinct-values
                                  database attr :grouped-count)]
                 (<= (long keys)
                     (min count-key-limit (quot (long estimate) 256))))))
      (conj :ave)

      (and (columns/available? pool (.-lmdb store) attrs 1.0)
           (some #(and (every? (:slots %) attrs)
                       (cols/broad-scan? (:rows %) estimate))
                 (:entries @pool)))
      (conj :columns))))

(defn admit-count-keys?
  "A predicted key count can select AVE but cannot prove completeness.
  Reserve the entire live check including the first excess key."
  [database attr]
  (evidence/admit-positions? database :count-keys attr (inc count-key-limit)))
