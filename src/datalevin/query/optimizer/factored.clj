;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.factored
  "Prove independent branches and choose how to count their witnesses."
  (:require
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.custom-data :as custom]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.aggregate :as aggregate]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.runtime :as runtime]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan :as qplan]
   [datalevin.storage.metadata :as metadata])
  (:import
   [datalevin.binding.cpp CppLMDB]
   [datalevin.db DB]
   [datalevin.parser Constant FindRel Pattern PlainSymbol Predicate Variable]
   [java.util Date]
   [org.eclipse.collections.impl.list.mutable.primitive LongArrayList]))

(defn- entity-pattern? [{:keys [source pattern] :as clause}]
  (let [[e a v] pattern]
    (and (instance? Pattern clause)
         (= '$ (or (:symbol source) '$))
         (= 3 (count pattern))
         (instance? Variable e)
         (keyword? (:value a))
         (or (instance? Variable v)
             (instance? Constant v)))))

(defn- column [entity sources element]
  (if (= entity element)
    [:entity :db/id]
    (let [op   (get-in element [:fn :symbol])
          args (:args element)
          attr (sources (first args))]
      (when (and (dp/aggregate? element)
                 (instance? PlainSymbol (:fn element))
                 (= 1 (count args))
                 attr
                 (#{'count 'count-distinct 'sum 'avg 'min 'max} op))
        [op attr]))))

(defn- layout
  "Discharge independence structurally before asking what each branch
  must contribute. A shared value or a residual test can couple branches."
  [{:keys [qwhere qfind] :as parsed}]
  (when (and (every? entity-pattern? qwhere)
             (apply = (map #(first (:pattern %)) qwhere)))
    (let [patterns (mapv :pattern qwhere)
          [e]      (first patterns)
          branches (filterv #(instance? Variable (nth % 2)) patterns)
          values   (mapv #(nth % 2) branches)
          attrs    (mapv #(-> % second :value) branches)
          sources  (assoc (zipmap values attrs) e :db/id)
          filters  (remove #(instance? Variable (nth % 2)) patterns)
          [_ k v]  (first filters)
          elements (dp/find-elements qfind)
          groups   (filter #(instance? Variable %) elements)
          grouped? (boolean (seq groups))]
      (when (and (<= 2 (count branches))
                 (or (empty? filters)
                     (and (= 1 (count filters))
                          (not-any? #{(:value k)} attrs)))
                 (or (not grouped?)
                     (and (instance? FindRel qfind)
                          (= [e] groups))))
        (let [columns  (mapv #(column e sources %) elements)
              aggs     (filterv #(not= :entity (first %)) columns)
              consumer (req/result parsed)]
          (when (and (every? some? columns)
                     (seq aggs))
            (when-let [factors (req/independent-branches
                                 consumer (:symbol e)
                                 (mapv (fn [v a] {:var (:symbol v) :attr a})
                                       values attrs))]
              {:attrs attrs :columns columns :aggregates aggs
               :output-vars (mapv #(if (= e %)
                                     (:symbol e)
                                     (get-in % [:args 0 :symbol]))
                                  elements)
               :consumer consumer :factors factors
               :selector (when k {:attr (:value k) :value (:value v)})
               :grouped? grouped?})))))))

(defn- comparison?
  "Only inequalities on the same variable can be discharged by one range."
  [variable {:keys [args] :as clause}]
  (and (instance? Predicate clause)
       (instance? PlainSymbol (:fn clause))
       (#{'< '<= '> '>=} (get-in clause [:fn :symbol]))
       (or (= 2 (count args))
           (and (= 3 (count args))
                (= variable (second args))))
       (= [variable] (remove #(instance? Constant %) args))))

(defn- range-layout
  "Reuse a fully pushed range. Its variable must be absent from all
  counted branches and from the aggregate identity."
  [{:keys [qwhere] :as parsed} graph]
  (let [patterns (filterv #(instance? Pattern %) qwhere)
        tests    (remove #(instance? Pattern %) qwhere)]
    (when (and (<= 3 (count patterns))
               (every? entity-pattern? patterns)
               (seq tests))
      (let [variable (some #(when (instance? Variable %) %)
                           (:args (first tests)))
            matches? #(= variable (nth (:pattern %) 2))
            [e a]    (:pattern (first (filter matches? patterns)))
            branches (remove matches? patterns)
            field    (some #(when (and (= (:attr %) (:value a))
                                       (= (:var %) (:symbol variable))) %)
                           (get-in graph ['$ (:symbol e) :free]))
            ranges   (:range field)
            bounds   (remove #{variable} (mapcat :args tests))]
        (when (and variable
                   (= (inc (count branches)) (count patterns))
                   (not= e variable)
                   (every? #(= e (first (:pattern %))) branches)
                   (every? #(comparison? variable %) tests)
                   (nil? (:pred field))
                   (sequential? ranges)
                   (= 1 (count ranges)))
          (when-let [spec (layout (assoc parsed :qwhere branches))]
            (when (and (nil? (:selector spec))
                       (not-any? #{(:value a)} (:attrs spec)))
              (assoc spec :selector
                     {:attr (:value a)
                      :window (first ranges)
                      :bounds (mapv :value bounds)}))))))))

(defn- exact-index? [props]
  (and (integer? (:db/aid props))
       (not (:db/noindex props))
       (aggregate/exact-count-types (:db/valueType props))))

(defn- supported? [schema {:keys [attrs selector numeric]}]
  (and (every? #(#{:db.type/long :db.type/ref} (:db/valueType (schema %)))
               numeric)
       (every? #(let [props (schema %)]
                  (and (exact-index? props)
                       (= :db.cardinality/many (:db/cardinality props))))
               attrs)
       (or (nil? selector)
           (let [{:keys [attr value window bounds]} selector
                 props (schema attr)
                 vt    (:db/valueType props)]
             (and (exact-index? props)
                  (if window
                    (case vt
                      :db.type/long (every? int? bounds)
                      :db.type/instant (every? #(= Date (class %)) bounds)
                      false)
                    (and (not= c/v0 value)
                         (not= c/vmax value)
                         (bits/valid-data? value vt))))))))

(defn- numeric-input [{:keys [needs attr]}]
  (when (some needs [:sum :min :max]) attr))

(defn- branch-evidence
  "Start with the smallest index. Limit the size of the entity table
  and avoid full scans of disproportionately large branches."
  [database schema
   {:keys [attrs selector numeric aggregates weights] :as spec}]
  (let [sizes  (into {}
                     (map (fn [a] [a (evidence/branch-count database a)]))
                     (distinct attrs))
        order  (sort-by sizes (keys sizes))
        n      (long (sizes (first order)))
        props  (when selector (schema (:attr selector)))
        size   (when selector
                 (evidence/branch-count database schema selector))
        heap   (.maxMemory (Runtime/getRuntime))
        width  (+ (count sizes) (* 4 (count numeric)))
        bytes  (+ (if selector 256 192) (* 8 width))
        cap    (min Integer/MAX_VALUE (quot heap (* 8 bytes)))
        [op a] (first aggregates)
        general?
        (or (< (count weights) (count attrs)) (< 1 (count aggregates)))]
    (when (and (pos? n)
               (if selector
                 (<= (long size) cap)
                 (and (<= n cap)
                      (<= (long (sizes (last order))) (* 32 n)))))
      (assoc spec
             :state-limit cap
             :initial-size (min 65536 n)
             :schema schema
             :order order
             :scan-size (reduce + (vals sizes))
             :sizes sizes
             :smallest n
             :selector-rows size
             :filter-props props
             :summary
             (cond-> {:operator (if general?
                                  :factored-aggregate
                                  (keyword (str "factored-" op)))
                      :attributes attrs
                      :branch-sizes (mapv sizes attrs)}
               general? (assoc :aggregates aggregates)
               (and (not general?)
                    (= op 'sum)) (assoc :sum-attribute a)
               selector (assoc :filter-attribute (:attr selector)
                               :filter-size size)
               (:window selector)
               (assoc :filter-range (:window selector)))))))

(defn- plan-at
  "Read the relevant schema records and their revision together."
  [^DB database lmdb {:keys [attrs selector] :as spec}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (let [keys   (cond-> (set attrs) selector (conj (:attr selector)))
            schema (into {} (for [k keys]
                              [k (custom/metadata-value-at
                                   lmdb rtx c/schema k :attr)]))]
        (when (supported? schema spec)
          (when-let [choice (branch-evidence database schema spec)]
            (assoc choice :database database :lmdb lmdb
                   :snapshot (parallel/snapshot-id rtx)
                   :schema-revision (metadata/schema-revision lmdb)))))
      (finally (i/return-rtx lmdb rtx)))))

(defn- candidate [^DB database {:keys [factors] :as spec}]
  (let [weighted (filterv #(contains? (:needs %) :multiplicity) factors)]
    ;; With no multiplicative inputs, ordinary existence checks suffice.
    (when (seq weighted)
      (let [lmdb    (db/standalone-local-kv database)
            numeric (into #{} (keep numeric-input) factors)]
        (when (and lmdb
                   (instance? CppLMDB (kv/raw-lmdb lmdb))
                   (not (db/pending-tx-cache? database)))
          (plan-at database lmdb
                   (assoc spec :numeric numeric
                          :weight-vars (mapv :var weighted)
                          :weights (mapv :attr weighted))))))))

(defn plan
  "Offer a factored alternative only on a standalone reader with nested
  snapshot reuse across all scans."
  [{:keys [parsed-q graph sources rules rels late-clauses access-plans]
    :as   context}]
  (when (and (<= 2 (count (:qwhere parsed-q)))
             (some dp/aggregate? (dp/find-elements (:qfind parsed-q)))
             (= 1 (count (:qin parsed-q)))
             (= 1 (count sources))
             (empty? rels)
             (empty? rules)
             (empty? late-clauses)
             (empty? access-plans)
             (instance? DB (sources '$))
             (not (.isVirtual (Thread/currentThread))))
    (when-let [spec (if (some #(instance? Predicate %) (:qwhere parsed-q))
                      (range-layout parsed-q graph)
                      (layout parsed-q))]
      (let [names   (::req/original-vars context)
            spec    (if (and qplan/*explain*
                             (seq names))
                      (update spec :factors
                              (fn [fs]
                                (mapv #(update % :var (fn [v] (get names v v)))
                                      fs)))
                      spec)
            product (candidate (sources '$) spec)]
        (when qplan/*explain*
          (vswap! qplan/*explain* assoc-in
                  [:consumer-requirements :branches]
                  (:factors spec)))
        product))))

(defn state-fits?
  "A reused plan still allocates from the original first branch, even if
  a different one has become smaller. A selector instead bounds all IDs
  before deduplication. Check that exact input on a changed reader."
  [{:keys [database snapshot state-limit physical-ir selector filter-props]}
   rtx]
  (or (= (long snapshot) (parallel/snapshot-id rtx))
      (let [n     (if selector
                    (evidence/branch-count
                      database {(:attr selector) filter-props} selector)
                    (evidence/branch-count
                      database (get-in physical-ir [:operators 0 :attribute])))
            fits? (<= (long n) (long state-limit))]
        (allowance/record! :factored-state (if fits? :verified :too-large))
        fits?)))

(defn- probe-work
  "Estimate work in AVE entries. A seek costs about four counter updates.
  Checking the attribute ID in an EAV duplicate costs about a sixth of
  an update. Sample the selected entities so unrelated attributes count."
  ^long [lmdb ^LongArrayList ids]
  (let [n (.size ids)
        k (min n 8)]
    (loop [j   0
           sum 0]
      (if (< j k)
        (let [e (.get ids (quot (* j n) k))
              m (long (i/list-count lmdb c/eav e :id))]
          (recur (inc j) (+ sum m)))
        (+ (* 4 n) (quot (* n sum) (* 6 (max 1 k))))))))

(defn filtered-access
  "Compare scanning with probing after selecting and deduplicating IDs."
  [{:keys [database lmdb scan-size selector sizes snapshot]}
   ^LongArrayList ids rtx forced]
  (let [n       (.size ids)
        refresh (when (not= (long snapshot) (parallel/snapshot-id rtx))
                  (keys sizes))
        budget  (+ (min n 8) (count refresh))]
    (if (evidence/admit-positions?
          database :filtered-aggregate (:attr selector) budget)
      (let [visits (if refresh
                     (reduce + (map #(evidence/branch-count database %)
                                    refresh))
                     scan-size)]
        (runtime/filtered-access n visits (probe-work lmdb ids) forced))
      (cond-> (runtime/filtered-access n scan-size nil forced)
        refresh (dissoc :scan-work)))))
