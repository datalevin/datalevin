;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.bound-patterns
  "Materialization and projected cost of patterns constrained by bound
  input relations."
  (:require
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo :as memo]
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :refer [av-size]]
   [datalevin.join :as j]
   [datalevin.parser :as dp]
   [datalevin.query.execute.late :as late]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.query.optimizer.estimates
    :refer [bound-scan-cost cap-output-count estimate-hash-join-cost
            estimate-link-cost materialize-pattern-with-cost
            materialized-output-cost projected-pattern-materialization-cost
            relation-size]]
   [datalevin.query.optimizer.plan-cost :refer [estimate-scan-v-cost]]
   [datalevin.query.optimizer.producer-trace :as trace]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.rewrite
    :refer [collection-input-plugin-threshold pattern-var-symbol]]
   [datalevin.query.plan :as qplan]
   [datalevin.query.resolve :as qresolve]
   [datalevin.relation :as r]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [java.util List]
   [datalevin.db DB]
   [datalevin.parser Constant Pattern]
   [datalevin.storage Store]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongIntHashMap]))

(def ^:private ^:const ^long collection-input-materialize-threshold
  100000)

(defn- rel-for-var
  [context sym]
  (when (shape/binding-var? sym)
    (some #(when (contains? (:attrs %) sym) %)
          (:rels context))))

(defn- small-bound-relation?
  [context sym]
  (when-let [rel (rel-for-var context sym)]
    (let [n (relation-size rel)]
      (and (pos? n)
           (<= n collection-input-materialize-threshold)))))

(defn- bound-relation?
  [context sym]
  (when-let [rel (rel-for-var context sym)]
    (pos? (relation-size rel))))

(defn- relation-has-unresolved-ref?
  [context source attr entity? sym]
  (when (and (shape/binding-var? sym)
             (or entity? (db/ref? source attr)))
    (when-let [rel (rel-for-var context sym)]
      (let [^List tuples (:tuples rel)
            idx          (int ((:attrs rel) sym))]
        (when tuples
          (loop [i 0]
            (when (< i (.size tuples))
              (let [^objects tuple (.get tuples i)
                    value          (aget tuple idx)]
                (if (or (shape/lookup-ref? value) (keyword? value))
                  true
                  (recur (unchecked-inc-int i)))))))))))

(defn- unique-attr?
  [source attr]
  (contains? #{:db.unique/identity :db.unique/value}
             (get-in (db/-schema source) [attr :db/unique])))

(defn- bound-unique-entity-var?
  [parsed-q sym]
  (or (contains? (req/basis parsed-q) sym)
      (some #(shape/or-join-var? % sym) (:qorig-where parsed-q))))

(defn- protected-unique-constant-patterns
  [context]
  (let [{:keys [parsed-q sources]} context]
    (keep-indexed
      (fn [clause-idx [parsed-clause orig-clause]]
        (when (and (instance? Pattern parsed-clause)
                   (vector? orig-clause))
          (let [pattern (:pattern parsed-clause)
                e-sym   (pattern-var-symbol (first pattern))
                attr    (second pattern)
                value   (when (<= 3 (count pattern)) (nth pattern 2))]
            (when (and e-sym
                       (instance? Constant attr)
                       (keyword? (:value attr))
                       (instance? Constant value)
                       (bound-unique-entity-var? parsed-q e-sym))
              (when-let [source (get sources
                                     (dp/source-symbol
                                       (:source parsed-clause)))]
                (when (and (db/-searchable? source)
                           (unique-attr? source (:value attr)))
                  {:clause-idx clause-idx
                   :source     source
                   :pattern    (shape/pattern-form orig-clause)
                   :entity-sym e-sym}))))))
      (map vector (:qwhere parsed-q)
           (:qorig-where parsed-q)))))

(defn- connected-vars
  [clause-vars seed]
  (loop [connected #{seed}]
    (let [expanded
          (reduce
            (fn [connected vars]
              (if (seq (set/intersection connected vars))
                (set/union connected vars)
                connected))
            connected clause-vars)]
      (if (= connected expanded)
        connected
        (recur expanded)))))

(defn- connected-unique-anchors
  [parsed-q candidates]
  (let [clause-vars (mapv shape/collect-vars (:qorig-where parsed-q))
        anchor-vars (into #{} (map :entity-sym) candidates)]
    (filterv
      (fn [{:keys [entity-sym]}]
        (<= 2 (count (set/intersection
                       anchor-vars
                       (connected-vars clause-vars entity-sym)))))
      candidates)))

(defn- materialize-protected-unique-anchors
  [context]
  (let [candidates (->> (protected-unique-constant-patterns context)
                        vec
                        (connected-unique-anchors (:parsed-q context)))]
    ;; A single unique literal is already an ideal selective planner root.
    ;; Eager binding is useful when multiple protected roots must constrain the
    ;; same join component, as in two-endpoint path queries.
    (if (empty? candidates)
      context
      (let [context (reduce
                      (fn [context {:keys [source pattern]}]
                        (let [rel (qresolve/lookup-pattern
                                    (assoc context :rels-bound-cache
                                           (volatile! {}))
                                    source pattern)]
                          (update context :rels qresolve/collapse-rels rel)))
                      context candidates)
            idxs    (into #{} (map :clause-idx) candidates)]
        (-> context
            (update-in [:parsed-q :qwhere] #(u/remove-idxs idxs %))
            (update-in [:parsed-q :qorig-where]
                       #(u/remove-idxs idxs %)))))))

(defn- materializable-bound-patterns
  [context bound?]
  (let [{:keys [parsed-q sources]} context
        qwhere                     (:qwhere parsed-q)]
    (keep-indexed
      (fn [clause-idx [parsed-clause orig-clause]]
        (when (and (instance? Pattern parsed-clause)
                   (vector? orig-clause))
          (let [pattern    (:pattern parsed-clause)
                e-sym      (pattern-var-symbol (first pattern))
                v-sym      (when (<= 3 (count pattern))
                             (pattern-var-symbol (nth pattern 2)))
                attr       (second pattern)
                e-bound?   (bound? context e-sym)
                v-bound?   (bound? context v-sym)
                source-sym (dp/source-symbol (:source parsed-clause))]
            (when (and (instance? Constant attr)
                       (keyword? (:value attr)))
              (when-let [source (get sources source-sym)]
                (let [attr-value (:value attr)
                      input-bound?
                      (and (or e-bound? v-bound?)
                           (not (and e-bound?
                                     v-bound?)))]
                  (when (and (db/-searchable? source)
                             input-bound?
                             (or e-bound?
                                 (not (get-in (db/-schema source)
                                              [attr-value :db/noindex])))
                             ;; Collection sources have no native ref schema.
                             ;; Check eligibility before inspecting bindings.
                             (not (or (and e-bound?
                                           (relation-has-unresolved-ref?
                                             context source attr-value true
                                             e-sym))
                                      (and v-bound?
                                           (relation-has-unresolved-ref?
                                             context source attr-value false
                                             v-sym)))))
                    {:clause-idx   clause-idx
                     :source       source
                     :source-sym   source-sym
                     :pattern      (shape/pattern-form orig-clause)
                     :attr         attr-value
                     :entity-sym   e-sym
                     :value-sym    v-sym
                     :entity-bound? (boolean e-bound?)
                     :value-bound?  (boolean v-bound?)})))))))
      (map vector qwhere (:qorig-where parsed-q)))))

(defn- materializable-bound-pattern
  [context bound?]
  (first (materializable-bound-patterns context bound?)))

(defn- cost-materializable-bound-pattern
  [context]
  (materializable-bound-pattern context bound-relation?))

(defn- integer-entity-relation?
  [rel entity-sym]
  (when-let [idx (get (:attrs rel) entity-sym)]
    (let [^List tuples (:tuples rel)
          ^long n      (if tuples (.size tuples) 0)]
      (when (pos? n)
        (loop [i (long 0)]
          (if (< i n)
            (let [entity (aget ^objects (.get tuples (int i)) (int idx))]
              (and (integer? entity)
                   (not (neg? (long entity)))
                   (recur (unchecked-inc i))))
            true))))))

(defn- distinct-value-candidates
  [candidates]
  (second
    (reduce
      (fn [[seen result] {:keys [value-sym] :as candidate}]
        (if (contains? seen value-sym)
          [seen result]
          [(conj seen value-sym) (conj result candidate)]))
      [#{} []]
      candidates)))

(defn- input-bound-eav-group
  [context candidates]
  ;; A candidate has exactly one bound side, so an entity-bound candidate
  ;; already has a binding variable distinct from its value.
  (let [eligible? (fn [{:keys [source attr entity-bound? value-sym]}]
                    (and entity-bound?
                         (shape/binding-var? value-sym)
                         (nil? (rel-for-var context value-sym))
                         (not (db/pending-tx-cache? source))
                         (some? (get-in (db/-schema source) [attr :db/aid]))))]
    (loop [remaining (seq candidates)
           rejected  #{}]
      (when-let [{:keys [entity-sym source-sym]
                  :as candidate} (first remaining)]
        (if (or (contains? rejected entity-sym) (not (eligible? candidate)))
          (recur (next remaining) rejected)
          (if (integer-entity-relation? (rel-for-var context entity-sym)
                                        entity-sym)
            (distinct-value-candidates
              (cons candidate
                    (filter #(and (= source-sym (:source-sym %))
                                  (= entity-sym (:entity-sym %))
                                  (eligible? %))
                            (next remaining))))
            ;; All aliases of this entity variable read the same input relation.
            (recur (next remaining) (conj rejected entity-sym))))))))

(defn- input-bound-scan-group
  ([context]
   (input-bound-scan-group
     context (vec (materializable-bound-patterns context
                                                 small-bound-relation?))))
  ([context candidates]
    (or (input-bound-eav-group context candidates)
        (some
          (fn [{:keys [source attr entity-sym value-sym value-bound?]
                :as candidate}]
            ;; Ref keys have an exact native representation. Other value types
            ;; retain the resolver's representation-sensitive key checks.
            (when (and value-bound?
                       (not (db/pending-tx-cache? source))
                       (db/ref? source attr)
                       (shape/binding-var? entity-sym)
                       ;; Exactly one side is bound, so the symbols already
                       ;; differ.
                       ;; The scan appends a new column. An entity in a larger
                       ;; relation still needs to be joined with the matches.
                       (nil? (rel-for-var context entity-sym))
                       (some? (get-in (db/-schema source) [attr :db/aid]))
                       (let [rel (rel-for-var context value-sym)
                             idx (int (get (:attrs rel) value-sym))]
                         (every? #(let [value (aget ^objects % idx)]
                                    (and (int? value)
                                         (not (neg? (long value)))))
                                 (:tuples rel))))
              [candidate]))
          candidates))))

(defn- replace-bound-patterns
  [context input output candidates]
  (let [clause-idxs (into #{} (map :clause-idx) candidates)]
    (-> context
        (update :rels (fn [rels] (mapv #(if (identical? % input) output %)
                                       rels)))
        (update-in [:parsed-q :qwhere] #(u/remove-idxs clause-idxs %))
        (update-in [:parsed-q :qorig-where] #(u/remove-idxs clause-idxs %)))))

(defn- bound-scan-strategy
  [candidates]
  (if (:value-bound? (first candidates))
    :bound-ave
    :grouped-bound-eav))

(defn- materialize-input-bound-scan-group
  [context candidates]
  (let [{:keys [source source-sym entity-sym value-sym value-bound? attr]}
        (first candidates)
        schema      (db/-schema source)
        candidates  (vec
                      (sort-by #(get-in schema [(:attr %) :db/aid])
                               candidates))
        bound-sym   (if value-bound? value-sym entity-sym)
        rel         (rel-for-var context bound-sym)
        ^List input (:tuples rel)
        bound-idx   (long (get (:attrs rel) bound-sym))
        attrs-v     (mapv (fn [{:keys [attr]}]
                            [attr {:skip? false}])
                          candidates)
        tuples      (or (if value-bound?
                          (db/-val-eq-scan-e-list source input bound-idx attr)
                          (db/-eav-scan-v-list source input bound-idx attrs-v))
                        (FastList.))
        base-idx    (long (count (:attrs rel)))
        attrs       (reduce-kv
                      (fn [attrs idx candidate]
                        (assoc attrs (if value-bound?
                                       (:entity-sym candidate)
                                       (:value-sym candidate))
                               (unchecked-add base-idx (long idx))))
                      (:attrs rel) candidates)
        single?     (if value-bound?
                      (unique-attr? source attr)
                      (not-any? #(= :db.cardinality/many
                                    (get-in schema
                                            [(:attr %) :db/cardinality]))
                                candidates))
        enriched    (cond-> (r/relation! attrs tuples)
                      single? (r/with-unique-keys-from rel))
        stage       {:strategy      (bound-scan-strategy candidates)
                     :source        source-sym
                     :entity        entity-sym
                     :bound         bound-sym
                     :attributes    (mapv :attr candidates)
                     :patterns      (mapv :pattern candidates)
                     :input-tuples  (.size input)
                     :output-tuples (.size ^List tuples)}]
    {:context (replace-bound-patterns context rel enriched candidates)
     :stage stage}))

(def ^:private ^:const ^long bound-target-posting-limit
  ;; The batched AVE and EAV readers each hold a list until the hash join.
  1000000)

(defn- posting-key-type?
  [schema attr]
  (let [{:db/keys [valueType cardinality aid]} (schema attr)]
    (and aid
         (#{:db.type/ref :db.type/long} valueType)
         (not= :db.cardinality/many cardinality))))

(defn- bound-target-patterns
  [context candidates anchor rel schema]
  (reduce
    (fn [patterns {:keys [source-sym entity-sym value-sym attr value-bound?]
                   :as candidate}]
      (if (and value-bound?
               (= source-sym (:source-sym anchor))
               (= entity-sym (:entity-sym anchor))
               (posting-key-type? schema attr)
               (identical? rel (rel-for-var context value-sym))
               (not-any? #(or (= attr (:attr %)) (= value-sym (:value-sym %)))
                         patterns))
        (conj patterns candidate)
        patterns))
    [anchor] candidates))

(defn- bound-posting-profile
  [^DB source rel {:keys [attr value-sym]}]
  (let [^List input (:tuples rel)
        idx         (int (get (:attrs rel) value-sym))
        keys        (FastList.)
        frequencies (LongIntHashMap.)
        ref?        (db/ref? source attr)
        max-keys    (long c/hash-join-max-probe-keys)
        deadline    timeout/*deadline*]
    (when (loop [i 0]
            (if (< i (.size input))
              (let [v (aget ^objects (.get input i) idx)]
                (when (and (int? v)
                           (or (not ref?) (not (neg? (long v)))))
                  (when (= 1 (.addToValue frequencies (long v) (int 1)))
                    (.add keys (object-array [v])))
                  (when (<= (.size keys) max-keys)
                    (recur (unchecked-inc-int i)))))
              true))
      (when (and (evidence/admit-sample? source :bound-postings
                                         {:attr attr :variable value-sym})
                 (allowance/admit! :positions :bound-postings (.size keys)))
        (let [store (.-store source)]
          (loop [i        0
                 postings 0
                 expanded 0]
            (if (< i (.size keys))
              (let [_ (timeout/assert-time-left deadline)
                    v (aget ^objects (.get keys i) 0)
                    n (min (long (av-size store attr v))
                           (inc (- bound-target-posting-limit postings)))
                    p (+ postings n)
                    w (+ expanded (* n (.get frequencies (long v))))]
                (if (> p bound-target-posting-limit)
                  ;; Keep a lower bound for pricing the original expansion.
                  ;; Eager reads require complete counts.
                  {:distinct-keys (.size keys) :postings p :expanded-rows w}
                  (recur (unchecked-inc-int i) p w)))
              {:keys keys :distinct-keys (.size keys)
               :postings postings :expanded-rows expanded})))))))

(defn- price-bound-targets
  [source input patterns original]
  (let [{:keys [distinct-keys postings expanded-rows]}
        original
        inputs   (relation-size input)
        columns  (long (dec (count patterns)))
        baseline (+ (double (estimate-link-cost distinct-keys postings))
                    (materialized-output-cost expanded-rows
                                              (inc (count (:attrs input)))))
        profiles (into [original]
                       (map #(bound-posting-profile source input %))
                       (next patterns))]
    ;; Every projected key must retain its equality semantics in native scans.
    (when (every? some? profiles)
      (let [required (conj (set (keys (:attrs input)))
                           (:entity-sym (first patterns)))
            demand   {:required-vars required :complete? true :quality :exact}
            delivery {:bindings required :complete? true :quality :exact}
            base     {:kind :expand :properties delivery :cost baseline}
            offers
            (for [[anchor profile] (map vector patterns profiles)
                  :when (:keys profile)
                  :let [n    (:postings profile)
                        cost (+ (double (estimate-link-cost
                                         (:distinct-keys profile) n))
                                (double (estimate-scan-v-cost n columns 0 0))
                                (double (estimate-hash-join-cost inputs n)))]]
              {:kind :bound-posting-hash :properties delivery :cost cost
               :anchor anchor :profile profile :patterns patterns :input input})
            choice (memo/choose-realized demand base offers 0.0)]
        (when (= :bound-posting-hash (:kind choice)) choice)))))

(defn- bound-target-choice
  [context candidates {:keys [source entity-sym value-sym attr value-bound?]
                       :as anchor}]
  (when (and c/hash-join-batched-probes?
             (< 1 (count candidates))
             value-bound?
             (instance? DB source)
             (instance? Store (:store source))
             (not (db/pending-tx-cache? source))
             (not (rel-for-var context entity-sym)))
    (let [schema (db/-schema source)
          rel    (rel-for-var context value-sym)]
      (when (and rel
                 (posting-key-type? schema attr)
                 (not (unique-attr? source attr)))
        (let [patterns (bound-target-patterns context candidates anchor rel
                                              schema)
              original (when (< 1 (count patterns))
                         (bound-posting-profile source rel anchor))]
          (when (and original
                     (> (long (:expanded-rows original))
                        collection-input-materialize-threshold))
            (price-bound-targets source rel patterns original)))))))

(defn- materialize-bound-target
  [context {:keys [anchor profile patterns input]}]
  (let [{:keys [source source-sym entity-sym attr value-sym]}
        anchor
        schema         (db/-schema source)
        projected      (sort-by #(get-in schema [(:attr %) :db/aid])
                                (remove #(identical? anchor %) patterns))
        attrs-v        (mapv #(vector (:attr %) {:skip? false}) projected)
        attrs          (zipmap (into [value-sym entity-sym] (map :value-sym)
                                     projected) (range))
        ^List entities (or (db/-val-eq-scan-e-list source (:keys profile) 0
                                                   attr)
                           (FastList.))
        tuples         (when-not (.isEmpty entities)
                         (db/-eav-scan-v-list source entities 1 attrs-v))
        output         (j/hash-join input (r/relation! attrs tuples))]
    {:context (replace-bound-patterns context input output patterns)
     :stage {:strategy :bound-posting-hash :source source-sym :entity entity-sym
             :bound value-sym :attributes (into [attr] (map :attr) projected)
             :patterns (mapv :pattern patterns)
             :distinct-keys (:distinct-keys profile)
             :postings (.size entities)
             :input-tuples (relation-size input)
             :output-tuples (relation-size output)}}))

(defn- record-input-bound-eav-group!
  [stage]
  (when qplan/*explain*
    (vswap! qplan/*explain* update :input-bound-eav-groups
            (fnil conj []) stage)))

(defn- prefer-range-anchor?
  [context {:keys [clause-idx value-bound?]}]
  (when value-bound?
    (let [where   (get-in context [:parsed-q :qorig-where])
          clauses (into [(nth where clause-idx)]
                        (u/remove-idxs #{clause-idx} where))]
      (= :indexed-range
         (:kernel (late/cheaper-late-producer
                    context clauses #{:indexed-range}))))))

(defn materialize-input-bound-patterns
  "Materialize patterns constrained by small input-bound relations before
   planning, extending their tuples with shared EAV and reverse-ref AVE scans
   when eligible. Price a posting-backed hash join when a large expansion can
   apply several bound keys together. Seed connected protected unique anchors
   so they constrain the same join component."
  [context]
  (loop [context (materialize-protected-unique-anchors context)]
    (let [candidates (vec (materializable-bound-patterns
                            context small-bound-relation?))
          group      (input-bound-scan-group context candidates)
          anchor     (or (first group) (first candidates))]
      ;; Leave the entity unbound so the graph planner can use the range
      ;; as an indexed root and the bound pattern as a follow-up lookup.
      (if (prefer-range-anchor? context anchor)
        (do
          (when qplan/*explain*
            (vswap! qplan/*explain* assoc :range-first-bound-lookup
                    (:pattern anchor)))
          (assoc context :range-first-bound-pattern
                 (select-keys anchor [:source :pattern])))
        (let [choice (bound-target-choice context candidates anchor)]
          (if-let [{:keys [context stage]}
                   (if choice
                     (materialize-bound-target context choice)
                     (when group (materialize-input-bound-scan-group
                                   context group)))]
            (do (record-input-bound-eav-group! stage) (recur context))
            (if-let [{:keys [^long clause-idx source pattern]} anchor]
              (let [rel (qresolve/lookup-pattern
                          (assoc context :rels-bound-cache (volatile! {}))
                          source pattern)]
                (recur (-> context
                           (update :rels qresolve/collapse-rels rel)
                           (update-in [:parsed-q :qwhere]
                                      #(u/remove-idxs #{clause-idx} %))
                           (update-in [:parsed-q :qorig-where]
                                      #(u/remove-idxs #{clause-idx} %)))))
              context)))))))

(defn- bound-pattern-probe-count
  ^long [context pattern]
  (let [e-rel (rel-for-var context (first pattern))
        v-rel (rel-for-var context (nth pattern 2 nil))
        n     (long (cond
                      e-rel (relation-size e-rel)
                      v-rel (relation-size v-rel)
                      :else 1))]
    (max 1 n)))

(defn resolved-bound-entity
  [source entity]
  (cond
    (integer? entity) entity
    (or (shape/lookup-ref? entity) (keyword? entity)) (db/entid source entity)
    :else nil))

(defn resolved-bound-value
  [source attr value]
  (if (and (db/ref? source attr)
           (or (shape/lookup-ref? value) (keyword? value)))
    (db/entid source value)
    value))

(defn- capped-count-sum
  ^long [[source attr] values count-value ^long cap]
  (let [value-count (.size ^java.util.Set values)
        sample-size (long (min value-count
                               collection-input-plugin-threshold))
        admitted?   (evidence/admit-positions?
                      source :propagation-count attr sample-size)
        sampled     (when admitted? (take sample-size values))
        sample-sum
        (long
          (unreduced
            (reduce
              (fn [^long total value]
                (let [n     (long (count-value value))
                      total (if (< (- cap total) n)
                              (unchecked-inc cap)
                              (+ total n))]
                  (if (< cap total) (reduced total) total)))
              0 sampled)))]
    (cond
      (or (not admitted?) (< cap sample-sum)) (unchecked-inc cap)
      (= sample-size value-count) sample-sum
      (zero? sample-size) 0
      :else
      (long
        (min (unchecked-inc cap)
             (Math/ceil
               (* (double sample-sum)
                  (/ (double value-count) (double sample-size)))))))))

(defn- single-output?
  [source attr value]
  (or (= value '_)
      (shape/placeholder? value)
      (not (shape/binding-var? value))
      (not= :db.cardinality/many
            (get-in (db/-schema source) [attr :db/cardinality]))))

(defn- bounded-pattern-output-count
  ^long [context source pattern ^long cap]
  (let [pattern    (qresolve/resolve-pattern-lookup-refs source pattern)
        [e attr v] pattern
        e-rel      (rel-for-var context e)
        v-rel      (rel-for-var context v)]
    (cond
      e-rel
      ;; At most one row per distinct entity. Avoid stale entity counts.
      (if (single-output? source attr v)
        (qu/relation-distinct-count e-rel e)
        (capped-count-sum
          [source attr] (qu/relation-distinct-values e-rel e)
          (fn [entity]
            (if-let [entity (resolved-bound-entity source entity)]
              (db/-count source [entity attr nil])
              0))
          cap))

      v-rel
      (let [values (qu/relation-distinct-values v-rel v)]
        (capped-count-sum
          [source attr] values
          (fn [value]
            (let [value (resolved-bound-value source attr value)]
              (if (shape/binding-var? e)
                (av-size (.-store ^DB source) attr value)
                (if-let [entity (resolved-bound-entity source e)]
                  (db/-count source [entity attr value])
                  0))))
          cap))

      :else 0)))

(defn remove-materialized-clause
  [context ^long clause-idx]
  (-> context
      (update-in [:parsed-q :qwhere]
                 #(u/remove-idxs #{clause-idx} %))
      (update-in [:parsed-q :qorig-where]
                 #(u/remove-idxs #{clause-idx} %))))

(defn- affordable-output-cap
  "Return the largest one-column output that could fit in the remaining cost
   budget. This cap only bounds cardinality probing; the complete lookup and
   join estimate below makes the actual decision."
  ^long [^double budget]
  (let [per-row (+ (double c/magic-cost-hash-join-output-tuple)
                   (double c/magic-cost-hash-join-output-cell))]
    (if (or (not (pos? budget)) (not (pos? per-row)))
      0
      ;; Leave room for the over-budget sentinel even when floating
      ;; point conversion rounds the limit up to 2^63.
      (let [rows (Math/floor (/ budget per-row))]
        (if (>= rows (double Long/MAX_VALUE))
          (dec Long/MAX_VALUE)
          (long rows))))))

(defn- abstract-bound-groups
  [context]
  (into []
        (keep (fn [rel]
                (let [rows (relation-size rel)]
                  (when (and (pos? rows)
                             (seq (:attrs rel)))
                    {:vars   (set (keys (:attrs rel)))
                     :rows   rows
                     :exact? true}))))
        (:rels context)))

(defn- abstract-group-index
  [groups sym]
  (when (shape/binding-var? sym)
    (first
      (keep-indexed
        (fn [idx group]
          (when (contains? (:vars group) sym) idx))
        groups))))

(defn- abstract-materializable-bound-pattern
  [{:keys [parsed-q sources]} groups consumed]
  (first
    (keep-indexed
      (fn [clause-idx [parsed-clause orig-clause]]
        (when (and (not (contains? consumed clause-idx))
                   (instance? Pattern parsed-clause)
                   (vector? orig-clause))
          (let [parsed-pattern (:pattern parsed-clause)
                e-sym          (pattern-var-symbol (first parsed-pattern))
                v-sym          (when (<= 3 (count parsed-pattern))
                                 (pattern-var-symbol
                                   (nth parsed-pattern 2)))
                attr           (second parsed-pattern)
                e-group        (abstract-group-index groups e-sym)
                v-group        (abstract-group-index groups v-sym)]
            (when (and (instance? Constant attr)
                       (keyword? (:value attr))
                       (not= (some? e-group) (some? v-group)))
              (when-let [source (get sources
                                     (dp/source-symbol
                                       (:source parsed-clause)))]
                (when (and (db/-searchable? source)
                           (not (get-in (db/-schema source)
                                        [(:value attr) :db/noindex])))
                  {:clause-idx clause-idx
                   :source     source
                   :pattern    (qresolve/resolve-pattern-lookup-refs
                                 source (shape/pattern-form orig-clause))
                   :group-idx  (long (or e-group v-group))
                   :entity-bound? (some? e-group)}))))))
      (map vector (:qwhere parsed-q)
           (:qorig-where parsed-q)))))

(defn- propagation-ratio
  "Use the mean posting size only for reverse lookups without bound keys."
  ^double [source [entity attr value] entity-bound?]
  (cond
    (and (not entity-bound?)
         (shape/binding-var? entity)
         (instance? DB source))
    (evidence/fanout-prior source nil attr)

    (and entity-bound?
         (single-output? source attr value))
    1.0

    :else (double c/magic-link-ratio)))

(defn- abstract-pattern-output-count
  [context source pattern group entity-bound? cap]
  (let [cap (long cap)]
    (if (:exact? group)
      (bounded-pattern-output-count context source pattern cap)
      (if (evidence/admit-positions?
            source :bound-population (second pattern) 1)
        (let [input-rows (long (:rows group))
              scan-rows  (long (db/-count source [nil (second pattern) nil]))
              ratio      (propagation-ratio source pattern entity-bound?)
              estimated  (long (min (double scan-rows)
                                    (Math/ceil (* input-rows ratio))))]
          (cap-output-count estimated cap))
        ;; The missing input bound cannot certify an affordable expansion.
        (unchecked-inc cap)))))

(defn project-seed-propagation-with-cost
  "Price the first lookup before allocating a seed. For large reverse
  lookups the bounded fanout prior costs less than loading the seed.
  Smaller seeds can use their actual keys for exact posting counts."
  [context entity ^long rows ^double budget]
  (let [groups     (abstract-bound-groups context)
        seed-index (count groups)
        groups     (conj groups {:vars #{entity} :rows rows :exact? false})
        follow     (abstract-materializable-bound-pattern context groups #{})]
    (if (= seed-index (:group-idx follow))
      (let [{:keys [source pattern entity-bound?]} follow
            [_ attr value] pattern
            scan           (bound-scan-cost source attr rows)
            floor          (projected-pattern-materialization-cost scan rows 0)
            lower-bound?   (<= budget floor)
            output
            (cond
              lower-bound? 0
              entity-bound? (if (single-output? source attr value) rows 0)
              (and (> rows (long allowance/prior-positions))
                   (shape/binding-var? (first pattern))
                   (instance? DB source)
                   (= :db.type/ref (get-in (db/-schema source)
                                           [attr :db/valueType])))
              (long (abstract-pattern-output-count
                      context source pattern (peek groups) false
                      (affordable-output-cap budget)))
              :else 0)
            cost
            (if (pos? (long output))
              (projected-pattern-materialization-cost scan rows output)
              floor)]
        (if (<= budget cost)
          {:eligible? false
           :guardrail {:phase :seed-propagation-preflight
                       :pattern pattern
                       :probes rows
                       :projected-rows output
                       :projected-cost cost
                       :lower-bound? lower-bound?
                       :accumulated-cost 0.0
                       :budget budget}}
          {:eligible? true}))
      {:eligible? true})))

(defn project-bound-patterns-with-cost
  "Project a complete propagation chain without reading its output tuples.
   This prevents a cheap first lookup from triggering an expensive speculative
   stage when a later, already-predictable stage exhausts the cost budget."
  [context ^double budget]
  (loop [groups   (abstract-bound-groups context)
         consumed #{}
         cost     0.0
         stages   []]
    (if-let [{:keys [^long clause-idx source pattern ^long group-idx
                     entity-bound?]}
             (abstract-materializable-bound-pattern
               context groups consumed)]
      (let [group          (nth groups group-idx)
            probe-count    (long (:rows group))
            remaining-cost (max 0.0 (- budget cost))
            output-count   (long
                             (abstract-pattern-output-count
                               context source pattern group entity-bound?
                               (affordable-output-cap remaining-cost)))
            projected-cost (projected-pattern-materialization-cost
                             source (second pattern)
                             probe-count output-count)
            new-cost       (+ cost projected-cost)
            stage          {:pattern pattern
                            :probes probe-count
                            :projected-rows output-count
                            :projected-cost projected-cost}]
        (if (<= budget new-cost)
          {:eligible? false
           :cost cost
           :stages (conj stages stage)
           :guardrail {:phase :propagation-preflight
                       :pattern pattern
                       :projected-rows output-count
                       :projected-cost projected-cost
                       :accumulated-cost cost
                       :budget budget}}
          (let [pattern-vars (into #{}
                                   (filter shape/binding-var?)
                                   [(first pattern) (nth pattern 2 nil)])
                next-group   {:vars   (set/union (:vars group) pattern-vars)
                              :rows   output-count
                              :exact? false}]
            (recur (assoc groups group-idx next-group)
                   (conj consumed clause-idx)
                   new-cost
                   (conj stages stage)))))
      {:eligible? true :cost cost :stages stages})))

(defn- bound-scan-projected-cost
  ^double [context candidates ^double budget]
  (loop [candidates candidates
         cost       0.0]
    (if-let [{:keys [source attr pattern]} (first candidates)]
      (let [remaining    (max 0.0 (- budget cost))
            output-count (bounded-pattern-output-count
                           context source pattern
                           (affordable-output-cap remaining))
            probe-count  (bound-pattern-probe-count context pattern)
            stage-cost   (projected-pattern-materialization-cost
                           source attr probe-count output-count)]
        (recur (next candidates) (+ cost stage-cost)))
      cost)))

(defn materialize-bound-patterns-with-cost
  [context ^double budget]
  (loop [context context
         cost    0.0
         stages  []]
    (if-let [group (input-bound-scan-group context)]
      (let [remaining-cost (double (max 0.0 (- budget cost)))
            projected-cost (double
                             (bound-scan-projected-cost
                               context group remaining-cost))]
        (if (or (<= budget (+ cost projected-cost))
                (not (allowance/admit! :trials :propagation 1)))
          {:context   context
           :cost      cost
           :stages    stages
           :eligible? false
           :guardrail {:strategy         (bound-scan-strategy group)
                       :patterns         (mapv :pattern group)
                       :projected-cost   projected-cost
                       :accumulated-cost cost
                       :budget           budget}}
          (let [{:keys [context stage]}
                (materialize-input-bound-scan-group context group)
                output-cost  (double
                              (materialized-output-cost
                                (long (:output-tuples stage))
                                (count group)))
                charged-cost (double (max projected-cost output-cost))
                new-cost     (double (+ cost charged-cost))
                stage        (assoc stage
                             :projected-cost projected-cost
                             :output-cost output-cost
                             :charged-cost charged-cost)]
            (when trace/*trial*
              (trace/charge! (:input-tuples stage) (:output-tuples stage)))
            (if (<= budget new-cost)
              {:context   context
               :cost      new-cost
               :stages    (conj stages stage)
               :eligible? false
               :guardrail {:strategy    (bound-scan-strategy group)
                           :patterns    (:patterns stage)
                           :actual-cost new-cost
                           :budget      budget}}
              (recur context new-cost (conj stages stage))))))
      (if-let [{:keys [^long clause-idx source pattern]}
               (cost-materializable-bound-pattern context)]
        (let [remaining-cost (max 0.0 (- budget cost))
              output-count   (bounded-pattern-output-count
                             context source pattern
                             (affordable-output-cap remaining-cost))
              probe-count    (bound-pattern-probe-count context pattern)
              projected-cost (projected-pattern-materialization-cost
                               source (second pattern)
                               probe-count output-count)]
          (if (or (<= budget (+ cost projected-cost))
                (not (allowance/admit! :trials :propagation 1)))
            {:context   context
             :cost      cost
             :stages    stages
             :eligible? false
             :guardrail {:pattern          pattern
                         :projected-rows   output-count
                         :projected-cost   projected-cost
                         :accumulated-cost cost
                         :budget           budget}}
            (let [result       (materialize-pattern-with-cost
                             context source pattern probe-count)
                  charged-cost (max projected-cost (double (:cost result)))
                  new-cost     (+ cost charged-cost)]
              (if (<= budget new-cost)
                {:context   (:context result)
                 :cost      new-cost
                 :stages    (conj stages (:stage result))
                 :eligible? false
                 :guardrail {:pattern     pattern
                             :actual-cost new-cost
                             :budget      budget}}
                (recur (remove-materialized-clause
                         (:context result) clause-idx)
                       new-cost
                       (conj stages (:stage result)))))))
        {:context context :cost cost :stages stages :eligible? true}))))
