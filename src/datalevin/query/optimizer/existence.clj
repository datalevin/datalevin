;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.existence
  "Keyed existence rewrites for indexed pattern groups with local witnesses."
  (:require
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.admission :as admission]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.parser Constant Not Or Pattern Predicate]))

(def simple-predicate? shape/scalar-comparison-predicate?)

(defn ordered-witness
  "Recognize a connected pattern body with one outer-to-local inequality.
  For each group, a minimum or maximum suffices to test for a witness."
  [database vars clauses]
  (when (< 1 (count vars))
    (let [schema     (db/-schema database)
          pattern?   (fn [clause]
                       (and (shape/entity-var-eav-pattern? clause)
                            (let [{:db/keys [aid noindex]} (schema
                                                             (second clause))]
                              (and aid
                                   (not noindex)))))
          [before [comparison & after]]
          (split-with pattern? clauses)
          outer-vars (set vars)]
      (when (and (shape/scalar-comparison-predicate? comparison)
                 (= 3 (count (first comparison)))
                 (#{'< '<= '> '>=} (ffirst comparison))
                 (every? pattern? after))
        (let [[op left right] (first comparison)]
          (when (and (shape/binding-var? left)
                     (shape/binding-var? right)
                     (not= (contains? outer-vars left)
                           (contains? outer-vars right)))
            (let [left-local? (not (contains? outer-vars left))
                  witness     (if left-local? left right)
                  threshold   (if left-local? right left)
                  keys        (into [] (remove #{threshold}) vars)
                  body        (into (vec before) after)
                  [source]    (filter #(= witness (nth % 2)) before)
                  value-type  (get-in schema [(second source) :db/valueType])
                  body-vars   (shape/collect-vars body)]
              (when (and (#{:db.type/long :db.type/double :db.type/float}
                           value-type)
                         (= 1 (count (filter #(some #{witness} %) body)))
                         (not= witness (first source))
                         (not (contains? body-vars threshold))
                         (every? body-vars keys)
                         (reduce (fn [known pattern]
                                   (let [vars (shape/collect-vars pattern)]
                                     (if (some known vars) (into known vars)
                                         (reduced nil))))
                                 (set keys) body))
                {:keys keys :threshold threshold :witness witness
                 :value-type value-type
                 :body body :comparison comparison
                 :minimum? (= left-local? (boolean (#{'< '<=} op)))}))))))))

(defn- replace-where
  [context forms]
  (-> context
      (assoc-in [:parsed-q :qorig-where] forms)
      (assoc-in [:parsed-q :qwhere] (dp/parse-where forms))))

(defn- pattern-source [pattern] (or (get-in pattern [:source :symbol]) '$))

(defn- indexed-pattern?
  [sources clause]
  (when (instance? Pattern clause)
    (let [attr   (second (:pattern clause))
          source (get sources (pattern-source clause))]
      (and source
           (db/-searchable? source)
           (= 3 (count (:pattern clause)))
           (instance? Constant attr)
           (keyword? (:value attr))
           (not (get-in (db/-schema source) [(:value attr) :db/noindex]))))))

(defn- keyed-not [keys body] (list* 'not-join (vec (sort keys)) body))

(defn- scoped-forms
  "Fix a private name before an outer scan can bind it. Each disjunct adds
  its own producers to the correlations visible at the disjunction."
  [context bound forms patterns simple?]
  (let [entries (req/clause-entries bound context forms)
        outputs (into patterns (mapcat :provides) entries)]
    (mapv
      (fn [{:keys [clause requires requires-any locals negated correlated]}]
        (let [source (shape/clause-source clause)
              head   (shape/clause-head clause)
              args   (shape/clause-args clause)]
          (cond
            (and (= head 'not)
                 (or simple? (some patterns locals)))
            (if-let [keys (or (seq requires)
                              (seq (set/intersection patterns requires-any)))]
              (cond->> (keyed-not keys args) source (cons source))
              clause)

            (and (#{'or 'or-join} head)
                 (some outputs negated))
            (let [rewrite (fn [arm]
                            (let [body (scoped-forms context correlated
                                                     (shape/branch-clauses arm)
                                                     outputs false)]
                              (if (shape/and-branch? arm)
                                (cons 'and body)
                                (first body))))
                  [header arms] (split-at (if (= head 'or) 0 1) args)]
              (cond->> (list* head (concat header (map rewrite arms)))
                source (cons source)))

            :else clause)))
      entries)))

(defn key-negations
  "Freeze correlation before planning scans. For ordinary pattern queries
  also expose the keys to existence planning."
  [{:keys [parsed-q rels] :as context}]
  (let [forms  (:qorig-where parsed-q)
        parsed (:qwhere parsed-q)]
    (if (some #(or (instance? Not %)
                   (and (instance? Or %)
                        (seq (dp/collect (fn [x] (instance? Not x)) %))))
              parsed)
      (let [simple?  (every? #(or (instance? Pattern %)
                                  (instance? Predicate %)
                                  (instance? Not %)) parsed)
            patterns (into #{} (comp (filter #(instance? Pattern %))
                                     (mapcat dp/collect-vars-distinct)
                                     (map :symbol)) parsed)
            bound    (into #{} (mapcat (comp keys :attrs)) rels)
            keyed    (scoped-forms context bound forms patterns simple?)]
        (if (= forms keyed) context (replace-where context keyed)))
      context)))

(defn- witness-group [forms sources available? locals predicates patterns]
  (let [used (filterv (fn [[_ vars]] (some locals vars)) predicates)]
    (when (and (seq used)
               (every? #(shape/scalar-comparison-predicate? (forms (first %)))
                       used)
               (every? (fn [[_ pattern]]
                         (and (= '$ (pattern-source pattern))
                              (indexed-pattern? sources pattern)))
                       patterns))
      (let [indices (into (mapv first patterns) (map first) used)
            body    (mapv forms indices)
            keys    (set/difference (shape/collect-vars body) locals)]
        (when (and (every? available? keys)
                   (some (fn [[_ vars]] (some keys vars)) used))
          {:idxs (set indices) :form (keyed-not keys
                                                [(keyed-not keys body)])})))))

(defn- rewrite-witness [{:keys [parsed-q rels sources] :as context}]
  (let [parsed     (:qwhere parsed-q)
        forms      (:qorig-where parsed-q)
        groups     (->> parsed (map-indexed vector)
                     (filter #(instance? Pattern (second %)))
                        (group-by #(get-in (second %) [:pattern 0 :symbol])))
        candidates (filter (fn [[entity patterns]]
                             (and (shape/binding-var? entity)
                                  (< 1 (count patterns)))) groups)]
    (if (seq candidates)
      (let [bound      (into #{} (mapcat (comp keys :attrs)) rels)
            ;; One occurrence per entity group. A variable owned by several
            ;; groups must stay visible even when it is absent from :find.
            group-vars (update-vals groups #(shape/collect-vars (map second %)))
            owners     (frequencies (mapcat identity (vals group-vars)))
            shared
            (into #{} (keep (fn [[v n]] (when (< 1 (long n)) v))) owners)
            protected  (into (into bound (req/basis parsed-q))
                             (comp (filter #(instance? Not (parsed %)))
                                   (mapcat #(shape/collect-vars (forms %))))
                             (range (count parsed)))
            predicates (into [] (keep-indexed (fn [i clause]
                                                (when
                                                  (instance? Predicate clause)
                                                  [i (shape/collect-vars
                                                       clause)]))) parsed)
            candidate  (some (fn [[entity patterns]]
                               ;; Only bindings and variables supplied outside
                               ;; this
                               ;; group may be used as correlation keys.
                               (when-not (or (protected entity) (shared entity))
                                 (let [own       (group-vars entity)
                                       external? #(or (bound %) (shared %)
                                                      (and (contains? owners %)
                                                           (not (own %))))]
                                   (witness-group forms sources external?
                                                  (set/difference
                                                    own protected shared)
                                                  predicates patterns))))
                             (sort-by (comp str key) candidates))]
        (if-let [{:keys [idxs form]} candidate]
          (replace-where context
                         (conj (into [] (keep-indexed #(when-not (idxs %1) %2))
                                     forms) form))
          context))
      context)))

(defn rewrite
  "Remove existential witness fanout and project ordinary negation onto its
  actual outer keys. Projected variables and :with witnesses remain visible."
  [{:keys [parsed-q] :as context}]
  (let [parsed (:qwhere parsed-q)]
    (if (and (some #(or (instance? Predicate %) (instance? Not %)) parsed)
             (every? #(or (instance? Pattern %) (instance? Predicate %)
                          (instance? Not %)) parsed))
      (let [context (key-negations context)]
        (if (some #(instance? Predicate %) parsed) (rewrite-witness context)
          context))
      context)))

(defn- anchor-cost
  ^double [store attr keys]
  (let [sample (take 16 keys)
        fanout (reduce (fn [total key]
                         (timeout/assert-time-left)
                         (allowance/record! :witness-anchor :degree-read)
                         (+ (double total)
                            (double (i/av-size store attr key))))
                       0.0 sample)]
    (* (count keys) (+ 1.0 (/ (double fanout) (count sample))))))

(defn- switch-anchor?
  [database outer [_ attr var] [_ other-attr other-var]]
  (let [n (count (:tuples outer))]
    (when (admission/positions? database :witness-anchor
                                {:attributes [attr other-attr] :rows n}
                                (* 2 n))
      (let [left  (qu/relation-distinct-values outer var)
            right (qu/relation-distinct-values outer other-var)
            store (:store database)]
        ;; Admit both samples together. A one-sided price cannot switch.
        (when (and (every? int? left)
                   (every? int? right)
                   (allowance/admit! :positions :witness-anchor
                                     (+ (min 16 (count left))
                                        (min 16 (count right)))))
          (let [base (anchor-cost store attr left)
                alt  (anchor-cost store other-attr right)]
            (< alt (* 0.85 base))))))))

(defn choose-pair-anchor
  "Both indexed attributes must prove membership for the same outer pair.
  Switch before partitioning only when the rival saves more than 15%."
  [database outer vars {:keys [anchor patterns predicates schema] :as shape}]
  (if (and (= 2 (count vars) (count patterns))
           (empty? predicates)
           (> (count (:tuples outer)) 1))
    (let [[_ attr var :as other] (first (remove #{anchor} patterns))
          props                  (get schema attr)]
      (if (and (some #{var} vars)
               (not= var (nth anchor 2))
               (not (:db/noindex props))
               (#{:db.type/long :db.type/ref} (:db/valueType props)))
        (let [switch? (switch-anchor? database outer anchor other)]
          (allowance/record! :witness-anchor (if switch? :switched :retained))
          (if switch? (assoc shape :anchor other) shape))
        shape))
    shape))
