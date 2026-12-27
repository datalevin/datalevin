;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.reference-filters
  "Place reference filters using a bounded sample of their input."
  (:require
   [datalevin.query.optimizer.allowance :as allowance]
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.estimates
    :refer [bound-posting-filter estimate-round posting-filter-cost]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.posting-sample :as posting]
   [datalevin.query.optimizer.plan-cost :refer [estimate-scan-v-cost]]
   [datalevin.query.plan :as p]
   [datalevin.util :as u])
  (:import
   [datalevin.storage Store]
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private native-types
  #{:db.type/string :db.type/long :db.type/ref :db.type/boolean
    :db.type/float :db.type/double :db.type/bigint :db.type/bigdec
    :db.type/instant :db.type/uuid :db.type/keyword :db.type/symbol})

(defn safe-check?
  "Whether this native value and predicate can be evaluated during planning."
  [props {:keys [pred range-pred? disjoint-range-pred? constant-pred?]}]
  (let [t (:db/valueType props)]
    (and (contains? native-types t)
         (or (nil? pred) constant-pred?
             (and (or range-pred? disjoint-range-pred?)
                  (contains? #{:db.type/string :db.type/long :db.type/ref
                               :db.type/float :db.type/double :db.type/bigint
                               :db.type/bigdec :db.type/instant :db.type/uuid}
                             t))))))

(defn- safe-merge?
  "Crossing a literal string match leaves its evaluation to execution."
  [schema step mode]
  (and (= :merge (p/step-type step))
       (every?
         (fn [[attr opts]]
           (let [props (schema attr)]
             (case mode
               :sample
               (and (not= :db.cardinality/many (:db/cardinality props))
                    (safe-check? props opts))
               :cross
               (or (safe-check? props opts)
                   (and (:literal-like? opts)
                        (= :db.type/string (:db/valueType props)))))))
         (:attrs-v step))))

(defn- binding-vars
  [col]
  (if (set? col) (into #{} (filter symbol?) col) #{col}))

(defn- dependencies-ready?
  [filter-step previous]
  (let [cols     (:cols previous)
        required (:cols filter-step)
        indices  (cons (:index filter-step)
                       (keep (comp :fidx second) (:attrs-v filter-step)))]
    (every?
      (fn [index]
        (and (integer? index)
             (< -1 (long index) (min (count cols) (count required)))
             (seq (set/intersection (binding-vars (nth required index))
                                    (binding-vars (nth cols index))))))
      indices)))

(defn- prefix-sample
  "Follow scalar lookups and sample reverse postings by rank. Bound each
  expansion before materializing it and preserve the weight of repeated keys."
  [db schema trace end]
  (let [steps       (vec (mapcat :steps (subvec trace 0 end)))
        initial     (first steps)
        ^List input (or (:sample initial) (:result initial))]
    (when (and (= :init (p/step-type initial))
               input
               (pos? (.size input))
               (every? #(or (safe-merge? schema % :sample)
                            (= :link (p/step-type %)))
                       (next steps))
               ;; The proposed check runs once more on the sampled prefix.
               (evidence/admit-positions?
                 db :reference-filter (mapv :attr steps)
                 (+ 128 (posting/prefix-positions steps 128))))
      (let [n      (min 128 (.size input))
            cohort (FastList. (int n))]
        (doseq [index (u/reservoir-sampling (.size input) n)]
          (.add cohort (.get input (int index))))
        (first (reduce (fn [sample step]
                         (or (posting/sample-step db schema sample step 128)
                             (reduced nil)))
                       [cohort 1.0] (next steps)))))))

(defn- add-entities
  [entities added]
  (into entities (remove (set entities)) added))

(defn- relocate
  [trace index position step ratio payload]
  (let [index        (long index)
        position     (long position)
        ratio        (double ratio)
        previous     (peek (:steps (nth trace (dec position))))
        prefix       (nth trace (dec position))
        old-filter   (nth trace index)
        old-before   (nth trace (dec index))
        size         (long (:size prefix))
        lookup-cost  (estimate-round (estimate-scan-v-cost step size))
        access       (:posting-filter step)
        build-cost   (when access (posting-filter-cost access size))
        posting?     (and access
                          (< (long build-cost) lookup-cost))
        filter-cost  (if posting? (long build-cost) lookup-cost)
        crossed-cost (- (long (:cost old-before)) (long (:cost prefix)))
        ;; Charge the whole fused lookup to its late payload. A split must
        ;; pay for the extra check from savings in the crossed stages.
        old-work     (if payload crossed-cost (- (long (:cost old-filter))
                                                 (long (:cost prefix))))
        new-work     (+ filter-cost (* ratio crossed-cost))
        added        (set/difference (set (:out step)) (set (:in step)))
        early
        (-> step
            (dissoc :eav-provenance :posting-filter)
            (cond-> posting?
              (assoc :posting-filter
                     (bound-posting-filter access size lookup-cost)))
            (assoc :in (:out previous)
                   :out (add-entities (:out previous) added))
            (merge (select-keys
                     previous [:cols :strata :seen-or-joins :eav-provenance])))]
    (when (< new-work
             (* old-work (- 1.0 (double c/deferred-eav-min-cost-improvement))))
      (let [initial-cost (+ (long (:cost prefix)) filter-cost)
            early-plan   (assoc (if payload
                                    (update prefix :steps conj early)
                                    (assoc old-filter :steps [early]))
                                :cost initial-cost :size
                                (estimate-round (* size ratio)))
            head         (subvec trace 0 position)]
        (loop [i        position
               old-cost (long (:cost prefix))
               new-cost initial-cost
               result   (conj (if payload (pop head) head) early-plan)]
          (if (< i (count trace))
            (let [stage (nth trace i)
                  price (long (:cost stage))]
              (if (and (= i index)
                       (nil? payload))
                (recur (inc i) price new-cost result)
                (let [cost   (+ new-cost
                                (estimate-round (* ratio (- price old-cost))))
                      stage' (cond-> (assoc stage :cost cost
                                           :size
                                            (estimate-round
                                              (* ratio (long (:size stage)))))
                               (= i index) (assoc :steps [payload])
                               (and (< i index)
                                    (seq added))
                               (update :steps #(mapv (fn [s] (-> s
                                                                 (update
                                                                   :in
                                                                   add-entities
                                                                   added)
                                                                 (update
                                                                   :out
                                                                   add-entities
                                                                   added)))
                                                     %)))]
                  (recur (inc i) price cost (conj result stage')))))
            result))))))

(defn- sample-filter-ratio
  ^double [step ^List sample ^List output]
  (if (pos? (.size output))
    (/ (double (.size output)) (.size sample))
    (if (some (comp :fidx second) (:attrs-v step))
      1.0
      ;; Allow three hits per cohort of distinct entities when none passed.
      ;; Repeated checks of the same entity contribute only one observation.
      (let [index (int (:index step))
            n     (count (into #{} (map #(aget ^objects % index)) sample))]
        (min 1.0 (/ 3.0 (max 1 n)))))))

(defn- filter-parts [schema step input]
  (let [attrs (:attrs-v step)]
    (when (and (nil? (:result step))
               (nil? (:sample step))
               (some (comp :skip? second) attrs)
               (safe-merge? schema step :sample))
      (if (empty? (:vars step))
        (when (every? (comp :skip? second) attrs) [step nil])
        (let [{checks true payload false} (group-by (comp boolean :skip? second)
                                                    attrs)]
          (when (and (seq payload)
                     (every? (fn [[_ opts]]
                               (and (:pred opts)
                                    (nil? (:fidx opts)))) checks)
                     (not-any? (comp :pred second) payload))
            [(p/->MergeScanStep (:index step) checks [] (:out input)
                                (:out input)
                                (:cols input) (:strata input)
                                (:seen-or-joins input) nil nil)
             (assoc step :attrs-v payload)]))))))

(defn- expansion-position [trace bound index]
  ;; Keep the payload in place and check its predicate immediately before
  ;; the last indexed expansion. Intervening scalar filters run first.
  (some (fn [i]
          (let [step (first (:steps (nth trace i)))]
            (when (and (= :link (p/step-type step))
                       (nil? (:fidx step))
                       (symbol? (:var step)))
              i)))
        (range (dec (long index)) (dec (long bound)) -1)))

(defn- crossable? [schema step]
  (and (not (:result step))
       (not (:sample step))
       (if (= :link (p/step-type step))
         (contains? native-types (get-in schema [(:attr step) :db/valueType]))
         (safe-merge? schema step :cross))))

(defn- place-filter
  [db schema trace index]
  (let [candidate (nth trace index)
        before    (nth trace (dec (long index)))
        step      (first (:steps candidate))]
    (when (and (= 1 (count (:steps candidate)))
               (= (:size candidate) (:size before)))
      (when-let [[check payload] (filter-parts schema step
                                               (peek (:steps before)))]
        (let [bound (first (filter #(dependencies-ready?
                                      check
                                     (peek (:steps (nth trace (dec (long %))))))
                                   (range 1 index)))
              pos   (if (and bound
                             payload)
                      (expansion-position trace bound index) bound)]
          (when (and pos
                     (< (long c/init-exec-size-threshold)
                        (long (:size (nth trace (dec (long bound))))))
                     (or (nil? payload)
                         (< (long (:size (nth trace (dec (long pos)))))
                            (long (:size before))))
                     (every? #(crossable? schema %)
                             (mapcat :steps (subvec trace bound index))))
            (when-let [^List sample (prefix-sample db schema trace bound)]
              (when (pos? (.size sample))
                (let [ratio (sample-filter-ratio
                              check sample (p/step-sample check db sample))]
                  (when (< ratio 1.0)
                    (relocate trace index pos check ratio payload)))))))))))

(defn- reverse-link?
  [schema step]
  (and step
       (= :link (p/step-type step))
       (#{:_ref :val-eq} (:type step))
       (symbol? (:var step))
       (nil? (:fidx step))
       (let [props (schema (:attr step))]
         (and (= :db.type/ref (:db/valueType props))
              (not (:db/noindex props))))))

(defn- profitable-probe?
  "Sample only keys already available in the root result. Replaying earlier
  joins can cost more than the saved expansion. Independent keys need more
  savings because every row needs a seek, even for repeated expansion keys."
  [store root expansion probe]
  (let [^List rows (or (:sample root) (:result root))
        index      (:index expansion)
        check      (:index probe)]
    (when (and (instance? List rows)
               (dependencies-ready? expansion root)
               (dependencies-ready? probe root)
               (>= (.size rows) 32))
      (let [n       (.size rows)
            k       (min n 128)
            shared? (= index check)
            minimum (* k (if shared? 2 8))]
        (loop [i         0
               misses    0
               saved     0
               remaining 0]
          (cond
            (< (* 4 (+ misses (- k i))) k) false
            ;; A few long second lists can dominate the work even when
            ;; most probes miss. Their lengths come from the same seeks.
            (= i k) (>= saved (max minimum remaining))
            (and shared?
                 (>= (* 4 misses) k)
                 (>= saved minimum)) true
            :else
            (let [^objects row (.get rows (quot (* i n) k))
                  key          (aget row index)
                  other        (aget row check)]
              (when (and (instance? Long key)
                         (instance? Long other))
                (let [hits (long (i/av-size store (:attr probe) other))]
                  (if (zero? hits)
                    (let [attr   (:attr expansion)
                          degree (long (i/av-size store attr key))]
                      (recur (inc i) (if (pos? degree) (inc misses) misses)
                             (+ saved degree) remaining))
                    (recur (inc i) misses saved
                           (if shared? 0 (+ remaining hits)))))))))))))

(defn- delay-expansion
  "Split a later independent reverse join into an early existence probe
  and its original expansion. Only cross pure, scalar target checks."
  [db schema trace ^long index]
  (let [previous        (nth trace (dec index))
        stage           (nth trace index)
        [link & checks] (:steps stage)
        probe           (first (:steps (nth trace (inc index))))
        size            (long (or (:size previous) 0))]
    (when (and (>= size (long c/init-exec-size-threshold))
               (>= (quot (long (or (:size stage) 0)) 2) size)
               (reverse-link? schema link)
               (reverse-link? schema probe)
               (or (not= (:index link) (:index probe))
                   (not= (:attr link) (:attr probe)))
               (dependencies-ready? probe (peek (:steps previous)))
               (every? #(and (nil? (:result %))
                             (safe-merge? schema % :sample))
                       checks)
               (evidence/admit-sample? db :posting-guard
                                       [(:attr link) (:attr probe)])
               (allowance/admit! :positions :posting-guard 256)
               (profitable-probe? (:store db) (peek (:steps (first trace)))
                                  link probe))
      (assoc-in trace [index :steps 0]
                (cond-> (assoc link :posting-guard (:attr probe))
                  (not= (:index link) (:index probe))
                  (assoc :posting-guard-index (:index probe)))))))

(defn- delay-expansions
  [db schema trace]
  (if (and (instance? Store (:store db))
           (not (db/pending-tx-cache? db)))
    (reduce (fn [stages index]
              (or (delay-expansion db schema stages index) stages))
            trace (range 1 (dec (count trace))))
    trace))

(defn order-filters
  "Place scalar checks before expansions when sampled savings justify the
  lookups. A projected payload can stay at its original tuple positions."
  [db trace]
  (let [schema (db/-schema db)]
    (loop [trace (vec trace)
           index 1]
      (if (< index (count trace))
        (recur (or (place-filter db schema trace index) trace) (inc index))
        (delay-expansions db schema trace)))))
