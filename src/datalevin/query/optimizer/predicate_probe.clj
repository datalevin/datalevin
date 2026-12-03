;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.predicate-probe
  "Test scalar prefix survival before choosing indexed access to a SIP target."
  (:require [datalevin.constants :as c]
            [datalevin.db :as db]
            [datalevin.interface :as i]
            [datalevin.query.optimizer.reference-filters :as rf]
            [datalevin.query.plan :as plan]
            [datalevin.query.plan.hash-join :as hj]
            [datalevin.timeout :as timeout]
            [datalevin.util :as u])
  (:import [datalevin.db DB]
           [datalevin.storage Store]
           [datalevin.utl QueryKey]
           [java.util ArrayList Collections List Random]
           [java.util.concurrent ThreadLocalRandom]))

(def ^:private sample-size 512)
(def ^:private log-threshold (Math/log (/ 2.0 0.05)))
(def ^:dynamic *budget* nil)

(defn query-budget []
  (or *budget* (volatile! 2048)))

(defn- below-cutoff?
  "Single fixed-look Bernoulli KL bound, with 0.025 in the lower tail."
  [^long hits ^double cutoff]
  (let [p (/ (double hits) (double sample-size))]
    (and (< p cutoff)
         (> (* (double sample-size)
               (+ (if (zero? hits) 0.0 (* p (Math/log (/ p cutoff))))
                  (* (- 1.0 p) (- (Math/log1p (- p)) (Math/log1p (- cutoff))))))
            (double log-threshold)))))

(defn- scalar? [schema attr]
  (let [props (schema attr)]
    (and (rf/safe-check? props {})
         (not= :db.cardinality/many (:db/cardinality props)))))

(defn- checks
  "Negative slots name initialization columns. Other slots refer to earlier
  reads. Keep the physical projection order even when checks execute early."
  [schema init merges]
  (loop [steps (seq merges) cols (mapv bit-not (range (count (:cols init)))) reads []]
    (if-let [step (first steps)]
      (when (and (= :merge (plan/step-type step)) (nil? (:result step)))
        (let [eid (nth cols (:index step))
              source-attr (if (neg? (long eid)) (:attr init) (:attr (nth reads eid)))
              attrs (sort-by #(get-in schema [(first %) :db/aid]) (:attrs-v step))]
          (when (and (or (= eid -1) (= :db.type/ref (:db/valueType (schema source-attr))))
                     (every? #(scalar? schema (first %)) attrs))
            (let [start (count reads)
                  read-attr (fn [[a {:keys [pred fidx] :as opts}]]
                              ;; Skipping an unclassified predicate gives an
                              ;; upper bound on scalar prefix survivors.
                              {:attr a :eid eid :equal (when fidx (nth cols fidx))
                               :pred (when (rf/safe-check? (schema a) opts) pred)})]
              (recur (next steps)
                     (into cols (keep-indexed (fn [i [_ opts]]
                                                (when-not (:skip? opts) (+ start (long i)))) attrs))
                     (into reads (map read-attr) attrs))))))
      reads)))

(def ^:private exhausted (Object.))

(defn- check-row
  [store reads order remaining ^objects row]
  (let [values (object-array (count reads))
        fetched (boolean-array (count reads))]
    (letfn [(value-at [index]
              (cond
                (neg? (long index)) (aget row (bit-not (long index)))
                (aget fetched index) (aget values index)
                :else
                (let [{:keys [eid attr]} (nth reads index)
                      e (value-at eid)
                      v (cond (or (nil? e) (identical? e exhausted)) e
                              (zero? (long @remaining)) exhausted
                              :else (do (vreset! remaining (dec (long @remaining)))
                                        (i/ea-first-v store e attr)))]
                  (aset-boolean fetched index true)
                  (aset values index v)
                  v)))]
      (loop [[index & more] order]
        (if (nil? index) true
            (let [{:keys [pred equal]} (nth reads index)
                  v (value-at index)]
              (cond (identical? v exhausted) exhausted
                    (or (nil? v) (and pred (not (pred v)))) false
                    (some? equal) (let [w (value-at equal)]
                                    (cond (identical? w exhausted) exhausted
                                          (QueryKey/equiv v w) (recur more)
                                          :else false))
                    :else (recur more))))))))

(defn- probe [store reads ^List sample cutoff]
  (locking *budget*
    ;; Even all misses must be able to certify the change at the final look.
    (when (and (>= (long @*budget*) (long sample-size))
               (below-cutoff? 0 cutoff)
               (some #(or (:pred %) (:equal %)) reads))
      (let [before (long @*budget*)
            rows (ArrayList. sample)
            ^Random rng (if-some [seed u/*reservoir-sampling-seed*]
                  (Random. (long seed)) (ThreadLocalRandom/current))
            order (sort-by #(let [check (nth reads %)]
                              (if (or (:pred check) (:equal check)) 0 1))
                           (range (count reads)))]
        (Collections/shuffle rows rng)
        (loop [n 0 hits 0]
          (if (= n (long sample-size))
            (when (below-cutoff? hits cutoff)
              {:samples n :hits hits :lookups (- before (long @*budget*))
               :cutoff cutoff})
            (do (timeout/assert-time-left)
                (let [hit (check-row store reads order *budget* (.get rows n))]
                  (when-not (identical? hit exhausted)
                    (recur (inc n) (if hit (inc hits) hits)))))))))))

(defn- probe-target? [schema step]
  (let [[init & merges] (:tgt-steps step)
        attr (get-in step [:link :attr])]
    (and (= :hash-join (plan/step-type step))
         (hj/late-sip? (:link step) (:in-size step) (:tgt-size step))
         (= :init (plan/step-type init))
         (= 2 (count (:cols init)) (count (:vars init)))
         (not (:know-e? init)) (every? #(nil? (get init %)) [:val :range :pred :result])
         (pos? (long (or (:mcount init) 0)))
         (not= attr (:attr init))
         (scalar? schema (:attr init))
         (scalar? schema attr)
         (= :db.type/ref (get-in schema [attr :db/valueType]))
         (not (get-in schema [attr :db/noindex]))
         (= 1 (count merges))
         (let [merge-step (first merges)]
           (and (= :merge (plan/step-type merge-step)) (= 0 (:index merge-step))
                (nil? (:result merge-step))
                (some #(= attr (first %)) (:attrs-v merge-step)))))))

(defn select-target
  "Annotate a retained reverse-reference hash join after a scalar prefix and
  one equal-value expansion. Expansion fanout sets a planning crossover.
  Execution verifies the actual input and posting cost before taking it."
  [database trace]
  (let [init (get-in trace [0 :steps 0])
        sample (:sample init)]
    (if-not (and *budget* (instance? DB database)
                 (instance? Store (:store database)) (not (db/pending-tx-cache? database))
                 (= :init (some-> init plan/step-type))
                 (<= (long sample-size) (count sample) (long c/init-exec-size-threshold))
                 (pos? (long (or (:mcount init) 0))))
      trace
      (let [schema (db/-schema database)
            index (first (keep-indexed
                           (fn [i stage]
                             (when (= :hash-join (some-> stage :steps first plan/step-type)) i))
                           trace))]
        (or
          (when (and index (<= 2 (long index)))
            (let [join (get-in trace [index :steps 0])
                  expansion (nth trace (dec (long index)))
                  link (first (:steps expansion))
                  prefix (subvec trace 0 (dec (long index)))
                  scalar-size (long (:size (peek prefix)))]
              (when (and (= 1 (count (:steps expansion)))
                         (= :link (some-> link plan/step-type)) (= :val-eq (:type link))
                         (pos? scalar-size) (probe-target? schema join))
                (let [fanout (max 1.0 (/ (double (:size expansion)) scalar-size))
                      cutoff (/ (double c/hash-join-min-input-size)
                                (* (double (:mcount init)) fanout))]
                  (when (< 0.0 cutoff 1.0)
                    (when-let [reads (checks schema init (next (mapcat :steps prefix)))]
                      (when-let [decision (probe (:store database) reads sample cutoff)]
                        (assoc-in trace [index :steps 0 :tgt-steps 0 :predicate-probe] decision))))))))
          trace)))))
