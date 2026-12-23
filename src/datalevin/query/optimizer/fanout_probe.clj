;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.fanout-probe
  "Price two reverse expansions that can repeat work on the same parent key."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.estimates :refer [estimate-hash-join-cost]]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.shape :as shape]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.storage Store]
   [java.util ArrayList HashSet]))

(defn- add-parent-keys!
  [store attr population draws ^HashSet keys]
  (let [k         (long draws)
        denom     (* 2 k)
        n         (long population)
        block     (quot n denom)
        remainder (rem n denom)
        ranks     (long-array k)
        rows      (ArrayList. (int k))]
    ;; Midpoint of each equal-width rank interval. A long posting list is
    ;; likely to supply several ranks, but its key contributes only once.
    (dotimes [j k]
      (let [odd-rank (inc (* 2 j))]
        (aset-long
          ranks j (+ (* odd-rank block)
                     (quot (* odd-rank remainder) denom)))))
    (i/ave-tuples store rows attr [[[:closed c/v0] [:closed c/vmax]]]
                  nil true ranks)
    (doseq [row rows] (.add keys (aget ^objects row 1)))))

(defn- posting-work
  [store root a b n m draws ^HashSet seen]
  (let [keys (HashSet.)]
    (add-parent-keys! store a n draws keys)
    (add-parent-keys! store b m draws keys)
    (loop [ids   (.iterator keys)
           left  0
           right 0
           pairs 0.0]
      (if (.hasNext ids)
        (let [id (.next ids)
              v  (when (.add seen id)
                   (timeout/assert-time-left)
                   (i/ea-first-v store id (:attr root)))]
          (if (and (some? v)
                   ((:pred root) v))
            (let [x (long (i/av-size store a id))
                  y (long (i/av-size store b id))]
              (recur ids (+ left x) (+ right y) (+ pairs (* (double x) y))))
            (recur ids left right pairs)))
        [left right pairs]))))

(defn- sample-positions
  "Two sets of ranks. Each rank can expose a fresh parent requiring
  one value lookup and two posting lengths."
  ^long [^long draws]
  (* 2 draws 4))

(defn- expansion-floors
  [database root a b]
  (let [store  (:store database)
        screen 8
        refine 64]
    (when (evidence/admit-positions?
            database :fanout-screen [a b] (+ 2 (sample-positions screen)))
      (let [n (long (i/a-size store a))
            m (long (i/a-size store b))]
        (when (<= (long c/hash-join-min-input-size) (min n m))
          (let [seen (HashSet.)
                [left right pairs]
                (posting-work store root a b n m screen seen)]
            ;; Raw pairs screen for risk. Only the two distinct parent
            ;; totals bound the first expansions.
            (when (and (> (* (double pairs)
                             (double c/magic-cost-link-retrieval))
                          (* 2.0 (double (estimate-hash-join-cost n m))))
                       (evidence/admit-positions?
                         database :fanout-floor [a b]
                         (sample-positions refine)))
              (let [[more-left more-right _]
                    (posting-work store root a b n m refine seen)]
                {a (+ (long left) (long more-left))
                 b (+ (long right) (long more-right))}))))))))

(defn- child-cols
  [bases link]
  (some-> (bases [(:tgt link)]) :steps peek :cols))

(defn- guarded-base
  [database nodes bases e base]
  (let [steps (:steps base)
        root  (first steps)]
    (when (and (= 1 (count steps))
               (= :init (plan/step-type root))
               (:pred root)
               (nil? (:val root))
               (nil? (:range root))
               (not (:know-e? root))
               (:sample-input-size root)
               (some? (:sample root)))
      (let [links (filterv #(= :_ref (:type %)) (:links (nodes e)))]
        (when (= 2 (count links))
          (let [[l r] links
                a     (:attr l)
                b     (:attr r)
                vars  (disj (into #{}
                                  (keep cols/column-var)
                                  (child-cols bases l))
                            e)]
            (when (and (not= a b)
                       (not= (:tgt l) (:tgt r))
                       (some
                         (fn [col]
                           (let [v (cols/column-var col)]
                             (and (shape/binding-var? v)
                                  (contains? vars v))))
                         (child-cols bases r)))
              (when-let [floors (expansion-floors database root a b)]
                (assoc base :fanout-count-floors floors)))))))))

(defn guard-bases
  "Raise both initial raw expansion estimates only when common parent keys
  expose expensive pair generation and the children share a second join key."
  [database nodes bases]
  (let [store (:store database)]
    (if (and (<= 3 (count bases))
             (instance? Store store)
             (get (db/runtime-opts database) :fanout-overlap-probe? true)
             (not (db/pending-tx-cache? database)))
      (reduce-kv
        (fn [result [e :as key] base]
          (if-let [guarded (guarded-base database nodes bases e base)]
            (assoc result key guarded)
            result))
        bases bases)
      bases)))
