;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.rules.invariant
  "Reuse a resolved fact prefix across stages of one bounded invocation."
  (:require
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.query.group :as group]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]
   [datalevin.rules.clause :as clause]
   [datalevin.storage.columns :as columns]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util List]))

(defn- snapshot [^DB source]
  (let [lmdb (.-lmdb ^Store (.-store source))
        rtx  (i/get-rtx lmdb)]
    (try
      (parallel/snapshot-id rtx)
      (finally (i/return-rtx lmdb rtx)))))

(defn- eligible?
  [ctx source facts calls outputs]
  (let [entity (ffirst facts)
        vars   (into #{entity} (map last) facts)]
    (and (seq facts)
         (seq calls)
         (= 1 (count (:sources ctx)))
         (= (count vars) (inc (count facts)))
         (some #{entity} outputs)
         (every? #(and (seq? %)
                       (clause/rule-call? ctx %)
                       (contains? (:rule-rels ctx) (first %))
                       (not-any? vars (shape/collect-vars %)))
                 calls)
         (instance? DB source)
         (instance? Store (.-store ^DB source))
         (not (db/pending-tx-cache? source))
         (not (l/writing? (.-lmdb ^Store (.-store ^DB source))))
         (let [schema (db/-schema source)]
           (every? (fn [[e a]]
                     (let [spec (schema a)]
                       (and (= e entity)
                            spec
                            (not (:db/noindex spec))
                            (not= :db.cardinality/many
                                  (:db/cardinality spec)))))
                   facts)))))

(defn- numeric-rows?
  "Bound the retained size even for attributes with no declared type."
  [^List rows width]
  (loop [i 0]
    (when (zero? (bit-and i 4095)) (timeout/assert-time-left))
    (or (= i (.size rows))
        (let [^objects row (.get rows i)]
          (and (= width (alength row))
               (loop [j 0]
                 (or (= j width)
                     (let [v (aget row j)]
                       (and (or (instance? Long v)
                                (instance? Integer v)
                                (instance? Double v))
                            (recur (inc j))))))
               (recur (inc i)))))))

(defn- retain!
  [slot ^DB source version prefix n-facts rel]
  (let [entity (ffirst prefix)
        attrs  (:attrs rel)
        width  (count attrs)
        rows   (:tuples rel)
        n      (.size ^List rows)
        pool   (.-column-pool ^Store (.-store source))
        ;; Include the original tuples for guard misses, list slots, boxed
        ;; values and up to eight additional bytes per transposed value.
        bytes  (+ 4096 (* n (+ 48 (* 40 width))))]
    (when (and (> n 1)
               (<= bytes (long (get @pool :limit 0)))
               (contains? attrs entity)
               (numeric-rows? rows width)
               (group/distinct-witness? rows (long (attrs entity))
                                        timeout/*deadline*)
               (= version (snapshot source)))
      (let [input (r/with-unique-key rel [entity])
            lease {:source source :version version :rel input
                   :arrays (object-array width)
                   :prefix prefix :n-facts n-facts :pool pool :bytes bytes}]
        (when (columns/reserve! pool bytes)
          (vreset! slot lease)
          input)))))

(defn release! [slot]
  (when slot
    (when-let [pool (:pool @slot)]
      (columns/unreserve! pool (:bytes @slot)))
    (vreset! slot nil)))

(defn- fact-vars [facts]
  (into [(ffirst facts)] (map last) facts))

(defn- same-facts?
  "Eligible prefixes have distinct variables on one entity. Match the
  ordered attributes to preserve the resolver's encounter order."
  [saved source version facts]
  (and (:pool saved)
       (identical? source (:source saved))
       (= version (:version saved))
       (= (count facts) (:n-facts saved))
       (= (map second facts)
          (map second (subvec (:prefix saved) 0 (count facts))))))

(defn- borrow!
  "Rename a prior input and its key. Only its owner releases the budget."
  [slot prior source version facts prefix]
  (when-let [saved (some #(when (same-facts? @% source version facts) @%)
                         prior)]
    (let [rel   (:rel saved)
          attrs (:attrs rel)
          vars  (fact-vars (subvec (:prefix saved) 0 (count facts)))]
      (when (and (= (count attrs) (count vars))
                 (every? attrs vars))
        (let [layout (zipmap (fact-vars facts) (map attrs vars))
              input  (r/with-unique-key (r/relation! layout (:tuples rel))
                                        [(ffirst facts)])]
          (vreset! slot (-> saved
                            (dissoc :pool :bytes)
                            (assoc :prefix prefix :rel input)))
          input)))))

(defn- resolve-first
  [slot ctx prefix outputs resolve-fn]
  (let [source qu/*implicit-source*
        n      (count (take-while shape/variable-eav-pattern? prefix))
        facts  (subvec prefix 0 n)
        calls  (subvec prefix n)]
    (vreset! slot :skip)
    (if (eligible? ctx source facts calls outputs)
      (let [version (snapshot source)
            prior   (:prior (:rule-loop ctx))]
        (if-let [input (borrow! slot prior source version facts prefix)]
          (reduce resolve-fn (assoc ctx :rels [input]) calls)
          (let [resolved (reduce resolve-fn ctx facts)
                [rel & more] (:rels resolved)
                input    (when (and rel
                                    (nil? more))
                           (retain! slot source version prefix n rel))]
            (reduce resolve-fn
                    (if input (assoc resolved :rels [input]) resolved)
                    calls))))
      (reduce resolve-fn ctx prefix))))

(defn resolve-prefix
  "Read static facts in ordinary resolver order. Recheck the snapshot
  before each reuse and resolve all model inputs again in every round."
  [slot ctx prefix outputs resolve-fn]
  (let [saved @slot]
    (cond
      (nil? saved)
      (resolve-first slot ctx prefix outputs resolve-fn)

      (and (= prefix (:prefix saved))
           (identical? qu/*implicit-source* (:source saved))
           (= (:version saved) (snapshot (:source saved))))
      (reduce resolve-fn (assoc ctx :rels [(:rel saved)])
              (subvec prefix (:n-facts saved)))

      :else (reduce resolve-fn ctx prefix))))

(defn retained? [slot rel]
  (and slot
       (identical? rel (:rel @slot))))
