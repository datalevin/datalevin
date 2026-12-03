;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.early-witness
  "Move private indexed witness branches ahead of join fanout."
  (:require [datalevin.constants :as c]
            [datalevin.parser :as dp]
            [datalevin.query-util :as qu]
            [datalevin.query.optimizer.estimates :refer [estimate-round]]
            [datalevin.query.optimizer.existence :as existence]
            [datalevin.query.plan :as qplan :refer [find-index]]
            [datalevin.query.plan.columns :refer [column-var]])
  (:import [datalevin.parser Pattern PlainSymbol Predicate Variable]))

(def ^:dynamic *enabled?* true)

(defn- scalar-extrema?
  [{:keys [qfind qwhere]}]
  (and (every? (fn [{:keys [args] :as element}]
                 (and (dp/aggregate? element) (instance? PlainSymbol (:fn element))
                      (#{'min 'max} (get-in element [:fn :symbol]))
                      (= 1 (count args)) (instance? Variable (first args))))
               (dp/find-elements qfind))
       (every? #(or (instance? Pattern %)
                    (and (instance? Predicate %)
                         (existence/simple-predicate? (dp/source %))))
               qwhere)))

(defn- local-lookup?
  "A single EAV lookup on a branch-local column, independent of outer values."
  [step index]
  (and (= :merge (qplan/step-type step)) (= index (:index step))
       (nil? (:result step)) (= 1 (count (:attrs-v step)))
       (nil? (:fidx (second (first (:attrs-v step)))))))

(defn- witness-chain
  "Recognize key -> link entity -> referenced entity -> constant filter.
  Only the correlation key may be read from the incoming tuple."
  [prefix branch tail required]
  (let [[link lookup :as pair] (:steps branch)
        [check :as checks] (:steps tail)
        cols (:cols (peek (:steps (peek prefix))))
        width (count cols)]
    (when (and (= 2 (count pair)) (= 1 (count checks))
               (= :link (qplan/step-type link)) (symbol? (:var link))
               (nil? (:fidx link)) (local-lookup? lookup width)
               (local-lookup? check (inc width)))
      (let [[_ ref-opts] (first (:attrs-v lookup))
            [_ check-opts] (first (:attrs-v check))
            locals (qu/collect-vars (subvec (:cols check) width))]
        (when (and (not (:skip? ref-opts)) (:skip? check-opts)
                   (:constant-pred? check-opts) (not-any? required locals))
          {:key (column-var (nth cols (:index link)))
           :steps [link lookup check]
           :width width})))))

(defn- witness-site
  "Walk back over streaming scans. Among bound sites prefer the smallest
  estimated input, keeping intervening filters when estimates tie."
  [prefix key]
  (loop [site (dec (count prefix)) best nil]
    (if (neg? site)
      best
      (let [stage (nth prefix site)]
        (if (nil? (find-index key (:cols (peek (:steps stage)))))
          best
          (let [best (if (or (nil? best)
                             (< (long (:size stage)) (long (:size (nth prefix best)))))
                       site best)]
            (if (every? #(and (#{:merge :link} (qplan/step-type %))
                              (nil? (:result %))) (:steps stage))
              (recur (dec site) best)
              best)))))))

(defn- witness-step
  [input {:keys [key steps width]}]
  (let [cols (:cols input)
        key-idx (find-index key cols)
        ;; The two new columns follow the earlier, narrower input tuple.
        shifted (mapv (fn [s index]
                        (assoc s :index index
                               :cols (into cols (subvec (:cols s) width))))
                      steps [key-idx (count cols) (inc (count cols))])]
    (assoc (qplan/->SemiJoinStep
             (:out input) (:out input) cols cols (:strata input)
             (:seen-or-joins input) shifted)
           :key-indices [key-idx])))

(defn- place-witness
  [prefix tail chain]
  (let [site (witness-site prefix (:key chain))
        stage (get prefix site)
        late (peek prefix)]
    (when (and stage (< (long (:size stage)) (long (:size late))))
      (let [rows (double (:size stage))
            fraction (/ rows (double (:size late)))
            original (- (double (:cost tail)) (double (:cost late)))
            ;; Price the same probes at the earlier cardinality, plus building
            ;; and probing the key set. Assume every input survives downstream.
            cost (estimate-round (+ (* fraction original)
                                    (* (double c/magic-cost-hash-join)
                                       (+ rows (* fraction (double (:size tail)))))))]
        (when (< cost original)
          (let [semi (witness-step (peek (:steps stage)) chain)]
            (into (subvec prefix 0 site)
                  (map #(update % :cost (fn [old] (estimate-round (+ (double old) cost)))))
                  (update-in (subvec prefix site) [0 :steps] conj semi))))))))

(defn place
  "Price an early indexed semijoin for a terminal witness chain of a scalar
  extrema query. Return the cheaper trace when the branch is private."
  [plans required parsed-q]
  (when (and *enabled?* (<= 4 (count plans)))
    (let [tail (peek plans) remaining (pop plans)
          branch (peek remaining) prefix (pop remaining)]
      (when-let [chain (witness-chain prefix branch tail required)]
        (when (scalar-extrema? parsed-q)
          (place-witness prefix tail chain))))))
