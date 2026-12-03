;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.count
  "Choose access paths for independent terminal joins of an exact count."
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.terminal :as terminal])
  (:import [datalevin.db DB]
           [datalevin.storage Store]
           [datalevin.utl QueryKey$KeyAccumulator]
           [java.util List]))

(def ^:private ^:const max-scan-rows 1000000)

(defn- hash-branch
  [step step-type]
  (let [target (:tgt-steps step)
        input-attrs (cols/cols->attrs (:in-cols step))
        target-attrs (cols/cols->attrs (:cols (peek target)))
        shared (set/intersection (set (keys input-attrs)) (set (keys target-attrs)))]
    (when (and (= 1 (count shared))
               (<= 1 (long (or (:tgt-size step) 0)) max-scan-rows)
               (<= 1 (long (or (:mcount (first target)) 0)) max-scan-rows)
               (every? (fn [s]
                         (case (step-type s)
                           :init (nil? (:pred s))
                           :merge (every? (comp nil? :pred second) (:attrs-v s))
                           :identity true
                           false))
                       target))
      (let [key (first shared)]
        {:access :hash :index (input-attrs key) :key key
         :target-rows (:mcount (first target))
         :input-attrs input-attrs :target-steps target}))))

(defn- posting-branch
  [database steps step-type]
  (when-let [{:keys [prefix index] :as branch}
             (terminal/posting-count-plan database steps step-type)]
    (let [input (:cols (peek prefix))
          output (:cols (peek steps))
          link (peek (pop steps))]
      (when (and (< (long index) (count input))
                 (not (contains? (cols/cols->attrs input) (:var link)))
                 (= (mapv cols/column-var input)
                    (mapv cols/column-var (take (count input) output))))
        branch))))

(defn- choose-posting-access
  [{:keys [target-rows scan-cost probe-cost] :as branch} ^double probes]
  (let [indexed (* probes (double probe-cost))]
    (if (and (<= (long target-rows) max-scan-rows) (< (double scan-cost) indexed))
      (assoc branch :access :dense :cost scan-cost)
      (assoc branch :access :indexed :cost indexed))))

(defn- posting-cost
  [database {:keys [attr attrs-v] :as branch} ^long input-size]
  (let [rows (long (db/-count database [nil attr nil]))
        domain (max 1 (long (db/-cardinality database attr)))
        check-cost (* (double c/magic-cost-merge-scan-v) (count attrs-v))]
    (choose-posting-access
      (assoc branch :target-rows rows
             :probe-cost (+ (double c/magic-cost-link-probe)
                            (* (/ (double rows) domain)
                               (+ (double c/magic-cost-link-retrieval) check-cost)))
             :scan-cost (* rows (+ (double c/magic-cost-init-scan-e) check-cost)))
      (double input-size))))

(defn refine-access
  "Reprice a full scan when the first batch contains the complete prefix."
  [{:keys [access index] :as branch} ^List rows]
  (if (and (= :dense access) (< (.size rows) (long c/query-pipe-batch-size)))
    (let [index (long index)
          seen (QueryKey$KeyAccumulator.)]
      (dotimes [i (.size rows)]
        (.add seen (aget ^objects (.get rows i) index)))
      (choose-posting-access branch (double (.size seen))))
    branch))

(defn- priced-plan
  [database estimates prefix branches]
  (when-let [{:keys [size cost]} (estimates (:out (peek prefix)))]
    (let [branches (mapv #(if (= :hash (:access %))
                           (assoc % :cost (* (double size) (double c/magic-cost-link-probe)))
                           (posting-cost database % (long size)))
                         branches)]
      {:prefix prefix :branches branches :size size
       :cost (+ (double cost) (double (reduce + (map :cost branches))))})))

(defn choose-plan
  "Keep the cheapest exact count over a suffix of independently bound joins.
  A branch may be moved past an earlier expansion only if its key predates it."
  [database steps estimates step-type]
  (when (and (seq estimates) (< 2 (count steps))
             (instance? DB database) (instance? Store (.-store ^DB database))
             (not (db/pending-tx-cache? database)))
    (let [last-step (peek steps)
          hash? (= :hash-join (step-type last-step))
          terminal (if hash?
                     (when-let [branch (hash-branch last-step step-type)]
                       (assoc branch :prefix (pop steps)))
                     (posting-branch database steps step-type))]
      (when terminal
        (let [prefix (:prefix terminal)
              first-branch (dissoc terminal :prefix)]
          (when-let [initial (priced-plan database estimates prefix [first-branch])]
            (loop [t prefix branches [first-branch] best initial]
              (let [{earlier :prefix :as branch} (posting-branch database t step-type)
                    width (count (:cols (peek earlier)))]
                (if (and branch (every? #(< (long (:index %)) width) branches))
                  (let [branches (into [(dissoc branch :prefix)] branches)
                        candidate (priced-plan database estimates earlier branches)]
                    (recur earlier branches
                           (if (and candidate
                                    ;; Counting a hash branch builds its full target.
                                    ;; Require enough avoided prefix work to pay for it.
                                    (or (not hash?)
                                        (<= (long (:target-rows first-branch))
                                            (- (long (:size initial))
                                               (long (:size candidate)))))
                                    (< (double (:cost candidate)) (double (:cost best))))
                             candidate best)))
                  (when (or (< 1 (count (:branches best)))
                            (= :dense (:access (first (:branches best)))))
                    best))))))))))
