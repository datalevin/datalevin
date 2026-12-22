;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.terminal-probe
  "Bounded final-round comparison for a three-entity reverse-reference chain."
  (:require
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.estimates :refer [estimate-link-cost]]
   [datalevin.query.optimizer.plan-cost
    :refer [estimate-scan-v-cost point-scan-value]]
   [datalevin.query.plan :as plan]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util ArrayList List Random]
   [java.util.concurrent ThreadLocalRandom]
   [java.util.concurrent.atomic AtomicBoolean]))

(def ^:dynamic *budget* nil)

(defn- enabled?
  [database]
  (true? (get (db/runtime-opts database) :terminal-join-probe? true)))

(defn query-budget
  "Share one acquisition across nested planning calls and parallel branches."
  [inputs]
  (or *budget*
      (when (some #(and (instance? DB %) (enabled? %)) inputs)
        (AtomicBoolean. true))))

(defn- reverse-link?
  [step index]
  (and (= :link (plan/step-type step))
       (= :_ref (:type step))
       (= index (:index step))
       (nil? (:fidx step))
       (symbol? (:var step))))

(defn- ranked-entity
  "Read one (attribute, value) rank. A missing rank makes the walk abstain."
  [store attr value ^long rank]
  (allowance/record! :terminal-walks :rank-read)
  (let [row   (ArrayList. 1)
        bound [:closed value]]
    (i/ave-tuples store row attr [[bound bound]] nil false (long-array [rank]))
    (when (= 1 (.size row))
      (aget ^objects (.get row 0) 0))))

(defn- degree ^long [store attr key]
  (allowance/record! :terminal-walks :degree-read)
  (long (i/av-size store attr key)))

(defn- all-walks-pass?
  [store root middle edge point threshold]
  (let [^List rows  (:result root)
        n           (long (if rows
                            (.size rows)
                            (degree store (:attr root) point)))
        ^Random rng (if-some [seed u/*reservoir-sampling-seed*]
                      (Random. (long seed))
                      (ThreadLocalRandom/current))]
    (when (pos? n)
      (loop [walk 0]
        (timeout/assert-time-left)
        (let [rank (.nextLong rng n)
              a    (if rows (aget ^objects (.get rows (int rank)) 0)
                       (ranked-entity store (:attr root) point rank))
              ab   (long (if a (degree store (:attr middle) a) 0))
              b    (when (pos? ab)
                     (ranked-entity store (:attr middle) a (.nextLong rng ab)))]
          ;; The root row and then one of its children were chosen uniformly.
          ;; Weight the observed final degree by both inverse selection
          ;; probabilities.
          (when (and b
                     (> (* (double n)
                           ab
                           (degree store (:attr edge) b))
                        (double threshold)))
            (or (= walk 7)
                (recur (inc walk)))))))))

(defn- admit-walks!
  "Claim the one-shot probe only after its index reads fit. A refusal
  leaves the slot available to a cheaper walk with a materialized root."
  [^AtomicBoolean budget root]
  (locking budget
    (when (and (.get budget)
               (allowance/admit! :positions :terminal-walks
                                 (if (:result root) 24 33)))
      (.set budget false)
      true)))

(defn rival-finish
  "Return the cheapest retained different finish only if all eight walks clear
  twice the raw match count needed to double its cost plus the probe allowance."
  [database [base prefix winner] finals]
  (when (and *budget*
             (.get ^AtomicBoolean *budget*)
             (> (count finals) 1)
             (= 1 (count (:steps base)))
             (= 1 (count (:steps prefix))))
    (let [[root]             (:steps base)
          [middle]           (:steps prefix)
          [edge filter-step] (:steps winner)
          store              (:store database)]
      (when (and (= :init (plan/step-type root))
                 (not (:know-e? root))
                 (reverse-link? middle 0)
                 (reverse-link? edge (count (:cols root)))
                 (instance? Store store)
                 (enabled? database)
                 (not (db/pending-tx-cache? database)))
        (let [winner-inputs (set (:in edge))
              rival
              (reduce
                (fn [best stage]
                  (if (and (or (nil? best)
                               (< (long (:cost stage)) (long (:cost best))))
                           (not= winner-inputs
                                 (set (:in (first (:steps stage))))))
                    stage best))
                nil finals)
              point         (point-scan-value root)]
          ;; An indexed terminal expansion in the rival is exposed to the same
          ;; uncertainty. Price only a rival whose last step follows a forward
          ;; ref.
          (when (and rival
                     (#{:identity :merge}
                       (plan/step-type (first (:steps rival))))
                     (or (:result root)
                         (and
                           (some? point)
                           (#{:db.type/long :db.type/ref :db.type/boolean}
                             (:db/valueType ((i/schema store) (:attr root)))))))
            (let [fixed  (+ (double (:cost prefix))
                            (double (estimate-link-cost (:size prefix) 0)))
                  unit   (+ (double c/magic-cost-link-retrieval)
                            (if filter-step
                              (double (estimate-scan-v-cost filter-step 1))
                              0.0))
                  budget ^AtomicBoolean *budget*]
              (when (and (pos? unit)
                         (> (double (:cost winner)) fixed)
                         (evidence/admit-sample?
                           database :terminal-walks
                           {:root (:attr root) :point point
                            :middle (:attr middle) :edge (:attr edge)
                            :max-walks 8})
                         (admit-walks! budget root))
                ;; Each walk needs at most four index operations. The one
                ;; uncached point count brings the per-query maximum to 33.
                ;; Require a twofold modeled advantage after a 160-unit
                ;; allowance.
                ;; Each independent draw must exceed twice that break-even
                ;; workload.
                (let [rival-cost (double (:cost rival))
                      threshold  (/ (* 2.0 (- (* 2.0 (+ 160.0 rival-cost))
                                              fixed))
                                    unit)]
                  (when (all-walks-pass? store root middle edge point threshold)
                    rival))))))))))
