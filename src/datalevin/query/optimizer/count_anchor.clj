;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.count-anchor
  "Price exact counts over an anchor and independent single-key branches."
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.optimizer.count :as count-optimizer]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.terminal :as terminal]
   [datalevin.query-util :as qu])
  (:import [datalevin.db DB]
           [datalevin.storage Store]))

(def ^:private ^:const scan-row-limit 1000000)

(defn- scalar-node-vars
  [schema entity {:keys [free bound links]}]
  (let [clauses (concat free bound)
        vars (into [entity] (keep :var) free)]
    (when (and (qu/binding-var? entity)
               (seq clauses)
               (apply distinct? (map :attr clauses))
               (apply distinct? vars)
               (every? #(#{:ref :_ref :val-eq} (:type %)) links)
               (every? (fn [{:keys [attr pred]}]
                         (let [props (schema attr)]
                           (and (nil? pred)
                                (#{:db.type/ref :db.type/long} (:db/valueType props))
                                (not= :db.cardinality/many (:db/cardinality props)))))
                       clauses))
      (set vars))))

(defn- anchor-shapes
  [schema nodes]
  (let [vars (reduce-kv (fn [m e node] (assoc m e (scalar-node-vars schema e node)))
                        {} nodes)]
    (when (every? some? (vals vars))
      (let [shared (into #{} (keep (fn [[v n]] (when (< 1 (long n)) v)))
                         (frequencies (mapcat val vars)))
            anchors
            (concat
              (map vector (keys nodes))
              (for [[e node] nodes, {:keys [type tgt attr]} (:links node)
                    :when (and (= :ref type) (contains? nodes tgt)
                               (= :db.type/ref (:db/valueType (schema attr)))
                               (= #{tgt} (set/intersection (vars e) (vars tgt))))]
                [e tgt]))]
        (into []
              (keep (fn [anchor]
                      (let [anchor-vars (into #{} (mapcat vars) anchor)
                            leaves (apply dissoc vars anchor)
                            keys (update-vals leaves #(set/intersection shared %))]
                        (when (and (<= 2 (count leaves))
                                   (set/subset? shared anchor-vars)
                                   ;; A scalar check on an entity key produces
                                   ;; at most one row. Keep it in the anchor.
                                   (every? (fn [[entity shared]]
                                             (and (= 1 (count shared))
                                                  (not (contains? shared entity))))
                                           keys))
                          {:anchor anchor :keys (update-vals keys first)}))))
              anchors)))))

(defn- merge-work
  ^double [step ^long rows]
  ;; Scalar checks share a single EAV pass. Price reading each attribute and
  ;; the values actually emitted by the scan.
  (* rows (+ (* (count (:attrs-v step)) (double c/magic-cost-merge-scan-v))
             (* (count (remove (comp :skip? second) (:attrs-v step)))
                (double c/magic-cost-hash-join-output-cell)))))

(defn- base-work
  ^double [[init merge-step]]
  (let [rows (long (:mcount init))]
    (+ (* rows (double c/magic-cost-init-scan-e)) (merge-work merge-step rows))))

(defn- make-anchor
  [database nodes required bases [entity parent]]
  (let [{:keys [steps size]} (bases entity)]
    (when steps
      (if parent
        (let [last-step (peek steps)
              target (:steps (scan/base-plan database nodes parent false false required))
              index (cols/find-index parent (:cols last-step))]
          (when (and target index)
            (let [merge-step (scan/merge-scan-step
                               database last-step index [entity parent] target)]
              {:steps (conj steps merge-step)
               :size size
               :cost (+ (base-work steps) (merge-work merge-step (long size)))})))
        {:steps steps :size size :cost (base-work steps)}))))

(defn- price-shape
  [database nodes required bases {:keys [anchor keys]}]
  (when-let [{:keys [steps size cost]} (make-anchor database nodes required bases anchor)]
    (let [anchor-vars (cols/cols->attrs (:cols (peek steps)))
          branches
          (mapv (fn [[e key]]
                  (let [{:keys [steps size]} (bases e)
                        index (cols/find-index key (:cols (peek steps)))]
                    (when (and index (contains? anchor-vars key))
                      {:steps steps :index index :anchor-index (anchor-vars key)
                       :cost (+ (base-work steps) (* (double size) (double c/magic-cost-link-probe)))})))
                keys)]
      (when (every? some? branches)
        (let [build-costs (cons cost (map :cost branches))
              work (double (reduce + build-costs))
              longest (double (reduce max build-costs))
              lookups (* (double size) (count branches) (double c/magic-cost-link-probe))]
          ;; Discount overlapping builds, while charging part of the other
          ;; workers' work for contention on the shared store and allocator.
          {:anchor anchor :steps steps :branches branches :work work :size size
           :largest-scan (reduce max (map #(-> % :steps first :mcount) branches))
           :cost (+ longest (* 0.5 (- work longest)) lookups)})))))

(defn- original-count
  [database steps estimates]
  (or (count-optimizer/choose-plan database steps estimates plan/step-type)
      (when-let [prefix (if (= :hash-join (plan/step-type (peek steps)))
                          (pop steps)
                          (:prefix (terminal/posting-count-plan database steps plan/step-type)))]
        (when-let [size (:size (estimates (:out (peek prefix))))]
          {:size size :cost (:cost (estimates (:out (peek steps))))}))))

(defn- cheaper?
  [{:keys [work cost size largest-scan]} original]
  (let [original-cost (double (:cost original))
        scan-cost (double cost)]
    (and (<= (* 2.0 (double size)) (double (:size original)))
         (< (double work) (* 1.5 original-cost))
         (< scan-cost (* 0.8 original-cost))
         ;; Sparse anchors can benefit from indexed probes even when their
         ;; prefix fans out. Require a larger saving before building full
         ;; branch summaries for a small anchor.
         (or (<= (long largest-scan) (* 8.0 (double size)))
             (< (* 3.0 scan-cost) original-cost)))))

(defn choose-plan
  "Consider an anchor that binds every variable shared by the remaining leaves."
  [database graph steps estimates]
  (when (and (instance? DB database) (instance? Store (.-store ^DB database))
             (not (scan/writing? database)) (not (db/pending-tx-cache? database))
             (every? #(#{:init :merge :link :hash-join :identity} (plan/step-type %)) steps))
    (let [entities (:out (peek steps))
          nodes (select-keys graph entities)]
      (when (and (= (count entities) (count nodes)) (<= 3 (count nodes) 8))
        (when-let [shapes (seq (anchor-shapes (db/-schema database) nodes))]
          (let [steps (filterv #(not= :identity (plan/step-type %)) steps)
                original (original-count database steps estimates)]
            (when (:cost original)
              (let [nodes (scan/update-nodes database nodes)]
                (when (every? #(<= 1 (long (:mcount %)) scan-row-limit) (vals nodes))
                  (let [required (into #{} (mapcat (fn [{:keys [anchor keys]}]
                                                   (concat anchor (vals keys)))) shapes)
                        bases (into {}
                                    (map (fn [[e node]]
                                           [e {:steps (:steps (scan/base-plan
                                                                database nodes e true false required))
                                               :size (:mcount node)}]))
                                    nodes)]
                    (->> shapes
                         (keep #(price-shape database nodes required bases %))
                         (filter #(cheaper? % original))
                         (sort-by :cost)
                         first)))))))))))
