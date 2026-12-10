;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.count-bridge
  "Price two independent counts connected by a two-key relation."
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.optimizer.count-anchor :as anchor]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.columns :as cols])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]))

(defn- reference-attr
  [schema node key]
  (some
    (fn [{:keys [attr var]}]
      (when (and (= key var)
                 (= :db.type/ref (:db/valueType (schema attr))))
        attr))
    (:free node)))

(defn- bridge-shapes
  [schema nodes]
  (let [variables (into {}
                        (map
                          (fn [[e node]]
                            [e (anchor/scalar-node-vars schema e node)]))
                        nodes)]
    (when (every? some? (vals variables))
      (let [shared (into #{}
                         (keep (fn [[v n]] (when (< 1 (long n)) v)))
                         (frequencies (mapcat val variables)))]
        (keep
          (fn [[e vars]]
            (let [connected (set/intersection vars shared)]
              (when (and (= 2 (count connected))
                         (not (contains? connected e))
                         (every?
                           #(and (contains? nodes %)
                                 (reference-attr schema (nodes e) %))
                           connected))
                (let [ordered-keys (vec (sort connected))
                      members      (dissoc (update-vals
                                             variables
                                             #(set/intersection shared %))
                                           e)
                      groups       (group-by (comp first val) members)]
                  (when (and (every? #(= 1 (count %)) (vals members))
                             (= connected (set (keys groups)))
                             (every? #(<= 2 (count (groups %)))
                                     ordered-keys))
                    {:entity    e
                     :join-keys ordered-keys
                     :sides     (mapv #(mapv key (groups %))
                                      ordered-keys)})))))
          variables)))))

(defn- side-count-fits?
  [leaves endpoint accesses]
  ;; A side weight is computed even if no bridge row reaches that key.
  ;; Each scalar leaf contributes at most one Java List's worth of rows.
  ;; An indexed leaf is also bounded by its exact posting population.
  (or (<= (count leaves) 2)
      (let [bounds (for [e leaves]
                     (get-in accesses [[e endpoint] :rows] Integer/MAX_VALUE))]
        ;; The bounds are positive. Divide to check their product without
        ;; overflowing a long.
        (pos? (long (reduce quot Long/MAX_VALUE bounds))))))

(defn- price-side
  [database schema nodes bases estimates endpoint members]
  (let [leaves (remove #{endpoint} members)
        accesses
        (into {}
              (keep
                (fn [e]
                  (when-let [access (anchor/key-access
                                      database schema nodes e endpoint)]
                    [[e endpoint] access])))
              leaves)
        roots  (into [[endpoint]]
                     (comp (filter #(reference-attr schema (nodes %) endpoint))
                        (map #(vector % endpoint)))
                     leaves)]
    (when (side-count-fits? leaves endpoint accesses)
      (->> roots
           (keep
             (fn [root]
               (when-let [side (anchor/price-shape
                                 database nodes #{endpoint} bases estimates
                                 accesses
                                 {:anchor root
                                  :keys   (zipmap (remove (set root) leaves)
                                                  (repeat endpoint))})]
                 (when-some [index (cols/find-index
                                     endpoint (:cols (peek (:steps side))))]
                   (assoc side :key-index index)))))
           (sort-by :cost)
           first))))

(defn- price-direction
  [database schema nodes entity key other-key side]
  (when-let [access (anchor/key-access database schema nodes entity key)]
    (let [other-attr    (reference-attr schema (nodes entity) other-key)
          distinct-keys (min (double (:size side)) (double (:domain access)))
          candidates    (* distinct-keys
                           (/ (double (:rows access)) (long (:domain access))))
          posting-cost  (+ (double (:posting-cost access))
                           (double c/magic-cost-hash-join-output-cell))]
      (assoc access
             :attrs-v (mapv
                        (fn [[a opts]]
                          [a (assoc opts :skip? (not= a other-attr))])
                        (:attrs-v access))
             :posting-cost posting-cost
             :cost (+ (* distinct-keys (double c/magic-cost-link-probe))
                      (* candidates posting-cost))))))

(defn- price-bridge
  [database schema nodes estimates {:keys [entity join-keys sides]}]
  (let [bases (anchor/base-scans database nodes (set join-keys))
        sides (mapv #(price-side database schema nodes bases estimates %1 %2)
                    join-keys sides)]
    (when (every? some? sides)
      (let [[left right] join-keys
            directions
            [(price-direction
               database schema nodes entity left right (first sides))
             (price-direction
               database schema nodes entity right left (peek sides))]]
        (when (every? some? directions)
          (let [build-costs (map :cost sides)
                probe-cost  (double (reduce min (map :cost directions)))]
            ;; Both sides can build concurrently. The probe waits for both
            ;; key domains and must pay for the rows it reads from the bridge.
            {:sides sides :directions directions
             :cost  (+ (double (reduce max build-costs))
                       (* 0.5 (double (reduce min build-costs))) probe-cost)
             :work  (+ (double (reduce + (map :work sides))) probe-cost)}))))))

(defn choose-plan
  "Consider factoring a two-key relation when both side builds and a probe win."
  [database graph steps estimates anchored]
  (let [entities (:out (peek steps))]
    (when (and (<= 5 (count entities) 7)
               (instance? DB database)
               (instance? Store (.-store ^DB database))
               (not (scan/writing? database))
               (not (db/pending-tx-cache? database))
               (every?
                 #(#{:init :merge :link :hash-join :identity}
                   (plan/step-type %))
                 steps))
      (let [nodes  (select-keys graph entities)
            schema (db/-schema database)]
        (when (= (count nodes) (count entities))
          (when-let [shapes (seq (bridge-shapes schema nodes))]
            (let [incumbent (or (:cost anchored)
                                (:cost (anchor/original-count
                                         database
                                         (filterv
                                           #(not= :identity (plan/step-type %))
                                           steps)
                                         estimates)))]
              (when incumbent
                (let [nodes (scan/update-nodes database nodes)]
                  (when (every? #(<= 1 (long (:mcount %)) 1000000) (vals nodes))
                    (->> shapes
                         (keep #(price-bridge database schema nodes estimates
                                              %))
                         (filter
                           #(and
                              (< (double (:cost %)) (* 0.9 (double incumbent)))
                              (< (double (:work %))
                                 (* 1.5 (double incumbent)))))
                         (sort-by :cost)
                         first)))))))))))
