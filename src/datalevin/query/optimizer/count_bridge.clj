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
   [datalevin.query.optimizer.count-anchor :as anchor]
   [datalevin.query.plan.columns :as cols]))

(defn- reference-attr
  [schema node key]
  (some
    (fn [{:keys [attr var]}]
      (when (and (= key var)
                 (= :db.type/ref (:db/valueType (schema attr))))
        attr))
    (:free node)))

(defn shapes
  "A two-key scalar bridge separates two independent groups of leaves."
  [schema nodes variables shared]
  (when (<= 5 (count nodes) 7)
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
      variables)))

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

(defn- side-plans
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
      (into []
            (keep
              (fn [root]
                (let [keys (zipmap (remove (set root) leaves)
                                   (repeat endpoint))]
                  (when-let [side (anchor/price-shape
                                    database nodes #{endpoint} bases estimates
                                    accesses {:anchor root :keys keys})]
                    (when-some [index (cols/find-index
                                        endpoint (:cols (peek (:steps side))))]
                      (assoc side :key-index index))))))
            roots))))

(defn- direction
  "Compile the bridge checks once for each possible probe key."
  [database schema nodes entity key other-key]
  (when-let [access (anchor/key-access database schema nodes entity key)]
    (let [other (reference-attr schema (nodes entity) other-key)]
      (assoc access
             :attrs-v (mapv (fn [[a opts]]
                              [a (assoc opts :skip? (not= a other))])
                            (:attrs-v access))
             :posting-cost (+ (double (:posting-cost access))
                              (double c/magic-cost-hash-join-output-cell))))))

(defn- price-direction [{:keys [domain rows posting-cost] :as access} side]
  (let [keys       (min (double (:size side)) (double domain))
        candidates (* keys (/ (double rows) (long domain)))]
    (assoc access :cost (+ (* keys (double c/magic-cost-link-probe))
                           (* candidates (double posting-cost))))))

(defn- combinations
  [database schema nodes estimates original {:keys [entity join-keys sides]}]
  (let [bases (anchor/base-scans database nodes (set join-keys))
        [xs ys]
        (mapv #(side-plans database schema nodes bases estimates %1 %2)
              join-keys sides)
        [a b] join-keys]
    (when (and (seq xs)
               (seq ys))
      (when-let [ab (direction database schema nodes entity a b)]
        (when-let [ba (direction database schema nodes entity b a)]
          ;; A slower build can shrink the probe. Price it once per root,
          ;; then compare complete plans under the combined work limit.
          (let [left     (mapv #(price-direction ab %) xs)
                right    (mapv #(price-direction ba %) ys)
                entities (into [entity] cat sides)
                limit    (* 1.5 (double (:cost original)))]
            (for [[x l] (map vector xs left)
                  [y r] (map vector ys right)
                  :let [probe (min (double (:cost l)) (double (:cost r)))
                        work  (+ (double (:work x)) (double (:work y)) probe)
                        cx    (double (:cost x))
                        cy    (double (:cost y))]
                  :when (< work limit)]
              {:sides [x y] :directions [l r] :entities entities
               :work work
               :cost (+ (max cx cy) (* 0.5 (min cx cy)) probe)})))))))

(defn plans
  "Offer every legal pair of side builds. Five to seven entities give
  at most nine combinations for a two-key bridge."
  [database schema nodes estimates original shapes]
  (mapcat #(combinations database schema nodes estimates original %) shapes))
