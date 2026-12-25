;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.overlay
  "Order and merge pending transaction datoms with stored index results."
  (:require
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.index :as idx]
   [datalevin.interface :refer [max-tx schema]]
   [datalevin.storage :as s]
   [datalevin.util :as u])
  (:import
   [datalevin.datom Datom]
   [datalevin.storage Store]
   [java.util SortedSet]))

(defn tx-cache-empty?
  [db]
  (let [^SortedSet eavt (:eavt db)
        ^SortedSet avet (:avet db)]
    (and (or (nil? eavt) (.isEmpty eavt))
         (or (nil? avet) (.isEmpty avet)))))

(defn tx-cache-active?
  [db]
  (and (not (tx-cache-empty? db))
       (or (and (some? txcommon/*resolver-index*)
                (identical? txcommon/*resolver-index* (:eavt db)))
           (> (long (:max-tx db)) (long (or (max-tx (:store db)) 0))))))

(defn- tx-cache-e-datoms
  [db e]
  (filter #(= e (.-e ^Datom %)) (:eavt db)))

(defn- cmp-attrs-by-aid
  [schema a b]
  (let [aid-a (:db/aid (schema a))
        aid-b (:db/aid (schema b))]
    ;; A pending attribute has no aid until commit, which appends it after
    ;; the stored ones. Ordering it last keeps the comparison transitive.
    (cond
      (and aid-a aid-b) (Long/compare (long aid-a) (long aid-b))
      aid-a             -1
      aid-b             1
      :else             (d/nil-cmp a b))))

(defn- cmp-datoms-eavt-schema
  [schema value-cmp ^Datom d1 ^Datom d2]
  (u/combine-cmp
    (Long/compare (.-e d1) (.-e d2))
    (cmp-attrs-by-aid schema (.-a d1) (.-a d2))
    (value-cmp (.-a d1) (.-v d1) (.-v d2))
    (Long/compare (d/datom-tx d1) (d/datom-tx d2))))

(defn- cmp-datoms-avet-schema
  [schema value-cmp ^Datom d1 ^Datom d2]
  (u/combine-cmp
    (cmp-attrs-by-aid schema (.-a d1) (.-a d2))
    (value-cmp (.-a d1) (.-v d1) (.-v d2))
    (Long/compare (.-e d1) (.-e d2))
    (Long/compare (d/datom-tx d1) (d/datom-tx d2))))

(defn- tx-cache-index-comparator
  [db index]
  (let [store     (:store db)
        schema    (schema store)
        kv        (when (instance? Store store) (.-lmdb ^Store store))
        value-cmp (cd/value-comparator kv (constantly schema))]
    (case index
      :eav #(cmp-datoms-eavt-schema schema value-cmp %1 %2)
      :ave #(cmp-datoms-avet-schema schema value-cmp %1 %2)
      nil)))

(defn- open-value-bound?
  [v]
  (or (nil? v)
      (identical? v c/v0)
      (identical? v c/vmax)))

(defn- pending-attr-range-predicate
  "Match a datom whose attribute the store schema does not know yet. Without
  an aid it has no native encoding, so compare its components directly."
  [^Datom low ^Datom high]
  (let [le (.-e low)
        he (.-e high)
        la (.-a low)
        ha (.-a high)
        lv (.-v low)
        hv (.-v high)]
    (fn [^Datom datom]
      (let [e (.-e datom)
            a (.-a datom)
            v (.-v datom)]
        (and (or (nil? le) (<= (long le) e))
             (or (nil? he) (<= e (long he)))
             (or (nil? la) (= la a))
             (or (nil? ha) (= ha a))
             (or (open-value-bound? lv) (d/value-equal? lv v))
             (or (open-value-bound? hv) (d/value-equal? hv v)))))))

(defn- tx-cache-range-datoms
  [db index start-datom end-datom]
  (let [store    (:store db)
        kv       (when (instance? Store store) (.-lmdb ^Store store))
        schema   (schema store)
        stored?  (idx/datom-range-predicate kv schema start-datom end-datom)
        pending? (pending-attr-range-predicate start-datom end-datom)]
    (filter (fn [^Datom datom]
              (if (:db/aid (schema (.-a datom)))
                (stored? datom)
                (pending? datom)))
            (case index :eav (:eavt db) :ave (:avet db) nil))))

(defn- merge-tx-cache-datoms
  [db index base cached]
  (let [cached    (vec cached)
        additions (filter d/datom-added cached)]
    (sort (tx-cache-index-comparator db index)
          ;; Either pending polarity replaces the native E/A/V. Re-adding a
          ;; native value must not publish both its stored and virtual datoms.
          (concat (txcommon/visible-stored db base)
                  additions))))

(defn with-tx-cache-range
  [db index start-datom end-datom base]
  (if-not (tx-cache-active? db)
    base
    (if-let [cached (seq (tx-cache-range-datoms db index start-datom
                                                end-datom))]
      (merge-tx-cache-datoms db index base cached)
      base)))

(defn with-tx-cache-e-datoms
  [db e base]
  (if-not (tx-cache-active? db)
    base
    (let [cached (tx-cache-e-datoms db e)]
      (if (seq cached)
        (merge-tx-cache-datoms db :eav base cached)
        base))))

(defn with-tx-cache-search
  [db [e a v] base]
  (if-not (tx-cache-active? db)
    base
    (let [value? (when (some? v) (s/vpred v))
          cached (filter (fn [^Datom datom]
                           (and (or (nil? e) (= e (.-e datom)))
                                (or (nil? a) (= a (.-a datom)))
                                (or (nil? value?) (value? (.-v datom)))))
                         (:eavt db))]
      (merge-tx-cache-datoms db :eav base cached))))
