;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.bound-projection
  "Bind functional EAV scans once. Supply keys and comparisons per call."
  (:require
   [datalevin.built-ins :as built-ins]
   [datalevin.db :as db]
   [datalevin.inline :as inl]
   [datalevin.query.optimizer.bound-projection :as bound]
   [datalevin.storage :as storage])
  (:import
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn- start-rows [database attr batch key-column key]
  (reduce
    (fn [^FastList rows row]
      (let [value (if (= :relation batch) (nth row key-column) row)
            eid   (cond
                    attr (db/entid database [attr value])
                    (vector? value) (db/entid database value)
                    :else value)]
        (cond
          (some? eid)
          (doto rows
            (.add (case batch
                    :relation (object-array (cons eid row))
                    :collection (inl/array eid row)
                    (inl/array eid))))
          attr rows
          ;; The resolver decides whether a missing lookup ref raises
          ;; or drops a row. Decline before scanning any projected fields.
          :else (reduced nil))))
    (FastList.) (if batch key [key])))

(defn- bind-group [schema entity {:keys [columns scans]} group]
  (let [e      (:e (first group))
        index  (if (= entity e) 0 (columns e))
        fields (sort-by #(get-in schema [(:attr %) :db/aid]) group)
        attrs  (mapv (fn [{:keys [attr v]}] [attr {:skip? (nil? v)}])
                     fields)
        scan   (storage/prepare-eav-scan-v-list schema attrs)]
    {:columns (reduce #(assoc %1 %2 (count %1)) columns (keep :v fields))
     :scans   (conj scans
                    (fn [database rows]
                      (db/-eav-scan-v-list database rows index attrs scan)))}))

(defn- bind-check [columns {:keys [v comparison column]} param]
  (let [index (int (columns v))
        slot  (if column (inc (long column)) -1)
        test  (built-ins/query-fns comparison)]
    (fn [inputs ^List rows]
      (let [rhs (when (neg? slot) (bound/parameter-value inputs param))
            out (FastList.)]
        (dotimes [i (.size rows)]
          (let [^objects row (.get rows i)]
            (when (test (aget row index) (if (neg? slot) rhs (aget row slot)))
              (.add out row))))
        out))))

(defn prepare
  "Return a scan and its output slots. Stored attributes are read in aid order."
  [schema {:keys [identity batch params]}
   {:keys [steps checks projections entity columns key-column]}]
  (let [;; Slot zero holds the resolved entity. Retain original input
        ;; columns for per-row predicates and lookup-ref projections.
        initial (zipmap (cons (if identity entity :eid) columns) (range))
        {:keys [columns scans]}
        (reduce (partial bind-group schema entity)
                {:columns initial :scans []} (partition-by :e steps))
        filters (mapv (partial bind-check columns) checks (next params))
        indexes (int-array (map #(columns (:value %)) projections))
        scan
        (fn [database inputs]
          (let [key (bound/parameter-value inputs (first params))]
            (when-let [seed (start-rows database identity batch key-column key)]
              (let [rows (reduce (fn [^List rows read-group]
                                   (if (.isEmpty rows)
                                     (reduced rows)
                                     (read-group database rows)))
                                 seed scans)]
                (reduce (fn [rows check] (check inputs rows)) rows filters)))))]
    [scan indexes]))
