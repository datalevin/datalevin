;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.pipeline
  "Bind a physical pipeline to a borrowed layout once per execution."
  (:require
   [datalevin.query.plan.physical-ir :as ir])
  (:import
   [clojure.lang Util]
   [datalevin.cpp ColumnAggregate ColumnAggregate$Loop ColumnExpansion
    ColumnFilter ColumnInput]
   [datalevin.utl GroupedAggregate]))

(def ^:dynamic *backend*
  "Use :interpreter for differential checks against generated loops."
  :jvm)

(def ^:private compiler
  (delay (requiring-resolve 'datalevin.query.execute.row-jvm/compile-block)))

(defn- accepts? [cmp a b]
  (let [order (Util/compare a b)]
    (case cmp
      <  (neg? order)
      <= (not (pos? order))
      >  (pos? order)
      >= (not (neg? order)))))

(defn- evaluate
  "Reference evaluation of the same typed arithmetic as the JVM backend."
  [^objects values [_ op x y]]
  (case op
    :slot    (aget values (int x))
    :literal x
    :choice
    (let [[cmp a b] x]
      (get y (accepts? cmp (evaluate values a) (evaluate values b))))
    + (+ (evaluate values x) (evaluate values y))
    - (- (evaluate values x) (evaluate values y))
    * (* (evaluate values x) (evaluate values y))))

(defn- run-steps [^objects values steps]
  (loop [steps (seq steps)]
    (if-let [{:keys [op slot expr comparison left right]} (first steps)]
      (case op
        :compute
        (do (aset values (int slot) (evaluate values expr))
            (recur (next steps)))
        :filter
        (and (accepts? comparison (evaluate values left)
                       (evaluate values right))
             (recur (next steps))))
      true)))

(defn- interpret
  [{:keys [physical probe build-slots steps loads adds long-key weight]}]
  (let [key   (when probe (physical (:key probe)))
        width (inc (reduce max (concat (keys physical)
                                       (keys build-slots)
                                       (keep :slot steps)
                                       (when probe [(:slot probe)]))))]
    (reify ColumnAggregate$Loop
      (reduce [_ batch output]
        (let [block  (.block batch)
              rows   (.rows batch)
              values (object-array width)]
          (dotimes [i (.size batch)]
            (let [row (aget rows i)
                  hit (when probe (.probe output (.longValue block key row)))]
              (when (or (nil? probe) (some? hit))
                (when probe (aset values (int (:slot probe)) hit))
                (doseq [{:keys [slot]} loads]
                  (aset values (int slot)
                        (if-some [c (build-slots slot)]
                          (.value (.build batch) c (aget (.hits batch) i))
                          (.value block (physical slot) row))))
                (when (run-steps values steps)
                  (let [group (if long-key
                                (.beginKey output (aget values (int long-key)))
                                (.begin output block row))]
                    (when weight (.countMatches group hit))
                    (doseq [[index slot kind] adds]
                      (let [v (aget values (int slot))]
                        (if (= kind :double)
                          (.addDouble group index v)
                          (.addValue group index v))))))))))))))

(def ^:private operations
  {:key GroupedAggregate/KEY :count GroupedAggregate/COUNT
   :sum GroupedAggregate/SUM :avg GroupedAggregate/AVG})

(defn- compatible? [^ColumnInput part physical {:keys [slot type]}]
  (let [kind (.kind part (physical slot))]
    (case type
      :long    (= kind ColumnInput/LONG)
      :double  (= kind ColumnInput/DOUBLE)
      :instant (= kind ColumnInput/INSTANT)
      :string  (pos? kind)
      false)))

(defn prepare
  "A lease can cover the requested attributes in any physical order.
  Check every partition before compiling or touching aggregate state."
  [{:keys [input sink] :as plan} sources parts]
  (when-let [{:keys [long-key groups tests expand batch] :as analysis}
             (ir/analyze plan)]
    (let [columns  (:columns input)
          slots    (mapv :slot columns)
          physical (zipmap slots sources)
          logical  (zipmap slots (range))
          outputs  (:outputs sink)]
      (when (= (count columns) (count sources))
        (let [keys (when-not long-key (int-array (map physical groups)))
              fits (fn [part]
                     (and (every? #(compatible? part physical %) columns)
                          (or long-key
                              (ColumnAggregate/supported part keys))))]
          (when (every? fits parts)
            (let [bound  (assoc analysis :physical physical)
                  filter (fn [{:keys [slot comparison bound]}]
                           (ColumnFilter. (logical slot) (name comparison)
                                          bound))]
              {:program (case *backend*
                          :jvm (@compiler bound)
                          :interpreter (interpret bound))
               :filters (into-array ColumnFilter (map filter tests))
               :sources sources
               :expand-key (when expand (physical (:key expand)))
               :capacity (:capacity batch)
               :keys (int-array groups) :key-slots keys
               :columns (int-array (map #(or (second %) 0) outputs))
               :operations (int-array (map (comp operations first) outputs))
               :report {:pipeline *backend* :filters (count tests)
                        :physical-ir plan}})))))))

(defn scan
  "Consume one partition, keeping its dictionary codes private."
  [{:keys [program sources filters keys key-slots columns operations]}
   part check!]
  (let [out (GroupedAggregate. columns operations)]
    (ColumnAggregate/scan program part sources filters keys key-slots
                          out check!)
    out))

(defn join
  "Share one build and one reduction across all input partitions."
  [{:keys [program sources filters keys columns operations
           expand-key capacity key-slots]} parts lookup check!]
  (let [out (GroupedAggregate. columns operations)]
    (if expand-key
      (.scan ^ColumnExpansion lookup program parts sources expand-key
             filters keys key-slots out capacity check!)
      (ColumnAggregate/join program parts sources filters lookup
                            keys key-slots out check!))
    out))
