;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.ordered-minimum
  "Bounded AVE prefixes and complete join witnesses on one native snapshot."
  (:require
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.custom-data :as custom]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.direct :as direct]
   [datalevin.lmdb :as l]
   [datalevin.query.optimizer.ordered-minimum :as planner]
   [datalevin.storage.scan :as scan]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.nio ByteBuffer]
   [java.util ArrayList List]))

(def ^:dynamic *enabled?* true)
(def ^:dynamic *work-limit* 4096)
(def ^:private prefix-size 32)
(def ^:private page-size 8)

(defn- exhausted
  [^longs meter]
  (cond (>= (aget meter 0) (long *work-limit*)) :posting-limit
        (>= (aget meter 1) (long *work-limit*)) :seek-limit))

(defn- attr-range [aid] [:closed-open aid (inc (int aid))])

(defn- scalar
  [^ByteBuffer buffer]
  (if (= c/normal (bits/avg->giant-id buffer))
    (bits/avg->inline-value buffer)
    :giant))

(defn- eid [entry] (.getLong ^ByteBuffer (l/v entry) 0))

(defn- page
  "Read detached values and close the native cursor before following an edge.
  Bounds buffers belong to the reader and are reused by the next range."
  [^longs meter size visit decode]
  (timeout/assert-time-left)
  (let [size (min (long size) (- (long *work-limit*) (aget meter 0)))
        rows (ArrayList.)]
    (aset-long meter 1 (inc (aget meter 1)))
    (visit (fn [entry]
             (aset-long meter 0 (inc (aget meter 0)))
             (.add rows (decode entry))
             (when (= size (.size rows)) :datalevin/terminate-visit)))
    rows))

(declare witness)

(defn- reverse-witness
  [kv meter {:keys [aid e v]} more env]
  (let [key (bits/indexable nil aid (env v) :db.type/ref c/g0)]
    (loop [from [:all]]
      (or (exhausted meter)
          (let [ids (page
                      meter page-size
                      #(i/visit-list-range kv c/ave % [:closed key key]
                                           :avg from :id)
                      eid)]
            (or (some #(witness kv meter more (assoc env e %)) ids)
                (exhausted meter)
                (when (= page-size (count ids))
                  (recur [:greater-than
                          (.get ^List ids (dec (int page-size)))]))))))))

(defn- witness
  [kv meter steps env]
  (if-let [{:keys [op aid e v] :as step} (first steps)]
    (if (= :ave op)
      (reverse-witness kv meter step (next steps) env)
      (or (exhausted meter)
          (let [id (env e)
                value
                (first
                  (page
                    meter 1
                    #(i/visit-list-range kv c/eav % [:closed id id] :id
                                         (attr-range aid) :int)
                    #(scalar (l/v %))))]
            (cond
              (= :giant value)        :giant
              (nil? value)            nil
              (and (symbol? v)
                   (not (contains? env v)))
              (witness kv meter (next steps) (assoc env v value))
              (= value (get env v v)) (witness kv meter (next steps) env)))))
    true))

(defn- ordered-value?
  [value]
  ;; The index uses UTF-8 and an embedded NUL can compare against the index
  ;; separator. Only a short NUL-free ASCII frontier proves Java string MIN.
  (or (int? value)
      (and (string? value)
           (< (count value) 128)
           (every? #(<= 1 (int %) 127) value))))

(defn- minimum
  [kv meter {:keys [aid e v steps]}]
  (or (exhausted meter)
      (let [rows (page
                   meter prefix-size
                   #(i/visit-list-key-range kv c/ave % (attr-range aid) :int
                                            :id)
                   #(vector (eid %) (scalar (l/k %))))]
        (or (some (fn [[id value]]
                    (cond
                      (= value :giant)             :giant
                      (not (ordered-value? value)) :order
                      :else
                      (let [match (witness kv meter steps {e id v value})]
                        (if (true? match) value match))))
                  rows)
            (exhausted meter) :prefix-limit))))

(defn- attempt
  [kv roots schema-seeks]
  (let [meter  (long-array [0 schema-seeks])
        result (reduce
                 (fn [row root]
                   (let [value (minimum kv meter root)]
                     (if (keyword? value) (reduced value) (conj row value))))
                 [] roots)]
    (timeout/assert-time-left)
    (cond-> {:postings (aget meter 0) :seeks (aget meter 1)
             :reason (if (keyword? result) result :found)}
      (vector? result) (assoc :row result))))

(defn- native-reader
  [database]
  (when (and (instance? DB database)
             (instance? Store (.-store ^DB database))
             (not (db/pending-tx-cache? database)))
    (let [kv (.-lmdb ^Store (.-store ^DB database))]
      (when-not (l/writing? kv) kv))))

(defn- constant-selectivity
  "Exact share of an attribute's AVE entries that equal a constant, read
  from the counted index on the caller's snapshot."
  [kv]
  (fn [{:keys [aid type v]}]
    (let [population (long (i/list-range-count
                             kv c/ave
                             (scan/ave-key-range
                               aid type [[:closed c/v0] [:closed c/vmax]])
                             :avg))]
      (when (pos? population)
        (/ (double (i/list-range-count
                     kv c/ave
                     (scan/ave-key-range aid type [[:closed v] [:closed v]])
                     :avg))
           (double population))))))

(defn- plan-at
  [kv rtx shape attributes]
  (let [schema (into {}
                     (map
                       (fn [attr]
                         [attr
                          (custom/metadata-value-at kv rtx c/schema attr
                                                    :attr)]))
                     attributes)]
    (planner/plan shape schema (constant-selectivity kv))))

(defn- bind-walk [root steps]
  (update root :steps
          #(mapv (fn [pattern step] (assoc pattern :op (:op step))) % steps)))

(defn probe
  "Inspect the referenced schema and run all witnesses on the same snapshot.
  Plan-only callers receive the eligible attributes without reading postings."
  [parsed inputs run? planned!]
  (when (and *enabled?*
             (= 1 (count inputs)))
    (when-let [shape (planner/shape parsed)]
      (when-let [kv (native-reader (first inputs))]
        (let [attributes   (distinct (map :attr (:patterns shape)))
              schema-seeks (count attributes)]
          (when (<= schema-seeks (long *work-limit*))
            (let [rtx (i/get-rtx kv)]
              (try
                (when-let [roots (plan-at kv rtx shape attributes)]
                  (timeout/assert-time-left)
                  (when-let [memo (direct/choose parsed :ordered-minimum
                                                 {:roots roots})]
                    (when planned! (planned! memo))
                    (let [summary {:attributes    (mapv :attr roots)
                                   :prefix-size   prefix-size
                                   :posting-limit *work-limit*
                                   :seek-limit    *work-limit*
                                   :schema-seeks  schema-seeks}]
                      (if run?
                        (let [walks (:walks (direct/layout memo))
                              paths (mapv bind-walk roots walks)]
                          (merge summary (attempt kv paths schema-seeks)))
                        summary))))
                (finally
                  (i/return-rtx kv rtx))))))))))
