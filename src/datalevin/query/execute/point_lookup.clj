;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.point-lookup
  "Recognition and execution of unique point-lookup projections."
  (:refer-clojure :exclude [assoc])
  (:require
   [datalevin.db :as db]
   [datalevin.inline :refer [assoc]]
   [datalevin.parser :as dp]
   [datalevin.query.execute.result
    :refer [query-result-size result-explain tuple->persistent-vector]]
   [datalevin.query.plan :as qplan]
   [datalevin.read-encode :as enc]
   [datalevin.spill :as sp]
   [datalevin.storage :as storage]
   [datalevin.timeout :as timeout])
  (:import
   [clojure.lang IPersistentCollection]
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util List]
   [java.util.concurrent.atomic AtomicReference]
   [datalevin.parser BindScalar Constant FindRel FindTuple
    SrcVar Variable]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def point-lookup-projection-key
  :datalevin.query.execute/point-lookup-projection)

(defn- lookup-input [inputs]
  (when (= 2 (count inputs))
    (let [[source value] inputs]
      (when (and (instance? BindScalar source)
                 (instance? SrcVar (:variable source))
                 (= '$ (:symbol (:variable source)))
                 (instance? BindScalar value)
                 (instance? Variable (:variable value)))
        (:symbol (:variable value))))))

(defn- projection-variables [{:keys [qfind qwhere qwith qreturn-map qhaving
                                     qorder qlimit qoffset]}]
  (when (and (nil? qwith)
             (nil? qreturn-map)
             (empty? qhaving)
             (nil? qorder)
             (nil? qlimit)
             (nil? qoffset))
    (let [elements (:elements qfind)
          width    (count elements)]
      (when (and (or (and (instance? FindRel qfind)
                          (<= 2 width))
                     (and (instance? FindTuple qfind)
                          (pos? width)))
                 (= (inc width) (count qwhere))
                 (every? #(instance? Variable %) elements))
        (mapv :symbol elements)))))

(defn- projection-attributes [patterns entity]
  (reduce
    (fn [attrs clause]
      (if-let [[e a v] (dp/variable-attribute-pattern clause)]
        (let [value (:symbol ^Variable v)]
          (if (and (= entity (:symbol ^Variable e))
                   (not= entity value))
            (assoc attrs value (:value ^Constant a))
            (reduced nil)))
        (reduced nil)))
    {} patterns))

(defn- recognize-projection [parsed-q]
  (when-let [input (lookup-input (:qin parsed-q))]
    (when-let [variables (projection-variables parsed-q)]
      (let [patterns (:qwhere parsed-q)
            entity   (-> patterns first :pattern first :symbol)
            attrs    (projection-attributes patterns entity)]
        (when-let [identity-attr (get attrs input)]
          ;; There is one pattern per output plus the anchor. Covering that
          ;; many distinct variables accounts for every pattern exactly once.
          (when (and (apply distinct? input variables)
                     (every? attrs variables))
            {:find-type (if (instance? FindTuple (:qfind parsed-q)) :tuple
                          :relation)
             :entity entity :identity identity-attr :input input
             :projections (mapv (fn [v] {:attr (attrs v) :value v})
                                variables)}))))))

(defn point-lookup-projection-shape
  "Read the parse-time decision, or recognize a query supplied directly by the
  parser."
  [parsed-q]
  (let [shape (get (meta parsed-q) point-lookup-projection-key ::unprepared)]
    (if (identical? shape ::unprepared)
      (or (get parsed-q point-lookup-projection-key)
          (recognize-projection parsed-q))
      shape)))

(defn prepare-query
  "Record point-lookup eligibility on the parsed query, including a miss."
  [parsed-q]
  (vary-meta parsed-q assoc point-lookup-projection-key
             (recognize-projection parsed-q)))

(defn point-lookup-projection-db
  [shape inputs]
  (when (= 2 (count inputs))
    (let [database        (first inputs)
          schema          (when (db/db? database) (db/-schema database))
          identity-schema (get schema (:identity shape))]
      (when (and schema
                 (not (db/pending-tx-cache? database))
                 (:db/unique identity-schema)
                 (not= :db.type/ref (:db/valueType identity-schema))
                 (every? #(some? (get-in schema [(:attr %) :db/aid]))
                         (:projections shape)))
        database))))

(defn- point-projection-row
  [^objects tuple ^ints result-indexes]
  (let [width  (alength result-indexes)
        result (object-array width)]
    (dotimes [i width]
      (aset result i (aget tuple (aget result-indexes i))))
    (tuple->persistent-vector result)))

(defn- point-projection-result
  [{:keys [find-type]} ^List tuples ^ints result-indexes]
  (let [size (.size tuples)]
    (case find-type
      :tuple
      (when (pos? size)
        (point-projection-row (.get tuples 0) result-indexes))

      :relation
      (if (zero? size)
        #{}
        (let [result (sp/new-spillable-set nil {:initial-capacity size})]
          (dotimes [i size]
            (.cons ^IPersistentCollection result
                   (point-projection-row (.get tuples i) result-indexes)))
          result)))))

(defn- begin-point-lookup-projection-explain!
  []
  (when qplan/*explain*
    (let [parsing-time (long (or (:parsing-time @qplan/*explain*) 0))]
      (vswap! qplan/*explain* assoc
              :building-time 0
              :planning-time (- (System/nanoTime)
                                (+ ^long qplan/*start-time* parsing-time))))))

(defn- point-lookup-projection-summary
  ([shape]
   {:identity   (:identity shape)
    :attributes (mapv :attr (:projections shape))
    :find-type  (:find-type shape)})
  ([shape output-tuples]
   (assoc (point-lookup-projection-summary shape)
          :output-tuples output-tuples)))

(defn- explain-point-lookup-projection!
  [parsed-q shape result]
  (when qplan/*explain*
    (let [actual-size (query-result-size parsed-q result)]
      (result-explain {:run? true
                       :graph {}
                       :plan nil
                       :result-set nil
                       :opt-clauses []
                       :late-clauses []
                       :access-plans []
                       :explain-actual-result-size actual-size}
                      result)
      (vswap! qplan/*explain* assoc
              :point-lookup-projection
              (point-lookup-projection-summary shape actual-size)
              :executed-plan-alternative {:kind :point-lookup-projection}))))

(defn explain-point-lookup-projection-plan!
  [shape]
  (begin-point-lookup-projection-explain!)
  (result-explain {:run? false
                   :graph {}
                   :plan nil
                   :result-set nil
                   :opt-clauses []
                   :late-clauses []
                   :access-plans []})
  (let [summary {:kind :point-lookup-projection}]
    (vswap! qplan/*explain* assoc
            :point-lookup-projection (point-lookup-projection-summary shape)
            :selected-plan-alternative summary
            :recommended-plan-alternative summary)))

(deftype ^:no-doc ProjectionLayout
  [schema attrs-v ^ints result-indexes scan encode])

(defn- projection-layout
  [shape schema]
  (let [scan-projections (vec
                           (sort-by #(get-in schema [(:attr %) :db/aid])
                                    (:projections shape)))
        scan-indexes     (into {}
                               (map-indexed
                                 (fn [idx projection]
                                   [(:value projection)
                                    (unchecked-inc-int (int idx))]))
                               scan-projections)
        result-indexes   (int-array
                           (map #(get scan-indexes (:value %))
                                (:projections shape)))
        attrs-v          (mapv (fn [{:keys [attr]}] [attr {:skip? false}])
                               scan-projections)]
    (ProjectionLayout.
      schema attrs-v result-indexes
      (storage/prepare-eav-scan-v-list schema attrs-v)
      (when (= :tuple (:find-type shape))
        (storage/prepare-tuple-writer schema
                                      (mapv :attr (:projections shape)))))))

(defn- execute-projection
  [parsed-q shape database lookup-value ^ProjectionLayout layout]
  (timeout/assert-time-left)
  (begin-point-lookup-projection-explain!)
  (let [tuples
        (if-some [eid (db/entid database [(:identity shape) lookup-value])]
          (let [input (doto (FastList.) (.add (object-array [eid])))]
            (or (db/-eav-scan-v-list
                  database input 0 (.-attrs-v layout) (.-scan layout))
                (FastList.)))
          (FastList.))
        result
        (point-projection-result shape tuples (.-result-indexes layout))]
    (timeout/assert-time-left)
    (explain-point-lookup-projection! parsed-q shape result)
    result))

(defn execute-point-lookup-projection
  [parsed-q shape database lookup-value]
  (execute-projection
    parsed-q shape database lookup-value
    (projection-layout shape (db/-schema database))))

(def unsupported (Object.))

(defn prepared-executor
  "Compile the projection layout by schema identity. General or transaction
  overlay queries return unsupported so their ordinary planner can run.
  Encoded readers return a writer to run inside the query snapshot."
  ([parsed-q shape] (prepared-executor parsed-q shape false))
  ([parsed-q shape encoded?]
   (if shape
     (let [state (AtomicReference.)]
       (fn [inputs]
         (let [database (first inputs)]
           (if (and (= 2 (count inputs))
                    (db/db? database)
                    (or (not encoded?)
                        (and (instance? Store (.-store ^DB database))
                             (nil? (:qtimeout parsed-q))
                             (nil? timeout/*deadline*)
                             (not qplan/*explain*)))
                    (not (db/pending-tx-cache? database)))
             (let [schema                     (db/-schema database)
                   ^ProjectionLayout previous (.get state)
                   ^ProjectionLayout layout
                   (if (and previous
                            (identical? schema (.-schema previous)))
                     previous
                     (let [identity-schema (get schema (:identity shape))
                           usable?
                           (and (:db/unique identity-schema)
                                (not= :db.type/ref
                                      (:db/valueType identity-schema))
                                (every?
                                  #(some? (get-in schema [(:attr %) :db/aid]))
                                  (:projections shape)))
                           layout
                           (if usable?
                             (projection-layout shape schema)
                             (ProjectionLayout. schema nil nil nil nil))]
                       (.set state layout)
                       layout))]
               (cond
                 (nil? (.-attrs-v layout))
                 unsupported
                 (not encoded?)
                 (execute-projection
                   parsed-q shape database (second inputs) layout)
                 (.-encode layout)
                 (let [lookup [(:identity shape) (second inputs)]
                       write  (.-encode layout)]
                   (fn [out]
                     ;; run-query refreshes the store for each write attempt.
                     (if (identical? schema (db/-schema database))
                       (if-some [eid (db/entid database lookup)]
                         (write (.-store ^DB database) out eid)
                         (enc/write-value! out nil))
                       unsupported)))
                 :else unsupported))
             unsupported))))
     (constantly unsupported))))
