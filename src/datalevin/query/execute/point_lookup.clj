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
  "Bind and execute single-source point projections."
  (:refer-clojure :exclude [assoc])
  (:require
   [datalevin.built-ins :as built-ins]
   [datalevin.db :as db]
   [datalevin.db.tx.common :as tx]
   [datalevin.inline :as inl :refer [assoc]]
   [datalevin.query.execute.bound-projection :as bound]
   [datalevin.query.execute.result
    :refer [indexed-unique-result-set query-result-size result-explain
            tuple->persistent-vector tuples->return-map]]
   [datalevin.query.optimizer.bound-projection :as projection]
   [datalevin.query.optimizer.direct :as direct]
   [datalevin.query.optimizer.point-lookup :as point]
   [datalevin.query.explain :as qe]
   [datalevin.query.plan :as qplan]
   [datalevin.read-encode :as enc]
   [datalevin.spill :as sp]
   [datalevin.storage :as storage]
   [datalevin.storage.scan :as scan]
   [datalevin.timeout :as timeout])
  (:import
   [clojure.lang IPersistentCollection]
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util List]
   [java.util.concurrent.atomic AtomicReference]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def point-lookup-projection-key
  :datalevin.query.execute/point-lookup-projection)

(defn point-lookup-projection-shape
  "Read the parse-time decision, or recognize a query supplied directly by the
  parser."
  [parsed-q]
  (let [m     (meta parsed-q)
        shape (get m point-lookup-projection-key ::unprepared)]
    (if (or (identical? shape ::unprepared)
            (and shape
                 (not= parsed-q (::original m))))
      (or (get parsed-q point-lookup-projection-key)
          (point/recognize-projection parsed-q))
      shape)))

(defn- input-value [shape inputs]
  (cond
    (= :bound (:lookup shape)) inputs
    (contains? shape :literal) (:literal shape)
    :else (second inputs)))

(defn- input-count [shape]
  (or (:arity shape) (if (contains? shape :literal) 1 2)))

(defn eligible-projection [shape inputs]
  (when (= (input-count shape) (count inputs))
    (let [database (first inputs)]
      (when (and (db/db? database)
                 (db/native-tuples? database))
        (let [schema (db/-schema database)
              value  (input-value shape inputs)]
          (if (point/usable-schema? shape schema)
            (when (point/usable-input? shape schema value) shape)
            (projection/bounded-projection shape database schema inputs)))))))

(defn- point-projection-row
  [^objects tuple ^ints result-indexes]
  (let [width  (alength result-indexes)
        result (object-array width)]
    (dotimes [i width]
      (aset result i (aget tuple (aget result-indexes i))))
    (tuple->persistent-vector result)))

(defn- point-projection-result
  [{:keys [find-type batch lookup] :as shape} ^List tuples ^ints result-indexes]
  (let [size (.size tuples)]
    (case find-type
      :scalar
      (when (pos? size)
        (aget ^objects (.get tuples 0) (aget result-indexes 0)))

      :collection
      (if batch
        (mapv first (point-projection-result
                      (assoc shape :find-type :relation) tuples result-indexes))
        (let [col (aget result-indexes 0)]
          (mapv #(aget ^objects % col) tuples)))

      :tuple
      (when (pos? size)
        (point-projection-row (.get tuples 0) result-indexes))

      :relation
      (cond
        (zero? size) #{}
        ;; A fixed attribute and value have at most one datom per entity.
        (= lookup :value) (indexed-unique-result-set tuples)
        :else
        (let [result (sp/new-spillable-set nil {:initial-capacity size})]
          (dotimes [i size]
            (.cons ^IPersistentCollection result
                   (point-projection-row (.get tuples i) result-indexes)))
          result)))))

(defn- begin-point-lookup-projection-explain!
  []
  (when qe/*explain*
    (let [parsing-time (long (or (:parsing-time @qe/*explain*) 0))]
      (vswap! qe/*explain* assoc
              :building-time 0
              :planning-time (- (System/nanoTime)
                                (+ ^long qplan/*start-time* parsing-time))))))

(defn- point-lookup-projection-summary
  ([shape]
   (merge (select-keys shape [:lookup :comparison :batch :chain])
          (if (= :posting (:batch shape))
            {:posting (:identity shape) :input-rows (:rows shape)}
            (select-keys shape [:identity]))
          {:attributes (mapv :attr (:projections shape))
           :find-type  (:find-type shape)}))
  ([shape output-tuples]
   (assoc (point-lookup-projection-summary shape)
          :output-tuples output-tuples)))

(defn- explain-projection! [shape memo run? n]
  (when qe/*explain*
    (result-explain {:run? run? :graph {} :property-memo memo
                     :opt-clauses [] :late-clauses [] :access-plans []
                     :explain-actual-result-size n})
    (vswap! qe/*explain* assoc :point-lookup-projection
            (if run?
              (point-lookup-projection-summary shape n)
              (point-lookup-projection-summary shape)))))

(defn explain-point-lookup-projection-plan! [parsed shape]
  (when-let [memo (direct/choose parsed :point-lookup-projection shape)]
    (begin-point-lookup-projection-explain!)
    (explain-projection! shape memo false 0)))

(deftype ^:no-doc ProjectionLayout
  [schema attrs-v ^ints result-indexes scan read-tuple encode memo])

(defn- identity-eid [database shape value]
  ;; Layout binding proved uniqueness. The query already owns the reader.
  (when (some? value)
    (tx/lookup-ref-eid database (:identity shape) value)))

(defn- tuple-reader [schema shape fields ^ints indexes]
  (when (and (:identity shape)
             (= :tuple (:find-type shape))
             (nil? (:comparison shape)))
    (when-let [read-row (scan/prepare-scalar-row schema (mapv :attr fields))]
      ;; The batch layout reserves slot zero for the entity id.
      (let [order (when-not (= fields (:projections shape))
                    (int-array (map #(dec (long %)) indexes)))]
        (fn [^DB database value]
          (when-some [eid (identity-eid database shape value)]
            (let [lmdb (.-lmdb ^Store (.-store database))]
              (when-let [row (read-row lmdb eid)]
                (if order
                  (point-projection-row row order)
                  (tuple->persistent-vector row))))))))))

(defn- bind-projection [schema original memo encoded?]
  (case (:lookup original)
    :bound
    (let [[scan indexes] (bound/prepare schema original (direct/layout memo))]
      (ProjectionLayout. schema [] indexes scan nil nil memo))
    :value (ProjectionLayout. schema [] (int-array [0]) nil nil nil memo)
    (let [shape            (merge original (direct/layout memo))
          scan-projections (vec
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
          compare-fn       (built-ins/query-fns (:comparison shape))
          pred             (when-let [f compare-fn]
                             (let [bound (:bound shape)] #(f % bound)))
          opts             (cond-> {:skip? false} pred (assoc :pred pred))
          attrs-v          (mapv #(vector (:attr %) opts) scan-projections)
          read-tuple       (when-not encoded?
                             (tuple-reader schema shape scan-projections
                                           result-indexes))]
      (ProjectionLayout.
        schema attrs-v result-indexes
        (when-not read-tuple
          (storage/prepare-eav-scan-v-list schema attrs-v))
        read-tuple
        (when encoded?
          (storage/prepare-tuple-writer schema
                                        (mapv :attr (:projections shape))))
        memo))))

(defn- projection-layout [parsed shape schema encoded?]
  (when-let [memo (direct/choose parsed :point-lookup-projection shape)]
    (bind-projection schema shape memo encoded?)))

(defn- bounded-layout
  "Only the cardinality and price vary for a given shape and schema.
  Keep attrs-v nil so every call still checks admission and competes.
  Never publish the reader's evidence or winning memo."
  [parsed candidate ^ProjectionLayout layout ^AtomicReference state]
  (when-let [memo (direct/choose parsed :point-lookup-projection candidate)]
    (let [schema (.-schema layout)
          ^ProjectionLayout program
          (if (.-scan layout)
            layout
            (let [[scan indexes] (bound/prepare schema candidate
                                                (direct/layout memo))
                  bound (ProjectionLayout. schema nil indexes scan nil nil nil)]
              (.compareAndSet state layout bound)
              bound))]
      (if qe/*explain*
        (ProjectionLayout. schema nil (.-result-indexes program)
                           (.-scan program) nil nil memo)
        program))))

(defn- project-tuples
  [database shape lookup-value ^ProjectionLayout layout]
  (case (:lookup shape)
    :bound ((.-scan layout) database lookup-value)
    :value (db/-search-tuples database
                              [nil (point/key-attr shape) lookup-value])
    (when-some [eid (if (= :entity (:lookup shape))
                      (if (vector? lookup-value)
                        (db/entid database lookup-value)
                        lookup-value)
                      (identity-eid database shape lookup-value))]
      (let [input (doto (FastList.) (.add (inl/array eid)))]
        (db/-eav-scan-v-list
          database input 0 (.-attrs-v layout) (.-scan layout))))))

(defn- finish-projection [parsed-q shape rows ^ProjectionLayout layout]
  (let [result (if-let [m (:qreturn-map parsed-q)]
                 (tuples->return-map m rows)
                 rows)]
    (timeout/assert-time-left)
    (when qe/*explain*
      (explain-projection! shape (.-memo layout) true
                           (query-result-size parsed-q result))
      (vswap! qe/*explain* assoc :result result))
    result))

(def unsupported (Object.))

(defn- execute-projection
  [parsed-q shape database lookup-value ^ProjectionLayout layout]
  (timeout/assert-time-left)
  (begin-point-lookup-projection-explain!)
  (if-let [read-tuple (.-read-tuple layout)]
    (finish-projection parsed-q shape (read-tuple database lookup-value) layout)
    (let [rows (project-tuples database shape lookup-value layout)]
      (if (and (nil? rows)
               (or (= :bound (:lookup shape))
                   (and (= :entity (:lookup shape))
                        (vector? lookup-value))))
        unsupported
        (finish-projection
          parsed-q shape
          (point-projection-result shape (or rows (FastList.))
                                   (.-result-indexes layout))
          layout)))))

(defn prepared-executor
  "Compile the projection layout by schema identity. General or transaction
  overlay queries return unsupported so their ordinary planner can run.
  Encoded readers return a writer to run inside the query snapshot."
  ([parsed-q shape] (prepared-executor parsed-q shape false))
  ([parsed-q shape encoded?]
   (if (and shape
            (or (not encoded?)
                (and (:identity shape)
                     (not= :bound (:lookup shape))
                     (= :tuple (:find-type shape))
                     (nil? (:comparison shape))
                     (nil? (:qtimeout parsed-q)))))
     (let [state (AtomicReference.)
           arity (input-count shape)]
       (fn [inputs]
         (let [database (first inputs)]
           (if (and (= arity (count inputs))
                    (db/db? database)
                    (or (not encoded?)
                        (and (nil? timeout/*deadline*)
                             (not qe/*explain*)))
                    (db/native-tuples? database))
             (let [schema                     (db/-schema database)
                   value                      (input-value shape inputs)
                   ^ProjectionLayout previous (.get state)
                   ^ProjectionLayout layout
                   (if (and previous
                            (identical? schema (.-schema previous)))
                     previous
                     (let [layout
                           (or (when (point/usable-schema? shape schema)
                                 (projection-layout
                                   parsed-q shape schema encoded?))
                               (ProjectionLayout.
                                 schema nil nil nil nil nil nil))]
                       (.set state layout)
                       layout))]
               (cond
                 (nil? (.-attrs-v layout))
                 (or (when-let [candidate (projection/bounded-projection
                                            shape database schema inputs)]
                       (when-let [program (bounded-layout
                                            parsed-q candidate layout state)]
                         (execute-projection parsed-q candidate database
                                             inputs program)))
                     unsupported)
                 (not (point/usable-input? shape schema value))
                 unsupported
                 (not encoded?)
                 (execute-projection parsed-q shape database value layout)
                 (.-encode layout)
                 (let [lookup [(:identity shape) value]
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

(defn prepare-query
  "Ordinary and prepared calls share the same schema-checked reader.
  Retain the reader with the parsed query, never its inputs or results."
  [parsed-q]
  (let [shape (point/recognize-projection parsed-q)]
    (vary-meta parsed-q assoc point-lookup-projection-key shape
               ::original (when shape parsed-q)
               ::reader (when shape (prepared-executor parsed-q shape)))))

(defn reader [parsed-q]
  (let [m (meta parsed-q)]
    (if (and (contains? m ::reader)
             (or (nil? (::reader m)) (= parsed-q (::original m))))
      (::reader m)
      (when-let [shape (point-lookup-projection-shape parsed-q)]
        (prepared-executor parsed-q shape)))))
