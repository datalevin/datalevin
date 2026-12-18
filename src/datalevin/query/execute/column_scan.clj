;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.column-scan
  "Filter retained scalar columns and project only matching entities."
  (:require
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.parser :as parser]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.range :as ranges]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.resolve :as resolve]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.metadata :as metadata])
  (:import
   [datalevin.db DB]
   [datalevin.parser BindScalar Constant DefaultSrc FindColl FindRel
    Pattern PlainSymbol Predicate SrcVar Variable]
   [datalevin.storage Store]))

(def ^:dynamic *enabled?* true)

(def ^:private value-types
  #{:db.type/long :db.type/double :db.type/float :db.type/string
    :db.type/keyword :db.type/symbol :db.type/boolean :db.type/instant
    :db.type/uuid :db.type/ref})

(defn scan-field [schema pattern]
  (let [[entity attr value :as terms] (:pattern pattern)
        source                        (:source pattern)]
    (when (and (= 3 (count terms))
               (or (instance? DefaultSrc source) (= '$ (:symbol source)))
               (instance? Variable entity)
               (instance? Variable value)
               (instance? Constant attr)
               (keyword? (:value attr)))
      (let [attribute (:value attr)
            spec      (get schema attribute)]
        (when (and (value-types (:db/valueType spec))
                   (not= :db.cardinality/many (:db/cardinality spec))
                   (not (:db/noindex spec))
                   (integer? (:db/aid spec)))
          {:entity (:symbol entity) :attr attribute :aid (:db/aid spec)
           :variable (:symbol value)})))))

(defn comparison
  "Translate a supported variable-to-literal comparison into a block test."
  [slot types clause]
  (let [op             (get-in clause [:fn :symbol])
        [x y :as args] (:args clause)
        v              (:symbol x)
        literal        (:value y)]
    (when (and (instance? Predicate clause)
               (instance? PlainSymbol (:fn clause))
               (#{'< '<= '> '>=} op)
               (= 2 (count args))
               (instance? Variable x)
               (instance? Constant y))
      (when-some [index (slot v)]
        (when-some [bound
                    (case (types v)
                      :long   (when (int? literal) (long literal))
                      :double (when (or (double? literal) (int? literal))
                                (double literal))
                      :string (when (string? literal) literal)
                      nil)]
          {:op :select :slot index :comparison op :bound bound})))))

(defn- range-size
  "Combine both ends before pricing an indexed range. The counted AVE
  range includes its endpoints, so subtract any excluded values."
  [database attr tests]
  (let [interval #(ranges/constant-predicate-ranges
                    (:comparison %) '?v (:bound %) true)
        bounds   (apply ranges/intersect-ranges (map interval tests))]
    (if bounds
      (let [total (cost/fast-clause-count database nil
                                          {:attr attr :range bounds}
                                          Long/MAX_VALUE)]
        (reduce (fn [^long n [edge v]]
                  (if (= :open edge)
                    (- n (long (i/av-size (:store database) attr v)))
                    n))
                total (first bounds)))
      0)))

(defn broad? [database {:keys [entity? attrs filters]} rows]
  (let [fields (if entity? (cons nil attrs) attrs)]
    (every? (fn [[pos tests]]
              (let [visits (range-size database (nth fields pos) tests)]
                (cols/broad-scan? rows visits)))
            (group-by :slot filters))))

(defn filters
  "A terminal scan must prove every predicate. A compiled row program
  can recheck survivors, so it can prefilter a total prefix. Check cheap
  dictionary codes first and leave single-column scans alone."
  [slot types clauses terminal?]
  (let [tests (->> clauses
                   (map #(comparison slot types %))
                   (take-while some?)
                   vec)]
    (when (and (or (not terminal?) (= (count clauses) (count tests)))
               (< 1 (count (set (map :slot tests)))))
      (let [ordered (vec (sort-by #(if (string? (:bound %)) 0 1) tests))]
        (if terminal? ordered (pipeline/block-filters identity ordered))))))

(defn scalar-input
  "Recognize one row per entity with distinct scalar fields. Consumers
  must prove uniqueness of the projected result and check all clauses."
  [{:keys [qfind qwhere]} schema]
  (let [fields (mapv #(scan-field schema %)
                     (filter #(instance? Pattern %) qwhere))
        entity (:entity (first fields))
        attrs  (mapv :attr fields)
        vars   (into [entity] (map :variable fields))
        output (mapv :symbol (parser/find-elements qfind))]
    (when (and (<= 2 (count fields) 32)
               (every? some? fields)
               (every? #(= entity (:entity %)) fields)
               (apply distinct? attrs)
               (apply distinct? vars)
               (every? #(instance? Variable %) (parser/find-elements qfind))
               (every? (set vars) output)
               (or (resolve/server-safe-resolver?)
                   (not-any? #(some? (resolve/resolve-sym %)) vars)))
      (let [kinds {:db.type/long :long :db.type/double :double
                   :db.type/string :string}
            types (zipmap (rest vars)
                          (map #(kinds (:db/valueType (schema %))) attrs))]
        {:attrs attrs :entity entity :vars vars :types types :output output
         :clauses (remove #(instance? Pattern %) qwhere)}))))

(defn- projection
  [{:keys [qfind] :as parsed} schema]
  (when-let [{:keys [attrs entity vars types output clauses]}
             (scalar-input parsed schema)]
    (when (some #{entity} output)
      (let [positions (zipmap vars (range))]
        (when-let [tests (filters positions types clauses true)]
          (let [sink {:op :project :outputs (mapv positions output)
                      :format (if (instance? FindRel qfind) :tuples :entities)}]
            (when-let [ir (ir/terminal-plan schema attrs true tests nil sink)]
              {:attrs attrs :physical-ir ir :symbols output
               :slot-vars vars})))))))

(defn plan
  "Use the conventional anchor estimate to keep selective index plans.
  Require entity identity so every selected row is a distinct result."
  [{:keys [parsed-q sources rels rules access-plans prepare-call plan]}]
  (let [{:keys [qfind qin qwith qorder qoffset qlimit qhaving qreturn-map]}
        parsed-q
        database (get sources '$)]
    (when (and *enabled?*
               (or (instance? FindColl qfind) (instance? FindRel qfind))
               (instance? DB database)
               (instance? Store (.-store ^DB database))
               (seq (:entries @(.-column-pool ^Store (:store database))))
               (= 1 (count sources) (count qin))
               (instance? BindScalar (first qin))
               (instance? SrcVar (:variable (first qin)))
               (empty? rels)
               (empty? rules)
               (empty? access-plans)
               (not (or prepare-call qreturn-map qlimit qoffset))
               (empty? qorder)
               (empty? qwith)
               (empty? qhaving)
               (not (db/pending-tx-cache? database)))
      (let [^Store store (:store database)
            lmdb         (.-lmdb store)
            anchor       (some #(first (:steps %)) (ffirst (vals plan)))
            estimate     (:mcount anchor)
            pool         (.-column-pool store)]
        (when (and (number? estimate)
                   (pos? (double estimate))
                   (some #(and (not (:lookup? %))
                               (= (:rows %) (:total %))
                               (contains? (:slots %) (:attr anchor))
                               (cols/broad-scan? (:rows %) estimate))
                         (:entries @pool))
                   (not (lmdb/writing? lmdb)))
          (let [{:keys [schema revision]} (i/schema-snapshot store)]
            (when-let [{:keys [attrs physical-ir] :as choice}
                       (projection parsed-q schema)]
              (when (and (some #{(:attr anchor)} attrs)
                         (columns/available? pool lmdb attrs 1.0))
                (assoc choice :store store :revision revision
                       :summary {:operator :column-scan :attributes attrs
                                 :physical-ir physical-ir
                                 :filters (count (:operators physical-ir))
                                 :estimated-input estimate})))))))))

(defn execute
  [{:keys [^Store store attrs revision physical-ir summary]}]
  (let [lmdb (.-lmdb store)]
    (columns/with-input
      (.-column-pool store) store lmdb attrs true
      (fn [parts slots rows snapshot]
        (when (and (cols/broad-scan? rows (:estimated-input summary))
                   (= revision (metadata/schema-revision lmdb)))
          (when-let [{:keys [filters projection]}
                     (pipeline/prepare physical-ir slots parts)]
            (columns/project lmdb snapshot parts slots filters projection)))))))
