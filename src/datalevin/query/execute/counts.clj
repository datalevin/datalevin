;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.counts
  "Count scalar keys directly from AVE or a complete retained projection."
  (:require
   [datalevin.constants :as c]
   [datalevin.datom :as d]
   [datalevin.db :as db]
   [datalevin.index :as idx]
   [datalevin.interface :as i]
   [datalevin.parser :as dp]
   [datalevin.query.execute.column-join :as join]
   [datalevin.query.execute.column-scan :as scan]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.index-ir :as index]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.resolve :as resolve]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.metadata :as metadata])
  (:import
   [datalevin.bits Retrieved]
   [datalevin.cpp ColumnCounts]
   [datalevin.db DB]
   [datalevin.parser Aggregate BindScalar FindRel FindScalar Pattern
    PlainSymbol SrcVar Variable]
   [datalevin.storage Store]
   [java.util ArrayList]))

(def ^:dynamic *enabled?* true)

(def ^:dynamic *max-entries*
  "Bound the sum of worker-local group or distinct entries across a query."
  2097152)

(def ^:private kinds
  {:db.type/long :long :db.type/ref :ref :db.type/string :string})

(defn- shape
  "A row count must retain entity identity. A distinct count can discard
  duplicate contributions only within its group. Admit exact domains."
  [{:keys [qfind qwhere]} elements schema]
  (let [fields   (mapv #(scan/scan-field schema %)
                       (filter #(instance? Pattern %) qwhere))
        attrs    (mapv :attr fields)
        entity   (:entity (first fields))
        vars     (mapv :variable fields)
        slots    (zipmap vars (range))
        types    (zipmap vars (map #(kinds (:db/valueType (schema %))) attrs))
        agg      (peek elements)
        target   (get-in agg [:args 0 :symbol])
        groups   (mapv :symbol (butlast elements))
        distinct (when (= 'count-distinct (get-in agg [:fn :symbol]))
                   (slots target))
        clauses  (remove #(instance? Pattern %) qwhere)]
    (when (and (<= 1 (count fields) 32)
               (every? some? fields)
               (every? #(= entity (:entity %)) fields)
               (apply distinct? attrs)
               (apply distinct? entity vars)
               (every? #(instance? Variable %) (butlast elements))
               (apply distinct? target groups)
               (or (instance? FindScalar qfind)
                   (instance? FindRel qfind))
               (or (seq groups) distinct)
               (or (every? #(= :string (types %)) groups)
                   (and (= 1 (count groups))
                        (#{:long :ref} (types (first groups)))
                        (nil? distinct)))
               (or (= target entity)
                   (and distinct
                        (types target)))
               (or (resolve/server-safe-resolver?)
                   (not-any? #(some? (resolve/resolve-sym %))
                             (cons entity vars))))
      (let [tests (mapv #(scan/comparison slots types %) clauses)]
        (when (every? some? tests)
          {:attrs attrs :entity entity :slot-vars vars
           :groups (mapv slots groups) :distinct distinct
           :tests tests})))))

(defn- access
  "For few groups, seek once per AVE key. A wide domain can cost more
  seeks than a single scan of warm columns. Fixed-width distinct keys
  need only one range count."
  [database schema {:keys [attrs groups tests]} estimate]
  (let [store ^Store (:store database)
        attr (first attrs)
        pool (.-column-pool store)]
    (cond
      (and (= 1 (count attrs))
           (empty? tests)
           (or (and (empty? groups)
                    (not= :db.type/string (:db/valueType (schema attr))))
               (when-some [keys (evidence/distinct-values
                                  database attr :grouped-count)]
                 (<= (long keys) (min 4096 (quot (long estimate) 256))))))
      :ave

      (and (columns/available? pool (.-lmdb store) attrs 1.0)
           (some #(and (every? (:slots %) attrs)
                       (cols/broad-scan? (:rows %) estimate))
                 (:entries @pool)))
      :columns)))

(defn- count-program
  [schema {:keys [attrs groups distinct tests]} path]
  (let [keys    (mapv #(vector :key %) groups)
        agg     (if distinct [:count-distinct distinct] [:count])
        sink    {:op :group-aggregate :outputs (conj keys agg)}]
    (if (= path :ave)
      (index/counts schema (first attrs) sink)
      (ir/terminal-plan schema attrs false tests nil sink))))

(defn- scalar-plan [database schema parsed elements estimate]
  (let [store ^Store (:store database)]
    (when-let [p (shape parsed (vec elements) schema)]
      (when-let [path (access database schema p estimate)]
        (let [snapshot (i/schema-snapshot store)
              base     {:database database :schema schema
                        :revision (:revision snapshot) :attrs (:attrs p)
                        :entity (:entity p) :slot-vars (:slot-vars p)
                        :summary {:operator :counts :access path
                                  :attributes (:attrs p)
                                  :estimated-input estimate}}]
          (when (= schema (:schema snapshot))
            (when-let [physical (count-program schema p path)]
              (let [report {:physical-ir physical}]
                (assoc base :physical-ir physical
                       :summary (merge (:summary base)
                                       (if (= path :ave)
                                         report {:columnar report})))))))))))

(defn plan
  [{:keys [sources parsed-q rules rels access-plans plan prepare-call]}]
  (let [{:keys [qfind qin qwith]} parsed-q
        database (get sources '$)
        elements (dp/find-elements qfind)
        agg      (last elements)]
    (when (and *enabled?*
               (instance? Aggregate agg)
               (instance? PlainSymbol (:fn agg))
               (#{'count 'count-distinct} (get-in agg [:fn :symbol]))
               (= 1 (count (:args agg)))
               (instance? Variable (first (:args agg)))
               (<= (count elements) 3)
               (instance? DB database)
               (= 1 (count sources) (count qin))
               (instance? BindScalar (first qin))
               (instance? SrcVar (:variable (first qin)))
               (empty? qwith)
               (empty? rules)
               (empty? rels)
               (empty? access-plans)
               (nil? prepare-call)
               (not (db/pending-tx-cache? database)))
      (when (db/standalone-local-kv database)
        (let [anchor   (some #(first (:steps %)) (ffirst (vals plan)))
              estimate (:mcount anchor)
              schema   (db/-schema database)]
          (or (when (instance? FindRel qfind)
                (join/count-plan database schema parsed-q elements
                                 *max-entries*))
              (when (and (number? estimate)
                         (<= 4096 (double estimate)))
                (scalar-plan database schema parsed-q elements estimate))))))))

(defn- projected
  [^Store store lmdb {:keys [attrs revision summary physical-ir]}]
  (columns/with-input
    (.-column-pool store) store lmdb attrs false
    (fn [parts slots n snapshot]
      (when (and (= revision (metadata/schema-revision lmdb))
                 (cols/broad-scan? n (:estimated-input summary)))
        (when-let [{:keys [first-key second-key distinct filters report]}
                   (pipeline/prepare physical-ir slots parts)]
          (let [limit (quot (long *max-entries*) (count parts))
                read! #(ColumnCounts/scan
                         % slots first-key second-key distinct limit filters
                         parallel/check!)
                local (parallel/map-read lmdb snapshot read! parts)]
            (when (every? some? local)
              (let [rows (ColumnCounts/finish local parallel/check!)
                    hits (map #(.matched ^ColumnCounts %) local)]
                {:rows (mapv vec rows) :group-count (count rows)
                 :input-tuples (reduce + hits) :partitions (count local)
                 :columnar (assoc report :mode :reuse :rows n)}))))))))

(defn- small-keys
  "A giant AVE key contains a datom ID. Two keys can denote the same
  string, so abandon the shortcut before returning any counts."
  [lmdb schema attr]
  (let [bound  #(idx/datom->indexable lmdb schema (d/datom %1 attr nil) %2)
        bounds [:closed (bound c/e0 false) (bound c/emax true)]
        keys   (ArrayList.)
        valid? (volatile! true)]
    (i/visit-key-range lmdb c/ave
      (fn [^Retrieved k]
        (parallel/check!)
        (if (and (= c/normal (.-g k))
                 (< (.size keys) 4096))
          (.add keys (.-v k))
          (do (vreset! valid? false) :datalevin/terminate-visit)))
      bounds :avg false)
    (when @valid? keys)))

(defn- indexed
  [store lmdb {:keys [physical-ir revision schema]}]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (when (= revision (metadata/schema-revision lmdb))
        (when-let [{:keys [attribute type kernel]}
                   (pipeline/prepare-index physical-ir schema)]
          (let [distinct (= :distinct-keys kernel)
                fixed?   (and distinct
                              (not= :string type))
                keys     (when-not fixed? (small-keys lmdb schema attribute))]
            (when (or fixed? keys)
              (let [n    (long (i/a-size store attribute))
                    rows (cond
                           (zero? n) []
                           fixed? [[(i/cardinality store attribute)]]
                           distinct [[(long (count keys))]]
                           :else (mapv (fn [k]
                                         (parallel/check!)
                                         [k (i/av-size store attribute k)])
                                       keys))]
                {:rows rows :group-count (count rows) :input-tuples n})))))
      (finally (i/return-rtx lmdb rtx)))))

(defn execute
  [context {:keys [database summary] :as plan}]
  (when-not (db/pending-tx-cache? database)
    (when-let [lmdb (db/standalone-local-kv database)]
      (let [store (:store database)]
        (when-let [result (case (:access summary)
                            :ave (indexed store lmdb plan)
                            :column-join (join/count-rows plan)
                            :columns (projected store lmdb plan))]
          (assoc context :rels [] :late-clauses []
                 :fused-aggregation result
                 :fused-aggregation-plan
                 (merge summary (dissoc result :rows))))))))
