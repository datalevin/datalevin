;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.column-join
  "Join a projected fact scan to a unique path or a numeric relation."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.parser :as dp]
   [datalevin.query.execute.column-scan :as scan]
   [datalevin.query.execute.pipeline :as pipeline]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.column-access :as access]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.optimizer.parallel :as workers]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.runtime :as runtime]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.query.view :as view]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.resolve :as resolve]
   [datalevin.storage.columns :as columns]
   [datalevin.storage.scan :as storage])
  (:import
   [datalevin.cpp ColumnBuild ColumnExpansion ColumnInput
    ColumnLookupJoin]
   [datalevin.parser Pattern Variable]
   [datalevin.storage Store]
   [java.util List]))

(def ^:dynamic *enabled?* true)
(def ^:dynamic *min-rows* 65536)
(def ^:dynamic *build-sources*
  "Restrict direct inputs for differential tests. Tuples remain available."
  #{:columns :ave})
(def ^:private ^:const max-build 1048576)

(defn- path
  "Exactly one reference leaves the fact. Each owner supplies a single
  scalar field, possibly another reference. Reject cycles and unused nodes."
  [nodes root schema]
  (let [ref? #(= :db.type/ref (:db/valueType (schema (:attr %))))
        [link & more] (filter #(nodes (:variable %)) (nodes root))]
    (when (and link
               (nil? more)
               (ref? link))
      (loop [pending (dissoc nodes root)
             key     (:variable link)
             attrs   []]
        (let [[field & others] (pending key)
              attr             (:attr field)
              v                (:variable field)]
          (when (and field
                     (nil? others))
            (if (nodes v)
              (when (ref? field)
                (recur (dissoc pending key) v (conj attrs attr)))
              (when (and (= 1 (count pending))
                         (or (ref? field)
                             (= :db.type/long (:db/valueType (schema attr)))))
                {:key (:variable link) :path (conj attrs attr) :limit max-build
                 :payload v}))))))))

(defn input
  "Prove at most one output per fact, independent of clause order."
  [{:keys [qwhere qfind]} schema]
  (when *enabled?*
    (let [fields (mapv #(scan/scan-field schema %)
                       (filter #(instance? Pattern %) qwhere))
          nodes  (group-by :entity fields)
          vars   (mapv :variable fields)
          roots  (remove (set vars) (keys nodes))
          root   (first roots)
          facts  (nodes root)
          attrs  (mapv :attr facts)]
      (when (and (<= 2 (count fields) 32)
                 (< 1 (count nodes))
                 (every? some? fields)
                 (= 1 (count roots))
                 (apply distinct? vars)
                 (apply distinct? attrs)
                 (or (resolve/server-safe-resolver?)
                     (not-any? #(some? (resolve/resolve-sym %))
                               (cons root vars))))
        (when-let [join (path nodes root schema)]
          (let [names (mapv :variable facts)
                kinds {:db.type/long :long :db.type/double :double
                       :db.type/string :string}]
            {:attrs attrs :entity root :join join
             :pattern-vars (set vars)
             :vars (conj (into [root] names) (:payload join))
             :types (zipmap names
                            (map #(kinds (:db/valueType (schema %))) attrs))
             :clauses (remove #(instance? Pattern %) qwhere)
             :output (mapv :symbol (dp/find-elements qfind))}))))))

(defn- expansion
  [schema clauses shared facts build]
  (let [kind    (fn [field]
                  (case (:db/valueType (schema (:attr field)))
                    (:db.type/long :db.type/ref) :long
                    :db.type/double :double
                    :db.type/string :string
                    nil))
        key?    #(= shared (:variable %))
        key     (first (filter key? build))
        payload (sort-by :aid (remove key? build))
        entity  (:entity (first facts))
        other   (:entity key)
        outputs (into [[other :long]]
                      (map (juxt :variable kind)) payload)
        vars    (into (into [entity] (map :variable facts)) (map first outputs))
        path    (into [(:attr key)] (map :attr payload))]
    (when (and (= :long (kind key) (kind (first (filter key? facts))))
               (every? #(#{:long :double} (second %)) outputs)
               (apply distinct? vars)
               (or (resolve/server-safe-resolver?)
                   (not-any? #(some? (resolve/resolve-sym %)) vars)))
      {:entity entity :vars vars :pattern-vars (set vars)
       :attrs (mapv :attr facts) :clauses clauses
       :types (into (into {} (map (juxt :variable kind)) facts) outputs)
       :join {:multi? true :key shared :path path :outputs outputs
              :limit (min max-build (quot 4194304 (count outputs)))}})))

(defn expansions
  "Two scalar relations sharing exactly one value. Retaining both entity
  IDs proves every matching pair survives Datalog tuple deduplication."
  [{:keys [qwhere] :as parsed} schema]
  (let [fields (mapv #(scan/scan-field schema %)
                     (filter #(instance? Pattern %) qwhere))
        nodes  (group-by :entity fields)
        keep?  (req/basis parsed)]
    (when (and (<= 2 (count fields) 32)
               (= 2 (count nodes))
               (every? some? fields)
               (every? keep? (keys nodes))
               (not-any? nodes (map :variable fields))
               (every? #(and (apply distinct? (map :attr %))
                             (apply distinct? (map :variable %)))
                       (vals nodes)))
      (let [[a b]   (vals nodes)
            common  (filter (set (map :variable a)) (map :variable b))
            clauses (remove #(instance? Pattern %) qwhere)]
        (when (= 1 (count common))
          (keep (fn [[facts build]]
                  (expansion schema clauses (first common) facts build))
                [[a b] [b a]]))))))

(defn worthwhile?
  "Keep small or selective scans and large build relations on index plans."
  [database build ^long rows]
  (and (<= (long *min-rows*) rows)
       (access/worthwhile? database build rows)))

(defn- build-rows [database path rows many?]
  (cond
    (= 1 (count path)) rows
    many?
    (db/-eav-scan-v-list database rows 0
                         (mapv #(vector % {:skip? false}) (rest path)))
    :else
    (reduce (fn [rows [idx attr]]
              (parallel/check!)
              (db/-eav-scan-v-list database rows idx [[attr {:skip? false}]]))
            rows (rest (map-indexed vector path)))))

(defn- tuple-build
  "Read the smaller input without holding onto cached row containers.
  Recheck the native snapshot after the last lookup before probing."
  [database version {:keys [path limit op columns]}]
  (parallel/check!)
  (let [store ^Store (:store database)
        lmdb  (.-lmdb store)
        full  [[[:closed c/v0] [:closed c/vmax]]]
        out   ^List (i/ave-tuples-list store (first path) full nil true)]
    (when (<= (.size out) (long limit))
      (let [many? (#{:multi-hash-build :frequency-hash-build} op)
            rows  (build-rows database path out many?)]
        (lmdb/with-read-txn [rtx lmdb :reader]
          (when (snapshot/matches? rtx version)
            (case op
              :frequency-hash-build
              (ColumnLookupJoin/frequencies rows limit parallel/check!)
              :multi-hash-build
              (let [kinds {:long ColumnInput/LONG :double ColumnInput/DOUBLE}
                    types (int-array (map (comp kinds :type) columns))]
                (ColumnExpansion/build rows types limit parallel/check!))
              (ColumnLookupJoin/build rows 0 (count path) limit
                                      parallel/check!))))))))

(defn- with-numeric-input
  "Keep borrowed blocks leased through the last probe. Index builds use
  only invocation-local storage and verify the snapshot after reading."
  [^Store store version schema attrs sizes entity? limit consume]
  (let [lmdb   (.-lmdb store)
        pool   (.-column-pool store)
        types  (columns/layout schema attrs nil true)
        n      (long (first sizes))]
    (when (and types
               (<= n (long limit)))
      (or
        (when (*build-sources* :columns)
          (columns/with-input
            pool store lmdb attrs entity?
            (fn [parts slots _ snapshot]
              (when (= snapshot version)
                (let [src (if entity?
                            slots
                            (int-array (cons ColumnInput/ENTITY slots)))]
                  (when-let [input (ColumnBuild/borrow
                                     parts src types limit parallel/check!)]
                    (consume input :columns)))))))
        ;; Prefer indexed entity lookups over scanning a much wider payload.
        (when (*build-sources* :ave)
          (let [jobs (workers/participants n workers/*scan-rows-per-worker*)]
            (when (runtime/numeric-scan? sizes)
              (when-let [input (storage/numeric-build
                                 lmdb version (mapv schema attrs)
                                 types sizes jobs)]
                (lmdb/with-read-txn [rtx lmdb :reader]
                  (when (snapshot/matches? rtx version)
                    (consume input :ave)))))))))))

(defn- direct-build
  [database version schema {:keys [path limit op entity?] :as join} consume]
  (when-let [sizes (access/direct-sizes database join)]
    (let [store (:store database)]
      (if (#{:multi-hash-build :frequency-hash-build} op)
        (with-numeric-input
          store version schema path sizes entity? limit
          (fn [^ColumnBuild input mode]
            (consume (if (= op :multi-hash-build)
                       (.expand input parallel/check!)
                       (.lookup input nil true parallel/check!))
                     mode)))
        (loop [idx    (dec (count path))
               suffix nil
               source nil]
          (if (neg? idx)
            (consume suffix source)
            (when-let [[index mode]
                       (with-numeric-input
                         store version schema [(nth path idx)] [(nth sizes idx)]
                         true limit
                         (fn [^ColumnBuild input mode]
                           (when-let [table (.lookup input suffix false
                                                     parallel/check!)]
                             [table mode])))]
              (recur (dec idx) index
                     (if (or (nil? source) (= source mode)) mode :mixed)))))))))

(defn with-hash
  "Consume the hash within the lease, including any borrowed payloads.
  A declined consumer must not retry a different build after probing."
  [database version schema join consume]
  (let [run (fn [lookup mode]
              (allowance/record! :column-build mode)
              (let [result (consume lookup mode)]
                (parallel/check!)
                [result]))]
    (first (or (when (seq *build-sources*)
                 (direct-build database version schema join run))
               (when-let [lookup (tuple-build database version join)]
                 (run lookup :tuples))))))

(defn count-plan
  [database schema parsed elements limit]
  (let [[group agg] elements
        store       ^Store (:store database)
        pool        (.-column-pool store)]
    (when (and *enabled?*
               (next (:qwhere parsed))
               (= 2 (count elements))
               (instance? Variable group)
               (= 'count (get-in agg [:fn :symbol]))
               (seq (:entries @pool)))
      (when-let [{:keys [attrs vars entity types clauses join] :as plan}
                 (input parsed schema)]
        (let [target (get-in agg [:args 0 :symbol])
              slots  (zipmap (rest vars) (range))
              tests  (mapv #(scan/comparison slots types %) clauses)]
          (when (and (= entity target)
                     (= (:payload join) (:symbol group))
                     (every? some? tests))
            (let [build (assoc join :slot (slots (:key join))
                               :limit (min (long (:limit join)) (long limit)))
                  sink  {:op :group-aggregate
                         :outputs [[:key (slots (:payload join))] [:count]]}]
              (columns/with-input
                pool store (.-lmdb store) attrs false
                (fn [_ _ rows _]
                  (when (and (worthwhile? database build rows)
                             (cost/broad-column-scan?
                               database (assoc plan :filters tests) rows))
                    (when-let [physical (ir/terminal-plan schema attrs false
                                                          tests build sink)]
                      (when-let [stamp (view/bind-schema store schema)]
                        {:database database :schema schema :stamp stamp
                         :physical-ir physical
                         :entity entity :slot-vars (vec (rest vars))
                         :summary {:operator :counts :access :column-join
                                   :attributes attrs :build-path (:path join)
                                   :columnar {:physical-ir physical}
                                   :estimated-input rows}}))))))))))))

(defn with-build
  "Bind the probe and the hash build on a single leased snapshot."
  [{:keys [database schema stamp physical-ir build-entity?]} consume]
  (let [store ^Store (:store database)
        attrs (mapv :attribute (get-in physical-ir [:input :columns]))
        probe (some :build (:operators physical-ir))
        join  (assoc probe :entity? build-entity?)]
    (columns/with-input
      (.-column-pool store) store (.-lmdb store) attrs false
      (fn [parts slots rows version]
        (when (and (worthwhile? database join rows)
                   (view/current? stamp (.-lmdb store)))
          (when-let [kernel (pipeline/prepare physical-ir slots parts)]
            (with-hash database version schema join
              (fn [lookup mode] (consume kernel lookup parts rows mode)))))))))

(defn count-rows [plan]
  (with-build plan
    (fn [{:keys [filters key-slot sources report]}
         ^ColumnLookupJoin lookup parts rows mode]
      (let [result (.count lookup parts sources key-slot
                           filters parallel/check!)]
        {:rows (mapv vec result) :group-count (count result)
         :input-tuples (.matches lookup)
         :columnar (assoc report :mode :reuse :rows rows
                          :build-source mode)}))))
