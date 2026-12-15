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
  "Join a projected fact scan to a unique scalar lookup path."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.parser :as dp]
   [datalevin.query.execute.column-scan :as scan]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.resolve :as resolve]
   [datalevin.storage.columns :as columns])
  (:import
   [datalevin.cpp ColumnFilter ColumnLookupJoin]
   [datalevin.parser Pattern Variable]
   [datalevin.storage Store]
   [java.util List]))

(def ^:dynamic *enabled?* true)
(def ^:dynamic *min-rows* 65536)
(def ^:private max-build 1048576)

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
             :vars (conj (into [root] names) (:payload join))
             :types (zipmap names
                            (map #(kinds (:db/valueType (schema %))) attrs))
             :clauses (remove #(instance? Pattern %) qwhere)
             :output (mapv :symbol (dp/find-elements qfind))}))))))

(defn worthwhile?
  "Keep small or selective scans and large build relations on index plans."
  [database {:keys [path limit]} rows]
  (and (<= *min-rows* rows)
       (<= 1 (i/a-size (:store database) (first path))
           (min limit (quot rows (max 2 (count path)))))))

(defn build
  "Read the smaller input without holding onto cached row containers.
  Recheck the native snapshot after the last lookup before probing."
  [database version {:keys [path limit]}]
  (parallel/check!)
  (let [store ^Store (:store database)
        lmdb  (.-lmdb store)
        full  [[[:closed c/v0] [:closed c/vmax]]]
        out   ^List (i/ave-tuples-list store (first path) full nil true)]
    (when (<= (.size out) limit)
      (let [rows (reduce (fn [rows [idx attr]]
                           (parallel/check!)
                           (db/-eav-scan-v-list database rows idx
                                               [[attr {:skip? false}]]))
                         out (rest (map-indexed vector path)))
            rtx  (i/get-rtx lmdb)]
        (try
          (when (= version (parallel/snapshot-id rtx))
            (ColumnLookupJoin/build rows 0 (count path) limit
                                    parallel/check!))
          (finally (i/return-rtx lmdb rtx)))))))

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
            (let [join   (update join :limit min limit)
                  choice (assoc plan :database database :schema schema
                                :join join
                                :key (slots (:key join))
                                :filters (into-array ColumnFilter tests))]
              (columns/with-input
                pool store (.-lmdb store) attrs false
                (fn [_ _ rows _]
                  (when (and (worthwhile? database join rows)
                             (scan/broad? database choice rows))
                    (assoc choice :summary
                           {:operator :counts :access :column-join
                            :attributes attrs :build-path (:path join)
                            :estimated-input rows})))))))))))

(defn count-rows
  [{:keys [database attrs schema join filters key]}]
  (let [store ^Store (:store database)]
    (columns/with-input
      (.-column-pool store) store (.-lmdb store) attrs false
      (fn [parts ^ints slots rows version]
        (when (and (worthwhile? database join rows)
                   (= schema (:schema (i/schema-snapshot store))))
          (when-let [^ColumnLookupJoin lookup
                     (build database version join)]
            (let [result (.count lookup parts slots (aget slots (int key))
                                 filters parallel/check!)]
              {:rows (mapv vec result) :group-count (count result)
               :input-tuples (.matches lookup)
               :columnar {:mode :reuse :rows rows}})))))))
