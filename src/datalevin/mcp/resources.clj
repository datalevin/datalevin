;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.mcp.resources
  "Manage session resource IDs, underlying JSON API handles, and write admission."
  (:require
   [clojure.string :as str]
   [datalevin.json-api.shared :as shared]
   [datalevin.mcp.arguments :as arg]
   [datalevin.util :refer [raise]])
  (:import [java.util UUID]))

(defn- gen-id
  [prefix]
  (str prefix "-" (UUID/randomUUID)))

(defn- remote-target?
  [target]
  (and (string? target)
       (str/starts-with? target "dtlv://")))

(defn- require-open-target
  [arguments]
  (let [dir? (contains? arguments "dir")
        uri? (contains? arguments "uri")]
    (when (= dir? uri?)
      (raise "Exactly one of dir or uri must be provided."
                      {:code :invalid-params
                       :field "dir|uri"}))
    (let [target (arg/require-string (get arguments (if dir? "dir" "uri"))
                                 (if dir? "dir" "uri"))]
      {:target target
       :remote (remote-target? target)})))

(defn- merge-open-opts
  [arguments]
  (let [opts        (when (contains? arguments "opts")
                      (arg/decode-datavalue
                        (arg/require-map (get arguments "opts") "opts")))
        client-opts (when (contains? arguments "clientOpts")
                      (arg/decode-datavalue
                        (arg/require-map (get arguments "clientOpts")
                                     "clientOpts")))]
    (cond
      (and opts client-opts) (assoc opts :client-opts client-opts)
      client-opts            {:client-opts client-opts}
      opts                   opts
      :else                  nil)))

(defn require-write-enabled!
  [state]
  (when-not (:allow-writes? @state)
    (raise "Write tools are disabled for this MCP session."
                    {:code :writes-disabled})))

(defn- database-entry
  [state database-id]
  (or (get-in @state [:databases database-id])
      (raise (str "Unknown database: " database-id)
             {:code     :unknown-database
              :database database-id})))

(defn database-handle
  [state database-id]
  (:conn-handle (database-entry state database-id)))

(defn- register-database!
  [state conn-handle args]
  (if-let [database-id (get-in @state [:database-by-handle conn-handle])]
    database-id
    (let [database-id (gen-id "database")
          entry       {"database" database-id
                       "dir"      (get args "dir")}]
      (swap! state
             (fn [current]
               (-> current
                   (assoc-in [:databases database-id]
                             (assoc entry :conn-handle conn-handle))
                   (assoc-in [:database-by-handle conn-handle] database-id))))
      database-id)))

(defn- kv-entry
  [state kv-id]
  (or (get-in @state [:kvs kv-id])
      (raise (str "Unknown kv store: " kv-id)
             {:code :unknown-kv
              :kv   kv-id})))

(defn kv-handle
  [state kv-id]
  (:kv-handle (kv-entry state kv-id)))

(defn- register-kv!
  [state kv-handle args]
  (if-let [kv-id (get-in @state [:kv-by-handle kv-handle])]
    kv-id
    (let [kv-id (gen-id "kv")
          entry {"kv"  kv-id
                 "dir" (get args "dir")}]
      (swap! state
             (fn [current]
               (-> current
                   (assoc-in [:kvs kv-id] (assoc entry :kv-handle kv-handle))
                   (assoc-in [:kv-by-handle kv-handle] kv-id))))
      kv-id)))

(defn- search-index-entry
  [state search-index-id]
  (or (get-in @state [:search-indexes search-index-id])
      (raise (str "Unknown search index: " search-index-id)
             {:code         :unknown-search-index
              :search-index search-index-id})))

(defn search-index-handle
  [state search-index-id]
  (:search-handle (search-index-entry state search-index-id)))

(defn- register-search-index!
  [state search-handle kv-id]
  (if-let [search-index-id (get-in @state
                                   [:search-index-by-handle search-handle])]
    search-index-id
    (let [search-index-id (gen-id "search-index")
          entry           {"searchIndex" search-index-id
                           "kv"          kv-id}]
      (swap! state
             (fn [current]
               (-> current
                   (assoc-in [:search-indexes search-index-id]
                             (assoc entry :search-handle search-handle))
                   (assoc-in [:search-index-by-handle search-handle]
                             search-index-id))))
      search-index-id)))

(defn- vector-index-entry
  [state vector-index-id]
  (or (get-in @state [:vector-indexes vector-index-id])
      (raise (str "Unknown vector index: " vector-index-id)
             {:code         :unknown-vector-index
              :vector-index vector-index-id})))

(defn vector-index-handle
  [state vector-index-id]
  (:vec-handle (vector-index-entry state vector-index-id)))

(defn- dependent-search-index-ids
  [state kv-id]
  (->> (get @state :search-indexes)
       (keep (fn [[search-index-id entry]]
               (when (= kv-id (get entry "kv"))
                 search-index-id)))
       vec))

(defn- dependent-vector-index-ids
  [state kv-id]
  (->> (get @state :vector-indexes)
       (keep (fn [[vector-index-id entry]]
               (when (= kv-id (get entry "kv"))
                 vector-index-id)))
       vec))

(declare close-search-index close-vector-index)

(defn- register-vector-index!
  [state vec-handle kv-id]
  (if-let [vector-index-id (get-in @state [:vector-index-by-handle vec-handle])]
    vector-index-id
    (let [vector-index-id (gen-id "vector-index")
          entry           {"vectorIndex" vector-index-id
                           "kv"          kv-id}]
      (swap! state
             (fn [current]
               (-> current
                   (assoc-in [:vector-indexes vector-index-id]
                             (assoc entry :vec-handle vec-handle))
                   (assoc-in [:vector-index-by-handle vec-handle]
                             vector-index-id))))
      vector-index-id)))

(defn- open-database
  [state arguments]
  (let [{:keys [target remote]} (require-open-target arguments)
        opts       (merge-open-opts arguments)
        args       {"dir" target}
        args       (cond-> args
                     (contains? arguments "schema")
                     (assoc "schema" (arg/decode-datavalue
                                       (get arguments "schema"))))
        args       (cond-> args
                     opts
                     (assoc "opts" opts))
        op         (if (true? (get arguments "create"))
                     "create-conn"
                     "get-conn")
        conn-handle (get (shared/exec-request (:session-state @state)
                                              {"op"   op
                                               "args" args})
                         "result")
        database-id (register-database! state conn-handle {"dir" target})]
    {"database" database-id
     "created"  (= op "create-conn")
     "target"   target
     "remote"   remote}))

(defn- close-database
  [state arguments]
  (let [database-id (arg/require-string (get arguments "database") "database")
        conn-handle (database-handle state database-id)]
    (shared/exec-request (:session-state @state)
                         {"op"   "close"
                          "args" {"conn" conn-handle}})
    (swap! state
           (fn [current]
             (-> current
                 (update :databases dissoc database-id)
                 (update :database-by-handle dissoc conn-handle))))
    {"database" database-id
     "closed"   true}))

(defn- open-kv-store
  [state arguments]
  (let [{:keys [target remote]} (require-open-target arguments)
        opts      (merge-open-opts arguments)
        kv-handle (get (shared/exec-request (:session-state @state)
                                            {"op"   "open-kv"
                                             "args" (cond-> {"dir" target}
                                                       opts
                                                       (assoc "opts" opts))})
                       "result")
        kv-id     (register-kv! state kv-handle {"dir" target})]
    {"kv"     kv-id
     "target" target
     "remote" remote}))

(defn- close-kv-store
  [state arguments]
  (let [kv-id            (arg/require-string (get arguments "kv") "kv")
        kv-handle        (kv-handle state kv-id)
        search-index-ids (dependent-search-index-ids state kv-id)
        vector-index-ids (dependent-vector-index-ids state kv-id)]
    (doseq [search-index-id search-index-ids]
      (close-search-index state {"searchIndex" search-index-id}))
    (doseq [vector-index-id vector-index-ids]
      (close-vector-index state {"vectorIndex" vector-index-id}))
    (shared/exec-request (:session-state @state)
                         {"op"   "close-kv"
                          "args" {"kv" kv-handle}})
    (swap! state
           (fn [current]
             (-> current
                 (update :kvs dissoc kv-id)
                 (update :kv-by-handle dissoc kv-handle))))
    {"kv"     kv-id
     "closed" true}))

(defn- open-search-index
  [state arguments]
  (let [kv-id            (arg/require-string (get arguments "kv") "kv")
        kv-handle*       (kv-handle state kv-id)
        args             (cond-> {"kv" kv-handle*}
                           (contains? arguments "opts")
                           (assoc "opts" (arg/decode-datavalue
                                           (arg/require-map (get arguments "opts")
                                                        "opts"))))
        search-handle    (get (shared/exec-request (:session-state @state)
                                                   {"op"   "new-search-engine"
                                                    "args" args})
                              "result")
        search-index-id  (register-search-index! state search-handle kv-id)]
    {"searchIndex" search-index-id
     "kv"          kv-id}))

(defn- close-search-index
  [state arguments]
  (let [search-index-id (arg/require-string (get arguments "searchIndex")
                                        "searchIndex")
        search-handle   (search-index-handle state search-index-id)]
    (shared/exec-request (:session-state @state)
                         {"op"   "release-handle"
                          "args" {"handle" search-handle}})
    (swap! state
           (fn [current]
             (-> current
                 (update :search-indexes dissoc search-index-id)
                 (update :search-index-by-handle dissoc search-handle))))
    {"searchIndex" search-index-id
     "closed"      true}))

(defn- open-vector-index
  [state arguments]
  (let [kv-id            (arg/require-string (get arguments "kv") "kv")
        kv-handle*       (kv-handle state kv-id)
        opts             (arg/decode-datavalue
                           (arg/require-map (get arguments "opts") "opts"))
        vector-handle    (get (shared/exec-request (:session-state @state)
                                                   {"op"   "new-vector-index"
                                                    "args" {"kv"   kv-handle*
                                                            "opts" opts}})
                              "result")
        vector-index-id  (register-vector-index! state vector-handle kv-id)]
    {"vectorIndex" vector-index-id
     "kv"          kv-id}))

(defn- close-vector-index
  [state arguments]
  (let [vector-index-id (arg/require-string (get arguments "vectorIndex")
                                        "vectorIndex")
        vec-handle      (vector-index-handle state vector-index-id)]
    (shared/exec-request (:session-state @state)
                         {"op"   "close-vector-index"
                          "args" {"vec" vec-handle}})
    (swap! state
           (fn [current]
             (-> current
                 (update :vector-indexes dissoc vector-index-id)
                 (update :vector-index-by-handle dissoc vec-handle))))
    {"vectorIndex" vector-index-id
     "closed"      true}))

(def handlers
  {"datalevin_open_database"       open-database
   "datalevin_close_database"      close-database
   "datalevin_open_kv"             open-kv-store
   "datalevin_close_kv"            close-kv-store
   "datalevin_open_search_index"   open-search-index
   "datalevin_close_search_index"  close-search-index
   "datalevin_open_vector_index"   open-vector-index
   "datalevin_close_vector_index"  close-vector-index})
