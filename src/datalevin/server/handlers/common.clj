;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers.common
  "Shared session, permission, store, and transaction slot helpers."
  (:require
   [datalevin.constants :as c]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.server.auth :as auth
    :refer [alter-act control-act database-obj privileged-server-option-keys
            server-obj]]
   [datalevin.server.connection :as connection]
   [datalevin.server.notifications :as notifications]
   [datalevin.tx-group.compat :as group]
   [datalevin.util :refer [raise]])
  (:import
   [java.nio.channels SelectionKey]
   [java.util.concurrent Semaphore TimeUnit]))

(defn skey-state
  ^clojure.lang.Volatile [^SelectionKey skey]
  (.attachment skey))

(defn db-lock
  ^Semaphore [deps server db-name]
  ((:get-lock deps) server db-name))

(defn with-client-permissions!
  [deps server ^SelectionKey skey f]
  (let [{:keys [client-id write-bf wire-opts]} @(skey-state skey)
        {:keys [permissions]}                  ((:get-client deps)
                                                 server client-id)]
    (if permissions
      (f permissions)
      (do
        ((:remove-client deps) server client-id)
        (connection/write-message skey write-bf {:type :reconnect}
                                  wire-opts)))))

(defn with-permission!
  [deps server skey req-act req-obj req-tgt denied-message f]
  (with-client-permissions!
    deps server skey
    (fn [permissions]
      (if (auth/has-permission? req-act req-obj req-tgt permissions)
        (f)
        (raise denied-message {})))))

(defn- privileged-server-option-key?
  [k]
  (contains? privileged-server-option-keys (c/canonical-wal-option-key k)))

(defn with-privileged-server-options-permission!
  [deps server skey ks f]
  (if (some privileged-server-option-key? ks)
    (with-permission!
      deps server skey control-act server-obj nil
      (clojure.core/str
        "Server control permission is required to configure consensus HA or "
        "server-local options")
      f)
    (f)))

(defn sys-conn
  [deps server]
  ((:sys-conn deps) server))

(defn db-state
  [deps server db-name]
  ((:db-state deps) server db-name))

(defn dt-store
  [deps server skey db-name writing?]
  ((:store deps) server skey db-name writing?))

(defn kv-store
  [deps server skey db-name writing?]
  ((:lmdb deps) server skey db-name writing?))

(defn write-complete!
  [deps skey]
  ((:write-message deps) skey {:type :command-complete}))

(defn database-changed!
  [deps server db-name writing?]
  (let [state (db-state deps server db-name)]
    (if writing?
      (when-let [dirty? (:notification-dirty? state)]
        (vreset! dirty? true))
      (when-let [topic (:notifications state)]
        (notifications/publish! topic)))))

(defn wire-safe-diagnostic
  [x]
  (cond
    (nil? x) nil
    (or (string? x)
        (keyword? x)
        (symbol? x)
        (number? x)
        (boolean? x)
        (uuid? x))
    x

    (instance? Throwable x)
    {:class (some-> x class .getName)
     :message (ex-message x)
     :data (wire-safe-diagnostic (ex-data x))}

    (map? x)
    (into {}
          (map (fn [[k v]]
                 [(wire-safe-diagnostic k)
                  (wire-safe-diagnostic v)]))
          x)

    (instance? java.util.Map x)
    (wire-safe-diagnostic (into {} x))

    (vector? x)
    (mapv wire-safe-diagnostic x)

    (set? x)
    (into #{} (map wire-safe-diagnostic) x)

    (sequential? x)
    (mapv wire-safe-diagnostic x)

    (instance? java.util.Collection x)
    (mapv wire-safe-diagnostic x)

    :else
    (str x)))

(defn- internal-kv-dbi-open?
  [kv dbi-name]
  (try
    (some? (i/get-dbi kv dbi-name false))
    (catch Exception _
      false)))

(defn acquire-db-transaction-slot!
  [deps server db-name ^Semaphore lock]
  (let [timeout-ms (long ((:transaction-lock-timeout-ms deps) server))]
    (when-not (.tryAcquire lock timeout-ms TimeUnit/MILLISECONDS)
      (raise "Database writer is busy; retry the request later"
             {:error :server/busy :reason :write-transaction-open
              :retryable? true :db-name db-name :timeout-ms timeout-ms}))))

(defn with-direct-db-transaction-slot
  [deps server db-name writing? f]
  (if writing?
    (f)
    (group/with-confirmation
      (fn []
        (let [^Semaphore lock (db-lock deps server db-name)]
          (acquire-db-transaction-slot! deps server db-name lock)
          (try
            (binding [kv/*server-write-slot-held?* true] (f))
            (finally
              (.release lock))))))))

(defn db-alter-permission!
  [deps server skey db-name denied-message f]
  (with-permission!
    deps
    server
    skey
    alter-act
    database-obj
    (auth/db-eid (sys-conn deps server) db-name)
    denied-message
    f))

(defn visible-stat
  [kv dbi-name]
  (cond-> (i/stat kv dbi-name)
    (and (nil? dbi-name)
         (internal-kv-dbi-open? kv c/ha-client-ops))
    (update :entries dec)))
