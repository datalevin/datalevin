;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.test-adapter.client
  "Selected-backend subset of `datalevin.core` for the remote client
  bundle. Calls made on an adapter connection execute in the Rust peer
  through the public facade; calls on an embedded value stay on the
  Clojure reference engine (the expected-value side of a parity test)."
  (:require
   [datalevin.client :as cl]
   [datalevin.core :as core]
   [clojure.string :as str]
   [datalevin.test-adapter :as adapter])
  (:import
   [java.net URI]))

(deftype RemoteConn [handle]
  clojure.lang.IDeref
  (deref [this] this)
  java.lang.AutoCloseable
  (close [_] (adapter/call! :client/close [handle])))

(deftype PreparedHandle [handle pull?]
  clojure.lang.IFn
  (invoke [_ inputs]
    (adapter/call! :client/execute-prepared
                   [handle (if pull? [inputs] (vec inputs))]))
  (invoke [_ a b]
    (adapter/call! :client/execute-prepared [handle [a b]]))
  (invoke [_ a b c]
    (adapter/call! :client/execute-prepared [handle [a b c]]))
  (invoke [_ a b c d]
    (adapter/call! :client/execute-prepared [handle [a b c d]]))
  (invoke [_ a b c d & more]
    (adapter/call! :client/execute-prepared
                   [handle (vec (concat [a b c d] more))])))

(defn- remote? [value] (instance? RemoteConn value))

(defn- handle ^clojure.lang.IPersistentMap [^RemoteConn conn]
  (.-handle conn))

(defn- uri-parts [^String uri]
  (let [parsed (URI. uri)
        name   (subs (.getPath parsed) 1)
        user   (some-> (.getUserInfo parsed) (str/split #":" 2))]
    {:name     name
     :username (first user)
     :password (second user)}))

(defn create-conn
  "Open a remote database through the selected backend for `dtlv://`
  URIs; delegate embedded paths to the reference implementation."
  ([uri] (create-conn uri nil nil))
  ([uri schema] (create-conn uri schema nil))
  ([uri schema opts]
   (if (.startsWith ^String uri "dtlv://")
     (let [{:keys [name username password]} (uri-parts uri)
           port    (var-get #'cl/*default-port*)
           address (str "127.0.0.1:" port)
           result  (adapter/call! :client/open
                                  [address name username password schema opts])]
       (RemoteConn. result))
     (core/create-conn uri schema opts))))

(defn close [conn]
  (if (remote? conn)
    (adapter/call! :client/close [(handle conn)])
    (core/close conn)))

(defn transact! [conn tx-data]
  (if (remote? conn)
    (adapter/call! :client/transact [(handle conn) tx-data])
    (core/transact! conn tx-data)))

(defn q
  "Run a query on the first input that is an adapter connection, or on
  the reference engine when every input is embedded."
  [query & inputs]
  (if (remote? (first inputs))
    (adapter/call! :client/q [(handle (first inputs)) (pr-str query)
                              (vec (rest inputs))])
    (apply core/q query inputs)))

(defn pull [db pattern eid]
  (if (remote? db)
    (adapter/call! :client/pull [(handle db) pattern eid])
    (core/pull db pattern eid)))

(defn prepare-q [db query]
  (if (remote? db)
    (let [result (adapter/call! :client/prepare-q
                                [(handle db) (pr-str query)])]
      (PreparedHandle. result false))
    (core/prepare-q db query)))

(defn prepare-pull [db pattern]
  (if (remote? db)
    (let [result (adapter/call! :client/prepare-pull [(handle db) pattern])]
      (PreparedHandle. result true))
    (core/prepare-pull db pattern)))

(defn pull-many [db pattern eids]
  (if (remote? db)
    (mapv #(adapter/call! :client/pull [(handle db) pattern %]) eids)
    (core/pull-many db pattern eids)))

;; Datom index reads are not client-side operations yet: a routed test
;; that calls them receives an explicit unsupported refusal from the
;; selected backend, never a reference-engine fallback.
(defn index-range [db attr start end]
  (if (remote? db)
    (adapter/call! :client/index-range [(handle db) attr start end])
    (core/index-range db attr start end)))

(defn datoms [db index & components]
  (if (remote? db)
    (adapter/call! :client/datoms (into [(handle db) index] components))
    (apply core/datoms db index components)))

(defn seek-datoms [db index & components]
  (if (remote? db)
    (adapter/call! :client/seek-datoms (into [(handle db) index] components))
    (apply core/seek-datoms db index components)))

(defn entid [db ident]
  (if (remote? db)
    (adapter/call! :client/entid [(handle db) ident])
    (core/entid db ident)))

(defn tx-data->simulated-report [db tx-data]
  (if (remote? db)
    (adapter/call! :client/simulated-report [(handle db) tx-data])
    (core/tx-data->simulated-report db tx-data)))

(defn explain [opts query db]
  (if (remote? db)
    (adapter/call! :client/explain [(handle db) opts (pr-str query)])
    (core/explain opts query db)))
