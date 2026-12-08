;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.json-api.handles
  "Manage session handles and resolve resources in a request's transaction
  context."
  (:require
   [datalevin.client :as dc]
   [datalevin.core :as d]
   [datalevin.util :refer [raise]])
  (:import
   [java.util IdentityHashMap UUID]
   [java.util.concurrent ConcurrentHashMap]))

(defn new-session-state
  []
  {:handles         (ConcurrentHashMap.)
   :reverse-handles (IdentityHashMap.)})

(defn- session-handles
  ^ConcurrentHashMap [session]
  (:handles session))

(defn- session-reverse-handles
  ^IdentityHashMap [session]
  (:reverse-handles session))

(defn- gen-handle
  [prefix]
  (str prefix "-" (UUID/randomUUID)))

(defn- invalid-handle
  ([h]
   (invalid-handle h nil nil))
  ([h expected actual]
   (raise
     (str "Invalid or expired handle: " h)
     (cond-> {:code   :invalid-handle
              :handle h}
       expected (assoc :expected expected)
       actual   (assoc :actual actual)))))

(defn register!
  [session prefix type obj]
  (let [^ConcurrentHashMap handles         (session-handles session)
        ^IdentityHashMap   reverse-handles (session-reverse-handles session)]
    (locking reverse-handles
      (if-let [h (.get ^IdentityHashMap reverse-handles obj)]
        h
        (let [h (gen-handle prefix)]
          (.put handles h {:type type :obj obj})
          (.put ^IdentityHashMap reverse-handles obj h)
          h)))))

(defn rebind!
  [session h type new-obj]
  (let [^ConcurrentHashMap handles         (session-handles session)
        ^IdentityHashMap   reverse-handles (session-reverse-handles session)]
    (locking reverse-handles
      (when-let [{:keys [obj]} (.get handles h)]
        (.remove ^IdentityHashMap reverse-handles obj))
      (.put handles h {:type type :obj new-obj})
      (.put ^IdentityHashMap reverse-handles new-obj h)
      h)))

(defn resolve-entry
  [session h]
  (or (.get ^ConcurrentHashMap (session-handles session) h)
      (invalid-handle h)))

(defn resolve-handle
  [session h]
  (:obj (resolve-entry session h)))

(defn resolve-typed-handle
  [session h expected-type]
  (let [{:keys [type obj]} (resolve-entry session h)]
    (if (= type expected-type)
      obj
      (invalid-handle h expected-type type))))

(defn release!
  [session h]
  (let [^ConcurrentHashMap handles         (session-handles session)
        ^IdentityHashMap   reverse-handles (session-reverse-handles session)]
    (when-let [{:keys [type obj]} (.remove handles h)]
      (locking reverse-handles
        (.remove ^IdentityHashMap reverse-handles obj))
      (case type
        :conn          (d/close obj)
        :kv            (d/close-kv obj)
        :vec           (d/close-vector-index obj)
        :client        (dc/disconnect obj)
        :search-writer nil
        :search        nil
        nil))
    true))

(defn unregister!
  [session h]
  (let [^ConcurrentHashMap handles         (session-handles session)
        ^IdentityHashMap   reverse-handles (session-reverse-handles session)]
    (when-let [{:keys [obj]} (.remove handles h)]
      (locking reverse-handles
        (.remove ^IdentityHashMap reverse-handles obj)))
    true))

(defn clear-handles!
  [session]
  (let [^ConcurrentHashMap handles         (session-handles session)
        ^IdentityHashMap   reverse-handles (session-reverse-handles session)]
    (doseq [h (vec (.keySet handles))]
      (release! session h))
    (locking reverse-handles
      (.clear ^IdentityHashMap reverse-handles))
    (.clear handles)
    true))

(defn resolve-conn
  [{:keys [session in-transaction? conn-handle transaction-conn]} h]
  (if (and in-transaction?
           (= conn-handle h))
    transaction-conn
    (resolve-typed-handle session h :conn)))

(defn resolve-db
  [context h]
  (d/db (resolve-conn context h)))

(defn resolve-kv
  [{:keys [session in-kv-transaction? kv-handle transaction-kv]} h]
  (if (and in-kv-transaction?
           (= kv-handle h))
    transaction-kv
    (resolve-typed-handle session h :kv)))

(defn reject-active-transaction-handle!
  [context h op]
  (when (and (:in-transaction? context)
             (= (:conn-handle context) h))
    (raise
      (str op " is not allowed on the active transaction handle.")
      {:code :invalid-op-context
       :op   op})))

(defn reject-active-kv-transaction-handle!
  [context h op]
  (when (and (:in-kv-transaction? context)
             (= (:kv-handle context) h))
    (raise
      (str op " is not allowed on the active transaction handle.")
      {:code :invalid-op-context
       :op   op})))

(defn- reject-active-handle!
  [context h op]
  (reject-active-transaction-handle! context h op)
  (reject-active-kv-transaction-handle! context h op))

(defn- handle-list-handles
  [_args {:keys [session]}]
  (into {}
        (map (fn [[h {:keys [type]}]]
               [h type]))
        (session-handles session)))

(defn- handle-release-handle
  [args {:keys [session] :as context}]
  (let [h (get args "handle")]
    (reject-active-handle! context h "release-handle")
    (release! session h)))

(def ops
  {"list-handles"    handle-list-handles
   "release-handle"  handle-release-handle})
