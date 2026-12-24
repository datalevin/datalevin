;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns ^:no-doc datalevin.client.snapshot
  "Remote read scopes stay on the callback thread, including through aliases
  and preparations made before the callback."
  (:require
   [datalevin.command :as cmd]))

(defprotocol RemoteView
  (read-scope [store]))

(def ^:private ^ThreadLocal scopes (ThreadLocal.))

(defn current [client db-name]
  (loop [active (.get scopes)]
    (when-let [scope (first active)]
      (if (and (identical? client (:client scope))
               (= db-name (:db-name scope)))
        scope
        (recur (next active))))))

(defn with-scope [scope f]
  ;; Nested callbacks share the socket, but each owns its own ranges.
  (let [previous (.get scopes)
        owner    (volatile! (Thread/currentThread))]
    (.set scopes (cons (assoc scope :range-owner owner) previous))
    (try (f)
         (finally
           (vreset! owner nil)
           (if previous (.set scopes previous) (.remove scopes))))))

(defn range-guard
  "Check each page without retaining the borrowed connection in a lazy range."
  [client db-name]
  (let [owner (:range-owner (current client db-name))]
    (fn []
      (when-not (if owner
                  (identical? @owner (Thread/currentThread))
                  (nil? (current client db-name)))
        (throw (ex-info "Range cursor is outside its read transaction"
                        {:error :transaction/snapshot-lost}))))))

(defn read-only! []
  (throw (ex-info "Cannot write inside a read transaction"
                  {:error :transaction/read-only})))

(defn active? [store]
  (and (instance? datalevin.client.snapshot.RemoteView store)
       (some? (read-scope store))))

(defn assert-writable! [store]
  (when (active? store) (read-only!)))

(defn check-request! [scope type writing?]
  (when (and scope
             (or (not (cmd/snapshot-read? type))
                 (and writing? (:connection scope))))
    (if (and (not writing?)
             (cmd/read-only? type))
      (throw (ex-info "Run this command outside the read transaction"
                      {:error :transaction/read-only :command type}))
      (read-only!))))
