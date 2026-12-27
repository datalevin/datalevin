;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.json-api
  (:require
   [datalevin.client :as dc]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.json-api.handles :as handles]
   [datalevin.json-api.shared :as shared]))

(def ^:const json-api-version
  shared/json-api-version)

(def default-limits
  shared/default-limits)

(def ^:dynamic *json-api-limits*
  default-limits)

(defn ^:no-doc new-session-state
  []
  (shared/new-session-state))

(defn ^:no-doc register!
  "Register a handle for the Java JSON bridge. Java callers resolve this var
  by name through ClojureRuntime.jsonApi."
  ([prefix type obj]
   (shared/register! prefix type obj))
  ([session prefix type obj]
   (shared/register! session prefix type obj)))

(defn ^:no-doc unregister!
  "Remove a Java JSON bridge handle without closing its resource. The owning
  Java HandleResource controls the resource lifetime."
  ([h]
   (shared/unregister! h))
  ([session h]
   (shared/unregister! session h)))

(defn- resource-open?
  [{:keys [type obj]}]
  (case type
    :conn   (not (d/closed? obj))
    :kv     (not (d/closed-kv? obj))
    :vec    (not (i/vec-closed? obj))
    :client (not (dc/disconnected? obj))
    false))

(defn ^:no-doc clear-handles!
  ([]
   (clear-handles! (shared/current-session-state)))
  ([session]
   (handles/clear-handles! session resource-open?)))

(defn- with-limits
  [f]
  (binding [shared/*json-api-limits* *json-api-limits*]
    (f)))

(defn ^:no-doc exec-request
  ([request]
   (with-limits #(shared/exec-request request)))
  ([session request]
   (with-limits #(shared/exec-request session request))))

(defn exec
  [^String json]
  (with-limits #(shared/exec json)))
