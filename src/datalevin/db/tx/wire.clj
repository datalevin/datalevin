;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.wire
  "Portable prepared definitions. Only source data and parameter paths cross
  the wire; compiled metadata and execution operands stay on their owner."
  (:require
   [datalevin.db.tx.compile.prepared :as rows]
   [datalevin.db.tx.plan :as plan]
   [datalevin.client-op :as cop]
   [datalevin.db.tx.template :as template]
   [datalevin.util :refer [raise]]
   [datalevin.prepare :as prepare]
   [datalevin.prepared :as prepared])
  (:import
   [datalevin.db.tx.plan TxParam WriteOp]))

(defrecord RemoteOperation [id source compiled definition])

(def ^:private client-context (prepare/->PrepareCtx {} {} {}))

(defn source
  [operation]
  (if (or (instance? RemoteOperation operation)
          (instance? WriteOp operation))
    (:source operation)
    operation))

(defn client-template
  [operations options]
  ;; Reuse ordinary definition/parameter validation without remote schema RPCs.
  (when-not (vector? operations)
    (raise "A prepared transaction requires an operation vector"
           {:error :prepared/program-shape}))
  (when (seq (dissoc options :batch?))
    (raise "Unknown prepared transaction options"
           {:error :prepared/options}))
  (template/validate-definition-metadata! (meta operations))
  (template/prepare-template
    client-context
    (mapv #(if (instance? RemoteOperation %)
             (:compiled %)
             (source %))
          operations)
    options))

(defn- container?
  [value]
  (let [t (class value)]
    (or (plan/plain-map? value)
        (identical? clojure.lang.PersistentVector t)
        (identical? clojure.lang.APersistentVector$SubVector t))))

(defn- encode-form
  [form]
  (let [parameters (volatile! [])]
    (letfn [(walk [value path]
              (cond
                (instance? TxParam value)
                (do (vswap! parameters conj [path (.-key ^TxParam value)])
                    nil)
                (container? value)
                (with-meta
                  (if (map? value)
                    (reduce-kv
                      (fn [out k v] (assoc out k (walk v (conj path k))))
                      (empty value) value)
                    (mapv (fn [i] (walk (nth value i) (conj path i)))
                          (range (count value))))
                  (meta value))
                :else value))]
      (let [data (walk form [])]
        {:form data :parameters @parameters}))))

(defn operation
  [form]
  (if (instance? RemoteOperation form)
    form
    (let [form     (source form)
          compiled (template/prepare-operation client-context form)
          id       (prepared/next-id)]
      ;; Caller-owned operations retain their substitution code and portable
      ;; definition together. Composing another program needs neither walk.
      (->RemoteOperation id form compiled (assoc (encode-form form) :id id)))))

(defn- definition*
  [operations options]
  {:version    1
   :options    options
   :operations (mapv (fn [operation]
                       (if (instance? RemoteOperation operation)
                         (:definition operation)
                         (encode-form (source operation))))
                     operations)})

(defn definition
  [operations options]
  (client-template operations options)
  (definition* operations options))

(defn request
  [db-name operations options]
  (let [client     (client-template operations options)
        definition (definition* operations options)
        request    (prepared/request [db-name definition nil])]
    (datalevin.prepared.Request.
      (.-id ^datalevin.prepared.Request request)
      (.-args ^datalevin.prepared.Request request)
      (assoc (.-metadata ^datalevin.prepared.Request request)
             ::template client
             ::definition-hash
             (delay (cop/request-hash [db-name definition]))))))

(defn input-rows
  [^datalevin.prepared.Request request input]
  (template/input-rows (::template (.-metadata request)) input))

(defn materialize
  [^datalevin.prepared.Request request input]
  (let [template (::template (.-metadata request))]
    (template/materialize template (template/input-rows template input))))

(defn restore-operation
  "Restore markers through literal containers only, before normal compilation."
  [{:keys [form parameters]}]
  (reduce
    (fn [result [path key]]
      (when-not (and (vector? path)
                     (seq path)
                     (keyword? key))
        (raise "Invalid prepared parameter path"
               {:error :prepared/definition}))
      (loop [value result
             keys  (seq path)]
        (when-let [k (first keys)]
          (when-not (and
                      (container? value)
                      (if (map? value)
                        (and (rows/prepared-literal? k)
                             (contains? value k))
                        (and (integer? k)
                             (not (neg? (long (compare k 0))))
                             (neg? (long (compare k (count value)))))))
            (raise "Invalid prepared parameter path"
                   {:error :prepared/definition}))
          (recur (get value k) (next keys))))
      (assoc-in result path (template/parameter key))) form parameters))
