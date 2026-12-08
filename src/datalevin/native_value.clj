;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.native-value
  "Native value snapshots for process-local spills and explicit wire readers."
  (:require
   [datalevin.util :refer [raise]]
   [taoensso.nippy :as nippy])
  (:import
   [datalevin NativeValue]
   [java.io DataInput DataOutput]
   [java.util HashMap]))

(def ^:dynamic *spill-bindings* nil)
(def ^:dynamic *wire-native-value* false)
(def ^:dynamic *wire-reader*
  "Receiver-owned function of [type-name payload-bytes], returning a logical
  value."
  nil)

(defn spill-bindings
  "Create bindings owned by one spill collection, retaining no value payloads."
  ^HashMap []
  (HashMap.))

(defn decoding-error
  "Find a native reader error under Nippy's format-level exception wrappers."
  [e]
  (some #(when (= :native-value/decode (:error (ex-data %))) %)
        (take-while some? (iterate ex-cause e))))

(defn decoding-error?
  "True when a failed wire read must be reported without retrying the request."
  [e]
  (boolean (decoding-error e)))

(defn- wire-native-value?
  [x]
  (and (vector? x)
       (= 2 (count x))
       (string? (first x))
       (bytes? (second x))))

(nippy/extend-freeze
  NativeValue :datalevin/native-spill
  [^NativeValue value ^DataOutput out]
  (let [id      (.codecId value)
        payload (.payload value)]
    (if *wire-native-value*
      (do
        ;; Runtime codec IDs have meaning only inside the sending process.
        (.writeUTF out "")
        (nippy/freeze-to-out! out [(.typeName value) payload]))
      (let [^HashMap bindings *spill-bindings*]
        (when-not (and bindings
                       (not-empty id))
          (raise
            "Cannot serialize a native value outside its spill store"
            {:type-name (.typeName value)}))
        (when-not (.containsKey bindings id)
          (.put bindings id (.withPayload value (byte-array 0))))
        (.writeUTF out id)
        (nippy/freeze-to-out! out payload)))))

(nippy/extend-thaw
  :datalevin/native-spill
  [^DataInput in]
  (let [id   (.readUTF in)
        data (nippy/thaw-from-in! in)]
    (if (empty? id)
      (do
        (when-not (and *wire-native-value*
                       (wire-native-value? data))
          (raise "Malformed native wire value or wrong decoding context"
                 {:codec-id id}))
        (try
          (if-let [read-value *wire-reader*]
            (read-value (first data) (second data))
            (raise "Missing receiver native type binding"
                   {:type-name (first data)}))
          (catch Exception e
            (throw (ex-info (str "Native value decoding failed: "
                                 (ex-message e))
                            {:error :native-value/decode
                             :type-name (first data)}
                            e)))))
      (if-let [^NativeValue binding
               (when-not *wire-native-value*
                 (when-let [^HashMap bindings *spill-bindings*]
                   (.get bindings id)))]
        (if (bytes? data)
          (.withPayload binding data)
          (raise "Malformed native value payload in spill binding mode"
                 {:codec-id     id
                  :payload-type (type data)}))
        (raise "Malformed native value or missing spill binding"
               {:codec-id id :payload data})))))
