;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.client.response
  "Normalize transaction results and server errors received by the client."
  (:require
   [datalevin.datom :as dd]
   [datalevin.util :refer [raise]]))

(defn decode-tx-response
  "Decode an inline or copy-out transaction response into a transaction result.
  Normalize datoms and tempid entries, retaining database and schema metadata
  within the result so callers can safely discard the wire response envelope."
  [{:keys [result] :as response}]
  (let [normalize-datoms (fn [tx-data]
                           (mapv (fn [tx]
                                   (if (dd/datom? tx) tx (apply dd/datom tx)))
                                 tx-data))
        response-meta    (select-keys response [:db-info :new-attributes])]
    (cond
      (and (map? result)
           (contains? result :tx-data))
      (merge (update result :tx-data normalize-datoms) response-meta)

      (sequential? result)
      (let [[tx-data tempids] (split-with dd/datom? result)]
        (merge {:tx-data (normalize-datoms tx-data)
                :tempids (into {} tempids)}
               response-meta))

      :else
      result)))

(defn request-result
  "Keep transaction metadata from the response envelope on every route."
  [req reply]
  (case (:type req)
    (:tx-data :tx-data+db-info :tx-data-ack :tx-data-prepared)
    (decode-tx-response reply)
    (:result reply)))

(defn- sanitize-error-data
  [x]
  (cond
    (dd/datom? x)
    {:e     (dd/datom-e x)
     :a     (dd/datom-a x)
     :v     (dd/datom-v x)
     :tx    (dd/datom-tx x)
     :added (dd/datom-added x)}

    (map? x)
    (into {}
          (map (fn [[k v]]
                 [(sanitize-error-data k)
                  (sanitize-error-data v)]))
          x)

    (instance? java.util.Map x)
    (sanitize-error-data (into {} x))

    (vector? x)
    (mapv sanitize-error-data x)

    (set? x)
    (into #{} (map sanitize-error-data) x)

    (sequential? x)
    (mapv sanitize-error-data x)

    (instance? java.util.Collection x)
    (mapv sanitize-error-data x)

    :else
    x))

(defn raise-request-error
  [req message err-data extra-data]
  (raise "Request to Datalevin server failed: "
           message
           (merge req
                  ;; Match the error codes of embedded read transactions.
                  (when (#{:ha/read-unsupported :ha/read-rejected
                           :transaction/active-readers :transaction/read-only
                           :transaction/snapshot-lost} (:error err-data))
                    (select-keys err-data [:error]))
                  {:err-data (sanitize-error-data err-data)
                   :server-message message}
                  extra-data)))
