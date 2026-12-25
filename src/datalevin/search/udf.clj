;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.search.udf
  "Resolve registered full-text analyzers and validate their tokens."
  (:require
   [datalevin.udf :as udf]
   [datalevin.util :refer [raise]]))

(def ^:private analyzer-udf-kinds
  {:analyzer       #{:analyzer}
   :query-analyzer #{:analyzer :query-analyzer}})

(defn- analyzer-udf-reference?
  [x]
  (or (udf/descriptor? x) (keyword? x)))

(defn- analyzer-token-int?
  [x]
  (and (integer? x)
       (<= 0 (long x) Integer/MAX_VALUE)))

(defn- analyzer-token
  [udf-desc token]
  (let [items (try
                (vec token)
                (catch Exception e
                  (raise "Analyzer UDF returned a non-sequential token"
                         e
                         {:descriptor udf-desc
                          :token      token})))]
    (when-not (= 3 (count items))
      (raise "Analyzer UDF token must be [term position offset]"
             {:descriptor udf-desc
              :token      token}))
    (let [[term position offset] items]
      (when-not (string? term)
        (raise "Analyzer UDF token term must be a string"
               {:descriptor udf-desc
                :token      token}))
      (when-not (analyzer-token-int? position)
        (raise "Analyzer UDF token position must be a non-negative integer"
               {:descriptor udf-desc
                :token      token}))
      (when-not (analyzer-token-int? offset)
        (raise "Analyzer UDF token offset must be a non-negative integer"
               {:descriptor udf-desc
                :token      token}))
      [term (int position) (int offset)])))

(defn- analyzer-result
  [udf-desc result]
  (mapv #(analyzer-token udf-desc %) (or result [])))

(defn- resolve-analyzer-udf
  [udf-registry domain k value]
  (let [udf-desc (udf/descriptor-or-registered udf-registry
                                                (analyzer-udf-kinds k)
                                                value)
        callable (udf/materialize udf-registry
                                  {:feature :fulltext-analyzer
                                   :domain  domain
                                   :kind    k}
                                  udf-desc)]
    (fn [text]
      (analyzer-result udf-desc (callable text)))))

(defn- resolve-analyzer-option
  [udf-registry domain k value]
  (if (analyzer-udf-reference? value)
    (resolve-analyzer-udf udf-registry domain k value)
    value))

(defn resolve-analyzer-options
  [{:keys [domain udf-registry] :as opts}]
  (-> opts
      (cond-> (contains? opts :analyzer)
        (update :analyzer
                #(resolve-analyzer-option udf-registry domain :analyzer %)))
      (cond-> (contains? opts :query-analyzer)
        (update :query-analyzer
                #(resolve-analyzer-option udf-registry domain :query-analyzer
                                          %)))
      (dissoc :udf-registry)))
