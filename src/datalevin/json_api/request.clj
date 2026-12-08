;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.json-api.request
  "Validate and normalize arguments shared by JSON API operations."
  (:require
   [clojure.edn :as edn]
   [clojure.string :as str]
   [datalevin.util :refer [raise]])
  (:import
   [java.util UUID]))

(def ^:const default-page-limit 10000)

(defn require-map
  [x]
  (cond
    (nil? x) {}
    (map? x) x
    (instance? java.util.Map x) (into {} x)
    :else
    (raise "Request args must be a JSON object."
                    {:code :invalid-request})))

(defn require-string
  [x field]
  (if (string? x)
    x
    (raise (str field " must be a string.")
           {:code  :invalid-request
            :field field})))

(defn require-vector
  [x field]
  (if (vector? x)
    x
    (raise (str field " must be a JSON array.")
           {:code  :invalid-request
            :field field})))

(defn require-nonnegative-long
  [x field]
  (when-not (integer? x)
    (raise (str field " must be an integer.")
           {:code  :invalid-request
            :field field}))
  (let [n (long x)]
    (when (neg? n)
      (raise (str field " must be non-negative.")
             {:code  :invalid-request
              :field field}))
    n))

(defn require-uuid
  [x field]
  (cond
    (instance? UUID x)
    x

    (string? x)
    (try
      (UUID/fromString x)
      (catch IllegalArgumentException e
        (raise (str field " must be a valid UUID.")
               {:code  :invalid-request
                :field field}
               e)))

    :else
    (raise (str field " must be a UUID string.")
           {:code  :invalid-request
            :field field})))

(defn page-limit
  [args]
  (if (contains? args "limit")
    (require-nonnegative-long (get args "limit") "limit")
    default-page-limit))

(defn- page-offset
  [args]
  (if (contains? args "offset")
    (require-nonnegative-long (get args "offset") "offset")
    0))

(defn normalize-index
  [x]
  (cond
    (keyword? x) x
    (string? x)  (keyword (if (str/starts-with? x ":")
                            (subs x 1)
                            x))
    :else        x))

(defn require-keyword
  [x field]
  (let [k (normalize-index x)]
    (if (keyword? k)
      k
      (raise (str field " must be a keyword.")
             {:code  :invalid-request
              :field field}))))

(defn paged-results
  [coll args]
  (let [offset (page-offset args)
        limit  (page-limit args)]
    (->> coll
         (drop offset)
         (take limit)
         vec)))

(defn read-edn-string
  [field x]
  (try
    (edn/read-string (require-string x field))
    (catch Exception _
      (raise (str field " must be a valid EDN string.")
             {:code  :invalid-request
              :field field}))))
