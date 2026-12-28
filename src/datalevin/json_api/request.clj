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
   [datalevin.json-convert :as jc]
   [datalevin.util :refer [raise]])
  (:import
   [java.util UUID]))

(def ^:const default-page-limit 10000)

(defn require-map
  [x]
  (or (jc/argument-map x)
      (raise "Request args must be a JSON object." {:code :invalid-request})))

(defn- invalid-field!
  ([field expected] (invalid-field! field expected nil))
  ([field expected cause]
   (throw (ex-info (str field " must be " expected ".")
                   {:code :invalid-request :field field}
                   cause))))

(defn require-string
  [x field]
  (if (string? x)
    x
    (invalid-field! field "a string")))

(defn require-vector
  [x field]
  (if (vector? x)
    x
    (invalid-field! field "a JSON array")))

(defn require-nonnegative-long
  [x field]
  (when-not (integer? x)
    (invalid-field! field "an integer"))
  (let [n (long x)]
    (when (neg? n)
      (invalid-field! field "non-negative"))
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
        (invalid-field! field "a valid UUID" e)))

    :else
    (invalid-field! field "a UUID string")))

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
      (invalid-field! field "a keyword"))))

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
      (invalid-field! field "a valid EDN string"))))
