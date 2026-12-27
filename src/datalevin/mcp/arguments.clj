;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.mcp.arguments
  "Validate MCP arguments and decode Datalevin values."
  (:require
   [clojure.string :as str]
   [clojure.walk :as walk]
   [datalevin.json-convert :as jc]))

(defn- invalid-field!
  [field message-suffix]
  (throw (ex-info (str field message-suffix)
                  {:code  :invalid-params
                   :field field})))

(defn require-string
  [x field]
  (if (string? x)
    x
    (invalid-field! field " must be a string.")))

(defn require-map
  [x field]
  (or (jc/argument-map x)
      (invalid-field! field " must be an object.")))

(defn require-vector
  [x field]
  (cond
    (vector? x)                  x
    (sequential? x)              (vec x)
    (instance? java.util.List x) (vec x)
    :else
    (invalid-field! field " must be an array.")))

(defn require-boolean
  [x field]
  (if (instance? Boolean x)
    x
    (invalid-field! field " must be a boolean.")))

(defn require-present
  [m field]
  (if (contains? m field)
    (get m field)
    (invalid-field! field " is required.")))

(defn- keyword-marker-string?
  [x]
  (and (string? x)
       (> (count x) 1)
       (str/starts-with? x ":")))

(defn decode-datavalue
  [x]
  (walk/postwalk
    (fn [value]
      (if (keyword-marker-string? value)
        (keyword (subs value 1))
        value))
    x))

(defn with-opts
  "Include decoded options only when the tool caller supplied them."
  [args arguments]
  (cond-> args
    (contains? arguments "opts")
    (assoc "opts" (decode-datavalue
                    (require-map (get arguments "opts") "opts")))))
