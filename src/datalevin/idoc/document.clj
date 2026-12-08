;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.idoc.document
  "Parse and normalize EDN, JSON, and Markdown documents for indexing."
  (:require
   [clojure.edn :as edn]
   [clojure.string :as str]
   [datalevin.util :refer [raise]]
   [jsonista.core :as json]
   [nextjournal.markdown :as md])
  (:import
   [java.math BigDecimal BigInteger]
   [java.util IdentityHashMap]))

(def default-format :edn)

(def ^:private allowed-formats #{:edn :json :markdown})

(def ^:private json-mapper
  (json/object-mapper {:decode-key-fn identity}))

(defn- resolve-format
  [attr props]
  (let [fmt (or (:db/idocFormat props) default-format)]
    (when-not (allowed-formats fmt)
      (raise
        "Bad attribute specification for " attr
        ": {:db/idocFormat " fmt "} should be one of " allowed-formats
        {:error     :schema/validation
         :attribute attr
         :key       :db/idocFormat
         :value     fmt}))
    fmt))

(defn- normalize-header
  [s]
  (let [s (-> s
              str
              str/trim
              str/lower-case
              (str/replace #"^[0-9]+[.\)\s-]*" "")
              (str/replace #"[^\p{L}\p{Nd}\s-]" "")
              (str/replace #"\s+" "-")
              (str/replace #"-+" "-")
              (str/replace #"(^-+|-+$)" ""))]
    (when (str/blank? s)
      (raise "Markdown header normalizes to empty string" {:header s}))
    (keyword s)))

(defn normalize-seg
  [format seg]
  (if (identical? format :markdown)
    (cond
      (and (keyword? seg)
           (#{:? :*} seg)) seg

      (keyword? seg) (normalize-header (subs (str seg) 1))
      (string? seg)  (normalize-header seg)
      :else          seg)
    seg))

(defn- ensure-map
  [m path ctx]
  (if (empty? path)
    m
    (let [v (get-in m path)]
      (cond
        (nil? v) (assoc-in m path {})
        (map? v) m
        :else    (raise "Markdown header has both content and subheaders at "
                        ctx {:path path})))))

(defn- set-content
  [m path lines]
  (let [content (str/join "\n" lines)]
    (cond
      (empty? path)
      (do
        (when-not (str/blank? content)
          (raise "Markdown content appears before any header" {}))
        m)

      (str/blank? content) m

      :else (let [existing (get-in m path)]
              (cond
                (nil? existing) (assoc-in m path content)

                (map? existing)
                (raise "Markdown header has both content and subheaders"
                       {:path path})

                :else (assoc-in m path content))))))

(def ^:private markdown-break-tags
  #{:softbreak :hardbreak :linebreak :soft-line-break :hard-line-break :br})

(defn- node-children
  [content]
  (cond
    (vector? content)     content
    (sequential? content) (vec content)
    :else                 []))

(defn- node-text
  [node]
  (cond
    (string? node) node

    (map? node)
    (let [tag      (:type node)
          content  (:content node)
          children (node-children content)
          text     (:text node)]
      (cond
        (markdown-break-tags tag) "\n"
        (string? content)         content
        (string? text)            text
        (seq children)            (apply str (map node-text children))
        (sequential? text)        (apply str (map node-text text))
        :else                     ""))

    (sequential? node) (apply str (map node-text node))
    :else              ""))

(defn- header-node?
  [node]
  (and (map? node)
       (identical? (:type node) :heading)))

(defn- header-level
  [node]
  (let [level (or (:heading-level node)
                  (:level node)
                  (get-in node [:attrs :level]))]
    (when-not level
      (raise "Markdown heading missing level" {:node node}))
    (if (string? level)
      (Long/parseLong level)
      (long level))))

(defn- header-text [node] (node-text (or (:content node) (:text node) node)))

(defn- top-level-nodes
  [ir]
  (cond
    (map? ir)        (let [content (:content ir)]
                       (if (sequential? content) content [ir]))
    (sequential? ir) ir
    :else            [ir]))

(defn- parse-markdown
  [s]
  (let [ir      (md/parse (str s))
        nodes   (top-level-nodes ir)
        result  (volatile! {})
        levels  (volatile! [])
        path    (volatile! [])
        content (volatile! [])]
    (doseq [node nodes]
      (if (header-node? node)
        (let [^long level (header-level node)
              title       (header-text node)
              key         (normalize-header title)]
          (vswap! result set-content @path @content)
          (vreset! content [])
          (loop []
            (when (and (seq @levels)
                       (>= (long (peek @levels)) level))
              (vswap! levels pop)
              (vswap! path pop)
              (recur)))
          (vswap! result ensure-map @path {:title title})
          (when (contains? (get-in @result @path) key)
            (raise "Markdown header collision after normalization: " title
                   {:path @path :header title}))
          (vswap! path conj key)
          (vswap! levels conj level))
        (let [text (node-text node)]
          (when (and (empty? @path)
                     (not (str/blank? text)))
            (raise "Markdown content appears before any header" {}))
          (when-not (str/blank? text)
            (vswap! content conj text)))))
    (vswap! result set-content @path @content)
    @result))

(defn- parse-json
  [s]
  (try
    (json/read-value s json-mapper)
    (catch Exception e
      (raise "Invalid JSON string for idoc" {:error e}))))

(defn- parse-edn
  [s]
  (try
    (edn/read-string s)
    (catch Exception e
      (raise "Invalid EDN string for idoc" {:error e}))))

(defn- normalize-doc
  [doc {:keys [idoc/max-depth]}]
  (let [seen            (IdentityHashMap.)
        ^long max-depth (when max-depth (long max-depth))]
    (letfn [(walk-coll [x depth f]
              (when (.containsKey seen x)
                (raise "Circular reference in idoc document" {:content x}))
              (.put seen x Boolean/TRUE)
              (try
                (f depth)
                (finally
                  (.remove seen x))))

            (walk [x depth]
              (cond
                (map? x)
                (walk-coll
                  x depth
                  (fn [d]
                    (let [next-depth (unchecked-inc ^long d)]
                      (when (and max-depth
                                 (> next-depth max-depth))
                        (raise "Idoc exceeds max depth"
                               {:max-depth max-depth :depth next-depth}))
                      (or
                        (reduce-kv
                          (fn [m k v]
                            (when-not (or (keyword? k) (string? k))
                              (raise
                                "Idoc keys must be keywords or strings"
                                {:key k}))
                            (when (identical? v :json/null)
                              (raise
                                "Literal :json/null is reserved" {:key k}))
                            (when (and (sequential? v)
                                       (not (vector? v)))
                              (raise
                                "Lists are not valid idoc values; use vectors"
                                {:key k}))
                            (let [v' (walk v next-depth)]
                              (if (identical? v v')
                                m
                                (assoc (or m x) k v'))))
                          nil x)
                        x))))

                (vector? x)
                (walk-coll
                  x depth
                  (fn [d]
                    (let [n (count x)]
                      (loop [i 0
                             v nil]
                        (if (< ^long i n)
                          (let [old (nth x i)
                                new (walk old d)]
                            (recur (unchecked-inc ^long i)
                                   (if (identical? old new)
                                     v
                                     (assoc (or v x) i new))))
                          (or v x))))))

                (and (sequential? x)
                     (not (vector? x)))
                (raise "Lists are not valid idoc values; use vectors"
                       {:content x})

                (identical? x :json/null)
                (raise "Literal :json/null is reserved" {})

                (nil? x) :json/null

                :else x))]
      (walk doc 0))))

(defn parse-value
  [attr props opts v]
  (let [fmt (resolve-format attr props)
        doc (cond
              (string? v) (case fmt
                            :json     (parse-json v)
                            :markdown (parse-markdown v)
                            :edn      (parse-edn v))
              (or (map? v) (vector? v)) v

              :else
              (raise "Idoc root must be a map or vector"
                     {:attribute attr :value v}))]
    (when-not (or (map? doc) (vector? doc))
      (raise "Idoc root must be a map or vector"
             {:attribute attr :value doc}))
    (normalize-doc doc opts)))

(defn value-type
  [v]
  (cond
    (integer? v)                      [:db.type/long (long v)]
    (string? v)                       [:db.type/string v]
    (keyword? v)                      [:db.type/keyword v]
    (boolean? v)                      [:db.type/boolean v]
    (instance? Double v)              [:db.type/double (double v)]
    (instance? Float v)               [:db.type/float (float v)]
    (ratio? v)                        [:db.type/bigdec (bigdec v)]
    (number? v)                       [:db.type/double (double v)]
    (symbol? v)                       [:db.type/symbol v]
    (uuid? v)                         [:db.type/uuid v]
    (inst? v)                         [:db.type/instant v]
    (bytes? v)                        [:db.type/bytes v]
    (instance? BigInteger v)          [:db.type/bigint v]
    (instance? clojure.lang.BigInt v) [:db.type/bigint (biginteger v)]
    (instance? BigDecimal v)          [:db.type/bigdec v]
    :else                             [:data v]))
