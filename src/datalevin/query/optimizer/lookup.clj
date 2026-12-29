;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.lookup
  "Price complete scan and probe alternatives on materialized domains."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.optimizer.admission :as admission]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.memo.cost :as cost]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [java.nio.charset StandardCharsets]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

;; Plain value reads amortize cursor setup even on small batches. Filtered
;; domains and bound projections have separate setup and planning costs.
(def ^:const ^long plain-eav-scan-threshold 16)
(def ^:const ^long merged-eav-lookup-threshold 256)

(defn exact-index-key?
  "Whether an indexed probe preserves this bound key without decoding it.
  Keep representation-sensitive and generic values on the checked path."
  [value-type value]
  (case value-type
    (:db.type/long :db.type/ref) (int? value)
    :db.type/boolean (instance? Boolean value)
    false))

;; Guardrail against pathological per-key work. Within this limit, the cost
;; comparison below chooses between indexed probes and a full scan.

(def ^:const ^long multi-lookup-safety-limit 1000000)

(defn probe-cost
  ^double [^long bound-count ^long output-count]
  (let [bound  (double bound-count)
        output (double output-count)]
    (+ (* bound (double c/magic-cost-link-probe))
       (* output (double c/magic-cost-link-retrieval))
       (* (+ bound output) (double c/magic-cost-hash-join)))))

(defn scan-cost
  ^double [^long bound-count ^long scan-count]
  (let [bound (double bound-count)
        scan  (double scan-count)]
    (+ (* scan (double c/magic-cost-init-scan-e))
       (* (+ bound scan) (double c/magic-cost-hash-join)))))

(defn- estimated-probe-cost
  ^double [^long probes ^long scan-count]
  (let [output (Math/ceil (* (double probes) (double c/magic-link-ratio)))]
    (probe-cost probes (long (min scan-count output)))))

(defn multi-lookup-cheaper?
  [^long bound-count ^long scan-count]
  (and (pos? bound-count)
       (<= bound-count multi-lookup-safety-limit)
       (< (estimated-probe-cost bound-count scan-count)
          (scan-cost bound-count scan-count))))

(defn scan-size
  "An optional observation for comparing a scan with bound probes."
  ([database pattern probes]
   (scan-size database :bound-lookup pattern probes))
  ([database operation pattern probes]
   (when (admission/positions? database operation
                               {:attribute (second pattern) :probes probes} 1)
     (allowance/record! operation :scan-count)
     (long (db/-count database pattern)))))

(defn literal-witness
  "A fixed AVE posting supplies at most one witness per entity. Price
  probes against the outer population without projecting it just to count
  keys. If the count is declined, probe the distinct input keys."
  [database attr value ^long rows]
  (if-some [size (scan-size database :literal-witness [nil attr value] rows)]
    (let [n (long size)]
      (:kind (cost/choose :literal-witness
                          {:kind :probe :cost (probe-cost rows (min n rows))}
                          {:kind :posting :cost (scan-cost rows n)})))
    (do (allowance/record! :literal-witness :probe)
        :probe)))

(defn probe?
  "Only for a single bound side with a legal ordinary scan. Retain indexed
  access on a decline within the per-key work limit."
  [database pattern ^long probes]
  (let [use? (and (<= 1 probes multi-lookup-safety-limit)
                  (if-some [n (scan-size database pattern probes)]
                    (multi-lookup-cheaper? probes (long n))
                    true))]
    (allowance/record! :bound-lookup (if use? :probe :full))
    use?))

(defn inline-string-bound?
  [^String s]
  ;; Giant keys truncate their value and append an allocated ID, so they
  ;; cannot serve as exact logical range endpoints.
  (< (alength (.getBytes s StandardCharsets/UTF_8)) c/+val-bytes-wo-hdr+))

(defn inline-key-type
  "Scalar type whose AVE key preserves the supplied value exactly.
  A long can also match a reference when the attribute is unknown."
  [value]
  (cond
    (int? value)                        :db.type/long
    (boolean? value)                    :db.type/boolean
    (uuid? value)                       :db.type/uuid
    (= java.util.Date (class value))    :db.type/instant
    (and (string? value)
         (inline-string-bound? value)
         (.canEncode (.newEncoder StandardCharsets/UTF_8) ^String value))
    :db.type/string
    (and (keyword? value)
         (not (#{c/v0 c/vmax} value))
         (inline-string-bound? (str value)))
    :db.type/keyword))

(defn- covering-attributes
  "Return nil unless AVE can supply every match for this scalar. A generic
  or custom attribute can contain the same value under another encoding.
  Empty attributes (including the implicit function slots) are harmless."
  [database schema key-type]
  (reduce-kv
    (fn [attrs attr {vt :db/valueType noindex? :db/noindex}]
      (cond
        noindex? (reduced nil)
        (or (= vt key-type)
            (and (= key-type :db.type/long)
                 (= vt :db.type/ref)))
        (conj attrs attr)

        ;; A bigint can equal a long. Documents and user codecs may also
        ;; decode to scalars. Other built-in types are disjoint here.
        (and (c/datalog-value-types vt)
             (not= vt :db.type/idoc)
             (not (and (= key-type :db.type/long)
                       (= vt :db.type/bigint))))
        attrs

        (and (admission/positions? database :value-lookup {:attribute attr} 1)
             (not (db/probe-populated? database :ave attr nil nil)))
        attrs

        :else (reduced nil)))
    [] schema))

(defn- price-value-probes [database schema key-type domain]
  (let [n    (count (or domain schema))
        size (when (<= n multi-lookup-safety-limit)
               (scan-size database :value-lookup [nil nil nil] n))]
    (when size
      (let [scope (if domain (select-keys schema domain) schema)]
        (if-let [attrs (covering-attributes database scope key-type)]
          (let [k      (count attrs)
                rows   (long size)
                winner (cost/choose
                         :value-lookup
                         {:kind :full :cost (scan-cost k rows)}
                         {:kind :probe :cost (estimated-probe-cost k rows)})]
            (when (= :probe (:kind winner)) attrs))
          (do (allowance/record! :value-lookup :uncovered) nil))))))

(defn value-attributes
  "Price AVE probes for a fixed value against a full EAV scan. Only the
  attributes allowed by the input binding need to cover the lookup."
  ([database pattern] (value-attributes database pattern nil))
  ([database [e a value] domain]
   (when (and (nil? e)
              (nil? a)
              (or domain (int? value) (boolean? value))
              (db/native-tuples? database))
     (when-let [key-type (inline-key-type value)]
       (price-value-probes database (db/-schema database) key-type domain)))))

(defn bounded-side-cost
  "Stop when even the lower bound loses. A partially priced alternative
  cannot win if the shared account refuses the next batch."
  ^double [database patterns ^long probes ^double incumbent]
  (loop [remaining (seq patterns)
         i         0
         total     (long 0)]
    (timeout/assert-time-left)
    (let [cost (probe-cost probes total)]
      (cond
        (or (nil? remaining)
            (> cost incumbent)
            (= total Long/MAX_VALUE))
        cost

        ;; Reserve at most 64 positions ahead of the current probe.
        (and (zero? (bit-and i 63))
             (not (allowance/admit! :positions :bound-lookup
                                    (min (- probes i) 64))))
        Double/POSITIVE_INFINITY

        :else
        (let [n (long (db/probe-count database (first remaining)))]
          (allowance/record! :bound-lookup :degree-read)
          (recur (next remaining) (inc i) (u/saturating-add total n)))))))

(defn- entity-cost
  ^double [database attr entities ^double scan]
  (let [n (count entities)]
    (cond
      (> n multi-lookup-safety-limit) Double/POSITIVE_INFINITY
      (db/multival? database attr)
      (bounded-side-cost database (map (fn [[_ e]] [e attr nil]) entities)
                         n scan)
      ;; Cardinality one has a free upper bound.
      :else (probe-cost n n))))

(defn- choose-side
  [database attr entities values]
  (let [ne (count entities)
        nv (count values)]
    (cond
      (zero? ne) :entity
      (zero? nv) :value
      (> (min ne nv) multi-lookup-safety-limit) :full
      :else
      (if-some [n (scan-size database [nil attr nil] (+ ne nv))]
        (let [scan   (scan-cost (+ ne nv) (long n))
              entity (entity-cost database attr entities scan)
              best   (min entity scan)]
          ;; Preserve the value, entity, scan tie order.
          (cond
            (and (<= nv multi-lookup-safety-limit)
                 (<= (bounded-side-cost
                       database (map (fn [[_ v]] [nil attr v]) values) nv best)
                     best))
            :value
            (<= entity scan) :entity
            :else :full))
        ;; All three implementations restore both input aliases.
        (if (<= nv ne) :value :entity)))))

(defn bounded-both-strategy
  [database attr entities values]
  (timeout/assert-time-left)
  (let [side (choose-side database attr entities values)]
    (timeout/assert-time-left)
    (allowance/record! :bound-lookup side)
    side))
