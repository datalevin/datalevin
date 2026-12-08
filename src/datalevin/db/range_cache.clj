;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0/)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.range-cache
  "Conservative overlap checks for cached native index ranges."
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.index :as idx])
  (:import
   [clojure.lang IPersistentVector]
   [java.util Arrays IdentityHashMap]
   [datalevin.bits Indexable]
   [datalevin.datom Datom]))

(defn range-key?
  [k]
  (and (vector? k)
       (contains? #{:range-datoms :index-range :index-range-size} (first k))))

(deftype Context [schema ^IPersistentVector datoms ^longs aids ^IdentityHashMap
                  encoded])

(defn context
  "Created lazily once per invalidation. A nil schema keeps remote invalidation
  conservative, without adding metadata RPCs to the commit path."
  [schema datoms]
  (when schema
    ;; A commit can supply an eduction over several transaction reports.
    ;; Resolve its datoms and attribute IDs once for all candidate ranges.
    (try
      (let [^IPersistentVector rows (if (vector? datoms) datoms
                                      (into [] datoms))
            aids                    (long-array (count rows))]
        (dotimes [i (alength aids)]
          (let [^Datom row (.nth rows i)
                aid        (:db/aid (get schema (.-a row)))]
            (aset aids i (long (or aid Long/MIN_VALUE)))))
        (Context. schema rows aids (IdentityHashMap.)))
      ;; Failure to resolve the changed attributes must also evict
      ;; conservatively.
      (catch Exception _ nil))))

(defn- custom-attr?
  [schema a]
  (cd/custom-type? (:db/valueType (get schema a))))

(defn- encoded-datom
  "The giant ID is unavailable after a retraction. Encode its entire possible
  ID interval, sharing the already encoded value prefix. Inline values have
  identical lower and upper bytes. Never invoke custom resolvers here."
  [^Context context ^Datom datom]
  (let [^IdentityHashMap encoded (.-encoded context)]
    (or (.get encoded datom)
        (let [^Indexable low (idx/datom->indexable
                               (.-schema context) datom false)
              lo             (b/indexable-bytes low)
              hi             (if (b/giant? low)
                               (b/indexable-bytes
                                 (Indexable.
                                   (.-e low) (.-a low) (.-v low) (.-f low)
                                   (.-b low) c/gmax))
                               lo)
              bounds         [lo hi]]
          (.put encoded datom bounds)
          bounds))))

(defn- bound-aid
  [schema ^Datom bound high?]
  (if-some [a (.-a bound)]
    (long (or (:db/aid (get schema a)) c/a0))
    (if high? c/amax c/a0)))

(defn- unresolved-ref-bound?
  [schema attr value]
  (and (= :db.type/ref (:db/valueType (get schema attr)))
       (some? value)
       (not (integer? value))))

(defn- overlaps?
  [^Context context ^Datom low ^Datom high]
  (let [schema      (.-schema context)
        le          (.-e low)
        he          (.-e high)
        la          (long (bound-aid schema low false))
        ha          (long (bound-aid schema high true))
        ;; Reuse bounds for all changed datoms in this range. Most invalidation
        ;; checks finish using entity/attribute IDs and never encode values.
        lo          (delay (b/indexable-bytes
                             (idx/datom->indexable schema low false)))
        hi          (delay (b/indexable-bytes
                             (idx/datom->indexable schema high true)))
        ^IPersistentVector datoms
        (.-datoms context)
        ^longs aids (.-aids context)]
    (loop [i 0]
      (if (< i (alength aids))
        (let [^Datom datom (.nth datoms i)
              e            (.-e datom)
              a            (.-a datom)
              aid          (aget aids i)]
          (cond
            (or (< e le) (> e he)) (recur (inc i))
            (== aid Long/MIN_VALUE) true
            (or (< aid la) (> aid ha)) (recur (inc i))
            (and (< la aid)
                 (< aid ha)) true
            ;; A commit must not call a custom order function again.
            (or (custom-attr? schema a)
                (custom-attr? schema (.-a low))
                (custom-attr? schema (.-a high))) true
            :else
            (let [[^bytes dl ^bytes dh] (encoded-datom context datom)]
              (if (and (or (< la aid)
                           (not (neg? (Arrays/compareUnsigned dh ^bytes @lo))))
                       (or (< aid ha)
                           (not (pos? (Arrays/compareUnsigned dl ^bytes @hi)))))
                true
                (recur (inc i))))))
        false))))

(defn affected?
  "Return false only when no changed datom can fall within both inclusive
  native ranges: entity IDs and AVG bytes. EAV and AVE apply these
  independently,
  rather than comparing complete datoms lexicographically."
  [^Context context k]
  (if-not context
    true
    (try
      (case (first k)
        :range-datoms
        (let [[_ index low high] k]
          (if (#{:eav :ave} index)
            (overlaps? context low high)
            true))

        (:index-range :index-range-size)
        (let [[_ attr start end] k
              schema             (.-schema context)]
          ;; Lookup refs can move when their identifying attribute changes,
          ;; even if no datom in the queried ref attribute was touched.
          (or (unresolved-ref-bound? schema attr start)
              (unresolved-ref-bound? schema attr end)
              (overlaps? context (d/datom c/e0 attr start)
                                  (d/datom c/emax attr end))))
        true)
      ;; A failed comparison must evict, never fail an already committed write.
      (catch Exception _ true))))
