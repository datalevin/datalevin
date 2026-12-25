;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.range
  "Datom ranges, counts and point lookups using the caller's schema view."
  (:require
   [datalevin.binding.cpp :as cpp]
   [datalevin.binding.cpp.cardinality :as card]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.index :as idx
    :refer [datom->indexable index->dbi index->ktype index->vtype
            index->k index->v]]
   [datalevin.interface
    :refer [get-value list-range list-range-first list-range-count
            list-count key-range-list-count key-range-count
            list-range-first-n get-list list-range-filter-count
            list-range-some]]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as lmdb]
   [datalevin.scan :as scan]
   [datalevin.storage.read :as reads]
   [datalevin.storage.scan :as scans
    :refer [av-entities datom-pred->kv-pred ea->avg-buffer kv->datom
            retrieved->datom]]
   [datalevin.storage.write :as write])
  (:import
   [datalevin.bits Indexable]
   [datalevin.datom Datom]
   [datalevin.interface IStore]))

(defn stored-cardinality
  "Read the maintained AVE counter. Missing counters never trigger a scan."
  [lmdb aid]
  (get-value lmdb c/meta (card/count-key aid) :int-int :id))

(defn fetch
  [lmdb schema attrs datom]
  (cd/with-snapshot lmdb
    (let [[kr [_ lv :as vr]] (reads/eav-range lmdb schema datom datom)
          ds                 (mapv #(retrieved->datom lmdb attrs %)
                                   (list-range lmdb c/eav kr :id vr :avg))]
      (if (and (some? (:v datom))
               (or (b/giant? lv)
                   (cd/custom-type? (:db/valueType (schema (:a datom))))))
        (filterv #(write/value-equal? (:v datom) (:v %)) ds)
        ds))))

(defn populated?
  [lmdb schema index low-datom high-datom]
  (let [^Datom low-datom  low-datom
        ^Datom high-datom high-datom
        e                 (.-e low-datom)
        a                 (.-a low-datom)]
    (if (and (identical? index :eav)
             (== e (.-e high-datom))
             (keyword? a)
             (= a (.-a high-datom))
             (identical? (.-v low-datom) c/v0)
             (identical? (.-v high-datom) c/vmax))
      (when (ea->avg-buffer schema lmdb e a) true)
      (let [lk  (index->k index lmdb schema low-datom false)
            hk  (index->k index lmdb schema high-datom true)
            lv  (index->v index lmdb schema low-datom false)
            hv  (index->v index lmdb schema high-datom true)
            eav (= index :eav)
            v   (.-v low-datom)]
        ;; Exact giant bounds cover every ID with the same encoded prefix.
        ;; A different value in that bucket cannot prove membership.
        (if (and (b/giant? (if eav lv lk))
                 (= a (.-a high-datom))
                 (write/value-equal? v (.-v high-datom)))
          (list-range-some
            lmdb (index->dbi index)
            (fn [k value]
              (write/value-equal? v (idx/retrieved->v lmdb (if eav value k))))
            [:closed lk hk] (index->ktype index)
            [:closed lv hv] (index->vtype index) false)
          (list-range-first
            lmdb (index->dbi index)
            [:closed lk hk] (index->ktype index)
            [:closed lv hv] (index->vtype index)))))))

(defn size
  [lmdb schema index low-datom high-datom]
  (list-range-count
    lmdb (index->dbi index)
    [:closed
     (index->k index lmdb schema low-datom false)
     (index->k index lmdb schema high-datom true)] (index->ktype index)))

(defn a-size
  [^IStore this lmdb schema a]
  (if (:db/aid (schema a))
    (when-not (.closed? this)
      (key-range-list-count
        lmdb c/ave
        [:closed
         (datom->indexable lmdb schema (d/datom c/e0 a nil) false)
         (datom->indexable lmdb schema (d/datom c/emax a nil) true)] :avg))
    0))

(defn default-ratio
  [^IStore this lmdb schema a]
  (let [{:db/keys [aid unique noindex]} (schema a)]
    (if (or unique noindex (nil? aid))
      1.0
      (cd/with-snapshot lmdb
        (if-some [n (stored-cardinality lmdb aid)]
          (if (zero? (long n)) 1.0 (/ (double (.a-size this a)) (long n)))
          (scans/legacy-fanout lmdb schema a (.a-size this a)))))))

(defn v-size
  [lmdb schema v]
  (reduce-kv
    (fn [total _ props]
      (if (identical? (:db/valueType props) :db.type/ref)
        (let [aid (:db/aid props)
              vt  (idx/storage-type lmdb props)]
          (+ ^long total
             ^long (list-count
                     lmdb c/ave (b/indexable nil aid v vt c/gmax) :avg)))
        total))
    0 schema))

(defn av-size
  [lmdb schema a v]
  (if (cd/custom-type? (:db/valueType (schema a)))
    (count (av-entities lmdb schema a v))
    (let [key (datom->indexable lmdb schema (d/datom c/e0 a v) false)]
      (if (b/giant? key)
        (scans/scan-giant-av lmdb list-range-filter-count key)
        (list-count lmdb c/ave key :avg)))))

(defn av-range-size
  [lmdb schema a lv hv]
  (key-range-list-count
    lmdb c/ave
    [:closed
     (datom->indexable lmdb schema (d/datom c/e0 a lv) false)
     (datom->indexable lmdb schema (d/datom c/emax a hv) true)]
    :avg))

(defn cardinality
  [lmdb schema a]
  (let [props (schema a)
        aid   (:db/aid props)]
    (if (and aid
             (not (:db/noindex props)))
      (or (stored-cardinality lmdb aid)
          ;; Existing databases acquire a counter on the first write.
          (key-range-count
            lmdb c/ave
            [:closed
             (datom->indexable lmdb schema (d/datom c/e0 a nil) false)
             (datom->indexable lmdb schema (d/datom c/emax a nil) true)]
            :avg))
      0)))

(defn tail
  [lmdb schema attrs index high-datom low-datom]
  (cd/with-snapshot lmdb
    (retrieved->datom
      lmdb attrs
      (list-range-first
        lmdb (index->dbi index)
        [:closed-back (index->k index lmdb schema high-datom true)
         (index->k index lmdb schema low-datom false)] (index->ktype index)
        [:closed-back
         (index->v index lmdb schema high-datom true)
         (index->v index lmdb schema low-datom false)]
        (index->vtype index)))))

(defn e-datoms
  [lmdb attrs e]
  (cd/with-snapshot lmdb
    (mapv #(kv->datom lmdb attrs e %)
          (get-list lmdb c/eav e :id :avg))))

(defn e-first-datom
  [lmdb attrs e]
  (cd/with-snapshot lmdb
    (when-let [avg (get-value lmdb c/eav e :id :avg true)]
      (kv->datom lmdb attrs e avg))))

(defn av-datoms
  [lmdb schema a v]
  (mapv #(d/datom % a v) (av-entities lmdb schema a v)))

(defn av-first-e
  [lmdb schema a v]
  (if (cd/custom-type? (:db/valueType (schema a)))
    (first (av-entities lmdb schema a v))
    (let [^Indexable i
          (datom->indexable lmdb schema (d/datom c/e0 a v) false)]
      (if (b/giant? i)
        (scans/scan-giant-av lmdb list-range-some i)
        (get-value lmdb c/ave i :avg :id true)))))

(defn ea-first-datom
  [lmdb schema e a]
  (cd/with-snapshot lmdb
    (when-let [bf (ea->avg-buffer schema lmdb e a)]
      (idx/avg-buffer->datom lmdb bf e a))))

(defn v-datoms
  [lmdb schema rschema v]
  (mapcat
    (fn [attr]
      (let [props (schema attr)
            aid   (:db/aid props)
            vt    (idx/storage-type lmdb props)]
        (when-let [es (not-empty (get-list
                                   lmdb c/ave
                                   (b/indexable nil aid v vt c/gmax)
                                   :avg :id))]
          (map #(d/datom % attr v) es))))
    (:db.type/ref rschema)))

(defn size-filter
  [lmdb schema attrs index pred low-datom high-datom]
  (list-range-filter-count
    lmdb (index->dbi index)
    (if (nil? pred)
      (constantly true)
      (datom-pred->kv-pred lmdb attrs index pred))
    [:closed (index->k index lmdb schema low-datom false)
     (index->k index lmdb schema high-datom true)] (index->ktype index)
    [:closed (index->v index lmdb schema low-datom false)
     (index->v index lmdb schema high-datom true)] (index->vtype index)
    true))

(defn datom-slice
  "Decode an inclusive range in traversal order. Use :all for no row cap."
  [lmdb schema attrs index direction start end limit]
  (cd/with-snapshot lmdb
    (let [back? (identical? direction :closed-back)
          dbi   (index->dbi index)
          kr    [direction (index->k index lmdb schema start back?)
                 (index->k index lmdb schema end (not back?))]
          kt    (index->ktype index)
          vr    [direction (index->v index lmdb schema start back?)
                 (index->v index lmdb schema end (not back?))]
          vt    (index->vtype index)
          rows  (cond
                  (identical? :all limit) (list-range lmdb dbi kr kt vr vt)
                  back? (list-range-first-n lmdb dbi limit kr kt vr vt)
                  :else (scan/list-range-first-n lmdb dbi limit kr kt vr vt))]
      (mapv #(retrieved->datom lmdb attrs %) rows))))

(defn read-ea-first-value
  [lmdb schema e a decode]
  (let [native (kv/raw-lmdb lmdb)
        props  (schema a)
        aid    (:db/aid props)]
    (if (:datalog-prepare? (lmdb/request-context native))
      (when aid
        (cpp/read-resolution-value native lmdb e aid decode))
      (cd/with-snapshot lmdb
        (if (and (lmdb/writing? native)
                 (Thread/holdsLock (lmdb/write-txn native))
                 ;; Ordinary scalar decoding cannot reenter user codecs.
                 (case (:db/valueType props)
                   (:db.type/long :db.type/float :db.type/double
                    :db.type/boolean :db.type/string :db.type/keyword
                    :db.type/symbol :db.type/instant :db.type/uuid
                    :db.type/bytes :db.type/bigint :db.type/bigdec
                    :db.type/ref) true
                   false))
          (cpp/read-resolution-value native lmdb e aid decode)
          (when-let [bf (ea->avg-buffer lmdb e aid)]
            (decode lmdb bf)))))))

(defn filtered-datom-range
  "Scan inclusive bounds in traversal order against one schema snapshot."
  [lmdb schema attrs index pred direction start end scan-range]
  (let [back? (identical? direction :closed-back)]
    (scan-range
      lmdb (index->dbi index)
      (datom-pred->kv-pred lmdb attrs index pred)
      [direction (index->k index lmdb schema start back?)
       (index->k index lmdb schema end (not back?))]
      (index->ktype index)
      [direction (index->v index lmdb schema start back?)
       (index->v index lmdb schema end (not back?))]
      (index->vtype index))))
