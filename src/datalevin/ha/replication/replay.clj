;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.replication.replay
  "Validate and materialize replicated WAL records on the local store."
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.custom-value :as cv]
   [datalevin.ha.replication.store :as store]
   [datalevin.ha.snapshot :as snap]
   [datalevin.ha.util :refer [long-max2]]
   [datalevin.index :as idx]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.storage :as st]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.bits Indexable Retrieved CustomReference]
   [datalevin.interface IStore]
   [java.nio ByteBuffer]))

(defn ha-replay-debug-enabled?
  []
  (u/env-enabled? "HA_REPLAY_DEBUG"))

(defmacro ha-replay-debug!
  [enabled? event data]
  `(when ~enabled?
     (binding [*out* *err*]
       (prn (assoc ~data :ha-replay-debug true :event ~event)))))

(defn assert-contiguous-lsn!
  [expected-from records]
  (let [expected-from (long expected-from)]
    (when (seq records)
      (let [first-lsn (long (:lsn (first records)))]
        (when (not= first-lsn expected-from)
          (raise "Follower txlog replay detected LSN gap"
                 {:error        :ha/txlog-gap
                  :expected-lsn expected-from
                  :actual-lsn   first-lsn})))
      (loop [prev expected-from
             rs   (rest records)]
        (when-let [record (first rs)]
          (let [actual (long (:lsn record))
                want   (unchecked-inc (long prev))]
            (when (not= actual want)
              (raise
                "Follower txlog replay detected non-contiguous LSN"
                {:error        :ha/txlog-non-contiguous
                 :expected-lsn want
                 :actual-lsn   actual}))
            (recur actual (rest rs))))))))

(defn assert-ha-follower-record-terms!
  ([lease source-endpoint records]
   (assert-ha-follower-record-terms! lease source-endpoint records nil))
  ([lease source-endpoint records last-applied-term]
   (when-some [lease-term* (:term lease)]
     (let [lease-term        (long lease-term*)
           last-applied-term (some-> last-applied-term long)]
       (reduce
         (fn [prev-term record]
           (if-some [record-term* (:ha-term record)]
             (let [record-term (long record-term*)]
               (when-not (pos? record-term)
                 (raise
                   "Follower txlog replay record has invalid HA term"
                   {:error           :ha/txlog-record-invalid-term
                    :source-endpoint source-endpoint
                    :lease-term      lease-term
                    :record-lsn      (:lsn record)
                    :record-term     record-term}))
               ;; Catch-up can legitimately span multiple committed leadership
               ;; terms after failover, so older record terms remain valid
               ;; until the follower has actually replayed past them. Once the
               ;; local committed prefix has advanced through a later term,
               ;; later batches must not fall back below that term even if the
               ;; sync source changes.
               (when (> record-term lease-term)
                 (raise
                   "Follower txlog replay record term is ahead of current lease"
                   {:error           :ha/txlog-record-invalid-term
                    :source-endpoint source-endpoint
                    :lease-term      lease-term
                    :record-lsn      (:lsn record)
                    :record-term     record-term}))
               (when (and prev-term
                          (< record-term (long prev-term)))
                 (raise
                   "Follower txlog replay record terms regressed"
                   {:error                :ha/txlog-record-invalid-term
                    :source-endpoint      source-endpoint
                    :lease-term           lease-term
                    :previous-record-term prev-term
                    :record-lsn           (:lsn record)
                    :record-term          record-term}))
               record-term)
             prev-term))
         last-applied-term
         records)))))

(defn- assert-ha-follower-record-term!
  [m record]
  (when-some [record-term* (:ha-term record)]
    (let [record-term (long record-term*)]
      (when-not (pos? record-term)
        (raise
          "Follower txlog replay record has invalid HA term"
          {:error       :ha/txlog-record-invalid-term
           :record-lsn  (:lsn record)
           :record-term record-term}))
      (when-some [authority-term* (:ha-authority-term m)]
        (let [authority-term (long authority-term*)]
          ;; Single-record apply shares the same rule as batch validation:
          ;; historical committed records may trail the current authority term,
          ;; but replay must never advance into a future term.
          (when (> record-term authority-term)
            (raise
              "Follower txlog replay record term is ahead of current authority"
              {:error          :ha/txlog-record-invalid-term
               :record-lsn     (:lsn record)
               :record-term    record-term
               :authority-term authority-term})))))))

(defn- eav-replay-value-aid
  [x]
  (cond
    (instance? Indexable x) (.-a ^Indexable x)
    (instance? Retrieved x) (.-a ^Retrieved x)
    (bytes? x) (let [^bytes bs x]
                 (when (>= (alength bs) Integer/BYTES)
                   (b/avg->aid (ByteBuffer/wrap bs))))
    :else nil))

(defn- eav-replay-values
  [x]
  (cond
    (nil? x) []
    (instance? Indexable x) [x]
    (instance? Retrieved x) [x]
    (instance? java.util.Collection x) x
    (sequential? x) x
    :else []))

(defn- replay-cardinality-one-eav-targets
  [replay-rows]
  (into
   #{}
   (mapcat
    (fn [row]
      (when (vector? row)
        (let [[op dbi e v] row]
          (when (and (= dbi c/eav)
                     (integer? e))
            (case op
              :put
              (when-let [aid (eav-replay-value-aid v)]
                [[(long e) aid]])

              :del-list
              (keep
               (fn [x]
                 (when-let [aid (eav-replay-value-aid x)]
                   [(long e) aid]))
               (eav-replay-values v))

              [])))))
    replay-rows)))

(defn- replay-indexable-for-existing-eav
  [kv-store props e aid existing]
  (cond
    (instance? Indexable existing)
    existing

    (instance? Retrieved existing)
    (let [^Retrieved r existing
          v            (.-v r)]
      (if (instance? CustomReference v)
        (cd/indexable e aid (.-reference ^CustomReference v))
        (let [g              (or (.-g r) c/normal)
              value          (idx/retrieved->v kv-store r)
              ^Indexable idx (b/indexable (long e)
                                          aid
                                          value
                                          (idx/value-type props)
                                          (long g))]
          (Indexable. (long e) aid value (.-f idx) (.-b idx) g))))

    :else
    nil))

(defn- cardinality-one-eav-cleanup-row-set
  [^Indexable idx e]
  (cond-> [[:del-list c/ave idx [(long e)] :avg :id]
           [:del-list c/eav (long e) [idx] :id :avg]]
    (not= c/normal (.-g idx))
    (conj [:del c/giants (.-g idx) :id])
    (= c/type-custom (.-f idx))
    (conj [:del c/custom-values
           (cv/reference-id (.-reference ^CustomReference (.-v idx))) :id])))

(defn- ha-cardinality-one-eav-cleanup-rows
  [store kv-store replay-rows]
  (if-not (instance? IStore store)
    []
    (let [schema         (i/schema store)
          attrs          (i/attrs store)
          eav-list-cache (volatile! {})
          targets        (sort-by (fn [[e aid]] [e aid])
                                  (replay-cardinality-one-eav-targets
                                   replay-rows))]
      (vec
       (mapcat
        (fn [[e aid]]
          (let [attr  (get attrs aid)
                props (get schema attr)]
            (when (and props
                       (not= :db.cardinality/many
                             (:db/cardinality props)))
              (mapcat
               (fn [existing]
                 (when (and (some? (eav-replay-value-aid existing))
                            (= aid (eav-replay-value-aid existing)))
                   (when-let [idx (replay-indexable-for-existing-eav
                                   kv-store props e aid existing)]
                     (cardinality-one-eav-cleanup-row-set idx e))))
               (let [cache @eav-list-cache]
                 (if (contains? cache e)
                   (get cache e)
                   (let [existing-list (i/get-list kv-store
                                                   c/eav
                                                   (long e)
                                                   :id
                                                   :avg)]
                     (vreset! eav-list-cache
                              (assoc cache e existing-list))
                     existing-list)))))))
        targets)))))

(defn apply-ha-follower-txlog-record!
  [m record reopen-store current-state with-store-swap]
  (let [store       (:store m)
        kv-store    (store/raw-local-kv-store m current-state)
        rows        (:rows record)
        ops         (:ops record)
        replay-rows (cond
                      (sequential? rows) (vec rows)
                      (sequential? ops)  (vec ops)
                      :else              nil)]
    (when-not kv-store
      (raise "Follower txlog replay requires a local KV store"
             {:error :ha/follower-missing-store}))
    (assert-ha-follower-record-term! m record)
    (cond
      replay-rows
      (let [schema-overrides
            (reduce
              (fn [overrides [op dbi attr props]]
                (if (= dbi c/schema)
                  (case op
                    :put (assoc overrides attr props)
                    :del (dissoc overrides attr)
                    overrides)
                  overrides))
              {} replay-rows)
            replayed-max-gt
            (reduce
              (fn [^long acc [op dbi k]]
                (if (and (= op :put)
                         (= dbi c/giants)
                         (integer? k))
                  (long-max2 acc (unchecked-inc (long k)))
                  acc))
              0 replay-rows)
            next-state
            (do
              ;; Cleanup depends on the follower's current EAV contents. Derive
              ;; it under the same write lock that serializes WAL append and
              ;; LMDB materialization; otherwise adjacent records can both
              ;; observe the same old cardinality-one value and leave a stale
              ;; duplicate behind.
              (kv/mirror-replayed-txlog-record!
                kv-store
                record
                #(ha-cardinality-one-eav-cleanup-rows
                   store kv-store replay-rows)
                {:replay-skipped? true})
              (when (and (instance? IStore store)
                         (pos? (long replayed-max-gt)))
                (st/sync-max-gt-floor! store replayed-max-gt))
              (if (and (instance? IStore store)
                       (seq schema-overrides))
                (let [reopen-info (store/ha-local-store-reopen-info
                                    m current-state)]
                  (with-store-swap
                    (fn []
                      (snap/close-ha-local-store! m)
                      (try
                        (reopen-store m reopen-info)
                        (catch Throwable e
                          (raise
                            "HA follower schema replay failed to reopen "
                            "local store"
                            {:error       :ha/follower-schema-reopen-failed
                             :record-lsn  (:lsn record)
                             :reopen-info reopen-info
                             :message     (ex-message e)
                             :data        (ex-data e)
                             :state
                             (-> m
                                 (assoc store/ha-local-store-reopen-info-key
                                        reopen-info
                                        :dt-db nil)
                                 (dissoc :engine :index))}))))))
                m))
            debug?            (ha-replay-debug-enabled?)
            readback-kv-store (when debug?
                                (store/raw-local-kv-store
                                  next-state current-state))
            probe-eid         (when debug?
                                (some->> replay-rows
                                         (keep (fn [[op dbi k]]
                                                 (when (and (= op :put)
                                                            (= dbi c/eav)
                                                            (integer? k))
                                                   (long k))))
                                         first))
            readback
            (when readback-kv-store
              {:lsn         (long (:lsn record))
               :payload-lsn (store/read-kv-info-lsn
                              readback-kv-store c/wal-local-payload-lsn)
               :meta-max-tx (long (or (try
                                        (i/get-value readback-kv-store
                                                     c/meta
                                                     :max-tx
                                                     :attr
                                                     :long)
                                        (catch Throwable _
                                          nil))
                                      0))
               :probe-eid   probe-eid
               :probe-eav-list
               (when probe-eid
                 (try
                   (vec (i/get-list readback-kv-store
                                    c/eav
                                    probe-eid
                                    :id
                                    :avg))
                   (catch Throwable _
                     nil)))})
            next-state        (if debug?
                                (assoc next-state
                                       :ha-follower-last-apply-readback
                                       readback)
                                (dissoc next-state
                                        :ha-follower-last-apply-readback))]
        (ha-replay-debug!
          debug?
          :apply-ha-follower-record
          {:record-lsn        (long (:lsn record))
           :ha-node-id        (:ha-node-id next-state)
           :ha-local-endpoint (:ha-local-endpoint next-state)
           :ha-term           (some-> (:ha-term record) long)
           :row-count         (count replay-rows)
           :rows              replay-rows
           :readback          readback
           :source-endpoint   (:ha-follower-source-endpoint next-state)
           :leader-endpoint   (:ha-follower-leader-endpoint next-state)})
        (when (instance? IStore (:store next-state))
          (when-let [target-max-tx
                     (some->> replay-rows
                              (keep (fn [[op dbi k v]]
                                      (when (and (= op :put)
                                                 (= dbi c/meta)
                                                 (= k :max-tx)
                                                 (integer? v))
                                        (long v))))
                              last)]
            (st/sync-max-tx-floor! (:store next-state) (long target-max-tx))
            (ha-replay-debug!
              debug?
              :apply-ha-follower-record-max-tx
              {:record-lsn        (long (:lsn record))
               :ha-node-id        (:ha-node-id next-state)
               :ha-local-endpoint (:ha-local-endpoint next-state)
               :target-max-tx     (long target-max-tx)
               :store-max-tx      (long (i/max-tx (:store next-state)))})))
        next-state)

      :else
      (raise "Follower txlog replay record is missing rows"
             {:error  :ha/follower-invalid-record
              :record record}))))

(defn apply-ha-follower-txlog-records!
  "Replay consecutive data records together, refreshing schema between groups."
  [m records apply-record!]
  (reduce
    (fn [m records]
      (if (or (= 1 (count records))
              (not (kv/batchable-replay-record? (first records)))
              (ha-replay-debug-enabled?))
        (reduce apply-record! m records)
        (let [store    (:store m)
              kv-store (store/raw-local-kv-store m)]
          (when-not kv-store
            (raise "Follower txlog replay requires a local KV store"
                   {:error :ha/follower-missing-store}))
          (doseq [record records] (assert-ha-follower-record-term! m record))
          (kv/mirror-replayed-txlog-records!
            kv-store records
            (fn [writing record]
              (ha-cardinality-one-eav-cleanup-rows
                store writing (:rows record))))
          (when (instance? IStore store)
            (let [[max-gt max-tx]
                  (reduce
                    (fn [[^long gt ^long tx] [op dbi k v]]
                      (cond
                        (and (= op :put)
                             (= dbi c/giants)
                             (integer? k))
                        [(long-max2 gt (inc (long k))) tx]
                        (and (= op :put)
                             (= dbi c/meta)
                             (= k :max-tx)
                             (integer? v))
                        [gt (long-max2 tx (long v))]
                        :else [gt tx]))
                    [0 0] (mapcat #(or (:rows %) (:ops %)) records))]
              (when (pos? (long max-gt))
                (st/sync-max-gt-floor! store max-gt))
              (when (pos? (long max-tx))
                (st/sync-max-tx-floor! store max-tx))))
          (dissoc m :ha-follower-last-apply-readback))))
    m (partition-by kv/batchable-replay-record? records)))
