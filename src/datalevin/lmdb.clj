;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.lmdb
  "Private API for local LMDB Key Value Store.
  Public API is in datalevin.interface"
  (:refer-clojure :exclude [load sync])
  (:require
   [clojure.edn :as edn]
   [clojure.string :as s]
   [clojure.pprint :as p]
   [taoensso.nippy :as nippy]
   [datalevin.async :as a]
   [datalevin.bits :as b]
   [datalevin.client.snapshot :as remote-read]
   [datalevin.util :as u :refer [raise]]
   [datalevin.constants :as c]
   [datalevin.interface
    :as i
    :refer [close-kv list-dbis entries get-range open-dbi transact-kv clear-dbi
            env-dir copy open-transact-kv close-transact-kv abort-transact-kv
            stat env-opts dbi-opts kv-info]])
  (:import
   [datalevin.async IAsyncWork]
   [datalevin.cpp Util]
   [datalevin.utl WriterContext]
   [clojure.lang IPersistentVector]
   [java.io Writer PushbackReader FileOutputStream FileInputStream
    DataOutputStream
    DataInputStream IOException]
   [java.lang RuntimeException]
   [java.nio ByteBuffer]
   [java.util IdentityHashMap]
   [java.util.concurrent.locks ReentrantReadWriteLock]
   [java.util.concurrent ScheduledExecutorService ScheduledFuture TimeUnit]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn with-dbi-drop [kv dbi-name f]
  (let [guard (.writeLock ^ReentrantReadWriteLock
                          (:catalog-lock @(kv-info kv)))]
    ;; A reader can be waiting for this writer. Never wait for it here.
    (when-not (.tryLock guard)
      (raise "Cannot drop a DBI while the database catalog is in use"
             {:error :transaction/active-readers :dbi dbi-name}))
    (try (f)
         (finally (.unlock guard)))))

(defprotocol IWriterContext
  (^WriterContext writer-context [view]
    "Return the native writer's owned mutable context, or nil for other
  views."))

(extend-protocol IWriterContext
  Object
  (writer-context [_] nil)
  nil
  (writer-context [_] nil))

(defn ^:no-doc request-context
  "Read the current request from a batch-owned native writer context."
  [view]
  (when-let [^WriterContext context (writer-context view)]
    (.requestContext context)))

(defn ^:no-doc row-capture
  [view]
  (when-let [^WriterContext context (writer-context view)]
    (.rowCapture context)))

(defn ^:no-doc storage-staged
  [view]
  (when-let [^WriterContext context (writer-context view)]
    (.storageStaged context)))

(defn ^:no-doc prepare-flush
  [view]
  (when-let [^WriterContext context (writer-context view)]
    (.prepareFlush context)))

(defn ^:no-doc transaction-failed
  [view]
  (when-let [^WriterContext context (writer-context view)]
    (.transactionFailed context)))

(defn read-env-opts
  "Read the current environment options for internal lookups without copying
  the local KV info map. The returned map can also contain runtime state;
  use `env-opts` for reporting, persistence, or passing options to another env."
  [db]
  (if-let [info (kv-info db)]
    @info
    (env-opts db)))

(defprotocol IBuffer
  (put-key [this data k-type] "put data in key buffer")
  (put-val [this data v-type] "put data in val buffer"))

(defprotocol IRange
  (range-info [this range-type k1 k2 kt]
    "return key range information for kv iterators")
  (list-range-info [this k-range-type k1 k2 kt v-range-type b1 b2 vt]
    "return key value range information for list iterators"))

(defprotocol IRtx
  (reset [this] "reset a read only transaction")
  (renew [this] "renew a read only transaction")
  (read-only? [this] "is this a read only transaction"))

(defprotocol ITransactionState
  (restore-transaction-state! [state db]
    "Restore derived mutable state from authoritative native rows."))

(defprotocol ITransactionRollback
  (transaction-states [rtx]
    "Borrow this writer's recovery participants for frozen-row retry.")
  (enlist-transaction-state! [rtx identity state]
    "Retain one recovery participant per shared state identity in this writer.")
  (commit-transaction-state! [rtx]
    "Discard recovery participants after the native transaction commits."))

(defprotocol ITransactionCommitBoundary
  (commit-with-publication! [boundary commit!]
    "Serialize cache publication with the native commit."))

(def ^:private commit-boundary-key (Object.))

(defn transaction-commit-boundary
  [rtx]
  (when-let [^java.util.IdentityHashMap states (transaction-states rtx)]
    (.get states commit-boundary-key)))

(defn enlist-commit-boundary!
  [rtx boundary]
  ;; Keep the same boundary when a frozen WAL plan is replayed after map growth.
  (enlist-transaction-state! rtx commit-boundary-key boundary))

(defn enlist-transaction-states!
  "Retain the original recovery identities when retrying frozen rows."
  [rtx states]
  (doseq [^java.util.Map$Entry entry
          (when states (.entrySet ^java.util.IdentityHashMap states))]
    (enlist-transaction-state! rtx (.getKey entry) (.getValue entry))))

(defn restore-transaction-states!
  "Refresh all participants after replay, before publishing its native result."
  [states db]
  (doseq [state (when states (.values ^java.util.IdentityHashMap states))]
    (restore-transaction-state! state db)))

(defprotocol ICompress
  (key-bf [this] "return the working buffer for key compression")
  (val-bf [this] [this size]
          "Return value scratch, growing on demand to size."))

(defprotocol IDB
  (dbi [this] "Return the underlying dbi")
  (dbi-name [this] "Return string name of the dbi")
  (put-read-key [this rtx data k-type]
    "Encode a lookup key into rtx using this DBI's codec.")
  (put [this txn] [this txn append?]
    "Put kv pair given in `put-key` and `put-val` of dbi")
  (del [this txn] [this txn all?]
    "Delete the key given in `put-key` of dbi")
  (get-kv [this rtx]
    "Get value of the key given in `put-key` of rtx, return a byte buffer")
  (get-key-rank [this rtx]
    "Get the rank (0-based position) of the key given in `put-key` of rtx.
     Returns nil if the key does not exist.")
  (get-key-by-rank [this rtx rank]
    "Get the key-value at the given rank. Returns [key-buffer value-buffer] or
  nil.")
  (iterate-kv [this rtx cur k-range k-type v-type]
    "Return an Iterable of key-values, given the key range")
  (iterate-key [this rtx cur k-range k-type]
    "Return an Iterable based on key range only")
  (iterate-key-sample [this rtx cur indices k-range k-type]
    "Return an Iterable of a sample of keys given key range, and an array
    of indices.")
  (iterate-list [this rtx cur k-range k-type v-range v-type]
    "Return an Iterable of key-values given key range and value range,
     applicable only to list dbi")
  (iterate-list-sample
    [this rtx cur indices k-range k-type]
    "Return an Iterable of a sample of key-values given key range,
    and an array of indices, applicable only to list dbi")
  (iterate-list-key-range-val-full [this crt cur k-range k-type]
    "Return an Iterable that walks all values of given key range forwardly,
     applicable only to list dbi")
  (iterate-list-val-full [this rtx cur]
    "Return a IListRandKeyValIterable,
     which allows randomly seek key and iterate all its values forwardly,
     applicable only to list dbi")
  (get-cursor [this rtx] "Get a reusable read-only cursor")
  (cursor-count [this cur] "get number of list items under the cursor")
  (close-cursor [this cur] "Close cursor")
  (return-cursor [this cur] "Return a read-only cursor after use"))

(defprotocol IKV
  (k [this] "Key of a key value pair")
  (v [this] "Value of a key value pair"))

(defprotocol IBorrowedKVIterator
  (current-kv [this]
    "A reusable KV view of the current iterator position. Read only after a
     successful hasNext; consume synchronously before advancing or closing.
     Neither the view nor its buffers may be retained."))

(defprotocol IListRandKeyValIterable
  (val-iterator [this]
    "Return an IListRandKeyValIterator that can seek random key and iterate
     its values forwardly. Use with `with-open`."))

(defprotocol IListRandKeyValIterator
  (seek-key [this k-value k-type])
  (has-next-val [this])
  (next-val [this]))

(defprotocol IWriting
  "Used to mark the DB so that it should use the write-txn"
  (writing? [db] "return true if this db should use write-txn")
  (write-txn [db]
    "return deref'able object that is the write-txn or a mutex for locking")
  (mark-write [db] "return a new db what uses write-txn")
  (reset-write [db] "Reset buffers for writing"))

(defmacro with-read-txn
  "Bind txn to the current writer or borrow a thread-local reader for body.
  :reader always borrows a reader, including on query workers.
  :snapshot pins a reader on read views and binds nil on writing views,
  where callbacks can replace the writer. Only borrowed readers are returned."
  [[txn db mode] & body]
  (let [env    (gensym "env")
        writer (case mode
                 :reader false
                 (nil :snapshot) `(writing? ~env))]
    `(let [~env      ~db
           writing?# ~writer
           ~txn      (if writing?#
                       ~(when (nil? mode) `@(write-txn ~env))
                       (i/get-rtx ~env))]
       (try
         ~@body
         (finally
           (when (and (not writing?#)
                      ~txn)
             (i/return-rtx ~env ~txn)))))))

;; A context can be shared by matching workers. Native readers stay on
;; their owning thread. Aliases share the same environment identity.
(defrecord ReadContext
    [env lmdb ^long version cache ^long generation schema-view indexes
     explicit?])

(def ^:private ^ThreadLocal contexts (ThreadLocal.))

(defn read-contexts [] (.get contexts))

(defn read-context ^ReadContext [kv]
  (loop [active (read-contexts)]
    (when-let [^ReadContext ctx (first active)]
      (if (or (identical? kv (.-lmdb ctx))
              (and (identical? (kv-info kv) (.-env ctx))
                   (= (writing? kv) (neg? (.-version ctx)))))
        ctx
        (recur (next active))))))

(defn with-read-contexts [active f]
  (let [previous (read-contexts)]
    (.set contexts active)
    (try (f)
         (finally
           (if previous (.set contexts previous) (.remove contexts))))))

(defn read-index
  "Share a snapshot of an index across nested reads and query workers."
  [^ReadContext ctx key open release]
  (let [^IdentityHashMap indexes @(.-indexes ctx)]
    (locking indexes
      (if-let [entry (.get indexes key)]
        (first entry)
        (let [index (open)]
          (.put indexes key [index release])
          index)))))

(defn- release-read-resources! [resources primary]
  ;; Snapshot the entries since closing a range removes it from the registry.
  (let [entries (when (realized? resources)
                  (.toArray (.values ^IdentityHashMap @resources)))
        failure
        (reduce
          (fn [^Throwable error [resource release]]
            (try
              (release resource)
              error
              (catch Throwable t
                (when (and error
                           (not (identical? error t)))
                  (.addSuppressed error t))
                (or error t))))
          primary entries)]
    (when failure (throw failure))))

(defn- with-read-registry [f]
  (let [resources (delay (IdentityHashMap.))
        result    (try
                    (f resources)
                    (catch Throwable t
                      (release-read-resources! resources t)))]
    (when (realized? resources)
      (release-read-resources! resources nil))
    result))

(def ^:private ^ThreadLocal cursor-scopes (ThreadLocal.))

(defn read-cursors
  "Return the innermost cursor registry for this thread and environment."
  ^IdentityHashMap [kv]
  (when-let [scopes (.get cursor-scopes)]
    (let [env (kv-info kv)]
      (some (fn [[owner cursors]] (when (identical? env owner) @cursors))
            scopes))))

(defn with-read-cursors
  "Release any unclosed ranges before returning this thread's reader."
  [lmdb f]
  (with-read-registry
    (fn [cursors]
      (let [previous (.get cursor-scopes)]
        (.set cursor-scopes (cons [(kv-info lmdb) cursors] previous))
        (try (f)
             (finally
               (if previous
                 (.set cursor-scopes previous)
                 (.remove cursor-scopes))))))))

(defn with-read-resources
  "Protect the catalog from DBI drops for the lifetime of the outer reader."
  [env f]
  (with-read-registry
    (fn [indexes]
      (u/with-lock (.readLock ^ReentrantReadWriteLock (:catalog-lock @env))
        (f indexes)))))

(defn assert-writable! [kv]
  (remote-read/assert-writable! kv)
  (when (some #(and (.-explicit? ^ReadContext %)
                    (identical? (kv-info kv) (.-env ^ReadContext %)))
              (read-contexts))
    (raise "Cannot write inside a read transaction"
           {:error :transaction/read-only})))

(deftype RangeContext [^boolean forward?
                       ^boolean include-start?
                       ^boolean include-stop?
                       start-bf
                       stop-bf])

(defn range-table
  "Provide context for range iterators"
  [range-type b1 b2]
  (case range-type
    :all               (RangeContext. true false false nil nil)
    :all-back          (RangeContext. false false false nil nil)
    :at-least          (RangeContext. true true false b1 nil)
    :at-most-back      (RangeContext. false true false b1 nil)
    :at-most           (RangeContext. true false true nil b1)
    :at-least-back     (RangeContext. false false true nil b1)
    :closed            (RangeContext. true true true b1 b2)
    :closed-back       (RangeContext. false true true b1 b2)
    :closed-open       (RangeContext. true true false b1 b2)
    :closed-open-back  (RangeContext. false true false b1 b2)
    :greater-than      (RangeContext. true false false b1 nil)
    :less-than-back    (RangeContext. false false false b1 nil)
    :less-than         (RangeContext. true false false nil b1)
    :greater-than-back (RangeContext. false false false nil b1)
    :open              (RangeContext. true false false b1 b2)
    :open-back         (RangeContext. false false false b1 b2)
    :open-closed       (RangeContext. true false true b1 b2)
    :open-closed-back  (RangeContext. false false true b1 b2)
    (raise "Unknown range type" range-type {})))

(defn ^:no-doc resume-range
  "Move the start of a scan to key, retaining its direction and stop bound."
  [^RangeContext context key include-key?]
  (let [forward? (.-forward? context)
        stop     (.-stop-bf context)]
    (if (some? stop)
      [(if (.-include-stop? context)
         (if include-key?
           (if forward? :closed :closed-back)
           (if forward? :open-closed :open-closed-back))
         (if include-key?
           (if forward? :closed-open :closed-open-back)
           (if forward? :open :open-back)))
       key stop]
      [(if include-key?
         (if forward? :at-least :at-most-back)
         (if forward? :greater-than :less-than-back))
       key])))

(defprotocol IKVTxable (kv-txable? [_]))

(extend-type Object IKVTxable (kv-txable? [_] false))
(extend-type nil IKVTxable (kv-txable? [_] false))

(deftype KVTxData [op
                   ^String dbi-name
                   k
                   v
                   kt
                   vt
                   flags]
  IKVTxable
  (kv-txable? [_] true))

(deftype ^:no-doc DatomKVTxData
  [^long e ^bytes avg ^boolean added? ^boolean no-overwrite?])

(def ^:const ^:no-doc blind-unique-collision-type
  ::blind-unique-collision)

(defn ^:no-doc blind-unique-collision?
  [e]
  (= blind-unique-collision-type (:type (ex-data e))))

(defmethod print-method KVTxData
  [^KVTxData d, ^Writer w]
  (.write w (pr-str [(.-op d) (.-dbi-name d) (.-k d) (.-v d) (.-kt d)
                     (.-vt d)])))

(defn kv-tx
  ([op dbi k]
   (KVTxData. op dbi k nil nil nil nil))
  ([op dbi k v]
   (if (= op :del)
     (KVTxData. op dbi k nil v nil nil)
     (KVTxData. op dbi k v nil nil nil)))
  ([op dbi k v kt]
   (KVTxData. op dbi k v kt nil nil))
  ([op dbi k v kt vt]
   (KVTxData. op dbi k v kt vt nil))
  ([op dbi k v kt vt f]
   (KVTxData. op dbi k v kt vt f)))

(definline ^:no-doc datom-kv-tx
  "Use ordinary EAV operations for unindexed attributes so WAL replay and
   native batches preserve the same index participation. Inline the five-arg
   constructor call to keep the indexed entity ID primitive at call sites."
  [e avg added? no-overwrite? noindex?]
  `(let [e#             ~e
         avg#           ~avg
         added?#        ~added?
         no-overwrite?# ~no-overwrite?
         noindex?#      ~noindex?]
     (if noindex?#
       (if added?#
         (kv-tx :put c/eav e# avg# :id :raw)
         (kv-tx :del-list c/eav e# [avg#] :id :raw))
       (DatomKVTxData. (long e#) avg# (boolean added?#)
                       (boolean no-overwrite?#)))))

(defn ^:no-doc datom-kv-txs?
  [txs]
  (if (instance? java.util.List txs)
    (let [^java.util.List tx-list txs
          n                       (.size tx-list)]
      (loop [i 0]
        (cond
          (= i n) false
          (instance? DatomKVTxData (.get tx-list i)) true
          :else (recur (inc i)))))
    (boolean (some #(instance? DatomKVTxData %) txs))))

(defn ^:no-doc add-datom-kv-txs!
  [^FastList out ^DatomKVTxData tx]
  (let [^Long e (Long/valueOf (.-e tx))
        avg     (.-avg tx)]
    (if (.-added? tx)
      (do
        (.add out (kv-tx :put c/ave avg e :raw :id
                        (when (.-no-overwrite? tx) [:nooverwrite])))
        (.add out (kv-tx :put c/eav e avg :id :raw)))
      (do
        (.add out (kv-tx :del-list c/ave avg [e] :raw :id))
        (.add out (kv-tx :del-list c/eav e [avg] :id :raw)))))
  out)

(defn ^:no-doc expand-datom-kv-txs
  [txs]
  (if (datom-kv-txs? txs)
    (let [^FastList out
          (if (instance? java.util.Collection txs)
            (FastList. (* 2 (.size ^java.util.Collection txs)))
            (FastList.))]
      (doseq [tx txs]
        (if (instance? DatomKVTxData tx)
          (add-datom-kv-txs! out tx)
          (.add out tx)))
      out)
    txs))

(defn ->kv-tx-data
  "Normalize a transaction row. With explicit types, the row omits the DBI
  name. Supply it separately when combining rows from multiple DBIs."
  ([x]
   (if (kv-txable? x)
     x
     (if (vector? x)
       (let [tx  ^IPersistentVector x
             cnt (.length tx)
             op  (.nth tx 0)]
         (KVTxData. op
                    (.nth tx 1)
                    (.nth tx 2)
                    (when-not (= :del op) (.nth tx 3))
                    (if (= :del op)
                      (when (< 3 cnt) (.nth tx 3))
                      (when (< 4 cnt) (.nth tx 4)))
                    (when (< 5 cnt) (.nth tx 5))
                    (when (< 6 cnt) (.nth tx 6))))
       (raise "Invalid KV transaction data " x {}))))
  ([x kt vt]
   (->kv-tx-data x nil kt vt))
  ([x dbi-name kt vt]
   (if (vector? x)
     (let [tx  ^IPersistentVector x
           cnt (.length tx)]
       (KVTxData. (.nth tx 0)
                  dbi-name
                  (.nth tx 1)
                  (when (< 2 cnt) (.nth tx 2))
                  kt
                  vt
                  (when (< 3 cnt) (.nth tx 3))))
     (raise "Invalid KV transaction data " x {}))))

(defn dump-dbis-list
  ([lmdb]
   (p/pprint (set (list-dbis lmdb))))
  ([lmdb data-output]
   (if data-output
     (nippy/freeze-to-out!
       data-output
       (set (list-dbis lmdb)))
     (dump-dbis-list lmdb))))

;; We have consolidated bindings to JavaCPP
(defn- pick-binding [] :cpp)

(defmulti open-kv (constantly (pick-binding)))

(defonce ^:private open-kv-wrapper (volatile! identity))

(def ^:dynamic *raw-kv?*
  "Internal physical-byte operations, including custom storage and restore."
  false)

(defn set-open-kv-wrapper!
  [f]
  (vreset! open-kv-wrapper (or f identity))
  nil)

(defn- ensure-wal-open-kv-wrapper!
  [db]
  (when (and (identical? @open-kv-wrapper identity)
             (true? (:wal? (read-env-opts db))))
    (require 'datalevin.kv)))

(defn wrap-open-kv
  [db]
  (ensure-wal-open-kv-wrapper! db)
  (@open-kv-wrapper db))

(defn- nippy-dbi [lmdb dbi]
  [{:dbi dbi :entries (entries lmdb dbi) :opts (dbi-opts lmdb dbi)}
   (for [[k v] (get-range lmdb dbi [:all] :raw :raw)]
     [(b/encode-base64 k) (b/encode-base64 v)])])

(defn- custom-dump? [lmdb dbi]
  (when-let [info (kv-info lmdb)]
    (let [names (:custom-dbis @info)]
      (if dbi
        (or (contains? names dbi)
            (and (#{c/eav c/ave c/schema} dbi)
                 (dbi-opts lmdb c/custom-values)))
        (or (seq names) (dbi-opts lmdb c/custom-values))))))

(defn- custom-dump-call [operation & args]
  (apply
    (requiring-resolve (symbol "datalevin.custom-kv-dump" (name operation)))
    args))

(defn dump-dbi
  ([lmdb dbi]
   (if (custom-dump? lmdb dbi)
     (custom-dump-call :dump! lmdb dbi nil false)
     (do (p/pprint {:dbi dbi :entries (entries lmdb dbi)
                   :opts (dbi-opts lmdb dbi)})
         (doseq [[k v] (get-range lmdb dbi [:all] :raw :raw)]
           (p/pprint [(b/encode-base64 k) (b/encode-base64 v)])))))
  ([lmdb dbi data-output]
   (if (custom-dump? lmdb dbi)
     (custom-dump-call :dump! lmdb dbi data-output false)
     (if data-output
       (nippy/freeze-to-out! data-output (nippy-dbi lmdb dbi))
       (dump-dbi lmdb dbi)))))

(defn dump-dbi-section
  [lmdb dbi]
  (if (custom-dump? lmdb dbi)
    (custom-dump-call :dump! lmdb dbi nil true)
    (do (p/pprint {:datalevin.dump/section :kv
                  :dbi                    dbi
                  :entries                (entries lmdb dbi)
                  :opts                   (dbi-opts lmdb dbi)})
        (doseq [[k v] (get-range lmdb dbi [:all] :raw :raw)]
          (p/pprint [(b/encode-base64 k) (b/encode-base64 v)])))))

(defn dump-all
  ([lmdb]
   (if (custom-dump? lmdb nil)
     (custom-dump-call :dump! lmdb nil nil false)
     (do (dump-dbi lmdb c/kv-info)
         (doseq [dbi (set (list-dbis lmdb))] (dump-dbi lmdb dbi)))))
  ([lmdb data-output]
   (if (custom-dump? lmdb nil)
     (custom-dump-call :dump! lmdb nil data-output false)
     (if data-output
       (nippy/freeze-to-out!
         data-output
         (conj (for [dbi (set (list-dbis lmdb))] (nippy-dbi lmdb dbi))
               (nippy-dbi lmdb c/kv-info)))
       (dump-all lmdb)))))

(defn- load-kv
  [dbi [k v]]
  (kv-tx :put dbi (b/decode-base64 k) (b/decode-base64 v) :raw :raw))

(defn- dumped-dbi-options
  "Recover DBI declarations from kv-info in dumps predating per-section opts.
  Read them before creating the native databases: importing metadata afterward
  cannot turn an ordinary database into a duplicate-sorted database."
  [pairs]
  (into {}
        (keep
          (fn [[k v]]
            (let [raw (b/decode-base64 k)
                  key (if (= c/type-hete-tuple (aget ^bytes raw 0))
                        (b/read-buffer (ByteBuffer/wrap raw) [:keyword :string])
                        ;; Older dumps may use Nippy keys. Ordinary typed
                        ;; scalar metadata does not contain DBI declarations.
                        (try (b/read-buffer (ByteBuffer/wrap raw) :data)
                             (catch Exception _ nil)))]
              (when (and (vector? key)
                         (= 2 (count key))
                         (= :dbis (first key)))
                [(second key)
                 (b/read-buffer (ByteBuffer/wrap (b/decode-base64 v))
                                :data)]))))
        pairs))

(defn load-dbi-section
  [lmdb {:keys [dbi entries opts] :as header} read-form]
  (if (:datalevin.dump/custom header)
    (custom-dump-call
      :restore! lmdb (custom-dump-call :read-bundle header read-form) nil)
    (do (if opts (open-dbi lmdb dbi opts) (open-dbi lmdb dbi))
        (transact-kv lmdb (->> (repeatedly read-form)
                               (take entries)
                               (map #(load-kv dbi %)))))))

(defn load-dbi
  ([lmdb dbi in nippy?]
   (if nippy?
     (let [data (nippy/thaw-from-in! in)]
       (if (:datalevin/custom-kv-dump data)
         (custom-dump-call :restore! lmdb data dbi)
         (let [[{:keys [opts]} kvs] data]
           (open-dbi lmdb dbi opts)
           (transact-kv lmdb (map #(load-kv dbi %) kvs)))))
     (load-dbi lmdb dbi in)))
  ([lmdb dbi in]
   (try
     (with-open [^PushbackReader r in]
       (let [read-form                         #(edn/read {:eof ::EOF} r)
             {:keys [entries opts] :as header} (read-form)]
         (if (:datalevin.dump/custom header)
           (custom-dump-call
             :restore! lmdb (custom-dump-call :read-bundle header read-form)
             dbi)
           (do (open-dbi lmdb dbi opts)
               (transact-kv lmdb (->> (repeatedly read-form)
                                      (take-while #(not= ::EOF %))
                                      (take entries)
                                      (map #(load-kv dbi %))))))))
     (catch IOException e
       (raise "IO error while loading raw data: " (ex-message e) {}))
     (catch RuntimeException e
       (raise "Parse error while loading raw data: " (ex-message e) {}))
     (catch Exception e
       (raise "Error loading raw data: " (ex-message e) {})))))

(declare load-all-forms)

(defn load-all
  ([lmdb in nippy?]
   (if nippy?
     (let [data (nippy/thaw-from-in! in)]
       (if (:datalevin/custom-kv-dump data)
         (custom-dump-call :restore! lmdb data nil)
         (let [saved-opts
               (dumped-dbi-options
                 (mapcat second (filter #(= c/kv-info (:dbi (first %))) data)))]
           (doseq [[{:keys [dbi opts]} kvs] data]
             (open-dbi lmdb dbi (or opts (get saved-opts dbi)))
             (transact-kv lmdb (map #(load-kv dbi %) kvs))))))
     (load-all lmdb in)))
  ([lmdb in]
   (try
     (with-open [^PushbackReader r in]
       (let [read-form #(edn/read {:eof ::EOF} r)]
         (load-all-forms lmdb (take-while #(not= ::EOF %)
                                          (repeatedly read-form)))))
     (catch IOException e
       (raise "IO error while loading raw data: " (ex-message e) {}))
     (catch RuntimeException e
       (raise "Parse error while loading raw data: " (ex-message e) {}))
     (catch Exception e
       (raise "Error loading raw data: " (ex-message e) {})))))

(defn load-all-forms
  [lmdb forms]
  (if (:datalevin.dump/custom (first forms))
    (let [remaining (volatile! (rest forms))
          read-form #(let [form (first @remaining)] (vswap! remaining rest)
                      form)
          bundle    (custom-dump-call :read-bundle (first forms) read-form)]
      (when (seq @remaining)
        (raise "Trailing forms after custom KV dump"
               {:error :custom-type/dump}))
      (custom-dump-call :restore! lmdb bundle nil))
    (let [saved-opts (volatile! {})
          load-dbi   (fn [[ms vs]]
                       (doseq [{:keys [dbi opts]} (butlast ms)]
                         (open-dbi lmdb dbi (or opts (get @saved-opts dbi))))
                       (let [{:keys [dbi entries opts]} (last ms)
                             rows                       (take entries vs)]
                         (when (= dbi c/kv-info)
                           (vswap! saved-opts merge (dumped-dbi-options rows)))
                         (open-dbi lmdb dbi (or opts (get @saved-opts dbi)))
                         (->> rows
                              (map #(load-kv dbi %)))))]
      (transact-kv lmdb (->> forms
                             (partition-by map?)
                             (partition 2 2 nil)
                             (mapcat load-dbi))))))

(defn clear [lmdb]
  (doseq [dbi (set (list-dbis lmdb)) ] (clear-dbi lmdb dbi)))

(defn dump
  [db ^String dumpfile]
  (let [d (DataOutputStream. (FileOutputStream. dumpfile))]
    (dump-all db d)
    (.flush d)
    (.close d)))

(defn- load
  [db ^String dumpfile]
  (let [f  (FileInputStream. dumpfile)
        in (DataInputStream. f)]
    (load-all db in true)
    (.close f)))

(defn re-index*
  [db opts]
  (assert-writable! db)
  (try
    (let [bk    (when (:backup? opts)
                  (u/tmp-dir
                    (str "dtlv-re-index-" (System/currentTimeMillis))))
          d     (env-dir db)
          dfile (str d u/+separator+ "kv-dump")]
      (when bk (copy db bk true))
      (dump db dfile)
      (clear db)
      (close-kv db)
      (let [db (open-kv d (update opts :flags conj :nosync))]
        (load db dfile)
        (close-kv db))
      (open-kv d opts))
    (catch Exception e
      (raise "Unable to re-index" e {:dir (env-dir db)}))))

(defn resized? [e] (:resized (ex-data e)))

(defonce ^:private explicit-transaction-timeout-ms* (atom nil))

(defn- normalize-explicit-transaction-timeout-ms
  [timeout-ms]
  (cond
    (nil? timeout-ms) nil
    (and (integer? timeout-ms)
         (pos? ^long timeout-ms)) (long timeout-ms)
    :else (raise "Explicit transaction timeout must be nil or a positive "
                   "integer of milliseconds"
                   {:timeout-ms timeout-ms})))

(defn explicit-transaction-timeout
  "Return the default timeout, in milliseconds, for explicit transactions.
  Nil means no default timeout."
  []
  @explicit-transaction-timeout-ms*)

(defn set-explicit-transaction-timeout!
  "Set the default timeout, in milliseconds, for explicit transactions.
  Pass nil to disable the default timeout."
  [timeout-ms]
  (reset! explicit-transaction-timeout-ms*
          (normalize-explicit-transaction-timeout-ms timeout-ms)))

(defn ^:no-doc explicit-transaction-timeout-option
  [opts]
  {::timeout-ms
   (normalize-explicit-transaction-timeout-ms
    (cond
      (nil? opts) @explicit-transaction-timeout-ms*
      (map? opts) (cond
                    (contains? opts ::timeout-ms) (::timeout-ms opts)
                    (contains? opts :timeout-ms)  (:timeout-ms opts)
                    :else @explicit-transaction-timeout-ms*)
      :else opts))})

(defn ^:no-doc explicit-transaction-timeout-ms-from-option
  [timeout-option]
  (::timeout-ms timeout-option))

(defn ^:no-doc start-explicit-transaction-watchdog!
  [timeout-ms]
  (when-let [timeout-ms (normalize-explicit-transaction-timeout-ms timeout-ms)]
    (let [timeout-ms (long timeout-ms)
          thread     (Thread/currentThread)
          timed-out? (volatile! false)
          deadline   (unchecked-add
                       (System/nanoTime)
                       (unchecked-multiply timeout-ms 1000000))
          future     (.schedule
                       ^ScheduledExecutorService (u/get-scheduler)
                       ^Runnable (fn []
                                   (vreset! timed-out? true)
                                   (.interrupt thread))
                       ^long timeout-ms
                       TimeUnit/MILLISECONDS)]
      {:timeout-ms timeout-ms
       :timed-out? timed-out?
       :deadline   deadline
       :future     future})))

(defn ^:no-doc cancel-explicit-transaction-watchdog!
  [watchdog]
  (when-let [future (:future watchdog)]
    (.cancel ^ScheduledFuture future false)))

(defn ^:no-doc explicit-transaction-timed-out?
  [watchdog]
  (boolean
   (and watchdog
        (or @(:timed-out? watchdog)
            (>= (System/nanoTime) ^long (:deadline watchdog))))))

(defn ^:no-doc explicit-transaction-timeout-error?
  [e]
  (= :transaction/timeout (:type (ex-data e))))

(defn ^:no-doc explicit-transaction-timeout-error
  ([watchdog]
   (explicit-transaction-timeout-error watchdog nil))
  ([watchdog cause]
   (Thread/interrupted)
   (ex-info (str "Explicit transaction timed out after "
                 (:timeout-ms watchdog)
                 " ms")
            {:type       :transaction/timeout
             :timeout-ms (:timeout-ms watchdog)}
            cause)))

(defn ^:no-doc assert-explicit-transaction-live!
  [watchdog]
  (when (explicit-transaction-timed-out? watchdog)
    (throw (explicit-transaction-timeout-error watchdog))))

(defn ^:no-doc throw-explicit-transaction-failure!
  [watchdog throwable]
  (if (explicit-transaction-timed-out? watchdog)
    (if (explicit-transaction-timeout-error? throwable)
      (throw throwable)
      (throw (explicit-transaction-timeout-error watchdog throwable)))
    (throw throwable)))

(defn abort-open-transaction-kv!
  [db primary]
  (try
    (abort-transact-kv db)
    (catch Throwable abort-error
      (.addSuppressed ^Throwable primary abort-error)))
  (try
    (close-transact-kv db)
    (catch Throwable close-error
      (.addSuppressed ^Throwable primary close-error))))

(defn data-size
  "data size in bytes, excluding kv-info DBI"
  [db]
  (* ^long (:psize (stat db))
     ^long (reduce
             (fn [^long pages dbi]
               (+ pages (let [m (stat db dbi)]
               (+ ^long (:branch-pages m)
                              ^long (:leaf-pages m)
                              ^long (:overflow-pages m)))))
             0 (list-dbis db))))

(defmacro ^:no-doc with-compatibility-transaction-kv
  "Evaluate body within the context of a single new read/write transaction,
  ensuring atomicity of key-value operations. Works with synchronous
  `transact-kv`.

  `db` is a new identifier of the kv database with a new read/write transaction
  attached,
  and `orig-db` is the original kv database.

  `body` should refer to `db`.

  The binding vector can include an optional opts map. `:timeout-ms` sets a
  timeout for the user body in milliseconds. Nil disables the timeout. A timeout
  interrupts the transaction thread and aborts the transaction when control
  returns to the macro; non-interruptible user code can still run until it
  returns.

  Example:

          (with-transaction-kv [kv lmdb]
            (let [^long now (get-value kv \"a\" :counter)]
              (transact-kv kv [[:put \"a\" :counter (inc now)]])
              (get-value kv \"a\" :counter)))"
  [[db orig-db opts] & body]
  `(let [orig-db#        ~orig-db
         tx-timeout-opt# (explicit-transaction-timeout-option ~opts)
         tx-timeout-ms#  (explicit-transaction-timeout-ms-from-option
                           tx-timeout-opt#)]
     (locking (write-txn orig-db#)
       (let [writing#   (writing? orig-db#)
             opened?#   (volatile! false)
             condition# (fn [~'e] (and (resized? ~'e)
                                       (not writing#)))]
         (u/repeat-try-catch
           ~c/+in-tx-overflow-times+
           condition#
           (try
             (vreset! opened?# false)
             (let [watchdog# (volatile! nil)
                   res#
                   (try
                     (vreset! watchdog#
                              (start-explicit-transaction-watchdog!
                                tx-timeout-ms#))
                     (let [res# (let [~db (if writing#
                                            orig-db#
                                            (let [db# (open-transact-kv
                                                        orig-db#)]
                                              (vreset! opened?# true)
                                              db#))]
                                  ~@body)]
                       (cancel-explicit-transaction-watchdog!
                         @watchdog#)
                       (assert-explicit-transaction-live!
                         @watchdog#)
                       res#)
                     (catch Throwable t#
                       (throw-explicit-transaction-failure!
                         @watchdog# t#))
                     (finally
                       (cancel-explicit-transaction-watchdog!
                         @watchdog#)))]
               (when (and (not writing#)
                          @opened?#)
                 (close-transact-kv orig-db#))
               res#)
             (catch Throwable t#
               (when (and (not writing#)
                          @opened?#)
                 (abort-open-transaction-kv! orig-db# t#))
               (throw t#))))))))

(defmacro with-transaction-kv
  "Evaluate one atomic KV write body. WAL bodies run once on the elected batch
  owner with the caller's dynamic bindings. Reads use the native transaction.
  Each outer explicit body has an independent commit or rollback outcome.
  :timeout-ms bounds the body."
  [[db orig-db opts] & body]
  `(let [orig-db# ~orig-db
         opts#    ~opts]
     (assert-writable! orig-db#)
     (if-let [control# (some-> (kv-info orig-db#) deref :independent-control)]
       (do (datalevin.interface/check-ready orig-db#)
           (cond
             (writing? orig-db#)
             (do (write-txn orig-db#) (let [~db orig-db#] ~@body))
             ;; Schema administration and secondary workers already own the
             ;; native writer. Keep their existing standalone transaction;
             ;; waiting on a queued owner here would invert writer ownership.
             (or (Thread/holdsLock (write-txn orig-db#))
                 (when-let [direct?# (:direct-write? control#)] (direct?#)))
             (with-compatibility-transaction-kv [~db orig-db# opts#] ~@body)
             :else ((:body! control#) (fn [~db] ~@body) opts#)))
       (with-compatibility-transaction-kv [~db orig-db# opts#] ~@body))))

;; for shutting down various executors when the last LMDB exits
(defonce lmdb-dirs (atom #{}))

(defn- shutdown-transact-async-executor-if-loaded!
  []
  ;; Avoid loading datalevin.conn from low-level KV paths; if it is already
  ;; loaded, stop its dedicated transact-async executor as part of global
  ;; LMDB teardown.
  (when-let [conn-ns (find-ns 'datalevin.conn)]
    (when-let [shutdown! (ns-resolve conn-ns
                                     'shutdown-transact-async-executor!)]
      (try
        (shutdown!)
        (catch Throwable _ nil)))))

(defn- shutdown-query-plan-pool-if-loaded!
  []
  ;; Avoid introducing a cycle: query.plan depends on this namespace. If query
  ;; execution has loaded it, stop its cached pool when the last LMDB closes.
  (when-let [plan-ns (find-ns 'datalevin.query.plan)]
    (when-let [shutdown! (ns-resolve plan-ns 'shutdown-pipe-thread-pool!)]
      (try
        (shutdown!)
        (catch Throwable _ nil)))))

(defn ^:no-doc shutdown-last-lmdb-executors!
  []
  (a/shutdown-executor)
  (shutdown-transact-async-executor-if-loaded!)
  (shutdown-query-plan-pool-if-loaded!)
  (u/shutdown-udf-callback-thread-pool)
  (u/shutdown-worker-thread-pool)
  (u/shutdown-scheduler)
  nil)

;; Ordered filenames allow database-local enumeration without scanning indices
;; belonging to other environments. Also used to free indices when LMDB exits.
(defonce vector-indices (atom (sorted-map))) ; fname -> VectorIndex

(defn vector-indices-in-dir
  "Snapshot the registered vector indices under a database directory.
  Seek to its filename prefix, then visit only matching entries."
  ([dir] (vector-indices-in-dir @vector-indices dir))
  ([indices dir]
   (let [prefix (str dir u/+separator+)]
     (take-while #(s/starts-with? (key %) prefix)
                 (subseq indices >= prefix)))))

;; check if db is backed by DLMDB (rather than stock LMDB)
(defonce dlmdb? (memoize (fn [] (s/starts-with? (Util/version) "D"))))

(declare kv-tx-combine)

(defn kv-work-key [dir] (->> dir hash (str "kv-tx") keyword))

(deftype ^:no-doc AsyncKVTx [lmdb dbi-name txs k-type v-type cb]
  IAsyncWork
  (work-key [_] (kv-work-key (env-dir lmdb)))
  (do-work [_] (transact-kv lmdb dbi-name txs k-type v-type))
  (combine [_] kv-tx-combine)
  (callback [_] cb))

(defn- add-combined-kv-txs!
  [^FastList out txs]
  (if (instance? java.util.Collection txs)
    (.addAll out ^java.util.Collection txs)
    (doseq [tx txs]
      (.add out tx)))
  out)

(defn- kv-tx-combine
  [coll]
  (let [^AsyncKVTx fw (first coll)]
    (if (nil? (next coll))
      fw
      (let [^FastList out (FastList.)]
        (doseq [^AsyncKVTx work coll]
          (add-combined-kv-txs! out (.-txs work)))
        (->AsyncKVTx (.-lmdb fw)
                     (.-dbi-name fw)
                     out
                     (.-k-type fw)
                     (.-v-type fw)
                     (.-cb fw))))))

(defn transact-kv-async
  ([this txs] (transact-kv-async this nil txs))
  ([this dbi-name txs]
   (transact-kv-async this dbi-name txs :data :data))
  ([this dbi-name txs k-type]
   (transact-kv-async this dbi-name txs k-type :data))
  ([this dbi-name txs k-type v-type]
   (transact-kv-async this dbi-name txs k-type v-type nil))
  ([this dbi-name txs k-type v-type callback]
   (assert-writable! this)
   (a/exec (a/get-executor)
           (->AsyncKVTx this dbi-name txs k-type v-type callback))))
