;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.binding.cpp.catalog
  "Native DBI catalog changes and retained catalog snapshots."
  (:require
   [datalevin.binding.cpp.buffer :as buffer]
   [datalevin.binding.cpp.cardinality :as card]
   [datalevin.binding.cpp.iter :as iter]
   [datalevin.bits :as b]
   [datalevin.buffer :as bf]
   [datalevin.constants :as c]
   [datalevin.interface :as i :refer [transact-kv]]
   [datalevin.lmdb :as l]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.binding.cpp.buffer DBI]
   [datalevin.cpp BufVal Dbi Env Txn Util]
   [datalevin.dtlvnative DTLV]
   [java.nio.charset StandardCharsets]
   [java.util Arrays HashMap]
   [java.util.concurrent CountDownLatch]
   [java.util.concurrent.atomic AtomicBoolean]
   [org.bytedeco.javacpp IntPointer]))

(defn open-dbi!
  "Open a DBI and install its persistent and process-local metadata."
  [lmdb ^Env env info ^HashMap dbis write-txn k-comp v-comp dbi-name
   {:keys [key-size val-size flags validate-data?]
    :or
    {key-size       (or (get-in @info [:dbis dbi-name :key-size])
                        c/+max-key-size+)
     val-size       (or (get-in @info [:dbis dbi-name :val-size])
                        c/*init-val-size*)
     flags          (or (get-in @info [:dbis dbi-name :flags])
                        c/default-dbi-flags)
     validate-data? (or (get-in @info
                                [:dbis dbi-name :validate-data?])
                        false)} :as supplied} reader]
  (i/check-ready lmdb)
  (assert (< ^long key-size 512) "Key size cannot be greater than 511 bytes")
  (locking dbis
    (let [{info-dbis :dbis max-dbis :max-dbs} @info]
      ;; Physical replay may open just the index. Restore the destination
      ;; for its derived counts before entering the native write transaction.
      (when (and (= dbi-name c/ave)
                 (contains? info-dbis c/meta))
        (i/get-dbi lmdb c/meta false))
      ;; A known DBI can always be reopened: it does not consume another LMDB
      ;; named-database slot. This matters when an environment already has
      ;; max-dbs persisted DBIs and is opened by a fresh process.
      (if (or (contains? info-dbis dbi-name)
              (< (count info-dbis) ^long max-dbis))
        (let [existing-opts
              (get info-dbis dbi-name)

              _        (doseq [k     [:key-type :value-type]
                               :when (and existing-opts
                                          (contains? supplied k)
                                          (not= (get existing-opts k)
                                                (get supplied k)))]
                         (raise "Cannot change a DBI's installed custom type"
                                {:error :custom-type/dbi-conflict
                                 :dbi   dbi-name :option k}))

              opts
              (merge {:key-size       key-size
                      :val-size       val-size
                      :flags          flags
                      :validate-data? validate-data?}
                     (select-keys existing-opts [:key-type :value-type])
                     (select-keys supplied [:key-type :value-type]))

              read-only? (contains? (set (:flags @info)) :rdonly-env)
              raw-existing? (or read-only? (:raw-existing? @info))

              _        (when (and raw-existing?
                                  (not= dbi-name c/kv-info)
                                  (not (contains? info-dbis dbi-name)))
                         (raise "Read-only open cannot create a DBI"
                                {:dbi dbi-name
                                 :error (:wal-read-only-reason @info)}))

              flags    (cond-> (set flags) raw-existing? (disj :create))
              dupsort? (if (:dupsort flags) true false)
              dupfixed?
              (if (:dupfixed flags) true false)
              counted? (if (:counted flags) true false)

              _        (when (and v-comp
                                  dupsort?
                                  (not dupfixed?))
                         (raise
                           "Value compression is not supported on ordered "
                           "duplicate values"
                           {:error :compression/ordered-duplicates
                            :dbi   dbi-name :val-compress :zstd}))

              raw?     (= dbi-name c/kv-info)
              kp       (buffer/new-bufval key-size)
              vp       (buffer/new-bufval val-size)
              kc       (bf/allocate-buffer key-size)
              vc       (bf/allocate-buffer val-size)
              dbi      (if (and (not raw-existing?)
                                (not raw?)
                                (not= existing-opts opts))
                         ;; Create the native DBI and persist its metadata in
                         ;; one write transaction, so the HA commit guard
                         ;; fences the catalog change and a rejection rolls
                         ;; the DBI back out of the environment instead of
                         ;; leaking a native handle.
                         (do
                           (i/open-transact-kv lmdb)
                           (let [native-dbi (Dbi/open
                                              ^Txn (iter/rtx-txn @write-txn)
                                              dbi-name (buffer/kv-flags flags))]
                             (try
                               (transact-kv
                                 lmdb [(l/kv-tx :put c/kv-info
                                                [:dbis dbi-name] opts
                                                [:keyword :string])])
                               (let [status (i/close-transact-kv lmdb)]
                                 (when-not (= :committed status)
                                   (raise
                                     "DBI creation transaction did not commit"
                                     {:dbi dbi-name :status status}))
                                 native-dbi)
                               (catch Throwable e
                                 (when (some? @write-txn)
                                   (i/abort-transact-kv lmdb)
                                   (i/close-transact-kv lmdb))
                                 (.close native-dbi)
                                 (throw e)))))
                         (cond
                           ;; Persisted slots were registered at startup.
                           ;; Wrap the slot on the active reader. Opening a
                           ;; second transaction would violate LMDB TLS.
                           (and reader existing-opts)
                           (Dbi/open ^Txn (iter/rtx-txn reader) dbi-name
                                     (buffer/kv-flags (disj flags :create)))

                           read-only?
                           (with-open [txn (Txn/createReadOnly env)]
                             (let [dbi (Dbi/open txn dbi-name
                                                 (buffer/kv-flags flags))]
                               (.commit txn)
                               dbi))

                           :else
                           (Dbi/create env dbi-name (buffer/kv-flags flags))))
              db       (buffer/->DBI
                         lmdb (when-not raw? k-comp)
                         (when-not (or raw? dupfixed?) v-comp)
                         dbi kp vp kc vc 0
                         dupsort? dupfixed? counted?
                         ;; The custom KV adapter validates logical data;
                         ;; this DBI receives encoded references and bytes.
                         (and validate-data?
                              (not (or (:key-type opts) (:value-type opts))))
                         nil nil)]
          (when (and (not raw-existing?)
                     (not raw?)
                     (not= existing-opts opts))
            ;; Publish cached metadata only after the guarded commit.
            (vswap! info assoc-in [:dbis dbi-name] opts))
          (when (or (:key-type opts) (:value-type opts))
            (vswap! info update :custom-dbis (fnil conj #{}) dbi-name))
          (.put dbis dbi-name db)
          db)
        (raise (str "Reached maximal number of DBI: " max-dbis) {})))))

(defn drop-dbi!
  "Drop the persistent DBI and retire the process-local handle."
  [lmdb ^Env env info ^HashMap dbis dbi-name]
  (i/check-ready lmdb)
  (try
    (locking dbis
      (let [^DBI db  (i/get-dbi lmdb dbi-name)
            ^Dbi dbi (.-db db)
            dropped? (volatile! false)
            ^Txn txn (Txn/create env)]
        (try
          (Util/checkRc (DTLV/mdb_drop (.get txn) (.get dbi) 1))
          ;; del=1 closes the native handle immediately, even if the commit
          ;; or later metadata update fails. Its wrapper must be retired.
          (vreset! dropped? true)
          (when (= dbi-name c/ave) (card/clear-counts! lmdb txn))
          (.commit txn)
          (vswap! info update :dbis dissoc dbi-name)
          (vswap! info update :custom-dbis disj dbi-name)
          (transact-kv lmdb c/kv-info
                       [[:del [:dbis dbi-name]]] [:keyword :string])
          nil
          (finally
            (try
              (.close txn)
              (finally
                (when @dropped?
                  (.remove dbis dbi-name)
                  (buffer/close-dbi-quiet! db))))))))
    (catch Exception e (raise "Fail to drop DBI: " dbi-name e {}))))

(defn- dbi-state
  "Copy the named tree's opaque catalog record, including its root page."
  [^Txn txn ^String dbi-name]
  (with-open [main  (IntPointer. 1)
              key   (BufVal. c/+max-key-size+)
              value (BufVal. 0)]
    (Util/checkRc (DTLV/mdb_dbi_open (.get txn) ^String (cast String nil)
                                     (int 0) main))
    (buffer/put-bufval
      key (.getBytes dbi-name StandardCharsets/UTF_8) :raw nil nil)
    (let [rc (DTLV/mdb_get (.get txn) (.get main) (.ptr key) (.ptr value))]
      (when-not (= rc DTLV/MDB_NOTFOUND)
        (Util/checkRc rc)
        (b/get-bytes (.outBuf value))))))

(defn- direct-dbi-snapshot [^Env env dbi-name make-snapshot]
  (let [txn (Txn/createReadOnly env)]
    (try
      (make-snapshot
        dbi-name (dbi-state txn dbi-name) #(.close txn) (AtomicBoolean.))
      (catch Throwable e
        (.close txn)
        (throw e)))))

(defn join-reader-owner! [^Thread owner]
  ;; Cancellation must not let environment teardown race a live reader or its
  ;; native TLS destructor. Restore interruption after the owner has exited.
  (loop [interrupted? false]
    (let [joined? (try (.join owner) true (catch InterruptedException _ false))]
      (if joined?
        (when interrupted? (.interrupt (Thread/currentThread)))
        (recur true)))))

(defn- thread-dbi-snapshot [^Env env dbi-name make-snapshot]
  (let [ready   (promise)
        release (CountDownLatch. 1)
        failure (volatile! nil)
        owner   (Thread.
                (fn []
                  (try
                    (let [txn (Txn/createReadOnly env)]
                      (try
                        (deliver ready {:state (dbi-state txn dbi-name)})
                        (.await release)
                        (finally (.close txn))))
                    (catch Throwable e
                      (vreset! failure e)
                      (deliver ready {:error e}))))
                "datalevin-dbi-snapshot")
        close!  (fn []
                 (.countDown release)
                 (join-reader-owner! owner)
                  (when-let [e @failure] (throw e)))]
    (.setDaemon owner true)
    (.start owner)
    (try
      (let [{:keys [state error]} @ready]
        (when error (throw error))
        (make-snapshot dbi-name state close! (AtomicBoolean.)))
      (catch Throwable e
        (try (close!)
             (catch Throwable cleanup
               (when-not (identical? e cleanup) (.addSuppressed e cleanup))))
        (throw e)))))

(defn snapshot!
  [^Env env dbi-name make-snapshot]
  (if (zero? (bit-and (.getFlags env) DTLV/MDB_NOTLS))
    (thread-dbi-snapshot env dbi-name make-snapshot)
    (direct-dbi-snapshot env dbi-name make-snapshot)))

(defn snapshot-current?
  [^Env env snapshot]
  (when (.get ^AtomicBoolean (:closed? snapshot))
    (throw (IllegalStateException. "DBI snapshot is closed")))
  (let [txn (Txn/createReadOnly env)]
    (try
      (Arrays/equals ^bytes (:state snapshot)
                     ^bytes (dbi-state txn (:dbi-name snapshot)))
      (finally (.close txn)))))
