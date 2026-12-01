;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.binding.cpp.open
  "Native environment opening, VERSION checks, and kv-info initialization."
  (:require
   [clojure.java.io :as io]
   [clojure.string :as s]
   [datalevin.binding.cpp.buffer :as buffer]
   [datalevin.binding.cpp.lifecycle :as lifecycle]
   [datalevin.bits :as b]
   [datalevin.compress :as cp]
   [datalevin.constants :as c]
   [datalevin.interface :as i
    :refer [close-kv get-range open-dbi set-key-compressor set-val-compressor
            transact-kv]]
   [datalevin.lmdb :as l]
   [datalevin.migrate :as m]
   [datalevin.tx-group.batch.charge :as charge]
   [datalevin.tx-state.protocol :as protocol]
   [datalevin.util :as u :refer [raise]]
   [datalevin.validate :as vld])
  (:import
   [datalevin.cpp BufVal Env Txn Util]
   [datalevin.dtlvnative DTLV]
   [java.io File]
   [java.nio ByteBuffer]
   [java.util UUID]
   [java.util.concurrent ConcurrentHashMap]
   [org.bytedeco.javacpp IntPointer]))

(defn- raw-header-type
  "Like `b/header->type`, but returns nil for unrecognized headers so the
   kv-info decoder can fall back to `:data`."
  [header]
  (try
    (b/header->type header)
    (catch Exception _ nil)))

(defn- decode-kv-info-buffer
  [^ByteBuffer bf fallback-type]
  (try
    (b/read-buffer (.rewind bf) :data)
    (catch Exception data-e
      (if fallback-type
        (b/read-buffer (.rewind bf) fallback-type)
        (throw data-e)))))

(defn- decode-kv-info-entry
  [kv]
  (let [^ByteBuffer kb (l/k kv)
        ^ByteBuffer vb (l/v kv)
        key-type       (b/read-buffer (.rewind kb) :byte)
        val-type       (b/read-buffer (.rewind vb) :byte)]
    (when (and (not= key-type c/type-hete-tuple)
               (not= val-type c/type-bytes))
      (let [k (decode-kv-info-buffer kb
                                     (when (= key-type c/type-keyword)
                                       :keyword))
            dbi-key? (and (vector? k)
                          (= 2 (count k))
                          (= :dbis (nth k 0)))]
        (when-not dbi-key?
          (try
            [k (decode-kv-info-buffer vb (raw-header-type val-type))]
            (catch Exception e
              (raise "Fail to decode kv-info entry"
                       e
                       {:key k
                        :key-type key-type
                        :raw-val-type val-type}))))))))

(defn persisted-wal?
  "Read WAL enablement before selecting the environment's immutable flags.
   The caller owns the probe environment and the local-open reservation."
  [^Env env]
  (with-open [^Txn txn (Txn/createReadOnly env)
              dbi (IntPointer. 1)
              key (BufVal. c/+max-key-size+)
              value (BufVal. 0)]
    (let [rc (DTLV/mdb_dbi_open (.get txn) c/kv-info 0 dbi)]
      (Util/checkRc rc)
      (when-not (= rc DTLV/MDB_NOTFOUND)
        (letfn [(lookup [key-type]
                  (let [bf (.inBuf key)]
                    (b/put-buffer (.clear bf) :wal? key-type)
                    (.flip bf)
                    (.reset key)
                    (let [rc (DTLV/mdb_get (.get txn) (.get dbi)
                                           (.ptr key) (.ptr value))]
                      (Util/checkRc rc)
                      (when-not (= rc DTLV/MDB_NOTFOUND)
                        (let [bf (.outBuf value)]
                          (decode-kv-info-buffer
                            bf (raw-header-type (.get bf 0))))))))]
          ;; Typed keyword rows sort after legacy :data keys in kv-info, so
          ;; prefer them just as load-info-from-kv does. Preserve false.
          (true? (if-some [wal? (lookup :keyword)] wal? (lookup :data))))))))

(defn load-info-from-kv
  [lmdb]
  (let [dbis  (into {}
                    (map (fn [[[_ dbi-name] opts]] [dbi-name opts]))
                    (get-range lmdb c/kv-info
                               [:closed
                                [:dbis :db.value/sysMin]
                                [:dbis :db.value/sysMax]]
                               [:keyword :string]))
        types (into {}
                    (map (fn [[[_ type-name] definition]] [type-name definition]))
                    (get-range lmdb c/kv-info
                               [:closed [:types c/v0] [:types c/vmax]]
                               [:keyword :keyword]))
        info  (into {}
                    (i/range-keep lmdb c/kv-info decode-kv-info-entry
                                  [:all] :raw :raw true))]
    (c/canonicalize-wal-opts
      (assoc info :dbis dbis :types types
             :custom-dbis (into #{}
                                (keep (fn [[name opts]]
                                        (when (or (:key-type opts)
                                                  (:value-type opts))
                                          name)))
                                dbis)))))

(defn init-info
  [lmdb new-info]
  (transact-kv lmdb c/kv-info
               (keep (fn [[k v]] (when (some? v) [:put k v])) new-info))
  (merge new-info (load-info-from-kv lmdb)))

(defn retain-wal-durability-profile!
  [lmdb loaded-info info]
  (if-not (true? (:wal? info))
    info
    (let [profile (or (:wal-durability-profile info)
                      c/*wal-durability-profile*)]
      (vld/validate-option-mutation :wal-durability-profile profile)
      (when-not (= profile (:wal-durability-profile loaded-info))
        ;; Raw KV stores do not have the Datalog options DBI. Retain the
        ;; effective profile in kv-info before the WAL runtime starts so an
        ;; omitted profile on the next open cannot silently change durability.
        (transact-kv lmdb c/kv-info [[:put :wal-durability-profile profile]]))
      (assoc info :wal-durability-profile profile))))

(defn- version-file
  [^File dir]
  (io/file dir c/version-file-name))

(defn- write-version-file
  [^File dir version]
  (when (and version (not (s/blank? ^String version)))
    (spit (version-file dir) version)
    version))

(defn- read-version-file
  [^File dir]
  (try
    (let [^File f (version-file dir)]
      (when (.exists f)
        (some-> (slurp f) s/trim not-empty)))
    (catch Exception e
      (raise "Unable to read VERSION file"
             {:msg (.getMessage e)}))))

(defn needs-migration?
  "Check the version marker for startup scheduling. The actual open rechecks it."
  [dir]
  (when (and c/require-migration? (.isFile (io/file dir c/data-file-name)))
    (when-let [version (some-> (read-version-file (io/file dir)) c/parse-version)]
      (neg? (long (c/compare-storage-versions version (c/parse-version c/version)))))))

(defn open-existing-raw
  "Open staged, uncompressed LMDB bytes for metadata finalization only. Never
  creates an environment or DBI, starts WAL/background work, or upgrades data."
  [new-lmdb dir]
  (let [file (io/file dir c/data-file-name)]
    (when-not (.isFile file)
      (raise "Copy payload does not exist" {:error :copy/missing-payload}))
    (let [dir-key    (lifecycle/reserve-local-kv-handle!
                       (u/file dir) c/default-env-flags)
          native-env (volatile! nil)
          opened     (volatile! nil)]
      (try
        (let [env  (Env/create
                     dir (* (long (c/pick-mapsize file)) 1024 1024)
                     c/*max-readers* c/*max-dbs*
                     (buffer/kv-flags c/default-env-flags))
              _    (vreset! native-env env)
              lmdb (new-lmdb
                     env
                     (volatile! {:dir           dir
                                 :max-dbs       c/*max-dbs*
                                 :max-readers   c/*max-readers*
                                 :flags         c/default-env-flags
                                 :wal?          false
                                 :spill?        true
                                 :raw-existing? true})
                     (volatile! nil))]
          (vreset! opened lmdb)
          (i/open-dbi lmdb c/kv-info)
          (let [runtime @(i/kv-info lmdb)]
            (vswap! (i/kv-info lmdb) merge
                    (load-info-from-kv lmdb) runtime))
          lmdb)
        (catch Throwable e
          (try
            (if-let [lmdb @opened] (i/close-kv lmdb)
                    (try (when-let [^Env env @native-env] (.close env))
                         (finally
                           (lifecycle/release-local-kv-handle! dir-key))))
            (catch Throwable cleanup (.addSuppressed e cleanup)))
          (throw e))))))

(defn- open-kv*
  [new-lmdb dir dir-file ^File db-file
   {:keys [mapsize max-readers flags max-dbs temp? key-compress val-compress]
    :or   {max-readers c/*max-readers*
           max-dbs     c/*max-dbs*
           mapsize     c/*init-db-size*
           flags       c/default-env-flags
           temp?       false}
    :as   opts}]
  (doseq [k     [:write-batch-size :write-batch-delay-us :write-batch-max-bytes
                 :wal-pending-max-requests :wal-pending-max-bytes
                 :wal-rmw-max-bytes :wal-preparation-timeout-ms
                 :write-close-timeout-ms :write-mode]
          :when (contains? opts k)]
    (vld/validate-option-mutation k (get opts k)))
  (when (some #(contains? opts %)
              [:wal-pending-max-requests :wal-pending-max-bytes
               :write-batch-max-bytes :wal-rmw-max-bytes])
    (charge/resolve-limits opts))
  (let [runtime-opts      (:runtime-opts opts)
        opts              (dissoc opts :runtime-opts :compression)
        opened            (volatile! nil)
        flags             (cond-> flags
                            (.isVirtual (Thread/currentThread)) (conj :notls)
                            temp? (conj :nosync))
        _                 (when (and (or temp? (some #{:inmemory} flags))
                                     (or key-compress val-compress))
                            (raise "Compression requires a persistent environment"
                                   {:error :compression/persistent-only}))
        ;; Reject a bad dictionary before creating data.mdb without a VERSION
        ;; file. An existing environment must first read its raw manifest.
        prepared          (when (and (not temp?)
                                     (not (some #{:inmemory} flags))
                                     (not (.exists ^File db-file)))
                            (cp/open-compression dir opts {}))
        local-handle-key  (lifecycle/reserve-local-kv-handle! dir-file flags)
        compat-open-lease (try
                            (when (and (not temp?)
                                       (not (some #{:inmemory} flags)))
                              (protocol/acquire-compat-open-lease! dir))
                            (catch Throwable t
                              (lifecycle/release-local-kv-handle!
                                local-handle-key)
                              (throw t)))]
    (try
      (let [inmemory?     (some #{:inmemory} flags)
            ;; MDB_INMEMORY on Windows expects a simple env identifier instead of
            ;; a filesystem path (which may include ':' or '\').
            env-path      (if (and inmemory? (u/windows?))
                            (str "datalevin-inmemory-" (UUID/randomUUID))
                            dir)
            mapsize       (* (long
                               (if (or inmemory? (not (.exists ^File db-file)))
                                 mapsize
                                 (c/pick-mapsize db-file)))
                             1024 1024)
            flags         (cond-> flags
                            inmemory? (conj :nosync))
            ;; WRITEMAP cannot be enabled after mdb_env_open. For an implicit
            ;; reopen, inspect only uncompressed kv-info through a read-only
            ;; environment, before allocating DBIs, buffers, or WAL runtime state.
            ;; The local-open reservation above also covers this short probe.
            wal-default?  (and (not temp?) (not inmemory?)
                               (not (contains? opts :flags))
                               (if (contains? opts :wal?)
                                 (true? (:wal? opts))
                                 (when (.exists ^File db-file)
                                   (with-open [probe (Env/create
                                                       env-path mapsize
                                                       max-readers max-dbs
                                                       (buffer/kv-flags
                                                         (conj flags :rdonly-env)))]
                                     (persisted-wal? probe)))))
            ;; Windows WRITEMAP environments do not open a synchronous metadata
            ;; handle. Enable WAL's NOSYNC flag before the first DBI commit so
            ;; those writes use the data handle, then flush initialization below.
            flags         (cond-> flags wal-default? (conj :writemap :nosync))
            ^Env env      (Env/create env-path mapsize max-readers max-dbs
                                      (buffer/kv-flags flags))
            info          (cond-> (merge opts {:dir dir
                                               :flags flags
                                               :max-readers max-readers
                                               :max-dbs max-dbs
                                               :temp? temp?})
                            key-compress (assoc :key-compress key-compress)
                            val-compress (assoc :val-compress val-compress))
            info-ref       (volatile! info)
            scheduled-sync (volatile! nil)
            lmdb           (new-lmdb env info-ref scheduled-sync)]
        (vreset! opened lmdb)
        (vswap! info-ref assoc :compat-open-lease compat-open-lease)
        ;; Spill collections may outlive the application database until GC.
        ;; Their synchronous temporary stores must not keep global executors
        ;; alive after the last application database closes.
        (when-not (:spill? opts)
          (swap! l/lmdb-dirs conj dir))
        (open-dbi lmdb c/kv-info) ;; never compressed
        (cond
          inmemory? nil
          temp?     (u/delete-on-exit dir-file)
          :else
          (let [loaded-info (when (pos? ^long (i/entries lmdb c/kv-info))
                              (load-info-from-kv lmdb))

                {:keys [manifest key-codec value-codec key-compress val-compress]}
                (or (when (empty? loaded-info) prepared)
                    (cp/open-compression dir opts loaded-info))
                merged-info (assoc (merge loaded-info info)
                                   :dbis (:dbis loaded-info)
                                   :compression manifest
                                   :key-compress key-compress
                                   :val-compress val-compress)
                merged-info (retain-wal-durability-profile!
                              lmdb loaded-info merged-info)]
            (if (empty? loaded-info)
              (vreset! info-ref
                       (assoc (init-info lmdb merged-info)
                              :compat-open-lease compat-open-lease))
              (do
                (vreset!
                  info-ref
                  (assoc merged-info :compat-open-lease compat-open-lease))
                (when-not (:compression loaded-info)
                  (transact-kv lmdb [[:put c/kv-info :compression manifest]]))))
            (set-key-compressor lmdb key-codec)
            (set-val-compressor lmdb value-codec)
            (lifecycle/register-shutdown-hook!
              dir (Thread. #(lifecycle/run-shutdown-close! dir lmdb)))
            (lifecycle/start-scheduled-sync scheduled-sync dir lmdb
                                            (l/write-txn lmdb))))
        ;; Initialization precedes WAL recovery and logging. Persist its
        ;; metadata even when snapshot bootstrapping is disabled.
        (when wal-default? (.sync env 1))
        ;; Runtime state is installed after persistence/loading and before the
        ;; handle is published. It is shared by marked-write views and omitted
        ;; from env-opts and stored metadata.
        (vswap! info-ref assoc :custom-type-cache (atom {})
                :write-groups (ConcurrentHashMap.)
                :runtime-opts runtime-opts)
        (lifecycle/register-local-kv-handle! local-handle-key
                                             (l/wrap-open-kv lmdb)))
      (catch Exception e
        (when-let [lmdb @opened]
          (try (close-kv lmdb) (catch Throwable _)))
        (when (or (nil? @opened) (i/closed-kv? @opened))
          (lifecycle/release-local-kv-handle! local-handle-key)
          (protocol/release-compat-open-lease! compat-open-lease))
        (throw (ex-info (str "Fail to open database: " (pr-str e))
                        {:dir dir} e))))))

(defn open-env
  "Validate and open a native environment using the supplied handle constructor."
  [new-lmdb dir opts]
  (let [migration-kv-types (:migration-kv-types opts)

        opts (c/canonicalize-wal-opts (dissoc opts :migration-kv-types))

        _ (when (and (= :independent (:write-mode opts))
                     (not protocol/*independent-native-open?*))
            (raise "Use the public embedded KV opener for independent write mode"
                   {:error :txlog/write-protocol-mismatch}))

        inmemory? (or (nil? dir)
                      (:inmemory? opts)
                      (some #{:inmemory} (:flags opts)))
        dir       (or dir (str (u/tmp-dir) (UUID/randomUUID)))
        _         (assert (string? dir) "directory should be a string.")
        dir-file  (u/file dir)
        db-file   (io/file dir c/data-file-name)
        opts      (if inmemory?
                    (update opts :flags
                            (fnil conj c/default-env-flags) :inmemory)
                    opts)]
    (when-not inmemory? (protocol/assert-native-open! dir))
    (if inmemory?
      (open-kv* new-lmdb dir dir-file db-file opts)
      (let [exist-db? (.exists db-file)
            version   (read-version-file dir-file)]
        (cond
          (not exist-db?)
          (let [lmdb (open-kv* new-lmdb dir dir-file db-file opts)]
            (write-version-file dir-file c/version)
            lmdb)
          version
          (do
            (when (not= version c/version)
              (if-let [{:keys [major minor patch] :as stored-version}
                       (c/parse-version version)]
                (let [current-version (c/parse-version c/version)

                      order (long (c/compare-storage-versions
                                    stored-version current-version))]
                  (cond
                    (neg? order)
                    (do
                      (when c/require-migration?
                        (m/perform-migration dir major minor patch
                                             migration-kv-types))
                      (write-version-file dir-file c/version))

                    (pos? order)
                    (raise "Database was opened by a newer Datalevin version"
                           {:database-version version
                            :current-version  c/version
                            :dir              dir})

                    :else
                    (write-version-file dir-file c/version)))
                (raise "Corrupt VERSION file" {:input version})))
            (open-kv* new-lmdb dir dir-file db-file opts))
          :else
          (raise "Database requires migration. Please follow instruction at https://github.com/datalevin/datalevin/blob/master/doc/upgrade.md"
                 {:dir dir}))))))
