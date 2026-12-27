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
   [datalevin.tx-group.phase :as phase]
   [datalevin.tx-group.batch.charge :as charge]
   [datalevin.tx-state.lifetime :as lifetime]
   [datalevin.tx-state.protocol :as protocol]
   [datalevin.txlog.writer-lock :as writer]
   [datalevin.util :as u :refer [raise]]
   [datalevin.validate :as vld])
  (:import
   [datalevin.cpp Dbi Env Txn]
   [java.io File]
   [java.nio ByteBuffer]
   [java.nio.charset StandardCharsets]
   [java.util UUID]
   [java.util.concurrent ConcurrentHashMap]))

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
      (let [k        (decode-kv-info-buffer kb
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
                    (map (fn [[[_ type-name] definition]]
                           [type-name definition]))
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

(defn- retain-wal-options!
  [lmdb loaded-info info]
  (if-not (true? (:wal? info))
    info
    (let [profile (or (:wal-durability-profile info)
                      c/*wal-durability-profile*)]
      (vld/validate-option-mutation :wal-durability-profile profile)
      ;; Retain the native setting and effective profile for implicit reopens.
      (let [txs (cond-> []
                  (not (true? (:wal? loaded-info)))
                  (conj [:del :wal? :keyword] [:put :wal? true])
                  (not= profile (:wal-durability-profile loaded-info))
                  (conj [:put :wal-durability-profile profile]))]
        (when (seq txs) (transact-kv lmdb c/kv-info txs)))
      (assoc info :wal-durability-profile profile))))

(defn- version-file
  [^File dir]
  (io/file dir c/version-file-name))

(defn- write-version-file
  [^File dir version]
  (when (and version
             (not (s/blank? ^String version)))
    (u/durably-replace-file! (version-file dir)
                            (.getBytes ^String version StandardCharsets/UTF_8))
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

(defn- missing-version! [dir]
  (let [path (str dir)]
    (raise "Cannot verify database compatibility in " path
           ". The VERSION file is missing or empty. Restore the original "
           "VERSION file from a matching backup. See "
           "https://github.com/datalevin/datalevin/blob/master/doc/upgrade.md"
           {:error :lmdb/missing-version :dir path})))

;; Earlier development builds used VERSION itself as the WAL fence.
(def ^:private legacy-wal-storage-version "1.3.0")

(defn needs-migration?
  "Check the version marker for startup scheduling. The actual open rechecks
  it."
  [dir]
  (when (and c/require-migration?
             (.isFile (io/file dir c/data-file-name)))
    (when-let [version (some-> (read-version-file (io/file dir))
                         c/parse-version)]
      (neg? (long (c/compare-storage-versions
                    version (c/parse-version c/version)))))))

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
                                 :raw-existing? true
                                 :local-handle-key dir-key})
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

(defn- check-snapshot-replacement! [dir]
  (let [canonical (.getCanonicalPath (io/file dir))]
    (when (and (.exists (io/file (str canonical ".ha-snapshot-install.edn")))
               (not= canonical (:dir protocol/*replacement-lease*)))
      (raise "HA snapshot installation requires recovery"
             {:dir dir :error :txlog/write-protocol-in-use}))))

(defn- read-legacy-store-mode [lmdb loaded opts]
  (if (and (nil? (:wal-writer-protocol loaded))
           (get-in loaded [:dbis c/opts]))
    (do
      ;; Older Datalog databases could enable WAL in the options DBI.
      (vswap! (i/kv-info lmdb) assoc :dbis (:dbis loaded))
      (i/open-dbi lmdb c/opts (get-in loaded [:dbis c/opts]))
      (cond-> loaded
        ;; A non-WAL replay target can contain the source's Datalog options.
        (and (not (and (false? (:wal? loaded))
                       (false? (:wal? opts))))
             (true? (i/get-value lmdb c/opts :wal? :attr :data)))
        (assoc :wal? true)
        (= :consensus-lease (i/get-value lmdb c/opts :ha-mode :attr :data))
        (assoc :ha-mode :consensus-lease)))
    loaded))

(defn- pre-lease-wal? [dir opts {:keys [major minor patch]}]
  (when (and (= major 1)
             (<= (long (or minor 0)) 1))
    (or (:wal? opts)
        (.isDirectory (io/file dir "txlog"))
        ;; A custom WAL path leaves no segment directory beside data.mdb.
        (m/legacy-wal? dir major minor patch))))

(defn- check-wal-open! [dir loaded info lease read-only? shared-wal?]
  (when (and (not (true? (:wal? info)))
             (not read-only?)
             (or (:wal? loaded)
                 (:wal-writer-protocol loaded)
                 (protocol/wal-writer-marker? dir)))
    (raise "Reopen the WAL database read-only or with WAL enabled"
           {:dir dir :error :txlog/wal-required}))
  (when (and (:wal-writer-protocol loaded)
             (:wal-dir info)
             (not= (.getCanonicalFile (io/file (:wal-dir info)))
                   (.getCanonicalFile
                     (io/file (or (:wal-dir loaded) (io/file dir "txlog"))))))
    (raise "WAL directory differs from the installed writer protocol"
           {:dir dir :error :txlog/wal-directory-mismatch}))
  (when (and lease
             (:wal? info))
    (cond
      (not shared-wal?)
      (protocol/ensure-exclusive-compat-lease! lease dir false)

      (nil? (:wal-writer-protocol loaded))
      (protocol/ensure-exclusive-compat-lease! lease dir))))

(defn- refresh-patch-version! [dir-file]
  (let [version (or (read-version-file dir-file)
                    (missing-version! dir-file))]
    (when-not (or (= version c/version)
                  (= version legacy-wal-storage-version))
      (let [stored  (c/parse-version version)
            current (c/parse-version c/version)]
        (if (zero? (long (c/compare-storage-versions stored current)))
          (write-version-file dir-file c/version)
          (raise "Database version changed during open"
                 {:dir dir-file :version version}))))))

(defn- wrap-open-wal! [lmdb info-ref dir dir-file opts lease shared-wal?]
  (let [wal?            (:wal? @info-ref)
        active?         (when wal?
                          ((requiring-resolve
                             'datalevin.kv.txlog/txlog-write-path-enabled?)
                           lmdb))
        installed       (:wal-writer-protocol @info-ref)
        fenced?         (and lease
                             wal?
                             (protocol/wal-writer-marker? dir))
        legacy-version? (and lease
                             wal?
                             (= legacy-wal-storage-version
                                (read-version-file dir-file)))
        ;; Earlier standalone copies kept the VERSION stamp and omitted the
        ;; source's commit markers and writer protocol.
        pending?        (and (not shared-wal?)
                             (nil? installed)
                             (or fenced?
                                 (and legacy-version?
                                      (some #(i/get-value lmdb c/kv-info %
                                                          :keyword :bytes)
                                            [c/wal-marker-a c/wal-marker-b]))))
        protocol?       (and lease
                             active?
                             (or shared-wal? (some? installed)))
        upgrade?        (and protocol? (nil? installed))
        install-fence?  (and protocol? (not fenced?))
        exclusive?      (or upgrade? install-fence? legacy-version?)]
    (when pending?
      (raise "Reopen with :multi-process-writes? true to finish the WAL upgrade"
             {:dir dir :error :txlog/upgrade-pending}))
    (when (and lease
               wal?
               (not active?))
      (protocol/ensure-exclusive-compat-lease! lease dir)
      (when (or installed fenced? legacy-version?)
        (raise "Cannot roll back an upgraded WAL database"
               {:dir dir :error :txlog/wal-required})))
    (when protocol?
      (when-not (or upgrade? (= 1 installed))
        (raise "Unsupported WAL writer protocol" {:dir dir}))
      (when (and (false? (:wal-commit-marker? opts))
                 (not upgrade?))
        (raise "WAL writer protocol requires commit markers" {:dir dir}))
      (when exclusive?
        (protocol/ensure-exclusive-compat-lease! lease dir))
      (when install-fence?
        ;; Fence older opens before recovery can write a version-2 marker.
        (protocol/publish-wal-writer-marker! dir))
      (when (and upgrade?
                 (false? (:wal-commit-marker? @info-ref)))
        (vswap! info-ref assoc :upgrading-markerless-wal? true))
      (vswap! info-ref assoc :wal-writer-protocol 1
              :wal-commit-marker-version 2 :wal-commit-marker? true)
      (when shared-wal?
        (vswap! info-ref assoc :wal-writer-lock
                (writer/open! dir (:wal-writer-lock-timeout-ms opts)))))
    (when (and active? legacy-version?)
      (write-version-file dir-file c/version))
    (let [wrapped (l/wrap-open-kv lmdb)]
      (when (and upgrade?
                 (not (i/closed-kv? lmdb)))
        ((requiring-resolve 'datalevin.kv.txlog/finish-protocol-upgrade!)
         lmdb)
        (i/sync lmdb 1)
        (vswap! info-ref dissoc :upgrading-markerless-wal?))
      (when (and shared-wal?
                 exclusive?
                 (not (i/closed-kv? lmdb)))
        (protocol/downgrade-compat-lease! lease dir))
      wrapped)))

(defn- restore-dbi-handles!
  "LMDB fixes the visible DBI slots when a reader starts. Register existing
  slots together before exposing the environment. Their Java buffers and
  codecs can still be allocated lazily on first use."
  [^Env env dbis]
  (when (seq dbis)
    (with-open [txn (Txn/createReadOnly env)]
      (doseq [[dbi {:keys [flags]}] dbis]
        (with-open [_ (Dbi/open txn dbi (buffer/kv-flags
                                         (disj (set flags) :create)))]
          nil))
      (.commit txn))))

(defn- open-kv*
  [new-lmdb dir dir-file ^File db-file
   {:keys [mapsize max-readers flags max-dbs temp? key-compress val-compress]
    :or   {max-readers c/*max-readers*
           max-dbs     c/*max-dbs*
           mapsize     c/*init-db-size*
           flags       c/default-env-flags
           temp?       false}
    :as   opts}]
  (when (and (contains? opts :multi-process-writes?)
             (not (boolean? (:multi-process-writes? opts))))
    (raise "Option :multi-process-writes? expects a boolean"
           {:option :multi-process-writes?
            :value  (:multi-process-writes? opts)}))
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
        exclusive?        (or protocol/*exclusive-native-open?*
                              (:exclusive-write-lease? opts)
                              (= :consensus-lease (:ha-mode opts)))
        shared-wal?       (and (true? (:multi-process-writes? opts))
                               (not exclusive?))
        rollback?         (or (:wal-rollback? opts)
                              (= "rollback" (some-> (:wal-rollout-mode opts)
                                                    name)))
        disabled?         (::read-only-reason opts)
        want-upgrade?     (and shared-wal?
                               (true? (:wal? opts))
                               (not rollback?)
                               (not (protocol/wal-writer-marker? dir)))
        opts              (dissoc opts ::read-only-reason
                                  :wal-writer-protocol :wal-writer-lock
                                  :runtime-opts :compression
                                  :exclusive-write-lease?
                                  :multi-process-writes?)
        opened            (volatile! nil)
        flags             (cond-> flags
                            (.isVirtual (Thread/currentThread)) (conj :notls)
                            temp? (conj :nosync)
                            disabled? (conj :rdonly-env))
        _                 (when (and (or temp? (some #{:inmemory} flags))
                                     (or key-compress val-compress))
                            (raise
                              "Compression requires a persistent environment"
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
                              (protocol/acquire-compat-open-lease!
                                dir (or exclusive? rollback? want-upgrade?
                                        (and (:wal? opts)
                                             (not shared-wal?)))))
                            (catch Throwable t
                              (lifecycle/release-local-kv-handle!
                                local-handle-key)
                              (if (and want-upgrade?
                                       (not exclusive?)
                                       (= :txlog/write-protocol-in-use
                                          (:error (ex-data t))))
                                (throw (ex-info "WAL upgrade requires sole open"
                                                {:error :txlog/upgrade-pending
                                                 :dir dir} t))
                                (throw t))))]
    (try
      (when compat-open-lease (check-snapshot-replacement! dir))
      (let [inmemory?      (some #{:inmemory} flags)
            ;; MDB_INMEMORY on Windows expects a simple env identifier instead
            ;; of
            ;; a filesystem path (which may include ':' or '\').
            env-path       (if (and inmemory?
                                    (u/windows?))
                             (str "datalevin-inmemory-" (UUID/randomUUID))
                             dir)
            mapsize        (* (long
                                (if (or inmemory? (not (.exists ^File db-file)))
                                  mapsize
                                  (c/pick-mapsize db-file)))
                              1024 1024)
            flags          (cond-> flags
                             inmemory? (conj :nosync))
            new-env?       (and (not inmemory?)
                                (not (.exists db-file)))
            ;; A persistent native database must never be created ahead of
            ;; the version marker required to open it again.
            _              (when new-env?
                             (if temp?
                               (spit (version-file dir-file) c/version)
                               (write-version-file dir-file c/version)))
            _              (when (and compat-open-lease
                                      (not new-env?)
                                      (not disabled?))
                             (refresh-patch-version! dir-file))
            ^Env env       (Env/create env-path mapsize max-readers max-dbs
                                       (buffer/kv-flags flags))
            info           (cond-> (merge opts {:dir dir
                                                :flags flags
                                                :max-readers max-readers
                                                :max-dbs max-dbs
                                                :temp? temp?})
                             key-compress (assoc :key-compress key-compress)
                             val-compress (assoc :val-compress val-compress))
            ;; Every view and the shutdown hook must drain the same native
            ;; borrowers, including on environments opened without a WAL.
            runtime        {:native-lifetime (lifetime/create)
                            :compat-open-lease compat-open-lease
                            :local-handle-key local-handle-key}
            info-ref       (volatile! (merge info runtime))
            scheduled-sync (volatile! nil)
            lmdb           (new-lmdb env info-ref scheduled-sync)]
        (vreset! opened lmdb)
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

                {:keys [manifest key-codec value-codec key-compress
                        val-compress]}
                (or (when (empty? loaded-info) prepared)
                    (cp/open-compression dir opts loaded-info))
                _ (set-key-compressor lmdb key-codec)
                _ (set-val-compressor lmdb value-codec)
                stored-info loaded-info
                loaded-info (read-legacy-store-mode lmdb loaded-info opts)
                merged-info (assoc (merge loaded-info info)
                                   :dbis (:dbis loaded-info)
                                   :compression manifest
                                   :key-compress key-compress
                                   :val-compress val-compress)
                _ (check-wal-open! dir loaded-info merged-info
                                   compat-open-lease disabled? shared-wal?)
                ha? (or (= :consensus-lease (:ha-mode loaded-info))
                        (= :consensus-lease (:ha-mode opts)))
                _ (when (and ha?
                             (not disabled?)
                             (not protocol/*exclusive-native-open?*)
                             (not= :consensus-lease (:ha-mode opts)))
                    (raise "HA node requires its node-local options for writes"
                           {:dir dir :error :txlog/ha-node-standalone-write}))
                merged-info (cond-> merged-info ha? (assoc :ha-mode
                                                           :consensus-lease))
                merged-info (retain-wal-options!
                              lmdb stored-info merged-info)]
            (if (empty? loaded-info)
              (vreset! info-ref (merge (init-info lmdb merged-info) runtime))
              (do
                (vreset! info-ref (merge merged-info runtime))
                (when (and ha?
                           (not disabled?)
                           (not= :consensus-lease (:ha-mode stored-info)))
                  (transact-kv lmdb [[:put c/kv-info :ha-mode
                                      :consensus-lease]]))
                (when-not (or disabled? (:compression loaded-info))
                  (transact-kv lmdb [[:put c/kv-info :compression manifest]]))))
            (restore-dbi-handles! env (:dbis @info-ref))
            (lifecycle/register-shutdown-hook!
              dir (Thread. #(lifecycle/run-shutdown-close! dir lmdb)))
            (when-not (some #{:rdonly-env} flags)
              (lifecycle/start-scheduled-sync scheduled-sync dir lmdb
                                              (l/write-txn lmdb)))))
        ;; Runtime state is installed after persistence/loading and before the
        ;; handle is published. It is shared by marked-write views and omitted
        ;; from env-opts and stored metadata.
        (when disabled?
          (vswap! info-ref assoc :wal-read-only-reason disabled?))
        (vswap! info-ref assoc :custom-type-cache (atom {})
                :catalog-lock
                (java.util.concurrent.locks.ReentrantReadWriteLock.)
                :write-groups (ConcurrentHashMap.)
                :runtime-opts runtime-opts)
        (when new-env?
          (vswap! info-ref assoc :defer-snapshot-bootstrap? true))
        (let [wrapped (wrap-open-wal! lmdb info-ref dir dir-file opts
                                      compat-open-lease shared-wal?)]
          (when new-env?
            (vswap! info-ref dissoc :defer-snapshot-bootstrap?))
          (lifecycle/register-local-kv-handle! local-handle-key wrapped)))
      (catch Exception e
        (when-let [lmdb @opened]
          (try (close-kv lmdb) (catch Throwable _)))
        (when (or (nil? @opened) (i/closed-kv? @opened))
          (lifecycle/release-local-kv-handle! local-handle-key)
          (protocol/release-compat-open-lease! compat-open-lease))
        (throw (ex-info (str "Fail to open database: " (pr-str e))
                        (assoc (ex-data e) :dir dir) e))))))

(defn- open-persistent! [new-lmdb dir dir-file db-file opts]
  (try
    (open-kv* new-lmdb dir dir-file db-file opts)
    (catch clojure.lang.ExceptionInfo e
      (let [reason (:error (ex-data e))]
        (if (and (#{:txlog/upgrade-pending :txlog/ha-node-standalone-write
                    :txlog/wal-required} reason)
                 (.isFile ^File db-file))
          (open-kv* new-lmdb dir dir-file db-file
                    (assoc opts :wal? false ::read-only-reason reason))
          (throw e))))))

(defn open-env
  "Validate and open a native environment using the supplied handle
  constructor."
  [new-lmdb dir opts]
  (phase/phase! :open-env dir)
  (let [migration-kv-types
        (:migration-kv-types opts)

        opts      (c/canonicalize-wal-opts (dissoc opts :migration-kv-types))

        _
        (when (and (= :independent (:write-mode opts))
                   (not protocol/*independent-native-open?*))
          (raise
            "Use the public embedded KV opener for independent write mode"
            {:error :txlog/write-protocol-mismatch}))

        inmemory? (or (nil? dir)
                      (:inmemory? opts)
                      (some #{:inmemory} (:flags opts)))
        dir       (or dir (str (u/tmp-dir) (UUID/randomUUID)))
        _         (assert (string? dir) "directory should be a string.")
        _         (when-not inmemory? (check-snapshot-replacement! dir))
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
          (open-persistent! new-lmdb dir dir-file db-file opts)
          version
          (do
            (when-not (or (= version c/version)
                          (= version legacy-wal-storage-version))
              (if-let [{:keys [major minor patch] :as stored-version}
                       (c/parse-version version)]
                (let [current-version (c/parse-version c/version)

                      order           (long (c/compare-storage-versions
                                              stored-version current-version))]
                  (cond
                    (neg? order)
                    (do
                      (when (pre-lease-wal? dir opts stored-version)
                        (raise "Migrate this WAL database to 1.2.x offline"
                               {:dir dir :version version
                                :error :txlog/offline-upgrade-required}))
                      (when c/require-migration?
                        (m/perform-migration dir major minor patch
                                             migration-kv-types))
                      (write-version-file dir-file c/version))

                    (pos? order)
                    (raise "Database was opened by a newer Datalevin version"
                           {:database-version version
                            :current-version  c/version
                            :dir              dir})

                    :else nil))
                (raise "Corrupt VERSION file" {:input version})))
            (open-persistent! new-lmdb dir dir-file db-file opts))
          :else
          (missing-version! dir))))))
