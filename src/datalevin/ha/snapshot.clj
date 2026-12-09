;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.snapshot
  "Filesystem and local-store helpers shared by HA snapshot install paths."
  (:require
   [clojure.edn :as edn]
   [clojure.string :as s]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.tx-state.protocol :as protocol]
   [datalevin.util :as u :refer [raise]])
  (:import
   [datalevin.io PosixFsync]
   [datalevin.interface IStore ILMDB]
   [datalevin.storage Store]
   [java.io File]
   [java.nio.channels FileChannel]
   [java.nio.charset StandardCharsets]
   [java.nio.file AtomicMoveNotSupportedException Files Paths
    StandardCopyOption StandardOpenOption]))

(def ^"[Ljava.nio.file.StandardOpenOption;"
  ha-sync-read-open-options
  (into-array StandardOpenOption [StandardOpenOption/READ]))

(defn ^:redef fsync-ha-snapshot-path!
  [path]
  (with-open [^FileChannel ch (FileChannel/open
                               (Paths/get path (into-array String []))
                               ha-sync-read-open-options)]
    (PosixFsync/fsync ch)))

(defn- fsync-ha-snapshot-parent-dir!
  [^String path]
  (when-let [^File parent (.getParentFile (File. path))]
    (when (.exists parent)
      (fsync-ha-snapshot-path! (.getPath parent)))))

(defn- payload-files [dir]
  ;; Closing even a second descriptor to a locked inode drops POSIX locks.
  (remove #(contains? #{"write-protocol.lock" "wal-writer.lock"}
                      (.getName ^File %))
          (u/list-files dir)))

(defn sync-ha-snapshot-dir-tree!
  [dir]
  (doseq [^File f (sort-by #(.getName ^File %)
                           (payload-files dir))]
    (if (.isDirectory f)
      (sync-ha-snapshot-dir-tree! (.getPath f))
      (fsync-ha-snapshot-path! (.getPath f))))
  (fsync-ha-snapshot-path! dir))

(defn ^:redef sync-ha-snapshot-install-target!
  [^String env-dir]
  (when (u/file-exists env-dir)
    (sync-ha-snapshot-dir-tree! env-dir)
    (fsync-ha-snapshot-parent-dir! env-dir)))

(defn copy-dir-contents!
  [src-dir dest-dir]
  (u/create-dirs dest-dir)
  (doseq [^File f (payload-files src-dir)]
    (let [dst (str dest-dir u/+separator+ (.getName f))]
      (if (.isDirectory f)
        (copy-dir-contents! (.getPath f) dst)
        (u/copy-file (.getPath f) dst)))))

(defn ^:redef atomic-move-replace-existing-paths!
  [src-path dst-path]
  (Files/move src-path dst-path
              (into-array java.nio.file.CopyOption
                          [StandardCopyOption/REPLACE_EXISTING
                           StandardCopyOption/ATOMIC_MOVE])))

(defn move-path!
  [src dst]
  (let [src-path (Paths/get src (into-array String []))
        dst-path (Paths/get dst (into-array String []))]
    (try
      (atomic-move-replace-existing-paths! src-path dst-path)
      (catch AtomicMoveNotSupportedException e
        (raise "HA snapshot install requires atomic path moves"
                 e
                 {:error :ha/follower-snapshot-atomic-move-unsupported
                  :src src
                  :dst dst})))))

(defn move-payload!
  "Move payload entries under the lifetime lease. Preserve the live directory
  and both lock inodes. A partial backup can be moved back entry by entry."
  [src dst]
  (u/create-dirs dst)
  (fsync-ha-snapshot-parent-dir! dst)
  (doseq [^File file (payload-files src)]
    (move-path! (.getPath file) (.getPath (File. ^String dst (.getName file)))))
  (fsync-ha-snapshot-path! src)
  (fsync-ha-snapshot-path! dst))

(def ^:private ha-snapshot-install-marker-suffix
  ".ha-snapshot-install.edn")

(defn ha-snapshot-install-marker-path
  [env-dir]
  (str env-dir ha-snapshot-install-marker-suffix))

(defn read-ha-snapshot-install-marker
  [env-dir]
  (let [marker-path (ha-snapshot-install-marker-path env-dir)]
    (when (u/file-exists marker-path)
      (let [marker
            (try
              (edn/read-string (slurp marker-path))
              (catch Exception e
                (raise
                  "HA snapshot install marker is unreadable"
                  e
                  {:error       :ha/follower-snapshot-install-marker-invalid
                   :env-dir     env-dir
                   :marker-path marker-path})))
            backup-dir (:backup-dir marker)
            stage      (:stage marker)
            stage-dir  (:stage-dir marker)]
        (when-not (and (map? marker)
                       (string? backup-dir)
                       (not (s/blank? backup-dir))
                       (or (nil? stage-dir)
                           (and (string? stage-dir)
                                (not (s/blank? stage-dir))))
                       (keyword? stage))
          (raise
            "HA snapshot install marker is invalid"
            {:error       :ha/follower-snapshot-install-marker-invalid
             :env-dir     env-dir
             :marker-path marker-path
             :marker      marker}))
        (assoc marker :marker-path marker-path)))))

(defn write-ha-snapshot-install-marker!
  [env-dir marker]
  (let [marker-path (ha-snapshot-install-marker-path env-dir)]
    (u/durably-replace-file!
      marker-path (.getBytes (pr-str marker) StandardCharsets/UTF_8))))

(defn delete-ha-snapshot-install-marker!
  [env-dir]
  (let [marker-path (ha-snapshot-install-marker-path env-dir)]
    (when (u/file-exists marker-path)
      (u/delete-files marker-path)
      (fsync-ha-snapshot-parent-dir! marker-path))))

(defn- delete-ha-snapshot-install-stage-dir!
  [{:keys [stage-dir]}]
  (when (and (string? stage-dir)
             (not (s/blank? stage-dir))
             (u/file-exists stage-dir))
    (u/delete-files stage-dir)))

(defn- recover-under-lease! [dir]
  (when-let [{:keys [backup-dir stage payload-swap?] :as marker}
             (read-ha-snapshot-install-marker dir)]
    (when-not (#{:prepare :backup-moving :backup-moved :snapshot-staged} stage)
      (raise "Unknown HA snapshot installation stage" marker))
    (cond
      (and payload-swap?
           (= stage :backup-moving))
      (when (u/file-exists backup-dir) (move-payload! backup-dir dir))

      (u/file-exists backup-dir)
      (do
        ;; Keep the backup until marker removal is durable. A crash during
        ;; rollback can restart the copy. This also restores legacy backups.
        (doseq [^File f (payload-files dir)] (u/delete-files (.getPath f)))
        (copy-dir-contents! backup-dir dir)
        (sync-ha-snapshot-install-target! dir))

      (not (u/file-exists (str dir u/+separator+ c/data-file-name)))
      (raise "HA snapshot install backup is missing"
             (assoc marker
                    :error :ha/follower-snapshot-install-recovery-failed)))
    (delete-ha-snapshot-install-stage-dir! marker)
    (delete-ha-snapshot-install-marker! dir)
    (when (u/file-exists backup-dir) (u/delete-files backup-dir))
    marker))

(defn recover-ha-local-snapshot-install! [dir]
  (when (read-ha-snapshot-install-marker dir)
    (if protocol/*replacement-lease*
      (recover-under-lease! dir)
      (protocol/with-replacement-lease! dir nil #(recover-under-lease! dir)))))

(def recover-ha-local-store-dir-if-needed! recover-ha-local-snapshot-install!)

(defn- close-best-effort!
  [f x]
  (when x
    (try
      (f x)
      (catch Throwable _
        nil))))

(defn close-ha-local-store!
  [m]
  ;; HA store swaps must also retire write-side wrappers that share the same
  ;; LMDB env; leaving them live can poison subsequent reader creation after a
  ;; snapshot install or local reopen.
  (let [stores         [(:wstore m) (:store m)]
        datalog-owner? (or (:wdt-db m) (:dt-db m)
                           (some #(instance? IStore %) stores))]
    (doseq [database [(:wdt-db m) (:dt-db m)]]
      (close-best-effort! db/close-db database))
    (doseq [store stores :when (instance? IStore store)]
      (close-best-effort! i/close store))
    ;; Datalog writer handles borrow the owner's environment. Closing them
    ;; independently bypasses sampler shutdown, even if owner cleanup failed.
    (when-not datalog-owner?
      (doseq [store [(:wstore m) (:wlmdb m) (:store m)]
              :when (instance? ILMDB store)]
        (close-best-effort! i/close-kv store)))))

(defn refresh-ha-local-dt-db
  [m]
  (let [store (:store m)]
    (if (instance? IStore store)
      (let [lmdb (kv/raw-lmdb
                            (if (instance? Store store)
                              (.-lmdb ^Store store)
                              store))
            info {:max-eid       (i/init-max-eid store)
                  :max-tx        (long
                                   (or (i/get-value lmdb c/meta :max-tx
                                                    :attr :long)
                                       (i/max-tx store)))
                  :last-modified (long
                                   (or (i/get-value lmdb c/meta
                                                    :last-modified
                                                    :attr :long)
                                       (i/last-modified store)))}]
        (assoc m :dt-db (db/new-db store info)))
      m)))

(defn open-ha-store-dbis!
  [store]
  (when-let [kv-store (cond
                        (instance? Store store)
                        (.-lmdb ^Store store)

                        (instance? ILMDB store)
                        store

                        :else nil)]
    (doseq [dbi-name (or (i/list-dbis kv-store) [])]
      (let [dbi-opts (try
                       (i/dbi-opts kv-store dbi-name)
                       (catch Exception _
                         nil))]
        (if (map? dbi-opts)
          (i/open-dbi kv-store dbi-name dbi-opts)
          (i/open-dbi kv-store dbi-name)))))
  store)

(defn ha-class-name
  [x]
  (some-> x class .getName))

(defn ha-retrieved-like?
  [x]
  (= "datalevin.bits.Retrieved" (ha-class-name x)))

(defn ha-reflect-field
  [x field-name]
  (when x
    (let [^Class cls (class x)
          field      (.getDeclaredField cls field-name)]
      (.setAccessible field true)
      (.get field x))))

(defn ha-seq-like?
  [x]
  (or (sequential? x)
      (instance? java.util.List x)))
