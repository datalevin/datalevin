;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.txlog.config
  "WAL option defaults, durability policy and runtime validation."
  (:require
   [datalevin.constants :as c]
   [datalevin.txlog.codec :as codec]
   [datalevin.util :refer [raise]]))

(def ^:private segment-prealloc-mode-values #{:native :none})

(defn enabled? [info] (true? (:wal? info)))

(defn durability-profile
  [info]
  (or (:wal-durability-profile info)
      c/*wal-durability-profile*))

(defn sync-mode
  [info]
  (let [mode    (or (:wal-sync-mode info) c/*wal-sync-mode*)
        profile (durability-profile info)]
    (if (= :extra profile)
      (if (= :none mode) :none :extra)
      mode)))

(defn sync-on-write?
  [profile mode]
  ;; O_DSYNC makes each segment append durable as the write returns. Keep this
  ;; out of relaxed mode, where explicit group-commit fsyncs are the point.
  (and (not= :relaxed profile)
       (= :fdatasync mode)))

(defn commit-marker?
  [info]
  (if (contains? info :wal-commit-marker?)
    (boolean (:wal-commit-marker? info))
    c/*wal-commit-marker?*))

(defn commit-marker-version
  [info]
  (or (:wal-commit-marker-version info)
      c/*wal-commit-marker-version*))

(defn group-commit
  [info]
  (or (:wal-group-commit info) c/*wal-group-commit*))

(defn group-commit-ms
  [info]
  (or (:wal-group-commit-ms info) c/*wal-group-commit-ms*))

(defn meta-flush-max-txs
  [info]
  (or (:wal-meta-flush-max-txs info) c/*wal-meta-flush-max-txs*))

(defn meta-flush-max-ms
  [info]
  (or (:wal-meta-flush-max-ms info) c/*wal-meta-flush-max-ms*))

(defn commit-wait-ms
  [info]
  (or (:wal-commit-wait-ms info) c/*wal-commit-wait-ms*))

(defn sync-adaptive?
  [info]
  (if (contains? info :wal-sync-adaptive?)
    (boolean (:wal-sync-adaptive? info))
    c/*wal-sync-adaptive?*))

(defn segment-max-bytes
  [info]
  (or (:wal-segment-max-bytes info) c/*wal-segment-max-bytes*))

(defn segment-max-ms
  [info]
  (or (:wal-segment-max-ms info) c/*wal-segment-max-ms*))

(defn segment-prealloc?
  [info]
  (if (contains? info :wal-segment-prealloc?)
    (boolean (:wal-segment-prealloc? info))
    c/*wal-segment-prealloc?*))

(defn segment-prealloc-mode
  [info]
  (or (:wal-segment-prealloc-mode info)
      c/*wal-segment-prealloc-mode*))

(defn segment-prealloc-bytes
  [info]
  (or (:wal-segment-prealloc-bytes info)
      (:wal-segment-max-bytes info)
      c/*wal-segment-prealloc-bytes*
      c/*wal-segment-max-bytes*))

(defn validate-runtime-config!
  [info]
  (when (:wal-shared? info)
    (raise "Shared-WAL mode is no longer supported"
           {:option :wal-shared? :value true}))
  (let [profile (durability-profile info)
        allowed #{:strict :relaxed :extra}]
    (when-not (allowed profile)
      (raise "Unsupported WAL durability profile"
             {:wal-durability-profile profile
              :allowed                allowed})))
  (let [version (long (commit-marker-version info))]
    (when-not (<= 1 version codec/commit-marker-format-major)
      (raise "Unsupported WAL commit marker version"
             {:wal-commit-marker-version version
              :supported                 codec/commit-marker-format-major})))
  (let [mode (segment-prealloc-mode info)]
    (when-not (segment-prealloc-mode-values mode)
      (raise "Unsupported WAL segment preallocation mode"
             {:wal-segment-prealloc-mode mode
              :allowed                   segment-prealloc-mode-values})))
  (let [bytes (long (segment-prealloc-bytes info))]
    (when (neg? bytes)
      (raise "WAL segment preallocation bytes must be non-negative"
             {:wal-segment-prealloc-bytes bytes}))))
