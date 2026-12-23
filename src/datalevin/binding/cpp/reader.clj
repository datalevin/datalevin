;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.binding.cpp.reader
  "Borrow, renew, and retire native reader transactions."
  (:require
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.tx-state.lifetime :as lifetime]
   [datalevin.util :as u])
  (:import
   [datalevin.cpp Env Util$ReaderFullException]
   [java.lang AutoCloseable]
   [java.util ArrayList Map$Entry]
   [java.util.concurrent ConcurrentHashMap]))

(defn close-rtx-quiet!
  [rtx]
  (when rtx
    (try
      (.close ^AutoCloseable rtx)
      (catch Throwable _))))

(defn- discard-thread-reader!
  [^ThreadLocal tl-reader ^ConcurrentHashMap reader-registry
   ^Thread thread rtx]
  (.remove tl-reader)
  (.remove reader-registry thread rtx)
  (close-rtx-quiet! rtx)
  nil)

(defn- sweep-dead-reader-rtxs!
  [^ConcurrentHashMap reader-registry]
  (let [closed (volatile! 0)]
    (doseq [^Map$Entry entry (.entrySet reader-registry)]
      (let [^Thread thread (.getKey entry)
            rtx            (.getValue entry)]
        (when-not (.isAlive thread)
          (when (.remove reader-registry thread rtx)
            (close-rtx-quiet! rtx)
            (vswap! closed u/long-inc)))))
    @closed))

(defn close-all!
  [^ConcurrentHashMap reader-registry]
  (doseq [^Map$Entry entry (.entrySet reader-registry)]
    (let [^Thread thread (.getKey entry)
          rtx            (.getValue entry)]
      (when (.remove reader-registry thread rtx)
        (close-rtx-quiet! rtx)))))

(defn- reusable-reader-rtx
  [^ThreadLocal tl-reader ^ConcurrentHashMap reader-registry]
  ;; A virtual thread retains its reader only during a nested borrow.
  (when-let [rtx (.get tl-reader)]
    (try
      (l/renew rtx)
      (catch Exception _
        ;; Storage faults can leave a cached reader stale. Reopen it on
        ;; the still-valid environment.
        (discard-thread-reader! tl-reader reader-registry
                                (Thread/currentThread) rtx)))))

(defn- fresh-reader-rtx
  [lmdb ^Env env env-info ^ThreadLocal tl-reader
   ^ConcurrentHashMap reader-registry new-reader]
  (let [thread   (Thread/currentThread)
        virtual? (.isVirtual thread)]
    ;; NOTLS and NOLOCK are fixed when the native environment is opened.
    (when (and virtual?
               (not (some #{:notls :nolock} (:flags env-info))))
      (throw (ex-info
               (clojure.core/str
                 "Virtual-thread reads require :notls. Close and reopen the "
                 "database with :notls in its LMDB flags.")
               {:reason :virtual-thread-requires-notls})))
    ;; Virtual threads release their slots on return and never register.
    ;; Only sweep platform readers on that path if the table fills up.
    (when-not virtual? (sweep-dead-reader-rtxs! reader-registry))
    (let [rtx (try
                (new-reader lmdb env)
                (catch Util$ReaderFullException e
                  (when-not virtual? (throw e))
                  (sweep-dead-reader-rtxs! reader-registry)
                  (new-reader lmdb env)))]
      (.set tl-reader rtx)
      (when-not virtual?
        (when-let [old (.put reader-registry thread rtx)]
          (when-not (identical? old rtx)
            (close-rtx-quiet! old))))
      rtx)))

(defn read-transaction-acquisition-error
  [dir ^Exception e]
  (ex-info
    (str "Failed to acquire LMDB read transaction: " (ex-message e))
    (merge {:type      :lmdb/read-transaction
            :operation :acquire
            :dir       dir
            :cause     (ex-message e)}
           (select-keys (ex-data e) [:reason]))
    e))

(defn borrow!
  [lmdb env info tl-reader reader-registry new-reader retain-lease!]
  (loop []
    (let [env-info @info
          lease    (when-let [guard (:native-lifetime env-info)]
                     (when-not (lifetime/teardown-owner? guard)
                       (lifetime/borrow! guard)))
          rtx
          (try
            (if (i/closed-kv? lmdb)
              (do (when lease (.close ^AutoCloseable lease)) nil)
              (let [rtx
                    (or (reusable-reader-rtx tl-reader reader-registry)
                        (fresh-reader-rtx
                          lmdb env env-info tl-reader reader-registry
                          new-reader))]
                (when lease (retain-lease! rtx lease))
                rtx))
            (catch Throwable e
              (when lease (.close ^AutoCloseable lease))
              (if (instance? Exception e)
                (throw (read-transaction-acquisition-error (i/env-dir lmdb) e))
                (throw e))))
          unpublished
          (when rtx
            (try
              (when-let [check (:unpublished-reader-lsn @info)] (check rtx))
              (catch Throwable e
                (i/return-rtx lmdb rtx)
                (throw e))))]
      (if unpublished
        (do
          ;; Release both the native snapshot and its lifetime lease before
          ;; waiting. Recheck the replacement snapshot after publication.
          (i/return-rtx lmdb rtx)
          ((:await-native-publication! @info) unpublished)
          (recur))
        rtx))))

(defn return!
  [lmdb ^ThreadLocal tl-reader rtx ^ArrayList leases depth]
  (let [lease (when-not (.isEmpty leases) (.get leases (dec (.size leases))))]
    (try
      (when-not (i/closed-kv? lmdb)
        (if (and (.isVirtual (Thread/currentThread))
                 (== 1 (long @depth)))
          (try
            (close-rtx-quiet! rtx)
            (finally (.remove tl-reader)))
          (l/reset rtx)))
      (finally
        ;; Virtual-thread close already released the whole borrow stack.
        (when (and lease
                   (not (.isEmpty leases))
                   (identical? lease (.get leases (dec (.size leases)))))
          (.remove leases (int (dec (.size leases))))
          (.close ^AutoCloseable lease))))))
