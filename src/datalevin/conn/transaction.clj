;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.conn.transaction
  "Compatibility transactions for local and remote Datalog stores."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.remote]
   [datalevin.storage :as s]
   [datalevin.util :as u])
  (:import
   [datalevin.db DB]
   [datalevin.remote DatalogStore]
   [datalevin.storage Store]))

(defn abort-open-datalog-transaction!
  [store primary]
  (try
    (i/abort-transact store)
    (catch Throwable abort-error
      (.addSuppressed ^Throwable primary abort-error))))

(defmacro ^:no-doc with-compatibility-transaction
  "Retain the existing transaction implementation for unmigrated callers."
  [[conn orig-conn opts] & body]
  `(let [orig-conn#      ~orig-conn
         tx-timeout-opt# (l/explicit-transaction-timeout-option ~opts)
         tx-timeout-ms#  (l/explicit-transaction-timeout-ms-from-option
                           tx-timeout-opt#)]
     (locking orig-conn#
       (let [db#  ^DB (deref orig-conn#)
             s#   (.-store db#)
             old# (db/cache-disabled? s#)]
         (db/disable-cache s#)
         (try
           (if (instance? DatalogStore s#)
             (locking (l/write-txn s#)
               (let [res#
                     (if (l/writing? s#)
                       (let [watchdog# (volatile! nil)]
                         (try
                           (vreset!
                             watchdog#
                             (l/start-explicit-transaction-watchdog!
                               tx-timeout-ms#))
                           (let [res# (let [~conn orig-conn#]
                                        ~@body)]
                             (l/cancel-explicit-transaction-watchdog!
                               @watchdog#)
                             (l/assert-explicit-transaction-live!
                               @watchdog#)
                             res#)
                           (catch Throwable t#
                             (l/throw-explicit-transaction-failure!
                               @watchdog# t#))
                           (finally
                             (l/cancel-explicit-transaction-watchdog!
                               @watchdog#))))
                       (let [s1#       (i/open-transact s#)
                             w#        #(let [~conn
                                              (atom (db/transfer db# s1#)
                                                    :meta (meta orig-conn#))]
                                          ~@body)
                             watchdog# (volatile! nil)]
                         (try
                           (vreset!
                             watchdog#
                             (l/start-explicit-transaction-watchdog!
                               tx-timeout-ms#))
                           (let [res# (u/repeat-try-catch
                                        ~c/+in-tx-overflow-times+
                                        l/resized? (w#))]
                             (l/cancel-explicit-transaction-watchdog!
                               @watchdog#)
                             (l/assert-explicit-transaction-live!
                               @watchdog#)
                             (i/close-transact s#)
                             res#)
                           (catch Throwable t#
                             (abort-open-datalog-transaction! s# t#)
                             (l/throw-explicit-transaction-failure!
                               @watchdog# t#))
                           (finally
                             (l/cancel-explicit-transaction-watchdog!
                               @watchdog#)))))
                     new-db# (db/carry-runtime-opts (db/new-db s# nil db#) db#)]
                 (reset! orig-conn# new-db#)
                 res#))
             (let [kv#     (.-lmdb ^Store s#)
                   owned?# (and (l/writing? kv#)
                                (Thread/holdsLock (l/write-txn kv#)))
                   s1#     (volatile! nil)
                   res1#   (l/with-transaction-kv [kv1# kv# tx-timeout-opt#]
                             (let [store1# (s/transfer s# kv1#)
                                   db1#    (db/transfer db# store1#)
                                   ;; Refresh once after acquiring the writer;
                                   ;; a different connection may have written.
                                   db1#    (cond-> db1#
                                             (not owned?#)
                                             (assoc :max-eid
                                                    (max (long (:max-eid db1#))
                                                         (long (i/init-max-eid store1#))))
                                             (and (not owned?#)
                                                  (> (long (i/max-tx store1#))
                                                     (long (:max-tx db1#))))
                                             (assoc :max-tx (i/max-tx store1#)))
                                   conn1#  (atom db1#
                                                 :meta (meta orig-conn#))
                                   res#    (let [~conn conn1#]
                                             ~@body)]
                               (vreset! s1# (.-store ^DB (deref conn1#)))
                               res#))
                   ;; A schema mutation may have been rolled back explicitly.
                   ;; Only adopt the schema that survived the transaction.
                   new-s#  (if (identical? (i/schema s#) (i/schema (deref s1#)))
                             (s/transfer (deref s1#) kv#)
                             (s/transfer-after-schema-change (deref s1#) kv#))
                   new-db# (db/carry-runtime-opts (db/new-db new-s# nil db#) db#)]
               (reset! orig-conn# new-db#)
               res1#))
           (finally
             (when-not old#
               (db/enable-cache (.-store ^DB (deref orig-conn#))))))))))
