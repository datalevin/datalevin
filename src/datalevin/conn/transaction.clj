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
  "Datalog transaction scopes and connection report publication."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.db.read-cache :as cache]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.remote :as remote]
   [datalevin.storage :as s]
   [datalevin.util :as u])
  (:import
   [datalevin.db DB]
   [datalevin.remote DatalogStore]
   [datalevin.storage Store]))

(defn- abort-open-datalog-transaction!
  [store primary]
  (try
    (i/abort-transact store)
    (catch Throwable abort-error
      (.addSuppressed ^Throwable primary abort-error))))

(defn- adopt-reader!
  [before final-db store]
  (-> (db/transfer final-db store)
      (db/carry-runtime-opts before)
      db/adopt-current-db!))

(defn readable-report
  "Keep the writer's logical counters without returning its expired handle."
  [report after]
  (let [before (:db-before report)]
    (cond-> (assoc report :db-after after)
      (not (identical? (:store before) (:store after)))
      (assoc :db-before (db/transfer-report-db before after)))))

(defn run-report!
  "Run a request against the locked connection and publish its report.
  A native commit returns a closed writer, or nil when the plan declines.
  Remote reports use new-db for registration. An owned writer stays private
  until its enclosing transaction publishes the committed DB.

  For an acknowledgement, check listeners under the same lock as listen!.
  With no listeners the server can return just the updated DB."
  ([conn mode execute!] (run-report! conn mode execute! nil))
  ([conn mode execute! acknowledge!]
   (locking conn
     (let [before @conn]
       ;; A structural check avoids a remote freshness probe on every write.
       (assert (instance? DB before))
       (if (and acknowledge!
                (empty? (some-> (:listeners (meta conn)) deref)))
         (do
           (reset! conn (acknowledge! before))
           nil)
         (when-let [report (execute! before)]
           (let [result (:db-after report)
                 published
                 (case mode
                   :native
                   (let [kv    (.-lmdb ^Store (:store before))
                         store (s/transfer (:store result) kv)
                         after (adopt-reader! before result store)]
                     (readable-report report after))
                   (:remote :owned)
                   (assoc report :db-after
                          (db/carry-runtime-opts result before)))]
             (reset! conn (:db-after published))
             published)))))))

(defn- publish-local-db
  "Publish the final writer view when its counters describe the surviving
  writes."
  [^DB before ^DB final-db wrote? kv]
  (let [^Store initial-store (.-store before)
        ^Store final-store   (.-store final-db)
        ;; A raw import may have followed the last report, or the body may
        ;; have explicitly aborted and still returned normally.
        committed-tx         (s/transaction-max-tx kv)
        writer-tx            (long (i/max-tx final-store))
        same-state?          (and (== committed-tx writer-tx)
                                  (identical? (i/schema initial-store)
                                              (i/schema final-store)))
        store                (if same-state?
                               (s/transfer final-store kv)
                               (s/transfer-after-schema-change
                                 (if (< committed-tx writer-tx)
                                   initial-store
                                   final-store)
                                 kv))]
    (if (and wrote?
             same-state?
             (== committed-tx (.-max-tx final-db)))
      (adopt-reader! before final-db store)
      (do
        (s/sync-max-tx-floor! store committed-tx)
        (db/carry-runtime-opts (db/new-db store nil before) before)))))

(defn- publish-remote-db
  [^DB before ^DB final-db store info]
  (if (and final-db
           (some? (:last-modified info))
           (= (:max-tx info) (.-max-tx final-db))
           (= (:max-eid info) (.-max-eid final-db)))
    (do
      (cache/ensure-cache store (:last-modified info) (:max-tx info)
                          (:schema-revision info))
      (adopt-reader! before final-db store))
    (db/carry-runtime-opts (db/new-db store info before) before)))

(defn- remote-transaction!
  [conn ^DB before timeout-ms body]
  (let [store (.-store before)]
    (locking (l/write-txn store)
      (let [nested?  (l/writing? store)
            writer   (if nested? store (i/open-transact store))
            final-db (volatile! nil)
            run-body
            (fn []
              (let [initial (if nested?
                              before
                              (db/transfer before writer))
                    tx      (if nested?
                              conn
                              (atom initial :meta (meta conn)))
                    result  (body tx)
                    after   ^DB @tx]
                (vreset! final-db
                         (when (and (not (identical? after initial))
                                    (identical? (.-store after) writer))
                           after))
                result))
            watchdog (volatile! nil)
            info     (volatile! nil)
            result
            (try
              (vreset! watchdog (l/start-explicit-transaction-watchdog!
                                  timeout-ms))
              (let [result (if nested?
                             (run-body)
                             (u/repeat-try-catch c/+in-tx-overflow-times+
                                                 l/resized? (run-body)))]
                (l/cancel-explicit-transaction-watchdog! @watchdog)
                (l/assert-explicit-transaction-live! @watchdog)
                (vreset! info (if nested?
                                (when @final-db
                                  (remote/writing-db-info writer))
                                (remote/close-transact-with-db-info! store)))
                result)
              (catch Throwable t
                (when-not nested? (abort-open-datalog-transaction! store t))
                (when-not nested? (cache/invalidate-remote-cache! store))
                (l/throw-explicit-transaction-failure! @watchdog t))
              (finally (l/cancel-explicit-transaction-watchdog! @watchdog)))]
        (reset! conn (publish-remote-db before @final-db store @info))
        result))))

(defn- local-transaction!
  [conn ^DB before timeout-option body]
  (let [^Store store (.-store before)
        kv           (.-lmdb store)
        owned?       (and (l/writing? kv)
                          (Thread/holdsLock (l/write-txn kv)))
        [result final-db wrote?]
        (l/with-transaction-kv [writer kv timeout-option]
          (let [writer-store (s/transfer store writer)
                initial      (cond-> (db/transfer before writer-store)
                               (not owned?) db/refresh-writer-counters)
                tx           (atom initial :meta (meta conn))
                result       (body tx)
                after        ^DB @tx
                after-store  (.-store after)
                writer-view?
                (and (instance? Store after-store)
                     (identical? writer (.-lmdb ^Store after-store)))
                ^DB final-db (if writer-view? after initial)]
            ;; Raw imports can advance the Store without producing a report.
            (when (and (not owned?)
                       (> (long (i/max-tx (.-store final-db)))
                          (.-max-tx final-db)))
              (cache/refresh-cache (.-store final-db)))
            [result final-db
             (and writer-view?
                  (> (.-max-tx after) (.-max-tx ^DB initial)))]))]
    (reset! conn (publish-local-db before final-db wrote? kv))
    result))

(defn ^:no-doc compatibility-transaction!
  [conn opts body]
  (let [timeout-option (l/explicit-transaction-timeout-option opts)]
    (locking conn
      (let [before ^DB @conn
            store  (.-store before)]
        (if (instance? DatalogStore store)
          (remote-transaction!
            conn before
            (l/explicit-transaction-timeout-ms-from-option timeout-option)
            body)
          (local-transaction! conn before timeout-option body))))))

(defmacro ^:no-doc with-compatibility-transaction
  "Run a compatibility transaction and return its body's result after
  publication."
  [[conn orig-conn opts] & body]
  `(compatibility-transaction! ~orig-conn ~opts (fn [~conn] ~@body)))
