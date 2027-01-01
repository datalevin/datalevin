;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.handlers.transaction
  "Connection-scoped read and write transactions for Datalog and KV."
  (:require
   [datalevin.ha :as ha]
   [datalevin.interface :as i]
   [datalevin.server.api :refer [write-result!]]
   [datalevin.server.auth :as auth :refer [database-obj view-act]]
   [datalevin.server.connection :as connection]
   [datalevin.server.handlers.common
    :refer [acquire-db-transaction-slot! database-changed!
            db-alter-permission! db-lock db-state dt-store skey-state sys-conn
            with-permission! write-complete!]]
   [datalevin.server.handlers.read
    :refer [check-ha-read-publication! requested-read-lsn with-pinned-read]]
   [datalevin.server.handlers.write :refer [store-db-info]]
   [datalevin.storage :as st]
   [datalevin.tx-group.compat :as group]
   [datalevin.util :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [java.util.concurrent Semaphore]))

(defn- cleanup-failed-open-transaction!
  [deps server db-name runner kv-store ^Semaphore lock]
  (let [owned? (or (nil? runner)
                   (identical?
                     runner (get-in ((:dbs deps) server) [db-name :runner])))]
    (when owned?
      (try
        (when kv-store
          (try
            (i/abort-transact-kv kv-store)
            (i/close-transact-kv kv-store)
            (catch Throwable cleanup-error
              (log/warn
                "Failed to clean up remote transaction after open error"
                {:db-name db-name
                 :error-class (.getName ^Class (class cleanup-error))
                 :message (ex-message cleanup-error)}))))
        (when runner
          ((:halt-run deps) runner)
          ((:update-db deps) server db-name
           (fn [m]
             (if (identical? runner (:runner m))
               (dissoc m :runner :runner-skey :wlmdb :wstore :wdt-db
                        :notification-dirty?)
               m))))
        (finally (.release lock))))))

(defn- serve-read-transaction! [deps server skey db-name message]
  (let [store   (dt-store deps server skey db-name false)
        release ((:acquire-transaction-slot! deps) server)]
    (try
      (connection/with-snapshot-deadline skey
        (fn []
          (with-pinned-read deps server db-name message store
            (fn [lsn]
              (let [view connection/*read-view*
                    info (cond-> {}
                           view (assoc :db-counters
                                       (select-keys view [:max-tx :max-eid]))
                           (requested-read-lsn message)
                           (assoc :ha-snapshot-lsn lsn))]
                (if (seq info)
                  (write-result! deps skey info)
                  (write-complete! deps skey)))
              ;; Never resume ordinary dispatch after a failed read loop.
              (try
                (if (connection/*serve-read* db-name)
                  (let [guard connection/*before-response-send*]
                    (fn []
                      (binding [connection/*before-response-send* guard]
                        (write-complete! deps skey))))
                  (do (connection/close! skey) nil))
                (catch Throwable t
                  (connection/close! skey)
                  (throw t)))))))
      (finally (release)))))

(defn open-read-transaction
  [deps server skey {:keys [args] :as message}]
  (let [[db-name] args]
    (when (or (not (string? db-name))
              (and (contains? message :ha-min-lsn)
                   (not (pos-int? (:ha-min-lsn message))))
              (not= db-name (or (:db-name message) db-name))
              (seq (:transaction-owners @(skey-state skey))))
      (raise "Invalid read transaction" {:error :transaction/invalid-open}))
    (with-permission!
      deps server skey view-act database-obj
      (auth/db-eid (sys-conn deps server) db-name)
      "Don't have permission to read the database"
      (fn []
        ;; Release the reader and slot before acknowledging close. The
        ;; acknowledgement still needs the original snapshot's HA guard.
        (when-let [ack! (serve-read-transaction! deps server skey db-name
                                                message)]
          (ack!))))))

(defn missing-read-transaction [_ _ _ _]
  (raise "No read transaction on this connection"
         {:error :transaction/snapshot-lost}))

(defn- open-transaction!
  [deps server skey db-name datalog?]
  (db-alter-permission!
    deps server skey db-name
    "Don't have permission to alter the database"
    (fn []
      (let [release-slot! ((:acquire-transaction-slot! deps) server)
            runner*       (volatile! nil)]
        (try
          (let [^Semaphore lock (db-lock deps server db-name)]
            (acquire-db-transaction-slot! deps server db-name lock)
            (let [kv-store* (volatile! nil)]
              (try
                (let [{:keys [store kv-store wlmdb]}
                      ((:open-write-txn-with-retry deps) server db-name)
                      _      (vreset! kv-store* kv-store)
                      state  (db-state deps server db-name)
                      ;; Leadership may change while waiting for the writer.
                      _      (when-let [err (ha/db-write-admission-error
                                              db-name state)]
                               (raise "HA write admission rejected" err))
                      ;; Both KV and Datalog writers read their base before
                      ;; they can see their own staged changes.
                      _      (when (:ha-authority state)
                               (check-ha-read-publication!
                                 deps server db-name state store))
                      tx-state
                      (cond-> {:wlmdb wlmdb :release-slot! release-slot!
                               :notification-dirty? (volatile! false)}
                        datalog?
                        (merge
                          (let [wstore (st/transfer store wlmdb)
                                opts ((:current-runtime-opts deps) state)]
                            {:wstore wstore
                             :wdt-db ((:new-runtime-db deps) wstore opts)})))
                      runner ((:write-txn-runner deps) server db-name skey
                                                       tx-state)]
                  (vreset! runner* runner)
                  ;; This thread returns to its own socket read loop. Later
                  ;; transaction calls execute inline on the same native owner.
                  (write-complete! deps skey))
                (catch Throwable t
                  (cleanup-failed-open-transaction!
                    deps server db-name @runner* @kv-store* lock)
                  (throw t)))))
          (catch Throwable t
            ;; Once installed, the runner releases its slot on halt.
            (when-not @runner* (release-slot!))
            (throw t)))))))

(defn open-transact-kv
  [deps server skey {:keys [args]}]
  (open-transaction! deps server skey (nth args 0) false))

(defn- finish-transaction!
  "Run on the owning transaction runner. A denied commit must still abort and
  release the writer slot; permission revocation must not prevent owner abort."
  [deps server skey db-name close-type commit? return-info?]
  (let [kv-store        ((:get-kv-store deps) server db-name)
        opening-state   (get ((:dbs deps) server) db-name)
        ^Semaphore lock (:lock opening-state)
        aborted?        (volatile! false)
        completed?
        (group/with-confirmation
          (fn []
            (try
              (if commit?
                (let [closing? (volatile! false)]
                  (try
                    (db-alter-permission!
                      deps server skey db-name
                      "Don't have permission to alter the database"
                      (fn []
                        (vreset! closing? true)
                        (let [status (i/close-transact-kv kv-store)]
                          (when (= close-type :close-transact)
                            ((:add-store deps)
                             server db-name
                             (st/transfer (:wstore opening-state) kv-store)))
                          (when (and (= :committed status)
                                     (some-> (:notification-dirty?
                                               opening-state) deref))
                            (database-changed! deps server db-name false))
                          (if (and return-info?
                                   (= :committed status))
                            (let [db (:dt-db (db-state deps server db-name))]
                              {:db-info (store-db-info (:store db) (:max-eid db)
                                                       (:max-tx db))})
                            true))))
                    (finally
                      ;; Permission denial can throw or send :reconnect without
                      ;; calling the commit callback. Both paths need rollback.
                      (when-not @closing?
                        (i/abort-transact-kv kv-store)
                        (i/close-transact-kv kv-store)))))
                (do
                  (i/abort-transact-kv kv-store)
                  (i/close-transact-kv kv-store)
                  (vreset! aborted? true)))
              (finally
                ((:halt-run deps) (:runner opening-state))
                ((:update-db deps) server db-name
                 (fn [m]
                   (dissoc m :runner :runner-skey :wlmdb :wstore :wdt-db
                           :notification-dirty?)))
                (when @aborted?
                  (vswap! (skey-state skey) assoc-in
                          [:aborted-transaction-closes db-name] close-type))
                (.release lock)))))]
    (cond
      (true? completed?) (write-complete! deps skey)
      (:db-info completed?) (write-result! deps skey completed?))))

(defn close-transact-kv
  [deps server skey {:keys [args]}]
  (finish-transaction! deps server skey (nth args 0) :close-transact-kv true
                       false))

(defn abort-transact-kv
  [deps server skey {:keys [args]}]
  (finish-transaction! deps server skey (nth args 0) :close-transact-kv false
                       false))

(defn open-transact
  [deps server skey {:keys [args]}]
  (open-transaction! deps server skey (nth args 0) true))

(defn close-transact
  [deps server skey {:keys [args]}]
  (finish-transaction! deps server skey (nth args 0) :close-transact true
                       (true? (nth args 1 nil))))

(defn abort-transact
  [deps server skey {:keys [args]}]
  (finish-transaction! deps server skey (nth args 0) :close-transact false
                       false))
