;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.worker
  "Claim, apply and retry durable secondary-index jobs."
  (:require
   [datalevin.async :as a]
   [datalevin.constants :as c]
   [datalevin.embedding :as emb]
   [datalevin.idoc :as idoc]
   [datalevin.interface :as i
    :refer [transact-kv get-range get-value add-doc opts add-vec remove-vec
            closed? db-name]]
   [datalevin.lmdb :as lmdb]
   [datalevin.secondary-index :as si]
   [datalevin.storage.access
    :refer [store-lmdb store-current-tx store-dir-key store-read-lock
            embedding-provider vector-index-lookup search-engine-lookup
            idoc-index-lookup]]
   [datalevin.storage.domains :refer [ensure-embedding-vector!]]
   [datalevin.storage.indexing
    :refer [idoc-index remove-fulltext-doc-idempotently!]]
   [datalevin.storage.jobs
    :refer [add-job-to-secondary-index-status claimable-secondary-index-job?
            claimed-secondary-index-job? embedding-job-item
            finalize-secondary-index-status secondary-index-job-matches?
            secondary-index-status-init]]
   [datalevin.storage.registry :as registry]
   [datalevin.storage.secondary
    :refer [embedding-domain-config embedding-index-by-domain]]
   [datalevin.tx-group.phase :as phase]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.util HashSet UUID]
   [org.eclipse.collections.impl.list.mutable FastList]
   [datalevin.async IAsyncWork]
   [java.util.concurrent.locks Lock]))

(defn secondary-index-jobs
  [store]
  (phase/phase! :secondary-job-scan store)
  ;; Only close takes the exclusive lock. A worker arriving during teardown
  ;; has no jobs to claim and must not wait while holding the writer.
  (let [^Lock lock (store-read-lock store)]
    (if (.tryLock lock)
      (try
        (if (closed? store)
          []
          (mapv second (get-range (store-lmdb store) c/secondary-index-jobs
                                  [:all] :data :data)))
        (finally (.unlock lock)))
      [])))

(defn- secondary-index-job
  [store job-id]
  (locking (lmdb/write-txn store)
    (when-not (closed? store)
      (get-value (store-lmdb store) c/secondary-index-jobs
                 job-id :data :data))))

(defn- summarize-index-jobs
  [jobs]
  (let [now-ms      (System/currentTimeMillis)
        init-status (secondary-index-status-init)
        counts      (reduce add-job-to-secondary-index-status init-status jobs)
        by-domain   (reduce
                     (fn [acc job]
                       (let [k [(:job/type job) (:job/domain job)]]
                         (update acc k
                                 #(add-job-to-secondary-index-status
                                   (or % init-status)
                                   job))))
                     {}
                     jobs)]
    (assoc (finalize-secondary-index-status now-ms counts)
           :by-domain
           (into {}
                 (map (fn [[k status]]
                        [k (finalize-secondary-index-status now-ms status)]))
                 by-domain))))

(defn secondary-index-status
  [store]
  (summarize-index-jobs (secondary-index-jobs store)))

(defn- update-secondary-index-job!
  [store job]
  (transact-kv (store-lmdb store) [(si/job-tx job)]))

(defn- embedding-job-application
  [store job]
  (let [domain (:job/domain job)
        ref    (:job/ref job)
        index  (or (embedding-index-by-domain store domain)
                   (raise "Embedding index is not initialized"
                            {:domain domain
                             :job job}))]
    (case (:job/op job)
      :add
      (let [provider   (or (embedding-provider store domain)
                           (raise "Embedding provider is not initialized"
                                    {:domain domain
                                     :job job}))
            dimensions (get-in (embedding-domain-config store domain)
                               [:dimensions])
            vec-data   (ensure-embedding-vector!
                        domain
                        dimensions
                        (first (emb/embedding provider
                                              [(embedding-job-item job)]
                                              nil)))]
        (fn []
          (remove-vec index ref)
          (add-vec index ref vec-data)))

      :delete
      (fn []
        (remove-vec index ref))

      (raise "Unsupported embedding secondary index op"
               {:op (:job/op job)
                :job job}))))

(defn- vector-job-application
  [store job]
  (let [domain (:job/domain job)
        ref    (:job/ref job)
        index  (or ((vector-index-lookup store) domain)
                   (raise "Vector index is not initialized"
                            {:domain domain
                             :job job}))]
    (case (:job/op job)
      :add
      (let [vec-data (:job/value job)]
        (fn []
          (remove-vec index ref)
          (add-vec index ref vec-data)))

      :delete
      (fn []
        (remove-vec index ref))

      (raise "Unsupported vector secondary index op"
               {:op (:job/op job)
                :job job}))))

(defn- fulltext-job-application
  [store job]
  (let [domain (:job/domain job)
        ref    (:job/ref job)
        engine (or ((search-engine-lookup store) domain)
                   (raise "Fulltext search engine is not initialized"
                            {:domain domain
                             :job job}))]
    (case (:job/op job)
      :add
      (let [doc-text (:job/value job)]
        (fn []
          (add-doc engine ref doc-text true)))

      :delete
      (fn []
        (remove-fulltext-doc-idempotently! engine ref))

      (raise "Unsupported fulltext secondary index op"
               {:op (:job/op job)
                :job job}))))

(defn- idoc-job-application
  [store job]
  (let [domain (:job/domain job)
        index  (or ((idoc-index-lookup store) domain)
                   (raise "Idoc index is not initialized"
                          {:domain domain :job job}))]
    (when-not (= :transact (:job/op job))
      (raise "Unsupported idoc secondary index op" {:job job}))
    (fn []
      (let [ops (FastList.)
            txs (FastList.)]
        (doseq [[op patch] (:job/value job)]
          (.add ops [domain (cond-> op patch (with-meta {:idoc/patch patch}))]))
        (let [actions (idoc-index {domain index} ops txs)]
          ;; Index changes and acknowledgement are one durable transaction.
          ;; A retry after a crash cannot apply an already committed delta.
          (.add txs (si/job-tx (si/completed-job job)))
          (transact-kv (store-lmdb store) txs)
          (idoc/apply-state-actions! actions))))))

(defn- secondary-index-job-application
  [store job]
  (case (:job/type job)
    :fulltext (fulltext-job-application store job)
    :vector (vector-job-application store job)
    :embedding (embedding-job-application store job)
    :idoc (idoc-job-application store job)
    (raise "Unsupported secondary index job type"
             {:type (:job/type job)
              :job job})))

(defn- secondary-index-retry-delay-ms
  [store job]
  (let [base-ms  (long (get (opts store)
                            :async-secondary-index-retry-base-ms
                            c/*async-secondary-index-retry-base-ms*))
        max-ms   (long (get (opts store)
                            :async-secondary-index-retry-max-ms
                            c/*async-secondary-index-retry-max-ms*))
        attempts (inc (long (or (:job/attempts job) 0)))
        exp      (min 10 (dec attempts))
        delay-ms (* base-ms (bit-shift-left 1 exp))]
    (min max-ms delay-ms)))

(defn- claim-secondary-index-job!
  [store job owner lease-ms retry-failed? retry-due-only?
   reclaim-failed-running?]
  (locking (lmdb/write-txn store)
    (let [now-ms (System/currentTimeMillis)]
      (when-let [current (secondary-index-job store (:job/id job))]
        (when (claimable-secondary-index-job? now-ms
                                              retry-failed?
                                              retry-due-only?
                                              reclaim-failed-running?
                                              current)
          (let [claimed (si/claimed-job current
                                        owner
                                        (+ (long now-ms) (long lease-ms))
                                        now-ms)]
            (update-secondary-index-job! store claimed)
            claimed))))))

(defn- complete-claimed-secondary-index-job!
  [store job owner apply-job!]
  (locking (lmdb/write-txn store)
    (when-let [current (secondary-index-job store (:job/id job))]
      (when (claimed-secondary-index-job? current owner)
        (apply-job!)
        (when-not (= :idoc (:job/type current))
          (update-secondary-index-job! store (si/completed-job current)))
        true))))

(defn- fail-claimed-secondary-index-job!
  [store job owner error]
  (locking (lmdb/write-txn store)
    (when-let [current (secondary-index-job store (:job/id job))]
      (when (claimed-secondary-index-job? current owner)
        (update-secondary-index-job!
         store
         (si/failed-job current
                        error
                        (System/currentTimeMillis)
                        (secondary-index-retry-delay-ms store current)))
        true))))

(defn process-secondary-index-jobs!
  ([store]
   (process-secondary-index-jobs! store nil))
  ([store {:keys [max-jobs retry-due-only? reclaim-failed-running?]
                  :or {max-jobs Long/MAX_VALUE}
                  :as job-opts}]
   (lmdb/assert-writable! (store-lmdb store))
   (let [now-ms       (System/currentTimeMillis)
         owner        (or (:owner job-opts)
                          (str (db-name store) "/" (UUID/randomUUID)))
         lease-ms     (long (get (opts store)
                                 :async-secondary-index-worker-lease-ms
                                 c/*async-secondary-index-worker-lease-ms*))
         retry-failed?
         (true? (:retry-failed? job-opts))
         processable? #(claimable-secondary-index-job? now-ms
                                                       retry-failed?
                                                       retry-due-only?
                                                       reclaim-failed-running?
                                                       %)
         jobs         (sort-by (juxt :job/type :job/domain :job/tx :job/ordinal)
                               (secondary-index-jobs store))
         blocked-idoc-domains
         (HashSet.)
         result       (volatile! {:processed-count 0
                                  :claimed-count 0
                                  :completed-count 0
                                  :failed-count 0
                                  :skipped-count 0})
         inc-result!  (fn [k]
                        (vswap! result update k (fnil u/long-inc 0)))]
     ;; Sort decoded keys: :data encoding does not preserve numeric tx order.
     ;; An idoc delta must not overtake an earlier failed or leased delta
     ;; in its domain.
     (doseq [job jobs
             :while (< (long (:processed-count @result)) (long max-jobs))
             :when (secondary-index-job-matches? job-opts job)]
       (let [idoc?  (= :idoc (:job/type job))
             domain (:job/domain job)]
         (when-not (and idoc?
                        (.contains blocked-idoc-domains domain))
           (let [run (fn []
                       (let [job (if idoc?
                                   (secondary-index-job store (:job/id job))
                                   job)]
                         (if (processable? job)
                           (do
                             (inc-result! :processed-count)
                             (if-let [claimed (claim-secondary-index-job!
                                                store job owner lease-ms
                                                retry-failed?
                                                retry-due-only?
                                                reclaim-failed-running?)]
                               (do
                                 (inc-result! :claimed-count)
                                 (try
                                   (let [apply-job!
                                         (secondary-index-job-application
                                           store claimed)]
                                     (if (complete-claimed-secondary-index-job!
                                           store claimed owner apply-job!)
                                       (do (inc-result! :completed-count) true)
                                       (do (inc-result! :skipped-count) false)))
                                   (catch Throwable e
                                     (if (fail-claimed-secondary-index-job!
                                           store claimed owner e)
                                       (inc-result! :failed-count)
                                       (inc-result! :skipped-count))
                                     false)))
                               (do (inc-result! :skipped-count) false)))
                           (si/completed-job? job))))
                 ;; Unlike embedding, idoc has no external provider call.
                 ;; Serialize claim through completion so another processor
                 ;; cannot skip its in-flight head and apply a later delta.
                 completed?
                 (if idoc?
                   (locking (lmdb/write-txn store) (run))
                   (run))]
             (when (and idoc?
                        (not completed?))
               (.add blocked-idoc-domains domain))))))
     (cond-> (assoc @result :status (secondary-index-status store))
       (not (.isEmpty blocked-idoc-domains))
       (assoc :blocked-idoc-domains (set blocked-idoc-domains))))))

(defn runnable-secondary-index-pending?
  [{:keys [status blocked-idoc-domains]}]
  (some (fn [[[type domain] stats]]
          (and (pos? (long (:pending-count stats)))
               (not (and (= type :idoc)
                         (contains? blocked-idoc-domains domain)
                         (or (pos? (long (:failed-count stats)))
                             (pos? (long (:running-count stats))))))))
        (:by-domain status)))

(defn wait-for-secondary-index
  ([store]
   (wait-for-secondary-index store nil))
  ([store {:keys [tx timeout-ms poll-ms process? max-jobs retry-failed?]
                  :or {timeout-ms 0
                       poll-ms 50}
                  :as opts}]
   ;; A retained store handle may predate the latest committed DB view.
   (let [target-tx    (long (or tx (store-current-tx store)))
         timeout-ms   (max 0 (long timeout-ms))
         poll-ms      (max 1 (long poll-ms))
         deadline-ms  (+ (System/currentTimeMillis) timeout-ms)
         opts         (assoc opts :tx target-tx)
         process-opts (merge (select-keys opts [:tx :type :domain])
                             {:max-jobs (or max-jobs Long/MAX_VALUE)
                              :retry-failed? retry-failed?
                              :reclaim-failed-running? retry-failed?})]
     (loop []
       (when process?
         (process-secondary-index-jobs! store process-opts))
       (let [jobs       (secondary-index-jobs store)
             unfinished (filterv #(and (secondary-index-job-matches? opts %)
                                       (si/unfinished-job? %))
                                 jobs)
             status     (summarize-index-jobs jobs)]
         (if (empty? unfinished)
           {:caught-up? true
            :target-tx target-tx
            :unfinished-count 0
            :failed-count 0
            :status status}
           (let [now-ms       (System/currentTimeMillis)
                 failed-count (count (filter si/failed-job? unfinished))]
             (if (>= now-ms deadline-ms)
               {:caught-up? false
                :target-tx target-tx
                :unfinished-count (count unfinished)
                :failed-count failed-count
                :status status}
               (do
                 (Thread/sleep (min poll-ms
                                    (max 1 (- deadline-ms now-ms))))
                 (recur))))))))))

(defn- async-secondary-index-worker-opts
  [store]
  {:max-jobs (long (get (opts store)
                        :async-secondary-index-worker-max-jobs
                        c/*async-secondary-index-worker-max-jobs*))
   :retry-failed? true
   :retry-due-only? true})

(defn- wait-for-secondary-index-time!
  [store target-ms]
  (loop []
    (let [remaining-ms (- (long target-ms) (System/currentTimeMillis))]
      (when (and (pos? remaining-ms)
                 (not (closed? store)))
        (Thread/sleep (min 1000 remaining-ms))
        (recur)))))

(declare enqueue-secondary-index-work!)

(deftype SecondaryIndexWork [store exe]
  IAsyncWork
  (work-key [_]
    (->> (db-name store) hash (str "secondary-index") keyword))
  (do-work [_]
    (let [store (or (registry/current (store-dir-key store)) store)]
      (when (and (a/running? exe)
                 (not (closed? store)))
        ;; Fast local transactions enqueue this work while their outer LMDB
        ;; transaction is still open. Wait for that commit before looking for
        ;; jobs, otherwise an empty pre-commit read can consume the only wakeup.
        ;; Release the monitor before scanning jobs or calling providers so
        ;; source writes can continue.
        (locking (lmdb/write-txn (store-lmdb store)) nil)
        (when (and (a/running? exe)
                   (not (closed? store)))
          (try
            (let [result   (process-secondary-index-jobs!
                             store (async-secondary-index-worker-opts store))
                  status   (:status result)
                  pending? (runnable-secondary-index-pending? result)
                  next-ms  (or (:next-retry-ms status) (:next-lease-ms status))]
              (when (and (or pending? next-ms)
                         (not (closed? store)))
                (when-not pending?
                  (wait-for-secondary-index-time! store next-ms))
                (enqueue-secondary-index-work! store)))
            (catch Throwable _))))))
  (combine [_]
    (fn [works]
      (peek (vec works))))
  (callback [_] nil))

(defn enqueue-secondary-index-work!
  [store]
  (phase/phase! :secondary-enqueue store)
  (when-not (closed? store)
    (let [exe (a/get-executor)]
      (when (a/running? exe)
        (a/exec-noresult exe (->SecondaryIndexWork store exe)))))
  store)

(defn ^:no-doc enqueue-secondary-index-work-if-needed!
  [store]
  (when (and (not (:wal-read-only-reason @(i/kv-info (store-lmdb store))))
             (some si/unfinished-job? (secondary-index-jobs store)))
    (enqueue-secondary-index-work! store))
  store)
