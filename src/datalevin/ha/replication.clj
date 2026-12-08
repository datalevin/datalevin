;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.replication
  "Coordinate consensus-lease follower replication and local-store recovery."
  (:require
   [clojure.string :as s]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.ha.lease :as lease]
   [datalevin.ha.replication.batch :as batch]
   [datalevin.ha.replication.bootstrap :as boot]
   [datalevin.ha.replication.remote :as remote]
   [datalevin.ha.replication.replay :as replay]
   [datalevin.ha.replication.replica-floor :as floor]
   [datalevin.ha.replication.source :as source]
   [datalevin.ha.replication.store :as store]
   [datalevin.ha.snapshot :as snap]
   [datalevin.ha.util :as hu :refer [long-max2 long-min2]]
   [datalevin.interface :as i]
   [datalevin.remote :as r]
   [datalevin.util :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [datalevin.interface IStore]
   [java.util.concurrent Callable]))

(def effective-ha-runtime-local-opts hu/effective-ha-runtime-local-opts)
(def merge-ha-runtime-local-opts hu/merge-ha-runtime-local-opts)

(def ^:dynamic *ha-current-state-fn*
  (fn []
    nil))

(declare with-store-runtime-bindings)

(def ^:private read-ha-local-snapshot-current-lsn
  store/read-ha-local-snapshot-current-lsn)

(def ^:redef ha-local-watermark-snapshot-key
  store/ha-local-watermark-snapshot-key)
(def ^:redef fresh-ha-local-watermark-snapshot
  store/fresh-ha-local-watermark-snapshot)

(defn- raw-local-kv-store
  [m]
  (store/raw-local-kv-store m *ha-current-state-fn*))

(defn- explicit-raw-local-kv-store
  [m]
  (store/explicit-raw-local-kv-store m))

(defn- ^:redef persist-ha-local-applied-lsn!
  [m applied-lsn]
  (with-store-runtime-bindings
    #(store/persist-ha-local-applied-lsn! m applied-lsn)))

(defn- note-ha-bootstrap-installed-state
  [m installed-lsn source-endpoint snapshot-lsn now-ms persisted-installed-lsn]
  (store/note-ha-bootstrap-installed-state
   m installed-lsn source-endpoint snapshot-lsn now-ms
   persisted-installed-lsn))

(defn- maybe-persist-ha-follower-local-applied-lsn
  [m applied-lsn now-ms]
  (with-store-runtime-bindings
    #(store/maybe-persist-ha-follower-local-applied-lsn*
      persist-ha-local-applied-lsn!
      m applied-lsn now-ms)))

(defn ^:redef read-ha-snapshot-payload-lsn
  [m]
  (with-store-runtime-bindings
    #(store/read-ha-snapshot-payload-lsn m)))

(defn ^:redef read-ha-local-last-applied-lsn
  [m]
  (with-store-runtime-bindings
    #(store/read-ha-local-last-applied-lsn m)))

(defn persist-ha-runtime-local-applied-lsn!
  [m]
  (with-store-runtime-bindings
    #(store/persist-ha-runtime-local-applied-lsn! m)))

(defn- ha-local-last-applied-lsn
  [m]
  (with-store-runtime-bindings
    #(store/ha-local-last-applied-lsn m)))

(defn ^:redef refresh-ha-local-watermarks
  [m]
  (with-store-runtime-bindings
    #(store/refresh-ha-local-watermarks m)))

(defn ^:redef ha-promotion-lag-guard
  ([m observed-lease]
   (with-store-runtime-bindings
     #(store/ha-promotion-lag-guard m observed-lease)))
  ([m observed-lease local-last-applied-lsn]
   (with-store-runtime-bindings
     #(store/ha-promotion-lag-guard
       m observed-lease local-last-applied-lsn))))

(defn ^:redef fresh-ha-promotion-local-last-applied-lsn
  [m observed-lease]
  (with-store-runtime-bindings
    #(store/fresh-ha-promotion-local-last-applied-lsn
      m observed-lease)))

(def ^:redef sync-ha-snapshot-install-target!
  snap/sync-ha-snapshot-install-target!)
(def ha-snapshot-install-marker-path
  snap/ha-snapshot-install-marker-path)
(def recover-ha-local-store-dir-if-needed!
  snap/recover-ha-local-store-dir-if-needed!)
(def ^:private refresh-ha-local-dt-db snap/refresh-ha-local-dt-db)

(def ^:dynamic *ha-with-local-store-swap-fn*
  (fn [f]
    (f)))

(def ^:dynamic *ha-with-local-store-read-fn*
  (fn [f]
    (f)))

(defn- with-store-runtime-bindings
  [f]
  (binding [store/*ha-current-state-fn*         *ha-current-state-fn*
            store/*ha-with-local-store-swap-fn* *ha-with-local-store-swap-fn*
            store/*ha-with-local-store-read-fn* *ha-with-local-store-read-fn*]
    (f)))

(defn recover-ha-local-store-if-needed
  ([store]
   (recover-ha-local-store-if-needed store nil))
  ([store open-opts]
   (store/recover-ha-local-store-if-needed store open-opts)))

(defn- reopen-ha-local-store-if-needed
  [m]
  (with-store-runtime-bindings
    #(store/reopen-ha-local-store-if-needed m)))

(defn- ha-local-store-reopen-info
  [m]
  (with-store-runtime-bindings
    #(store/ha-local-store-reopen-info m)))

(defn- ^:redef reopen-ha-local-store-from-info
  [m reopen-info]
  (store/reopen-ha-local-store-from-info m reopen-info))

(defn- normalize-ha-bootstrap-retry-state
  [candidate-m fallback-m reopen-info]
  (with-store-runtime-bindings
    #(boot/normalize-ha-bootstrap-retry-state
      candidate-m fallback-m reopen-info)))

(defn- reconcile-ha-installed-snapshot-state
  ([m snapshot-lsn]
   (reconcile-ha-installed-snapshot-state m snapshot-lsn nil))
  ([m snapshot-lsn trusted-max-lsn]
   (with-store-runtime-bindings
     #(boot/reconcile-ha-installed-snapshot-state
       m snapshot-lsn trusted-max-lsn)))
  ([m snapshot-lsn trusted-max-lsn apply-record-fn]
   (with-store-runtime-bindings
     #(boot/reconcile-ha-installed-snapshot-state
       m snapshot-lsn trusted-max-lsn apply-record-fn))))

(defn ^:redef fetch-ha-endpoint-watermark-lsn
  [db-name m endpoint]
  (remote/fetch-ha-endpoint-watermark-lsn
    db-name m endpoint ha-local-last-applied-lsn))

(def ^:redef open-ha-snapshot-remote-store!
  r/open-kv)

(def ^:redef copy-ha-remote-store!
  i/copy)

(def ^:redef unpin-ha-remote-store-backup-floor!
  i/txlog-unpin-backup-floor!)

(def ^:redef close-ha-snapshot-remote-store!
  i/close-kv)

(defn- ha-snapshot-remote-open-opts
  [timeout-ms]
  {:wal? true
   :ha-peer-open? true
   :client-opts {:pool-size 1
                 :time-out timeout-ms}})

(defn- safe-fetch-ha-endpoint-watermark-lsn
  [db-name m endpoint]
  (try
    (fetch-ha-endpoint-watermark-lsn db-name m endpoint)
    (catch Exception e
      {:reachable? false
       :reason :endpoint-watermark-fetch-failed
       :endpoint endpoint
       :message (ex-message e)})))

(defn ^:redef stop-ha-probe-executor!
  [db-name executor]
  (remote/stop-ha-probe-executor! db-name executor))

(defn ^:redef new-ha-probe-executor
  [db-name]
  (remote/new-ha-probe-executor db-name))

(defn ^:redef ha-probe-round-timeout-ms
  [m]
  (remote/ha-probe-round-timeout-ms m))

(deftype ^:private HaParallelProbeTask [^int index
                                        item
                                        ^clojure.lang.IFn f
                                        values
                                        errors]
  Callable
  (call [_]
    (let [^objects values values
          ^objects errors errors
          idx             (int index)]
      (try
        (aset values idx (f item))
        (Integer/valueOf idx)
        (catch Throwable t
          (aset errors idx t)
          (Integer/valueOf idx))))))

(defn- ha-parallel-mapv
  [m f coll timeout-value-fn]
  (remote/ha-parallel-mapv
    m f coll timeout-value-fn
    #'ha-probe-round-timeout-ms
    (fn [idx item f values errors]
      (HaParallelProbeTask. (int idx) item f values errors))))

(def ^:private normalize-leader-watermark-result
  remote/normalize-leader-watermark-result)

(defn ^:redef fetch-leader-watermark-lsn
  [db-name m lease]
  (let [leader-endpoint (:leader-endpoint lease)
        result          (safe-fetch-ha-endpoint-watermark-lsn
                         db-name m leader-endpoint)]
    (normalize-leader-watermark-result lease result)))

(defn ^:redef ha-member-watermarks
  ([db-name m]
   (ha-member-watermarks db-name m nil {}))
  ([db-name m extra-endpoints]
   (ha-member-watermarks db-name m extra-endpoints {}))
  ([db-name m extra-endpoints prefetched-watermarks]
   (remote/ha-member-watermarks
     ha-parallel-mapv safe-fetch-ha-endpoint-watermark-lsn
     db-name m extra-endpoints prefetched-watermarks)))

(defn ^:redef highest-reachable-ha-member-watermark
  ([db-name m]
   (highest-reachable-ha-member-watermark db-name m {}))
  ([db-name m prefetched-watermarks]
   (remote/highest-reachable-watermark
    m
    (ha-member-watermarks
     db-name
     m
     (keys prefetched-watermarks)
     prefetched-watermarks))))

(def ^:private ha-follower-max-sync-backoff-ms 30000)

(defn- next-ha-follower-sync-backoff-ms
  [m]
  (let [renew-ms  (long-max2 100
                             (or (:ha-lease-renew-ms m)
                                 c/*ha-lease-renew-ms*))
        base-ms   (long-max2 250 (quot renew-ms 2))
        prev-ms   (long (or (:ha-follower-sync-backoff-ms m) 0))
        max-ms    (long-max2 ha-follower-max-sync-backoff-ms
                             (unchecked-multiply (long 6) renew-ms))
        candidate (if (pos? prev-ms)
                    (unchecked-multiply (long 2) prev-ms)
                    base-ms)]
    (long-min2 max-ms candidate)))

;; Keep the internal Vars used by the sibling replication tests.
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private ha-leader-endpoint source/ha-leader-endpoint)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private ha-follower-source-endpoints source/ha-follower-source-endpoints)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private ha-gap-bootstrap-next-lsn source/ha-gap-bootstrap-next-lsn)
#_{:clj-kondo/ignore [:unused-private-var]}
(def ^:private bootstrap-floor-covers-source-behind?
  source/bootstrap-floor-covers-source-behind?)

#_{:clj-kondo/ignore [:unused-private-var]}
(defn- ha-source-advertised-last-applied-lsn
  ([db-name m lease source-endpoint]
   (ha-source-advertised-last-applied-lsn
     db-name m lease source-endpoint (fetch-leader-watermark-lsn
                                       db-name m lease)))
  ([db-name m lease source-endpoint leader-watermark]
   (ha-source-advertised-last-applied-lsn
     db-name m lease source-endpoint leader-watermark nil))
  ([db-name m lease source-endpoint leader-watermark source-watermark]
   (source/ha-source-advertised-last-applied-lsn
     safe-fetch-ha-endpoint-watermark-lsn db-name m lease source-endpoint
     leader-watermark source-watermark)))

(defn- ha-gap-fallback-source-endpoints
  [db-name m lease next-lsn]
  (:source-endpoints
    (source/ha-gap-fallback-source-selection
      ha-parallel-mapv safe-fetch-ha-endpoint-watermark-lsn
      db-name m lease next-lsn (fetch-leader-watermark-lsn db-name m lease))))

(defn ^:redef fetch-ha-leader-txlog-batch
  [db-name m leader-endpoint from-lsn upto-lsn]
  (remote/fetch-ha-leader-txlog-batch db-name m leader-endpoint from-lsn
                                      upto-lsn))

(def ^:private source-operations
  {:parallel-mapv           ha-parallel-mapv
   :fetch-watermark         safe-fetch-ha-endpoint-watermark-lsn
   :fetch-leader-watermark  #'fetch-leader-watermark-lsn
   :fetch-txlog-batch        #'fetch-ha-leader-txlog-batch})

(defn- ^:redef fetch-ha-follower-records-with-gap-fallback
  [db-name m lease next-lsn upto-lsn]
  (source/fetch-ha-follower-records-with-gap-fallback
    source-operations db-name m lease next-lsn upto-lsn))

(defn ^:redef apply-ha-follower-txlog-record!
  ([m record]
   (apply-ha-follower-txlog-record!
     m record *ha-current-state-fn* *ha-with-local-store-swap-fn*))
  ([m record current-state with-store-swap]
   (replay/apply-ha-follower-txlog-record!
     m record #'reopen-ha-local-store-from-info current-state with-store-swap)))

(defn ^:redef apply-ha-follower-txlog-records!
  "Replay consecutive data records together, refreshing schema between groups."
  [m records]
  (with-store-runtime-bindings
    #(replay/apply-ha-follower-txlog-records!
       m records #'apply-ha-follower-txlog-record!)))

(def ^:dynamic *ha-follower-apply-record-fn* nil)

(defn- ha-follower-stale-state-error?
  [e]
  (= :ha/follower-stale-state
     (or (:error (ex-data e))
         (:type (ex-data e)))))

(defn ^:redef report-ha-replica-floor!
  [db-name m leader-endpoint applied-lsn]
  (floor/report-ha-replica-floor! db-name m leader-endpoint applied-lsn))

(defn ^:redef clear-ha-replica-floor!
  [db-name m leader-endpoint]
  (floor/clear-ha-replica-floor! db-name m leader-endpoint))

(def ^:private maybe-report-ha-replica-floor*
  floor/maybe-report-ha-replica-floor*)

(defn- maybe-report-ha-replica-floor
  [db-name m leader-endpoint leader-term applied-lsn]
  (maybe-report-ha-replica-floor*
    db-name m leader-endpoint leader-term applied-lsn (hu/ha-now-nanos)
    report-ha-replica-floor! clear-ha-replica-floor!))

(defn ^:redef fetch-ha-endpoint-snapshot-copy!
  [db-name m endpoint dest-dir]
  (if-let [uri (remote/ha-endpoint-uri db-name endpoint m)]
    (let [timeout-ms   (long (max 1000
                                  (min 60000
                                       (* 4
                                          (long (or (:ha-lease-renew-ms m)
                                                    c/*ha-lease-renew-ms*))))))
          remote-store (open-ha-snapshot-remote-store!
                        uri
                        (ha-snapshot-remote-open-opts timeout-ms))]
      (try
        (let [copy-meta (copy-ha-remote-store! remote-store dest-dir false)]
          (when-let [pin-id (get-in copy-meta [:backup-pin :pin-id])]
            (try
              (unpin-ha-remote-store-backup-floor! remote-store pin-id)
              (catch Exception e
                (let [data {:db-name db-name
                            :source-endpoint endpoint
                            :pin-id pin-id}]
                  (if (remote/transport-failure? e)
                    (log/debug
                      (clojure.core/str
                        "Best-effort HA snapshot-copy backup pin cleanup "
                        "skipped because the source endpoint is unavailable")
                      (assoc data :message (ex-message e)))
                    (log/debug
                      e
                      "Best-effort HA snapshot-copy backup pin cleanup failed"
                      data))))))
          {:copy-meta copy-meta})
        (finally
          (close-ha-snapshot-remote-store! remote-store))))
    (raise "Invalid HA endpoint for snapshot copy"
             {:error :ha/follower-invalid-snapshot-endpoint
              :db-name db-name
              :source-endpoint endpoint})))

(defn- validate-ha-snapshot-copy!
  [db-name m source-endpoint snapshot-dir copy-meta required-lsn]
  (boot/validate-ha-snapshot-copy!
   db-name m source-endpoint snapshot-dir copy-meta required-lsn))

(defn ^:redef install-ha-local-snapshot!
  [m snapshot-dir]
  (with-store-runtime-bindings
    #(boot/install-ha-local-snapshot! m snapshot-dir)))

(defn- sync-ha-follower-batch*
  [db-name m lease next-lsn now-ms fetch-records report-floor]
  (let [m                       (reopen-ha-local-store-if-needed m)
        leader-endpoint         (source/ha-leader-endpoint m lease)
        requested-batch-records (long (batch/requested-record-count m))]
    (when (or (nil? leader-endpoint) (s/blank? leader-endpoint))
      (raise "HA follower is missing leader endpoint for txlog sync"
             {:error :ha/follower-missing-leader-endpoint
              :lease lease}))
    (let [upto-lsn    (long (+ (long next-lsn)
                               (dec requested-batch-records)))
          {:keys [records last-record-term source-endpoint source-order
                  source-order-dynamic?
                  source-last-applied-lsn-known?
                  source-last-applied-lsn]}
          (fetch-records db-name m lease next-lsn upto-lsn)

          _           (replay/ha-replay-debug! (replay/ha-replay-debug-enabled?)
                        :sync-ha-follower-batch-fetch
                        {:ha-node-id            (:ha-node-id m)
                         :ha-local-endpoint     (:ha-local-endpoint m)
                         :leader-endpoint       leader-endpoint
                         :next-lsn              (long next-lsn)
                         :upto-lsn              upto-lsn
                         :record-count          (count records)
                         :record-lsns           (mapv (comp long :lsn) records)
                         :source-endpoint       source-endpoint
                         :source-order          source-order
                         :source-order-dynamic? source-order-dynamic?
                         :source-last-applied-lsn-known?
                         source-last-applied-lsn-known?
                         :source-last-applied-lsn
                         (some-> source-last-applied-lsn long)})

          next-m      (if-let [apply-record! *ha-follower-apply-record-fn*]
                        (reduce apply-record! m records)
                        (apply-ha-follower-txlog-records! m records))

          _
          (when (and (seq records)
                     (instance? IStore (:store next-m)))
            ;; Follower replay writes raw KV rows and bypasses the normal
            ;; datalog transaction path, so clear any cached query misses
            ;; before publishing a refreshed dt-db view.
            (db/refresh-cache (:store next-m)))

          last-record-lsn
          (when-let [record (peek records)]
            (long (:lsn record)))
          ;; Empty batches do not advance the follower's materialized local
          ;; state. Keep the next fetch anchored to the applied floor so a
          ;; speculative cursor cannot skip missing rows forever.
          ;; Snapshot installs publish a validated floor before the resume
          ;; fetch; do not let a conservative reopened store marker lower it.
          bootstrap-floor-lsn
          (long (if (and (integer? (:ha-follower-last-bootstrap-ms next-m))
                         (string? (:ha-follower-bootstrap-source-endpoint
                                   next-m))
                         (integer?
                           (:ha-follower-bootstrap-snapshot-last-applied-lsn
                            next-m)))
                  (:ha-follower-bootstrap-snapshot-last-applied-lsn next-m)
                  0))
          current-local-floor-lsn
          (long (max 0
                     (if (seq records)
                       (long (or (:ha-local-last-applied-lsn next-m)
                                 (:ha-local-last-applied-lsn m)
                                 0))
                       (long-max2
                         bootstrap-floor-lsn
                         (long (read-ha-local-last-applied-lsn next-m))))))
          applied-lsn (long (or last-record-lsn
                                current-local-floor-lsn))
          next-fetch-lsn
          (unchecked-inc applied-lsn)
          batch-estimated-bytes
          (batch/estimate-batch-bytes records)
          next-m
          (if (seq records)
            (maybe-persist-ha-follower-local-applied-lsn
              next-m applied-lsn now-ms)
            next-m)
          next-m
          (report-floor db-name next-m leader-endpoint (:term lease)
                        applied-lsn)]
      {:records         records
       :applied-lsn     applied-lsn
       :leader-endpoint leader-endpoint
       :source-endpoint source-endpoint
       :source-order    source-order
       :state
       (-> (assoc next-m
                  :ha-local-last-applied-lsn applied-lsn
                  :ha-follower-last-applied-term
                  (or last-record-term
                      (:ha-follower-last-applied-term m))
                  :ha-follower-requested-batch-records
                  requested-batch-records
                  :ha-follower-last-batch-records
                  (when (seq records)
                    (mapv batch/summarize-record
                          records))
                  :ha-follower-last-batch-estimated-bytes
                  (or batch-estimated-bytes
                      (:ha-follower-last-batch-estimated-bytes m))
                  :ha-follower-next-lsn next-fetch-lsn
                  :ha-follower-last-batch-size (count records)
                  :ha-follower-last-sync-ms now-ms
                  :ha-follower-leader-endpoint leader-endpoint
                  :ha-follower-source-endpoint source-endpoint
                  :ha-follower-source-order source-order
                  :ha-follower-source-last-applied-lsn-known?
                  source-last-applied-lsn-known?
                  :ha-follower-source-last-applied-lsn
                  (some-> source-last-applied-lsn long)
                  :ha-follower-source-order-dynamic?
                  source-order-dynamic?
                  :ha-follower-source-order-authority-version
                  (:ha-authority-version next-m)
                  :ha-follower-sync-backoff-ms nil
                  :ha-follower-next-sync-not-before-ms nil
                  :ha-follower-degraded? nil
                  :ha-follower-degraded-reason nil
                  :ha-follower-degraded-details nil
                  :ha-follower-degraded-since-ms nil
                  :ha-follower-last-error nil
                  :ha-follower-last-error-details nil
                  :ha-follower-last-error-ms nil)
           refresh-ha-local-dt-db)})))

(defn- sync-ha-follower-batch
  [db-name m lease next-lsn now-ms]
  (sync-ha-follower-batch*
    db-name m lease next-lsn now-ms
    fetch-ha-follower-records-with-gap-fallback
    maybe-report-ha-replica-floor))

(defn- ^:redef bootstrap-ha-follower-from-snapshot
  [db-name m lease source-order next-lsn now-ms]
  (with-store-runtime-bindings
    #(boot/bootstrap-ha-follower-from-snapshot*
       {:normalize-ha-bootstrap-retry-state
        normalize-ha-bootstrap-retry-state
        :ha-local-store-reopen-info
        ha-local-store-reopen-info
        :fetch-ha-endpoint-snapshot-copy!
        fetch-ha-endpoint-snapshot-copy!
        :validate-ha-snapshot-copy!
        validate-ha-snapshot-copy!
        :install-ha-local-snapshot!
        install-ha-local-snapshot!
        :explicit-raw-local-kv-store
        explicit-raw-local-kv-store
        :raw-local-kv-store
        raw-local-kv-store
        :read-ha-local-snapshot-current-lsn
        read-ha-local-snapshot-current-lsn
        :reconcile-ha-installed-snapshot-state
        reconcile-ha-installed-snapshot-state
        :persist-ha-local-applied-lsn!
        persist-ha-local-applied-lsn!
        :note-ha-bootstrap-installed-state
        note-ha-bootstrap-installed-state
        :apply-ha-follower-record!
        apply-ha-follower-txlog-record!
        :sync-ha-follower-batch
        sync-ha-follower-batch}
      db-name m lease source-order next-lsn now-ms)))

(defn- next-ha-follower-sync-lsn
  [local-next-lsn tracked-next-lsn]
  (let [local-next-lsn (long (max 1 (long local-next-lsn)))]
    (if (and (integer? tracked-next-lsn)
             (pos? (long tracked-next-lsn)))
      (long-min2 (long tracked-next-lsn) local-next-lsn)
      local-next-lsn)))

(defn- assoc-ha-follower-gap-bootstrap-failure
  [bootstrap-state now-ms source-order source-order-dynamic?
   source-order-authority-version details]
  (let [backoff-ms (next-ha-follower-sync-backoff-ms bootstrap-state)]
    (assoc bootstrap-state
           :ha-follower-source-order source-order
           :ha-follower-source-order-dynamic? source-order-dynamic?
           :ha-follower-source-order-authority-version
           source-order-authority-version
           :ha-follower-last-error :sync-failed
           :ha-follower-last-error-details details
           :ha-follower-last-error-ms now-ms
           :ha-follower-degraded? true
           :ha-follower-degraded-reason :wal-gap
           :ha-follower-degraded-details details
           :ha-follower-degraded-since-ms
           (or (:ha-follower-degraded-since-ms bootstrap-state)
               now-ms)
           :ha-follower-last-batch-size 0
           :ha-follower-last-batch-records nil
           :ha-follower-sync-backoff-ms backoff-ms
           :ha-follower-next-sync-not-before-ms
           (+ (long now-ms) (long backoff-ms)))))

(defn- remote-leader-lease
  [m]
  (when (= :follower (:ha-role m))
    (let [lease (:ha-authority-lease m)
          owner (:leader-node-id lease)]
      (when (and (some? owner)
                 (not= owner (:ha-node-id m)))
        lease))))

(defn ^:redef sync-ha-follower-state
  "Sync from the remote leader. With nil now-ms, sample time once a source
  exists."
  [db-name m now-ms]
  (if-let [lease (remote-leader-lease m)]
    (let [now-ms (or now-ms (hu/ha-now-ms))]
      (cond
        (lease/lease-expired? lease now-ms)
        m

        (and (integer? (:ha-follower-next-sync-not-before-ms m))
             (< (long now-ms)
                (long (:ha-follower-next-sync-not-before-ms m))))
        m

        :else
        (let [leader-endpoint (source/ha-leader-endpoint m lease)]
          (if (or (nil? leader-endpoint) (s/blank? leader-endpoint))
            (assoc m
                   :ha-follower-last-error :missing-leader-endpoint
                   :ha-follower-last-error-details {:lease lease}
                   :ha-follower-last-error-ms now-ms)
            (try
              (let [m (reopen-ha-local-store-if-needed m)
                    local-next-lsn
                    (long (max 1
                               (unchecked-inc
                                 (long (ha-local-last-applied-lsn m)))))
                    tracked-next-lsn
                    (when (integer? (:ha-follower-next-lsn m))
                      (long (:ha-follower-next-lsn m)))
                    ;; The follower cursor is only advisory. The local applied
                    ;; floor is authoritative because it reflects the
                    ;; materialized store after snapshot installs and reopens.
                    next-lsn
                    (next-ha-follower-sync-lsn
                      local-next-lsn tracked-next-lsn)]
                (:state (sync-ha-follower-batch
                          db-name m lease next-lsn now-ms)))
              (catch Exception e
                (let [error-state (or (:state (ex-data e)) m)
                      fallback-next-lsn
                      (long (max 1
                                 (unchecked-inc
                                   (long
                                     (ha-local-last-applied-lsn
                                       error-state)))))]
                  (cond
                    (ha-follower-stale-state-error? e)
                    error-state

                    (source/ha-follower-gap-error? e)
                    (let [source-order
                          (vec (or (:source-order (ex-data e))
                                   (ha-gap-fallback-source-endpoints
                                     db-name error-state lease
                                     fallback-next-lsn)))
                          source-order-dynamic?
                          (if (contains? (ex-data e) :source-order-dynamic?)
                            (true? (:source-order-dynamic? (ex-data e)))
                            true)
                          bootstrap-next-lsn
                          (source/ha-gap-bootstrap-next-lsn
                            fallback-next-lsn
                            (ex-data e))
                          bootstrap
                          (bootstrap-ha-follower-from-snapshot
                            db-name error-state lease source-order
                            bootstrap-next-lsn
                            now-ms)]
                      (if (:ok? bootstrap)
                        (:state bootstrap)
                        (let [bootstrap-state (:state bootstrap)
                              details
                              {:message
                               (clojure.core/str
                                 "Follower txlog gap unresolved and "
                                 "snapshot bootstrap failed")
                               :data
                               {:error
                                :ha/follower-snapshot-bootstrap-failed
                                :gap-error       {:message (ex-message e)
                                                  :data    (ex-data e)}
                                :snapshot-errors (:errors bootstrap)}
                               :leader-endpoint leader-endpoint
                               :source-order    source-order}]
                          (assoc-ha-follower-gap-bootstrap-failure
                            bootstrap-state now-ms source-order
                            source-order-dynamic?
                            (:ha-authority-version error-state)
                            details))))

                    :else
                    (let [details    {:message         (ex-message e)
                                      :data            (ex-data e)
                                      :leader-endpoint leader-endpoint
                                      :source-order
                                      (source/ha-follower-source-endpoints
                                        error-state
                                                                    lease)}
                          backoff-ms (next-ha-follower-sync-backoff-ms
                                       error-state)]
                      (assoc error-state
                             :ha-follower-last-error :sync-failed
                             :ha-follower-last-error-details details
                             :ha-follower-last-error-ms now-ms
                             :ha-follower-sync-backoff-ms backoff-ms
                             :ha-follower-next-sync-not-before-ms
                             (+ (long now-ms)
                                (long backoff-ms))))))))))))
    m))
