;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.txlog.sync
  "WAL sync requests, durability tracking, waiters and timing metrics."
  (:require
   [datalevin.tx-group.phase :as phase]
   [datalevin.tx-state.lifetime :as lifetime]
   [datalevin.txlog.weights :as weights]
   [datalevin.util :refer [raise]])
  (:import
   [java.util.concurrent.locks LockSupport]))

(def collect-window-ns
  "Upper bound on adaptive sync collection for a decoupled buffered private
  force. The engine's pending-work predicate ends the wait as soon as the
  collector is idle; this bound only guards a stuck predicate."
  1000000)

(def ^:private default-collect-stall-ns
  "Park slice between re-checks of the engine's pending-work predicate."
  20000)

(defn now-ms
  []
  (System/currentTimeMillis))

(def ^:private sync-reasons
  [:batch-count :batch-time :forced :unknown])

(def ^:private sync-reason->idx
  (zipmap sync-reasons (range)))

(def ^:private sync-reason-batch-count-idx
  (long (sync-reason->idx :batch-count)))

(def ^:private sync-reason-batch-time-idx
  (long (sync-reason->idx :batch-time)))

(def ^:private sync-reason-forced-idx
  (long (sync-reason->idx :forced)))

(defn- normalize-sync-reason
  [reason]
  (if (contains? sync-reason->idx reason) reason :unknown))

(defn- zero-sync-reason-array
  ^longs []
  (long-array (count sync-reasons)))

(defn- sync-reason-array->map
  [^longs arr]
  (persistent!
    (reduce-kv (fn [acc idx reason]
                 (assoc! acc reason (long (aget arr idx))))
               (transient {})
               sync-reasons)))

(defn- avg-ms
  [total count]
  (when (pos? (long (or count 0)))
    (/ (double (or total 0)) (double count))))

(defn- avg-by-reason
  [totals counts]
  (into {}
        (map (fn [reason]
               [reason
                (avg-ms (long (or (get totals reason) 0))
                        (long (or (get counts reason) 0)))]))
        sync-reasons))

(defn- avg-by-mode
  [totals counts]
  (let [batch-total   (+ (long (or (get totals :batch-count) 0))
                         (long (or (get totals :batch-time) 0)))
        batch-count   (+ (long (or (get counts :batch-count) 0))
                         (long (or (get counts :batch-time) 0)))
        forced-total  (long (or (get totals :forced) 0))
        forced-count  (long (or (get counts :forced) 0))
        unknown-total (long (or (get totals :unknown) 0))
        unknown-count (long (or (get counts :unknown) 0))]
    {:batched (avg-ms batch-total batch-count)
     :forced (avg-ms forced-total forced-count)
     :unknown (avg-ms unknown-total unknown-count)}))

(defn new-manager
  "Track appended/durable prefixes and logical group weights for sync policy."
  [{:keys [last-durable-lsn
           last-appended-lsn
           last-sync-ms
           group-commit
           group-commit-ms
           sync-adaptive?
           full-prefix?
           collect-window-ns
           collect-stall-ns]
    :or {last-durable-lsn 0
         last-appended-lsn 0
         last-sync-ms 0
         group-commit 100
         group-commit-ms 100
         sync-adaptive? true
         full-prefix? false
         collect-window-ns 0
         collect-stall-ns default-collect-stall-ns}}]
  (let [last-durable-lsn*  (long last-durable-lsn)
        last-appended-lsn* (long last-appended-lsn)
        full-prefix?       (boolean full-prefix?)
        pending0           (max 0 (- last-appended-lsn* last-durable-lsn*))]
    {:monitor (Object.)
     :last-durable-lsn (volatile! last-durable-lsn*)
     :last-appended-lsn (volatile! last-appended-lsn*)
     :last-sync-ms (volatile! (long last-sync-ms))
     :last-fsync-ms (volatile! 0)
     :last-fsync-at-ms (volatile! 0)
     :last-commit-wait-ms (volatile! 0)
     :last-commit-wait-at-ms (volatile! 0)
     :group-commit (volatile! (long group-commit))
     :group-commit-ms (volatile! (long group-commit-ms))
     :collect-window-ns (volatile! (long collect-window-ns))
     :collect-stall-ns (volatile! (long collect-stall-ns))
     :collect-waiter (volatile! nil)
     :sync-adaptive? (boolean sync-adaptive?)
     ;; Full-prefix mode owns D as an LSN prefix and clears U when a captured-A
     ;; force confirms, so it retains no per-LSN weight tail.
     :full-prefix? full-prefix?
     :sync-count-by-reason (zero-sync-reason-array)
     :batched-sync-count (volatile! 0)
     :forced-sync-count (volatile! 0)
     :last-sync-reason (volatile! nil)
     :unsynced-count (volatile! pending0)
     ;; Physical LSNs remain unchanged. Only grouped private-WAL appends need
     ;; extra weights, retained until their own LSN is durably synced.
     :pending-group-counts (weights/create full-prefix?)
     :pending-group-extra-count (volatile! 0)
     :sync-requested? (volatile! false)
     :sync-request-reason (volatile! nil)
     :sync-in-progress? (volatile! false)
     :commit-wait-ms-total (volatile! 0)
     :commit-wait-sample-count (volatile! 0)
     :commit-wait-ms-total-by-reason (zero-sync-reason-array)
     :commit-wait-count-by-reason (zero-sync-reason-array)
     :healthy? (volatile! true)
     :failure (volatile! nil)
     ;; New-mode exclusive WAL execution owner. Append and force claim it so an
     ;; append can never run during a force (which would invalidate full-prefix
     ;; accounting). Compatibility never claims it.
     :wal-owner (volatile! nil)}))

(defn- pending-count
  [^long last-appended-lsn ^long last-durable-lsn]
  (max 0 (- ^long last-appended-lsn ^long last-durable-lsn)))

(defn manager-state
  [{:keys [last-durable-lsn
           last-appended-lsn
           last-sync-ms
           last-fsync-ms
           last-fsync-at-ms
           last-commit-wait-ms
           last-commit-wait-at-ms
           group-commit
           group-commit-ms
           sync-adaptive?
           sync-count-by-reason
           batched-sync-count
           forced-sync-count
           last-sync-reason
           unsynced-count
           sync-requested?
           sync-request-reason
           sync-in-progress?
           commit-wait-ms-total
           commit-wait-sample-count
           commit-wait-ms-total-by-reason
           commit-wait-count-by-reason
           healthy?
           failure]}]
  (phase/phase! :sync-manager-snapshot nil)
  (let [last-durable-lsn*         (long @last-durable-lsn)
        last-appended-lsn*        (long @last-appended-lsn)
        totals
        (sync-reason-array->map commit-wait-ms-total-by-reason)
        counts
        (sync-reason-array->map commit-wait-count-by-reason)
        commit-wait-ms-total*     (long @commit-wait-ms-total)
        commit-wait-sample-count* (long @commit-wait-sample-count)]
    {:last-durable-lsn last-durable-lsn*
     :last-appended-lsn last-appended-lsn*
     :last-sync-ms (long @last-sync-ms)
     :last-fsync-ms (long @last-fsync-ms)
     :last-fsync-at-ms (long @last-fsync-at-ms)
     :last-commit-wait-ms (long @last-commit-wait-ms)
     :last-commit-wait-at-ms (long @last-commit-wait-at-ms)
     :group-commit (long @group-commit)
     :group-commit-ms (long @group-commit-ms)
     :sync-adaptive? sync-adaptive?
     :sync-count-by-reason (sync-reason-array->map sync-count-by-reason)
     :batched-sync-count (long @batched-sync-count)
     :forced-sync-count (long @forced-sync-count)
     :last-sync-reason @last-sync-reason
     :unsynced-count (long @unsynced-count)
     :sync-requested? (boolean @sync-requested?)
     :sync-request-reason @sync-request-reason
     :sync-in-progress? (boolean @sync-in-progress?)
     :commit-wait-ms-total commit-wait-ms-total*
     :commit-wait-sample-count commit-wait-sample-count*
     :commit-wait-ms-total-by-reason totals
     :commit-wait-count-by-reason counts
     :healthy? (boolean @healthy?)
     :failure @failure
     :pending-count (pending-count last-appended-lsn* last-durable-lsn*)
     :avg-commit-wait-ms
     (avg-ms commit-wait-ms-total* commit-wait-sample-count*)
     :avg-commit-wait-ms-by-reason (avg-by-reason totals counts)
     :avg-commit-wait-ms-by-mode (avg-by-mode totals counts)}))

(defn pending?
  [sync-manager]
  (> ^long @(:last-appended-lsn sync-manager)
     ^long @(:last-durable-lsn sync-manager)))

(defn record-fsync-ms!
  ([manager duration-ms]
   (record-fsync-ms! manager duration-ms true))
  ([{:keys [monitor] :as manager} duration-ms snapshot?]
   (let [v   (long (max 0 (long (or duration-ms 0))))
         now (now-ms)]
     (locking monitor
       (vreset! (:last-fsync-ms manager) v)
       (vreset! (:last-fsync-at-ms manager) now)
       (when snapshot?
         (manager-state manager))))))

(defn- record-commit-wait-under-monitor!
  [manager duration-ms now reason]
  (let [v                  (long (max 0 (long (or duration-ms 0))))
        reason*            (normalize-sync-reason
                            (or reason @(:last-sync-reason manager) :unknown))
        idx                (long (sync-reason->idx reason*))
        ^longs wait-totals (:commit-wait-ms-total-by-reason manager)
        ^longs wait-counts (:commit-wait-count-by-reason manager)
        total-v            (:commit-wait-ms-total manager)
        sample-count-v     (:commit-wait-sample-count manager)]
    (vreset! (:last-commit-wait-ms manager) v)
    (vreset! (:last-commit-wait-at-ms manager) now)
    (vreset! total-v (+ ^long @total-v v))
    (vreset! sample-count-v (long (inc (long @sample-count-v))))
    (aset-long wait-totals idx (+ ^long (aget wait-totals idx) v))
    (aset-long wait-counts idx
               (long (inc (long (aget wait-counts idx)))))))

(defn record-commit-wait-ms!
  ([manager duration-ms]
   (record-commit-wait-ms! manager duration-ms nil true))
  ([manager duration-ms reason]
   (record-commit-wait-ms! manager duration-ms reason true))
  ([{:keys [monitor] :as manager} duration-ms reason snapshot?]
   (let [now (now-ms)]
     (locking monitor
       (record-commit-wait-under-monitor! manager duration-ms now reason)
       (when snapshot?
         (manager-state manager))))))

(defn reset-sync-health!
  ([manager]
   (reset-sync-health! manager true))
  ([{:keys [monitor] :as manager} snapshot?]
   (locking monitor
     (vreset! (:healthy? manager) true)
     (vreset! (:failure manager) nil)
     (.notifyAll monitor)
     (when snapshot?
       (manager-state manager)))))

(defn- mark-unhealthy!
  [{:keys [monitor] :as manager} ex snapshot?]
  (locking monitor
    (vreset! (:sync-in-progress? manager) false)
    (vreset! (:sync-requested? manager) false)
    (vreset! (:sync-request-reason manager) nil)
    (vreset! (:healthy? manager) false)
    (vreset! (:failure manager) ex)
    (.notifyAll monitor)
    (when snapshot?
      (manager-state manager))))

(defn ensure-healthy!
  [manager]
  (when-not (boolean @(:healthy? manager))
    (raise "Txn-log sync manager is unhealthy"
           {:type :txlog/unhealthy
            :failure @(:failure manager)})))

(defn reset-group-counts!
  "Clear logical request weights when resetting the WAL recovery floor.
  The caller owns the sync manager or the runtime state guard."
  [manager]
  (.clear ^datalevin.txlog.weights.WeightQueue (:pending-group-counts manager))
  (vreset! (:pending-group-extra-count manager) 0))

(defn- drop-durable-group-counts!
  [manager ^long durable-lsn]
  (let [^datalevin.txlog.weights.WeightQueue queue
        (:pending-group-counts manager)
        extra-count (:pending-group-extra-count manager)]
    (vreset! extra-count (- (long @extra-count)
                            (.dropThrough queue durable-lsn)))))

(defn- request-sync-on-append-under-monitor!
  [manager lsn now request-count]
  (ensure-healthy! manager)
  (let [last-appended-lsn (long @(:last-appended-lsn manager))
        unsynced-count    (long @(:unsynced-count manager))
        sync-requested?   (boolean @(:sync-requested? manager))
        group-commit      (long @(:group-commit manager))
        group-commit-ms   (long @(:group-commit-ms manager))
        last-sync-ms      (long @(:last-sync-ms manager))
        lsn*              (long lsn)
        new-appended      (max last-appended-lsn lsn*)
        appended-delta    (max 0 (- ^long new-appended ^long last-appended-lsn))
        extra-count       (if (pos? appended-delta)
                            (max 0 (dec (long request-count))) 0)
        unsynced-after    (+ unsynced-count appended-delta extra-count)
        elapsed           (max 0 (- ^long (long now) ^long last-sync-ms))
        count?            (>= ^long unsynced-after ^long group-commit)
        time?             (and (pos? unsynced-after)
                               (pos? group-commit-ms)
                               (>= elapsed group-commit-ms))
        reason            (cond
                            count? :batch-count
                            time? :batch-time
                            :else nil)]
    (when (and (not (:full-prefix? manager))
               (pos? extra-count))
      (.addWeight ^datalevin.txlog.weights.WeightQueue
                  (:pending-group-counts manager) lsn* extra-count)
      (vreset! (:pending-group-extra-count manager)
               (+ (long @(:pending-group-extra-count manager)) extra-count)))
    (vreset! (:last-appended-lsn manager) new-appended)
    (vreset! (:unsynced-count manager) unsynced-after)
    ;; Wake a collection wait so it can cover this record before claiming.
    (when-let [waiter @(:collect-waiter manager)]
      (LockSupport/unpark ^Thread waiter))
    (.notifyAll ^Object (:monitor manager))
    (when (and reason
               (not sync-requested?))
      (vreset! (:sync-requested? manager) true)
      (vreset! (:sync-request-reason manager) reason)
      {:request? true
       :reason reason})))

(defn request-sync-on-append!
  ([manager lsn] (request-sync-on-append! manager lsn (now-ms)))
  ([{:keys [monitor] :as manager} lsn now]
   (locking monitor
     (request-sync-on-append-under-monitor! manager lsn now 1))))

(defn request-sync-if-needed!
  ([manager] (request-sync-if-needed! manager (now-ms)))
  ([{:keys [monitor] :as manager} now]
   (locking monitor
     (ensure-healthy! manager)
     (let [pending         (max 0 (long @(:unsynced-count manager)))
           sync-requested? (boolean @(:sync-requested? manager))
           group-commit    (long @(:group-commit manager))
           group-commit-ms (long @(:group-commit-ms manager))
           last-sync-ms    (long @(:last-sync-ms manager))
           elapsed         (max 0 (- ^long (long now) ^long last-sync-ms))]
       (when (and (pos? pending)
                  (not sync-requested?)
                  (or (>= pending group-commit)
                      (and (pos? group-commit-ms)
                           (>= elapsed group-commit-ms))))
         (let [reason (if (>= pending group-commit)
                        :batch-count
                        :batch-time)]
           (vreset! (:sync-requested? manager) true)
           (vreset! (:sync-request-reason manager) reason)
           {:request? true :reason reason}))))))

(defn- request-sync-now-under-monitor!
  [manager]
  (ensure-healthy! manager)
  (let [pending         (max 0 (long @(:unsynced-count manager)))
        sync-requested? (boolean @(:sync-requested? manager))]
    (when (and (pos? pending)
               (not sync-requested?))
      (vreset! (:sync-requested? manager) true)
      (vreset! (:sync-request-reason manager) :forced)
      {:request? true :reason :forced})))

(defn request-sync-now!
  [{:keys [monitor] :as manager}]
  (locking monitor
    (request-sync-now-under-monitor! manager)))

(defn- begin-sync-under-monitor!
  [manager lsn]
  (ensure-healthy! manager)
  (let [sync-in-progress?   (boolean @(:sync-in-progress? manager))
        last-appended-lsn   (long @(:last-appended-lsn manager))
        last-durable-lsn    (long @(:last-durable-lsn manager))
        sync-requested?     (boolean @(:sync-requested? manager))
        sync-request-reason @(:sync-request-reason manager)]
    (if sync-in-progress?
      nil
      (if (and (> last-appended-lsn last-durable-lsn)
               (or (nil? lsn) (> (long lsn) last-durable-lsn)))
        (let [target-lsn last-appended-lsn
              lsn*       (when (some? lsn) (long lsn))]
          (if (and lsn*
                   (> (long lsn*) (long target-lsn)))
            nil
            (let [reason (if sync-requested?
                           (or sync-request-reason :unknown)
                           :forced)]
              (vreset! (:sync-requested? manager) false)
              (vreset! (:sync-request-reason manager) nil)
              (vreset! (:sync-in-progress? manager) true)
              (vreset! (:last-sync-reason manager) reason)
              {:target-lsn target-lsn
               :reason reason})))
        (when (and sync-requested?
                   (<= last-appended-lsn last-durable-lsn))
          (vreset! (:sync-requested? manager) false)
          (vreset! (:sync-request-reason manager) nil)
          nil)))))

(defn begin-sync!
  "Claim a sync of the latest appended LSN under the manager monitor."
  ([manager]
   (begin-sync! manager nil))
  ([{:keys [monitor] :as manager} lsn]
   (locking monitor
     (begin-sync-under-monitor! manager lsn))))

(defn append-transition!
  "Run append-side sync-manager transitions under one monitor lock.
   :request-count weights this record's logical requests for the sync threshold.
   Returns the optional begin-sync payload for the caller to perform fsync.
   :begin? false publishes progress without reserving a sync owner."
  ([sync-manager lsn now]
   (append-transition! sync-manager lsn now {}))
  ([{:keys [monitor] :as sync-manager} lsn now
    {:keys [force? begin-lsn request-count begin?]
     :or {force? false begin-lsn nil request-count 1 begin? true}}]
   (locking monitor
     (let [requested? (boolean
                       (request-sync-on-append-under-monitor! sync-manager
                                                              lsn
                                                              now
                                                              request-count))
           _          (when force?
                        (request-sync-now-under-monitor! sync-manager))
           sync-begin (when (and begin?
                                 (or force? requested?))
                        (begin-sync-under-monitor! sync-manager begin-lsn))]
       sync-begin))))

(defn- complete-sync-success-under-monitor!
  [{:keys [monitor] :as manager} target-lsn now reason]
  (let [last-durable-lsn    (long @(:last-durable-lsn manager))
        last-appended-lsn   (long @(:last-appended-lsn manager))
        full-prefix?        (boolean (:full-prefix? manager))
        sync-requested?     (boolean @(:sync-requested? manager))
        sync-request-reason @(:sync-request-reason manager)
        target
        (long (or target-lsn last-appended-lsn last-durable-lsn))
        ;; Full-prefix mode confirms the whole captured append prefix, so D
        ;; covers A and U clears. Compatibility keeps weighted-tail accounting.
        durable
        (if full-prefix?
          (max ^long last-durable-lsn ^long last-appended-lsn)
          (max ^long last-durable-lsn target))
        _
        (when-not full-prefix? (drop-durable-group-counts! manager durable))
        pending-after       (if full-prefix?
                              0
                              (+ (max 0 (- last-appended-lsn durable))
                                 (long @(:pending-group-extra-count manager))))
        reason*             (normalize-sync-reason
                             (or reason
                                 @(:last-sync-reason manager)
                                 :forced))
        reason-idx          (long (sync-reason->idx reason*))
        keep-request?       (and sync-requested?
                                 (pos? pending-after))
        next-request-reason (when keep-request?
                              (or sync-request-reason :forced))]
    (vreset! (:last-sync-reason manager) reason*)
    (vreset! (:last-durable-lsn manager) durable)
    (vreset! (:last-sync-ms manager) (long now))
    (vreset! (:unsynced-count manager) pending-after)
    (vreset! (:sync-in-progress? manager) false)
    (vreset! (:sync-requested? manager) keep-request?)
    (vreset! (:sync-request-reason manager) next-request-reason)
    (vreset! (:healthy? manager) true)
    (vreset! (:failure manager) nil)
    (let [^longs sync-count-by-reason (:sync-count-by-reason manager)]
      (aset-long sync-count-by-reason
                 reason-idx
                 (long (inc (long (aget sync-count-by-reason reason-idx))))))
    (when (or (= reason-idx sync-reason-batch-count-idx)
              (= reason-idx sync-reason-batch-time-idx))
      (vreset! (:batched-sync-count manager)
               (long (inc (long @(:batched-sync-count manager))))))
    (when (= reason-idx sync-reason-forced-idx)
      (vreset! (:forced-sync-count manager)
               (long (inc (long @(:forced-sync-count manager))))))
    (.notifyAll monitor)))

(defn complete-sync-success!
  ([manager] (complete-sync-success! manager nil (now-ms) nil true))
  ([manager target-lsn now]
   (complete-sync-success! manager target-lsn now nil true))
  ([manager target-lsn now reason]
   (complete-sync-success! manager target-lsn now reason true))
  ([{:keys [monitor] :as manager} target-lsn now reason snapshot?]
   (locking monitor
     (complete-sync-success-under-monitor! manager target-lsn now reason)
     (when snapshot?
       (manager-state manager)))))

(defn complete-on-write!
  "Publish DSYNC durability and commit timing together under the monitor."
  [manager {:keys [target-lsn reason]} append-start-ms done-ms]
  (locking (:monitor manager)
    (vreset! (:last-fsync-ms manager) 0)
    (vreset! (:last-fsync-at-ms manager) done-ms)
    (complete-sync-success-under-monitor! manager target-lsn done-ms reason)
    (record-commit-wait-under-monitor!
      manager (- (long done-ms) (long append-start-ms)) done-ms reason)))

(defn complete-sync-failure!
  ([manager ex]
   (complete-sync-failure! manager ex true))
  ([manager ex snapshot?]
   (let [failure (or ex (ex-info "Txn-log sync failed"
                                 {:type :txlog/sync-failed}))]
     (mark-unhealthy! manager failure snapshot?))))

(defn defer-sync-attempt!
  [{:keys [monitor] :as sync-manager}]
  (locking monitor
    (vreset! (:sync-in-progress? sync-manager) false)
    (.notifyAll monitor)))

(defn await-sync-collection!
  "Wait for adjacent appended records while the engine still reports pending
  work, then let the force claim sync ownership. The predicate is the engine's
  collector activity, so this is adaptive: it batches exactly as long as more
  records are coming and flushes the moment the pipeline is idle. The bounded
  timer only guards a stuck predicate."
  [manager more-work?]
  (when (and more-work?
             (not (boolean @(:sync-in-progress? manager)))
             (> (long @(:last-appended-lsn manager))
                (long @(:last-durable-lsn manager))))
    (let [stall    (max 1 (long @(:collect-stall-ns manager)))
          deadline (+ (lifetime/nano-time)
                      (max 1 (long @(:collect-window-ns manager))))]
      (loop []
        (when (and (more-work?)
                   (not (boolean @(:sync-in-progress? manager)))
                   (< (lifetime/nano-time) deadline))
          ;; Park with a precise timeout; an appender unparks this thread after
          ;; publishing a record, so a filling queue wakes us immediately.
          (vreset! (:collect-waiter manager) (Thread/currentThread))
          (try
            (LockSupport/parkNanos (max 1 (min stall
                                                (- deadline
                                                   (lifetime/nano-time)))))
            (finally (vreset! (:collect-waiter manager) nil)))
          (recur))))))

(defn begin-append!
  [manager lsn force? more-work?]
  (await-sync-collection! manager more-work?)
  (locking (:monitor manager)
    ;; An old receipt may outlive its segment. Do not claim a flush of newer
    ;; records using that receipt's channel after its own LSN is durable.
    (when (> (long lsn) (long @(:last-durable-lsn manager)))
      (when force? (request-sync-now-under-monitor! manager))
      (when (or force? @(:sync-requested? manager))
        (begin-sync-under-monitor! manager lsn)))))

(defn await-durable-lsn!
  ([manager lsn timeout-ms]
   (await-durable-lsn! manager lsn timeout-ms (now-ms)))
  ([{:keys [monitor] :as manager} lsn timeout-ms start-ms]
   (locking monitor
     (loop [deadline (+ ^long start-ms (max 0 ^long timeout-ms))]
       (let [last-durable-lsn (long @(:last-durable-lsn manager))
             healthy?         (boolean @(:healthy? manager))
             failure          @(:failure manager)]
         (cond
           (<= ^long lsn ^long last-durable-lsn)
           {:durable? true :last-durable-lsn last-durable-lsn}

           (not healthy?)
           (throw (ex-info "Txn-log sync manager is unhealthy"
                           {:type :txlog/unhealthy
                            :lsn lsn}
                           failure))

           :else
           (let [now       (now-ms)
                 remaining (- ^long deadline ^long now)]
             (if (pos? remaining)
               (do
                 (.wait monitor remaining)
                 (recur deadline))
               (raise "Timed out waiting for durable LSN"
                             {:type :txlog/commit-timeout
                              :lsn lsn
                              :timeout-ms timeout-ms})))))))))

(defn- commit-timeout?
  [e]
  (= :txlog/commit-timeout (:type (ex-data e))))

(defn await-durable-or-sync-available!
  [{:keys [monitor] :as manager} lsn timeout-ms deadline-ns]
  (locking monitor
    (loop []
      (let [last-durable-lsn  (long @(:last-durable-lsn manager))
            healthy?          (boolean @(:healthy? manager))
            failure           @(:failure manager)
            sync-in-progress? (boolean @(:sync-in-progress? manager))]
        (cond
          (<= ^long lsn ^long last-durable-lsn)
          {:durable? true :last-durable-lsn last-durable-lsn}

          (not healthy?)
          (throw (ex-info "Txn-log sync manager is unhealthy"
                          {:type :txlog/unhealthy
                           :lsn lsn}
                          failure))

          (not sync-in-progress?)
          {:durable? false :last-durable-lsn last-durable-lsn}

          :else
          (let [remaining (- (long deadline-ns) (lifetime/nano-time))]
            (if (pos? remaining)
              (do
                (.wait monitor (max 1 (quot remaining 1000000)))
                (recur))
              (raise "Timed out waiting for durable LSN"
                              {:type :txlog/commit-timeout
                               :lsn lsn
                               :timeout-ms timeout-ms}))))))))

(defn await-durable-retry-window!
  [sync-manager lsn wait-ms]
  (try
    (await-durable-lsn! sync-manager lsn wait-ms)
    (catch Exception e
      (if (commit-timeout? e)
        {:durable? false}
        (throw e)))))
