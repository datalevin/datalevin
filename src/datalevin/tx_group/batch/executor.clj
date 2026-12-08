;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns ^:no-doc datalevin.tx-group.batch.executor
  "Two-branch batch executor for the new write protocol.

  Owns the hand-off from ordered preparation, LSN assignment, branch dispatch
  and the join for one sealed batch. The WAL branch writes and completes exactly
  one record. The native branch applies the same frozen rows. A strict Datalog
  writer may flush native pages before WAL completion and wait at publication.
  The `txlog` and `cpp` adapters implement the production branches; tests also
  drive deterministic fakes.

  The native branch runs on the calling leader thread so native transactions
  stay
  on their owning thread; the WAL branch runs on the supplied executor (one task
  per environment in production). Neither branch waits for the other's I/O
  except at the gated native commit, and a late branch return cannot publish
  success after the collector fences."
  (:require
   [datalevin.tx-group.batch :as batch]
   [datalevin.tx-group.phase :as phase]
   [datalevin.txlog.append :as append])
  (:import
   [datalevin.utl WalPosition]
   [java.util.concurrent Executor]
   [java.util.concurrent.atomic AtomicBoolean]
   [java.util.concurrent.locks LockSupport]))

(defprotocol IWalBranch
  (append-group!
    [wal batch lsn]
    "Write one complete group record and return an owned policy token.")
  (complete-policy!
    [wal token deadline-ns]
    "Block until the record's configured policy completes, or throw on failure.
     Returns true when the record is durable at the configured strength and
     false when the policy is complete but durability is not yet confirmed
     (relaxed append with the force still deferred). `deadline-ns` is the
     batch's
     absolute preparation cutoff, or zero."))

(defprotocol INativeBranch
  (apply-rows!
    [native batch before-commit]
    "Apply the frozen rows and return one value per request. Call before-commit
     before committing; it throws when the WAL policy failed."))

(defprotocol IWalMaintenance
  (maintenance-deadline-ns
    [wal]
    "Absolute monotonic deadline for the next due WAL maintenance, or 0 when
     none is pending.")
  (service-maintenance!
    [wal deadline-ns]
    "Drive and force any due relaxed WAL prefix from the maintenance owner.
     Returns a force result map or nil when nothing was due."))

(defn- check-serving!
  "Abort this batch's native commit when its runtime was fenced after dispatch."
  [batch]
  (batch/check-serving! (batch/batch-collector batch)))

(defn- check-commit-gate!
  "Final pre-commit checks for the native branch.

  The runtime must still be serving and the batch deadline must not have passed.
  Called immediately before the commit attempt, including again after the WAL
  wait, so a fence or expiry recorded during that wait aborts the commit instead
  of letting an already-fenced batch commit."
  [batch]
  (check-serving! batch)
  (when (batch/expired? batch)
    (throw (ex-info "Write deadline expired before native commit"
                    {:error :txlog/write-deadline-exceeded
                     :outcome :not-committed
                     :retryable? false}))))

(defprotocol ^:private IParallelHandoff
  (start-handoff! [handoff batch lsn])
  (drain-handoff! [handoff])
  (completion-flag [handoff])
  (handoff-error [handoff])
  (clear-handoff! [handoff]))

(deftype ParallelHandoff
  [wal ^AtomicBoolean done
   ^:unsynchronized-mutable current-batch
   ^:unsynchronized-mutable ^long lsn
   ^:unsynchronized-mutable token
   ^:unsynchronized-mutable error
   ^:unsynchronized-mutable waiter
   ^:unsynchronized-mutable drained?]
  IParallelHandoff
  (start-handoff! [_ batch next-lsn]
    ;; Only one batch uses this environment executor at a time. The completion
    ;; flag is reset before dispatch and is consumed by the leader before the
    ;; slot is cleared and reused.
    (set! current-batch batch)
    (set! lsn (long next-lsn))
    (set! waiter (Thread/currentThread))
    (set! drained? false)
    (.set done false))
  (drain-handoff! [this]
    (when-not drained?
      ;; Uninterruptible wait for the WAL branch, preserving the caller's
      ;; interrupt status. The flag is rechecked immediately before parking, so
      ;; an unpark that raced the check is not lost. Exactly one wait per
      ;; dispatch, even when the commit gate and final drain both run.
      (let [interrupted? (volatile! false)]
        (loop []
          (when-not (.get done)
            (when (Thread/interrupted) (vreset! interrupted? true))
            (LockSupport/park this)
            (recur)))
        (set! drained? true)
        (when @interrupted? (.interrupt (Thread/currentThread))))))
  (completion-flag [_] done)
  (handoff-error [_] error)
  (clear-handoff! [_]
    (set! current-batch nil)
    (set! token nil)
    (set! error nil)
    (set! waiter nil))
  Runnable
  (run [_]
    (try
      (phase/phase! :wal-start current-batch)
      (let [value    (append-group! wal current-batch lsn)
            durable? (boolean (complete-policy!
                               wal value (batch/batch-cutoff current-batch)))]
        (batch/record-wal-policy! current-batch durable?)
        (phase/phase! :wal-complete current-batch)
        (set! token value))
      (catch Throwable t (set! error t))
      ;; Publish completion before waking the leader. The leader may clear or
      ;; reuse the slot only after observing the flag; no late completion
      ;; touches it.
      (finally
        (let [leader waiter]
          (.set done true)
          (LockSupport/unpark leader)))))
  clojure.lang.IFn
  (invoke [this]
    (check-commit-gate! current-batch)
    (drain-handoff! this)
    (when error (throw ^Throwable error))
    (check-commit-gate! current-batch)
    token))

(defn- complete-strict! [handoff ^datalevin.tx_group.batch.Batch batch]
  (phase/phase! :before-commit-wait batch)
  (let [receipt (handoff)]
    (when-not (= :durable @(.wal-status batch))
      (throw (ex-info "Strict WAL policy did not confirm durability"
                      {:error :txlog/durability-unconfirmed})))
    (phase/phase! :before-commit-ready batch)
    (check-commit-gate! batch)
    receipt))

(defn adaptive-policy-runner
  "Let the native writer read the WAL position while strict durability is
  pending.
  A pending gate owns the handoff until the native commit or its retries
  finish."
  [wal ^Executor worker ^WalPosition position]
  (let [handoff (ParallelHandoff. wal (AtomicBoolean. false) nil 0 nil nil nil
                                  false)
        ^AtomicBoolean done
        (completion-flag handoff)
        clear!  #(do (.clear position) (clear-handoff! handoff))
        drain!  #(try
                   (drain-handoff! handoff)
                   (when-let [error (handoff-error handoff)]
                     (throw ^Throwable error))
                   (finally (clear!)))]
    (fn [batch lsn apply-suffix!]
      (start-handoff! handoff batch lsn)
      (.start position)
      (try
        (phase/phase! :worker-dispatch batch)
        (.execute worker handoff)
        (catch Throwable t (clear!) (throw t)))
      (try
        (apply-suffix!)
        (if (or (.get done) (not (.await position done)))
          (let [receipt (complete-strict! handoff batch)]
            (clear!)
            receipt)
          (let [record {:lsn lsn :segment-id (.segment position)
                        :offset (.offset position) :size (.size position)
                        :checksum (.checksum position)}]
            (append/->PendingCommit
              record
              (fn []
                (phase/phase! :native-pre-publication batch)
                (let [receipt (complete-strict! handoff batch)]
                  (when-not (= record (append/commit-info receipt lsn))
                    (throw (ex-info "WAL position changed before publication"
                                    {:error :txlog/commit-position-mismatch
                                     :lsn lsn})))
                  receipt))
              drain! nil)))
        (catch Throwable t (drain!) (throw t))))))

(defn policy-runner
  "Start WAL work only after collection freezes. Apply a prepared native suffix
  concurrently, then drain WAL before the native transaction may commit. One
  reusable handoff serves the environment; bodies must finish before this call."
  [wal ^Executor wal-executor wake!]
  (let [handoff (ParallelHandoff. wal (AtomicBoolean. false) nil 0 nil nil nil
                                  false)]
    (fn [batch lsn apply-suffix!]
      (if (= :parallel (batch/batch-schedule batch))
        (do
          (start-handoff! handoff batch lsn)
          (try
            (phase/phase! :worker-dispatch batch)
            (.execute wal-executor handoff)
            (try
              (apply-suffix!)
              (finally
                (drain-handoff! handoff)
                (when-let [error (handoff-error handoff)]
                  (throw ^Throwable error))))
            (phase/phase! :before-commit-wait batch)
            (let [token (handoff)]
              (phase/phase! :before-commit-ready batch)
              token)
            (finally (clear-handoff! handoff))))
        (let [_        (phase/phase! :inline-execution batch)
              token    (append-group! wal batch lsn)
              durable? (boolean (complete-policy! wal token
                                                  (batch/batch-cutoff batch)))]
          (batch/record-wal-policy! batch durable?)
          (when-not durable? (wake!))
          (phase/phase! :wal-complete batch)
          (apply-suffix!)
          (phase/phase! :before-commit-wait batch)
          (check-commit-gate! batch)
          (phase/phase! :before-commit-ready batch)
          token)))))

(defn- run-inline!
  "Weight-one leader path: no worker task and no branch-completion wait.

  The leader runs the WAL append/policy routines, then applies and commits the
  frozen rows on the same thread. A WAL failure skips native application, and a
  serving check before application and again before commit aborts after a fence.
  A native failure after policy completion preserves the established WAL outcome
  rather than reporting the native error alone. `wake!` nudges the maintenance
  worker because inline work arms relaxed thresholds on the leader rather than
  on the worker's own loop."
  [wal native batch lsn wake!]
  (phase/phase! :inline-execution batch)
  (let [cutoff   (batch/batch-cutoff batch)
        token    (append-group! wal batch lsn)
        durable? (boolean (complete-policy! wal token cutoff))]
    (batch/record-wal-policy! batch durable?)
    (phase/phase! :wal-complete batch)
    (when-not durable? (wake!))
    (check-serving! batch)
    (apply-rows! native batch
                 (fn []
                   (check-commit-gate! batch)
                   token))))

(defn- run-parallel!
  "Parallel path: WAL runs on `wal-executor` while the leader applies rows.

  The native `before-commit` gate blocks until WAL policy completes and returns
  the append token, so the native branch can write append-dependent metadata
  before committing. A known WAL outcome is preferred over a native failure.

  The WAL branch is always drained before this function returns, including when
  the native branch fails before the gate. Otherwise the collector would retire
  the batch, report quiescence and let close release WAL ownership while WAL I/O
  still runs. Draining means a genuinely stuck WAL branch keeps the active slot
  owned, which is the established stuck-owner behavior."
  [native batch lsn ^Executor wal-executor ^ParallelHandoff handoff]
  (start-handoff! handoff batch lsn)
  (try
    (phase/phase! :worker-dispatch batch)
    (.execute wal-executor handoff)
    ;; Rejection above means no task was accepted, so there is no permit to
    ;; await. Once accepted, every native exit drains the task before cleanup.
    (try
      (apply-rows! native batch handoff)
      (finally
        (drain-handoff! handoff)
        ;; A WAL failure wins over a native failure or a skipped commit gate.
        ;; Otherwise the native value/exception passes through unchanged.
        (when-let [error (handoff-error handoff)]
          (throw ^Throwable error))))
    (finally (clear-handoff! handoff))))

(defn create-native
  "Native-only executor for internal new-mode writes. It shares ordered
  preparation and the commit checks, and creates no WAL worker or LSN."
  [native prepare-batch! check-batch!]
  (fn [batch]
    (let [plan (when prepare-batch! (prepare-batch! batch))]
      (when check-batch! (check-batch! batch))
      (batch/freeze-schedule!
        batch (long (or (:weight plan) (batch/batch-count batch))) false)
      (batch/begin-dispatch! batch)
      (if (and plan
               (zero? (long (:weight plan))))
        (:values plan)
        (let [values (apply-rows! native batch #(check-commit-gate! batch))]
          (phase/phase! :execution-complete batch)
          values)))))

(defn create
  "Build a collector executor over WAL and native branches.

  `opts`:
  - `:wal-executor` runs the parallel WAL branch (one task per environment in
    production, the shared agent pool when absent). Inline batches never use it.
- `:prepare-batch!` runs on the leader before dispatch (`begin-dispatch!`); it
  finalizes ordered state-dependent preparation and returns the frozen plan: nil
  when every member stayed blind, `{:weight w}` when accepted writes exist, or
  `{:weight 0 :values values}` when the batch owns no write at all. Blind
  batches
  omit it. The transition rechecks serving status and the batch deadline, so
  preparation that overruns the deadline cancels instead of committing.
  - `:schedule-fn` selects the schedule from the sealed batch; defaults to the
  collector's fixed `batch-schedule`. Tests and diagnostics inject it to drive
  both paths deterministically.
  - `:wake-maintenance!` nudges the maintenance worker after inline work arms a
  relaxed threshold; defaults to a no-op.

  The fixed schedule is read from the sealed batch: weight-one batches run
  inline
  on the leader, larger batches run the two branches in parallel. Both schedules
  share the same WAL policy and native-commit gate."
  ([wal native next-lsn!]
   (create wal native next-lsn! nil))
  ([wal native next-lsn! {:keys [wal-executor prepare-batch! check-batch!
                                 schedule-fn
                                 wake-maintenance!]
                          :or {schedule-fn batch/batch-schedule
                               wake-maintenance! (constantly nil)}}]
   (let [^Executor wal-executor
         (or wal-executor clojure.lang.Agent/soloExecutor)
         ;; One reusable task, completion flag, result slot and commit gate per
         ;; environment executor. The collector serializes its batches.
         handoff (ParallelHandoff. wal (AtomicBoolean. false)
                                   nil 0 nil nil nil false)]
     (fn [^datalevin.tx_group.batch.Batch batch]
       ;; Ordered preparation runs first and returns the frozen plan, because a
       ;; batch that owns no accepted write must not be given an LSN.
       (let [plan     (when prepare-batch! (prepare-batch! batch))
             planned? (some? plan)
             ;; Accepted write weight. A hook that classified nothing leaves
             ;; every member blind, so the batch still owns an LSN and a group.
             weight   (if planned?
                        (long (:weight plan))
                        (long (batch/batch-count batch)))
             lsn      (when-not (zero? weight)
                        (let [lsn (long (next-lsn!))]
                          (batch/set-lsn! batch lsn)
                          lsn))]
         ;; Ordered preparation publishes the accepted member count, the final
         ;; schedule and the WAL bodies of every accepted member.
         (batch/set-write-count! batch weight)
         (when-not (zero? weight)
           (batch/refresh-wal-bodies! batch)
           (when check-batch! (check-batch! batch)))
         ;; Preparation is complete. Recheck serving/deadlines and mark the
         ;; batch
         ;; dispatched atomically: an overrun preparation phase must cancel here
         ;; rather than commit.
         (let [schedule (schedule-fn batch)]
           (phase/phase! :schedule-selected {:schedule schedule :weight weight})
           (batch/begin-dispatch! batch)
         (if (zero? weight)
           ;; Nothing accepted, nothing to persist: no LSN, no WAL record and no
           ;; native write transaction. Each member completes from the result
           ;; its
           ;; own preparation already produced.
           (do (phase/phase! :zero-write-complete batch)
               ^objects (:values plan))
           (let [values (if (= :inline schedule)
                          (run-inline! wal native batch lsn wake-maintenance!)
                          (run-parallel! native batch lsn wal-executor
                                         handoff))]
             ;; Both branches have stopped and the WAL outcome is settled; the
             ;; collector's join/publication now follows.
             (phase/phase! :execution-complete batch)
             values))))))))
