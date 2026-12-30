;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns ^:no-doc datalevin.tx-group
  "Collect synchronous writes with backend-owned execution and completion.
  Native runners collect under their writer and publish after physical commit.
  WAL writes use `datalevin.tx-group.batch`."
  (:refer-clojure :exclude [run!])
  (:require
   [datalevin.inline :as inl])
  (:import
   [java.util.concurrent ConcurrentLinkedQueue Semaphore]
   [java.util.concurrent.atomic AtomicBoolean]
   [java.util.concurrent.locks LockSupport ReentrantLock]
   [org.eclipse.collections.impl.list.mutable FastList]))

(deftype Request [op result ^Semaphore ready leadership])
(deftype Group [^ReentrantLock lock ^ConcurrentLinkedQueue queue ^long limit
                ^AtomicBoolean active])
(deftype Committed [value confirmation])

(defprotocol IExecution
  (collect! [this] [this seal?])
  (request-count [this])
  (observe-collection! [this observer])
  (requests [this])
  (current-requests [this])
  (initial-request [this]))

(defn- invoke-body
  [op context]
  (try
    (op context)
    (catch Throwable t
      (throw (ex-info "Grouped transaction body failed"
                      (assoc (ex-data t) ::body-failure true) t)))))

(defn- execute-from
  [^FastList requests context collect start ^FastList results]
  (loop [idx (long start)]
    (if (< idx (.size requests))
      (let [^Request request (.get requests (int idx))
            next-idx         (inc idx)]
        (.add results (invoke-body (.-op request) context))
        ;; A follower arriving during the last body can share this commit.
        (when (= next-idx (.size requests)) (collect false))
        (recur next-idx))
      (.toArray results))))

(defn execute
  "Evaluate a group's requests against a private writing context. Only body
  failures allow isolation after abort. Never replay commit or flush errors."
  ([requests context] (execute requests context identity))
  ([^FastList requests context collect]
   (execute-from requests context collect 0 (FastList. (.size requests)))))

(deftype Execution [^FastList batch observer collect sealed?]
  IExecution
  (collect! [_] (collect false))
  (collect! [_ seal?] (collect seal?))
  (request-count [_] (.size batch))
  (observe-collection! [_ f] (vreset! observer f))
  (requests [_] batch)
  (current-requests [_] batch)
  (initial-request [_] nil)
  clojure.lang.IFn
  (invoke [_ ctx]
    (collect false)
    (try (execute batch ctx collect)
         (finally (vreset! sealed? true)))))

(deftype SingleExecution [op ^Group group
                          ^:volatile-mutable ^FastList batch
                          ^:volatile-mutable ^Request initial
                          ^:volatile-mutable observer
                          ^:volatile-mutable sealed?]
  IExecution
  (collect! [this] (collect! this false))
  (collect! [this seal?]
    (when-not sealed?
      (if seal?
        (set! sealed? true)
        (let [^ConcurrentLinkedQueue queue (.-queue group)]
          (loop []
            (when (< (long (request-count this)) (.-limit group))
              (when-let [request (.poll queue)]
                (.add ^FastList (requests this) request)
                (recur))))))
    (when observer (observer (request-count this)))))
  (request-count [_] (if batch (.size batch) 1))
  (observe-collection! [_ f] (set! observer f))
  (requests [_]
    (or batch
        (let [request  (Request. op (volatile! nil) nil nil)
              requests (doto (FastList. 1) (.add request))]
          (set! initial request)
          (set! batch requests)
          requests)))
  (current-requests [_] batch)
  (initial-request [_] initial)
  clojure.lang.IFn
  (invoke [this ctx]
    (collect! this false)
    (try
      (if batch
        (execute batch ctx #(collect! this %))
        (let [value (invoke-body op ctx)]
          ;; Defer the batch and its collector until a follower arrives.
          (collect! this false)
          (if batch
            (execute-from batch ctx #(collect! this %) 1
                          (doto (FastList. (.size batch)) (.add value)))
            (inl/array value))))
      (finally (set! sealed? true)))))

(defn committed
  "Attach an explicit, once-only confirmation after physical commit. Native
  groups share this result."
  [value confirm]
  (Committed. value (delay (confirm))))

(defn await-commit
  [value]
  (if (instance? Committed value)
    (let [^Committed committed value
          value                (await-commit (.-value committed))]
      @(.-confirmation committed)
      value)
    value))

(defn create
  "Create one bounded-batch admission queue for a store and execution path."
  [limit]
  (Group. (ReentrantLock. true) (ConcurrentLinkedQueue.) (max 1 (long limit))
          (AtomicBoolean. false)))

(defn- complete!
  [^FastList requests results error]
  (let [confirmation (when (instance? Committed results)
                       (.-confirmation ^Committed results))
        results      (if confirmation (.-value ^Committed results) results)]
    (dotimes [idx (.size requests)]
      (let [^Request request (.get requests idx)]
        (vreset! (.-result request)
                 (if error [false error]
                     [true (aget ^objects results idx) confirmation]))))))

(defn- notify-ready!
  "Publish readiness only after the producing collector has released its lock."
  [^FastList requests]
  (when requests
    (dotimes [idx (.size requests)]
      (let [^Request request (.get requests idx)]
        (when-let [ready (.-ready request)] (.release ^Semaphore ready))))))

(declare run!)

(defn- isolate-failure!
  [run-transaction ^FastList requests t]
  (let [body? (::body-failure (ex-data t))]
    (if (and body?
             requests
             (> (.size requests) 1))
      ;; The containing transaction has aborted. Retry each request alone
      ;; without collecting new arrivals into the isolated transactions.
      (dotimes [idx (.size requests)]
        (run! run-transaction (doto (FastList. 1) (.add (.get requests idx)))
              nil))
      (let [error (if body? (ex-cause t) t)]
        (if requests
          (complete! requests nil error)
          (throw error))))))

(defn- run!
  [run-transaction ^FastList requests group]
  (try
    (let [sealed?  (volatile! false)
          observer (volatile! nil)
          collect  (fn [seal?]
                     (when-not @sealed?
                       (when seal? (vreset! sealed? true))
                       ;; Sealing fixes the requests already inspected by a
                       ;; specialized runner; it must not append more work.
                       (when (and (not seal?)
                                  group)
                         (let [^Group group                 group
                               ^ConcurrentLinkedQueue queue (.-queue group)]
                           (loop []
                             (when (< (.size requests) (.-limit group))
                               (when-let [request (.poll queue)]
                                 (.add requests request)
                                 (recur)))))))
                     (when-let [f @observer] (f (.size requests))))
          execute  (Execution. requests observer collect sealed?)]
      (complete! requests (run-transaction execute) nil))
    (catch Throwable t
      (isolate-failure! run-transaction requests t))))

(defn- handoff!
  [^Group group]
  ;; The outgoing leader still owns group.lock. Keep selecting a successor
  ;; atomic with queue admission. The caller signals the selected successor
  ;; only after unlocking; handoff itself never wakes it.
  (let [^ConcurrentLinkedQueue queue (.-queue group)
        ^AtomicBoolean active        (.-active group)]
    (loop []
      (if-let [^Request request (.peek queue)]
        (do (vreset! (.-leadership request) true)
            request)
        (do
          (.set active false)
          (when (and (not (.isEmpty queue))
                     (.compareAndSet active false true))
            (recur)))))))

(defn- release-leadership!
  [^Group group]
  (let [successor (try (handoff! group)
                       (finally (.unlock ^ReentrantLock (.-lock group))))]
    (when successor (.release ^Semaphore (.-ready ^Request successor)))))

(defn- lead!
  [^Group group run-transaction result]
  (let [^ConcurrentLinkedQueue queue (.-queue group)
        ^ReentrantLock lock          (.-lock group)
        completed                    (volatile! nil)]
    (.lock lock)
    (try
      ;; Another leader may already have completed this request. We still
      ;; owe leadership handoff even when there is nothing left to run.
      (while (not @result)
        (let [requests (doto (FastList.) (.add (.poll queue)))]
          (vreset! completed requests)
          (run! run-transaction requests group)
          ;; An enqueue/CAS race can elect a leader behind an older request.
          ;; Publish each finished prefix outside the lock while retaining
          ;; leadership until this caller's own request has completed.
          (when-not @result
            (.unlock lock)
            (try
              (notify-ready! requests)
              (finally
                (vreset! completed nil)
                (.lock lock))))))
      (finally
        (try (release-leadership! group)
             (finally (notify-ready! @completed)))))))

(defn- collect-idle-batch!
  [^Group group ^long delay-nanos]
  (let [started      (System/nanoTime)
        interrupted? (volatile! (Thread/interrupted))]
    (try
      (loop []
        (let [remaining (- delay-nanos (- (System/nanoTime) started))]
          (when (and (pos? remaining)
                     (< (.size ^ConcurrentLinkedQueue (.-queue group))
                        (.-limit group)))
            ;; Keep the native writer free while collecting an idle burst.
            ;; Poll briefly so a full batch need not wait for the deadline.
            (LockSupport/parkNanos (min remaining 50000))
            (when (Thread/interrupted) (vreset! interrupted? true))
            (recur))))
      (finally
        (when @interrupted? (.interrupt (Thread/currentThread)))))))

(defn- result!
  [result]
  (let [[ok? value completion] @result]
    (if ok?
      (do (when completion @completion) (await-commit value))
      (throw ^Throwable value))))

(defn- single-result!
  [result]
  (let [confirmation (when (instance? Committed result)
                       (.-confirmation ^Committed result))
        values       (if confirmation (.-value ^Committed result) result)]
    (when confirmation @confirmation)
    (await-commit (aget ^objects values 0))))

(defn- lead-single!
  [^Group group run-transaction op]
  (let [execution           (SingleExecution. op group nil nil nil false)
        ^ReentrantLock lock (.-lock group)]
    (.lock lock)
    (let [result
          (try
            (let [result (run-transaction execution)]
              (when-let [batch (current-requests execution)]
                (complete! batch result nil))
              result)
            (catch Throwable t
              (isolate-failure! run-transaction (current-requests execution) t))
            (finally
              (try (release-leadership! group)
                   (finally
                     (notify-ready! (current-requests execution))))))]
      (if-let [initial (initial-request execution)]
        (result! (.-result ^Request initial))
        (single-result! result)))))

(defn- submit-queued!
  [^Group group run-transaction op leader? delay-nanos]
  (let [result  (volatile! nil)
        ready   (Semaphore. 0)
        request (Request. op result ready (volatile! false))]
    (.add ^ConcurrentLinkedQueue (.-queue group) request)
    ;; A leader can finish between the admission check and publication.
    ;; Recheck after enqueue so a request can never wait on an idle group.
    (if (or leader? (.compareAndSet ^AtomicBoolean (.-active group) false true))
      (do
        (when (pos? (long delay-nanos))
          (collect-idle-batch! group (long delay-nanos)))
        (lead! group run-transaction result))
      (do
        ;; Interruption cannot cancel a published write. Preserve the flag.
        (.acquireUninterruptibly ready)
        (when @(.-leadership request)
          (lead! group run-transaction result))))
    (result! result)))

(defn submit-adaptive!
  "Admit a write, collecting an idle window only for its elected leader.
  When a foreign leader may run the request, call queued-pair on the
  submitting thread before publication to capture [run-transaction op].
  A nil queued-pair means the original pair is safe on any thread."
  [^Group group run-transaction op queued-pair delay-nanos]
  (let [^AtomicBoolean active (.-active group)
        window?               (and (pos? (long delay-nanos))
                                   (> (.-limit group) 1))]
    (cond
      (and (not window?)
           (not (.isLocked ^ReentrantLock (.-lock group)))
           (.isEmpty ^ConcurrentLinkedQueue (.-queue group))
           (.compareAndSet active false true))
      (lead-single! group run-transaction op)

      ;; Claim queued leadership before publishing to start an idle window
      ;; or avoid capturing cross-thread context when the group just drained.
      (and (or window? queued-pair)
           (.compareAndSet active false true))
      (submit-queued! group run-transaction op true (if window? delay-nanos 0))

      queued-pair
      (let [[runner body] (queued-pair)]
        (submit-queued! group runner body false 0))

      :else
      (submit-queued! group run-transaction op false 0))))

(defn submit!
  "Batch a thread-independent operation under the backend's commit policy.
  run-transaction invokes its argument with the private writing context and
  owns commit and state publication."
  ([group run-transaction op]
   (submit! group run-transaction op 0))
  ([group run-transaction op delay-nanos]
   (submit-adaptive! group run-transaction op nil delay-nanos)))
