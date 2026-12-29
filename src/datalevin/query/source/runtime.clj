(ns ^:no-doc datalevin.query.source.runtime
  "Query-scoped ownership and redacted calls across the trusted source
  boundary."
  (:require
   [datalevin.query.source :as source]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.value :as value]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.utl QueryKey QueryKey$Budget QueryKey$Workspace]
   [java.util UUID]
   [java.util.concurrent.atomic AtomicReference]))

(def ^:dynamic *runtime* nil)
(def ^:dynamic ^:private *context-control* nil)
(def ^:dynamic ^:private *workspace-cleanups* {})

(def categories
  #{:query-source/version :query-source/unsupported :query-source/invalid
    :query-source/unauthorized :query-source/stale-definition
    :query-source/snapshot-lost
    :query-source/limit :query-source/cancelled :query-source/provider
    :query-source/incomplete :query-source/arithmetic :query/timeout})

(def ^:private phases
  #{:descriptor :inputs :clauses :projection :window :execution-mode :context
    :types :native-view :native-type :native-value :equality :acquisition
    :session
    :planning :open :fetch :batch :values :reserve :execution :metrics :close
    :syntax :explain})

(defn redacted-error [runtime phase error]
  ;; Only errors redacted by this invocation may retain diagnostic context.
  ;; Provider ex-data can contain arbitrary values even under structural keys.
  (if (contains? @(:redacted-errors runtime) error)
    error
    (let [data (ex-data error)
          error
          (ex-info "Query-source operation failed"
             (merge {:error (cond (instance? InterruptedException error)
                              :query-source/cancelled
                                  ;; Native arithmetic, such as a checked
                                  ;; aggregate overflow, is not a provider
                                  ;; failure.
                                  (instance? ArithmeticException error)
                                  :query-source/arithmetic
                                  (categories (:error data)) (:error data)
                                  :else :query-source/provider)
                     :phase (if (phases phase) phase :execution)
                     :query-id (:query-id runtime)}
                    (:location runtime)
                    (when (= :query/timeout (:error data))
                      (cond-> {:type :query/timeout}
                        (= :statement-timeout (:limit data))
                        (assoc :limit :statement-timeout)))
                    (when (= :closed (:state data)) {:state :closed})
                    (when (and (contains? control/default-limits
                                          (:category data))
                               (integer? (:maximum data))
                               (integer? (:attempted data)))
                      (select-keys data [:category :maximum :attempted]))))]
      (swap! (:redacted-errors runtime) conj error)
      error)))

(defn active-error
  "Prefer a control failure over a new untrusted input/callback exception.
  Already redacted primary failures retain their original context."
  [runtime error]
  (if (contains? @(:redacted-errors runtime) error) error
      (try (source/check-active! (:control runtime)) error
           (catch Throwable active active))))

(declare charge-copy!)

(defn diagnostic-copy!
  "Own a public identifier without retaining provider annotations or backing."
  [runtime identifier]
  (charge-copy! runtime identifier)
  (value/diagnostic-copy identifier #(source/check-active! (:control runtime))))

(defn with-context
  "Locate failures using core query/plan context, never provider exception
  data."
  [runtime location f]
  (when (and (contains? location :region-id)
             (not (and (integer? (:region-id location))
                       (<= 0 (:region-id location) Long/MAX_VALUE))))
    (value/fail! :query-source/invalid :planning))
  (let [location (into {} (map (fn [[k v]]
                                [k (cond (= :clause-ids k) (with-meta v nil)
                                         (symbol? v) (with-meta v nil)
                                         (coll? v) (diagnostic-copy! runtime v)
                                         :else v)]))
                       (select-keys location [:source-symbol :region-id
                                              :clause-ids :alternative-id]))
        runtime  (update runtime :location merge location)]
    (try (f runtime)
         (catch Throwable e
           (throw (redacted-error runtime (or (:phase (ex-data e)) :execution)
                                  e))))))

(defn invoke [runtime phase f]
  (let [result (try
                 (source/check-active! (:control runtime))
                 (try (f)
                      (catch Throwable e
                        (source/check-active! (:control runtime))
                        (throw e)))
                 (catch Throwable e
                   (throw (redacted-error runtime phase e))))]
    ;; A provider may successfully return a resource just as its deadline fires.
    ;; Callers first attach ownership, then check active before the next
    ;; operation.
    result))

(declare with-runtime-context)

(deftype Cleanup [^AtomicReference action]
  clojure.lang.IFn
  (invoke [_]
    ;; Taking ownership clears both the resource callback and its runtime
    ;; context, even when close throws or reenters its own close function.
    (when-let [[runtime close] (.getAndSet action nil)]
      (try (if (identical? (:control runtime) *context-control*)
             (binding [*runtime* runtime] (close))
             (with-runtime-context runtime (fn [_] (close))))
           (catch Throwable e
             (throw (redacted-error runtime :close e)))))))

(defn own!
  "Attach one resource and return its idempotent close function. Completed
  cleanup entries release their captured resource and runtime references."
  [runtime close]
  (let [cleanup (Cleanup. (AtomicReference. [runtime close]))]
    (swap! (get *workspace-cleanups* (:cleanup runtime) (:cleanup runtime)) conj
           cleanup)
    (fn [] (cleanup))))

(defn retain!
  "Attach an existing reservation to this runtime and return its cleanup."
  [runtime token]
  (own! runtime #(control/release! token)))

(defn retain-bytes!
  "Reserve retained bytes until runtime cleanup or explicit release."
  [runtime bytes]
  (retain! runtime (control/reserve! (:control runtime)
                                     {:retained-bytes bytes})))

(defn reserve-container!
  "Reserve a sized container before allocation. Return a token for the
  caller to release. Reject counts beyond Java list capacity and exact
  byte estimates beyond the ledger's range as quota failures."
  [runtime ^long rows bytes]
  (let [ctl (:control runtime)]
    (when (or (> rows Integer/MAX_VALUE)
              (not (value/at-most? bytes Long/MAX_VALUE)))
      (control/check-active! ctl)
      (value/fail! :query-source/limit :reserve
                   {:category  :retained-bytes
                    :maximum   (:retained-bytes (control/limits ctl))
                    :attempted (value/add-charge
                                 (:retained-bytes (control/usage ctl)) bytes)}))
    (control/reserve! ctl {:retained-bytes bytes})))

(defn retain-rows!
  "Reserve a batch of row containers and return its early release function."
  [runtime ^long rows ^long width]
  (when (or (neg? rows) (neg? width))
    (value/fail! :query-source/invalid :reserve))
  (retain! runtime
           (reserve-container! runtime rows (value/rows-charge rows width))))

(defn retain-indexed-rows!
  "Reserve a relation with an index over its rows until release or cleanup."
  [runtime ^long rows ^long width]
  (when (or (neg? rows) (neg? width))
    (value/fail! :query-source/invalid :reserve))
  (let [bytes (value/relation-charge rows width
                                     (value/indexed-row-charge width))]
    (retain! runtime (reserve-container! runtime rows bytes))))

(defn retain-plan!
  "Reserve a distributed plan and its clauses until release or cleanup."
  [runtime ^long clauses]
  (when (neg? clauses)
    (value/fail! :query-source/invalid :reserve))
  (let [bytes (value/add-charge 8192 (value/multiply-charge 2048 clauses))]
    (retain! runtime (reserve-container! runtime 0 bytes))))

(defn same-query?
  "Child runtimes share the query ID and the same control object."
  [runtime owner]
  (and (identical? (:control runtime) (:control owner))
       (= (:query-id runtime) (:query-id owner))))

(defn with-workspace
  "Run synchronous work with an isolated cleanup stack on the same control.
  Consume or copy borrowed results before returning. Completed workspaces do
  not leave one cleanup entry per iteration in the parent invocation. Optional
  owners are captured operator runtimes whose new resources belong here."
  ([runtime f] (with-workspace runtime [] f))
  ([runtime owners f]
    (let [_       (source/check-active! (:control runtime))
          _
          (when-not (and (vector? owners)
                         (every? #(same-query? runtime %) owners))
            (value/fail! :query-source/invalid :execution))
          token   (source/reserve! (:control runtime)
                                   {:retained-bytes (+ 1024
                                                       (* 128 (count owners)))})
          workspace
          (assoc runtime :cleanup (atom []))
          primary (volatile! nil)]
      (binding [*runtime*            workspace
                *workspace-cleanups* (reduce (fn [targets owner]
                                               (assoc targets (:cleanup owner)
                                                      (:cleanup workspace)))
                                             (assoc *workspace-cleanups*
                                                    (:cleanup runtime)
                                                    (:cleanup workspace))
                                             owners)]
        (try
          (invoke workspace :execution #(f workspace))
          (catch Throwable e (vreset! primary e) (throw e))
          (finally
            (let [failure (volatile! nil)]
              (doseq [close (reverse @(:cleanup workspace))]
                (try (close)
                     (catch Throwable e
                       (let [error (redacted-error workspace :close e)]
                         (if-let [original (or @primary @failure)]
                           (.addSuppressed ^Throwable original error)
                           (vreset! failure error))))))
              (reset! (:cleanup workspace) [])
              (source/release! token)
              (when-let [error @failure]
                ;; A deadline first observed during cleanup precedes a close
                ;; failure, just as it does at the outer invocation boundary.
                (let [cancelled (try (source/check-active! (:control workspace))
                                  nil
                                     (catch Throwable e
                                       (redacted-error workspace :execution
                                                       e)))]
                  (throw (if cancelled (doto ^Throwable cancelled
                                         (.addSuppressed error))
                           error)))))))))))

(defn- charge-value! [runtime x size! overhead multiplier result?]
  (let [control      (:control runtime)
        limits       (control/limits control)
        bytes        (volatile! overhead)
        check-limit! (fn [usage category charge]
                       (let [maximum (long (get limits category))
                             used    (long (get usage category))]
                         (when-not (value/at-most? charge (- maximum used))
                           (value/fail! :query-source/limit :reserve
                                        {:category category :maximum maximum
                                         :attempted (value/add-charge
                                                      used charge)}))))
        check!
        (fn []
          (source/check-active! control)
          ;; Custom size hooks and other owners can reserve during the
          ;; walk. Check current headroom before visiting another value.
          (let [usage  (control/usage control)
                charge @bytes]
            (check-limit! usage :retained-bytes charge)
            (when result? (check-limit! usage :result-bytes charge))))
        observe!     (fn [increment]
                       (when-not (zero? (long increment))
                         (vreset! bytes (value/add-charge (long @bytes)
                                          (if (= 1 multiplier) increment
                                            (value/multiply-charge
                                              multiplier increment)))))
                       (check!))]
    ;; Fixed overhead and row limits can reject without visiting any values.
    (check!)
    (when result? (check-limit! (control/usage control) :result-rows 1))
    (size! x observe!)
    ;; Preflight does not mutate the shared ledger. A provider or nested query
    ;; can reserve concurrently; the final atomic reservation checks it again.
    (source/reserve! control (cond-> {:retained-bytes @bytes}
                              result? (assoc :result-rows 1 :result-bytes
                                             @bytes)))))

(defn charge!
  "Check size/cancellation incrementally, then reserve retained values,
  backing storage, and ledger/container overhead. Explicit overhead/multiplier
  account for row maps and blocking operators without an unbounded sizing walk."
  ([runtime x] (charge! runtime x 256 1))
  ([runtime x overhead multiplier]
   (charge-value! runtime x value/value-charge overhead multiplier false)))

(defn charge-metadata!
  "Validate and reserve an immutable envelope before structural validation.
  The caller releases transient envelopes once it no longer retains them."
  ([runtime x phase] (charge-metadata! runtime x phase 256))
  ([runtime x phase overhead]
   (charge-value! runtime x #(value/metadata-charge %1 phase %2) overhead 1
                  false)))

(defn charge-batch-columns!
  "Admit returned column metadata and report its batch byte count. A custom
  value can have a separate transport charge, in which case the batch sizer
  must use its ordinary value walk."
  [runtime columns]
  (let [custom? (volatile! false)
        size    (volatile! nil)
        token   (charge-value! runtime columns
                  (fn [x observe!]
                    (vreset! size (value/metadata-charge x :batch observe!
                                    #(when (value/custom-value? %)
                                      (vreset! custom? true)))))
                  256 1 false)]
    [token (when-not @custom? @size)]))

(def ^:private copy-overhead 256)

(defn charge-copy!
  "Reserve before owned-copy, which detaches vector views from their parents.
  The overhead defaults to 256 bytes."
  ([runtime x] (charge-copy! runtime x copy-overhead))
  ([runtime x overhead]
   (charge-value! runtime x value/copy-charge overhead 1 false)))

(defn retain-copy!
  "Keep the reservation for an owned copy until runtime cleanup."
  [runtime x]
  (retain! runtime (charge-copy! runtime x)))

(defn row-charger
  "Accumulate retained bytes for a synchronous row builder. Call with fixed
  bytes and optionally a value to charge as an owned copy. Call without
  arguments before handing off the rows to reserve the final chunk.
  Discard the builder and charger together on failure."
  [runtime]
  (let [ctl      (:control runtime)
        maximum  (long (:retained-bytes (control/limits ctl)))
        pending  (long-array 1)
        flush!   (fn []
                   (let [n (aget pending 0)]
                     (when (pos? n)
                       (retain-bytes! runtime n)
                       (aset pending 0 0))))
        add!
        (fn [bytes]
          ;; A custom size hook can change usage while sizing a copy.
          ;; Compare before adding to preserve exact overflow diagnostics.
          (let [used (long (:retained-bytes (control/usage ctl)))
                held (aget pending 0)]
            (when-not (value/at-most? bytes (- maximum held used))
              (control/check-active! ctl)
              (value/fail! :query-source/limit :reserve
                           {:category  :retained-bytes
                            :maximum   maximum
                            :attempted (value/add-charge
                                         used (value/add-charge held bytes))}))
            (aset pending 0 (+ held (long bytes)))))
        fixed!   (fn [bytes]
                   (when-not (value/nonnegative-long? bytes)
                     (value/fail! :query-source/invalid :reserve))
                   (when (pos? (long bytes)) (add! bytes)))
        observe! (fn [bytes]
                   (control/check-active! ctl)
                   (when-not (zero? (long bytes)) (add! bytes)))
        finish!  #(when (>= (aget pending 0) 65536) (flush!))]
    (fn
      ([] (flush!))
      ([bytes] (fixed! bytes) (finish!))
      ([bytes x]
       (fixed! bytes)
       (add! copy-overhead)
       (value/copy-charge x observe!)
       (finish!)))))

(defn charge-result!
  "Check all output limits while sizing, then atomically reserve one result row
  and its retained/result bytes. A quota overflow is never a semantic limit.
  In an :intermediate? runtime, whose rows feed another query rather than
  the caller, only retained bytes are charged."
  [runtime row]
  (charge-value! runtime row value/value-charge 256 1
                 (not (:intermediate? runtime))))

(defn chunked-charger
  "Charge many retained values with the checks of charge-copy! and
  charge-result!, reserving them as one token per chunk instead of one per
  value. (charge! x) charges an owned copy of x. (charge! x true) charges a
  result row and the owned copy it holds, both from one measurement of that
  copy, then returns the copy: retained bytes twice and result bytes once.
  When owned-copy returns the row itself, the row is already owned and the
  copy's retained charge is dropped before it is reserved. (charge!)
  reserves what is pending. Each token goes to retain!. Each value
  is checked against the live ledger plus the pending charges before it, so
  limits and cancellation fail on the same value; the chunk's reservation is
  atomic and checks the ledger again. Reserve pending charges before values
  outlive the caller."
  [runtime retain!]
  (let [control      (:control runtime)
        limits       (control/limits control)
        usage        (volatile! nil)
        retained     (volatile! 0)
        rows         (volatile! 0)
        result-bytes (volatile! 0)
        charges      (long-array 1)
        ;; Rows of an :intermediate? runtime feed another query: they are
        ;; copied and retained like results but not counted as results.
        final?       (not (:intermediate? runtime))
        maxima       {:retained-bytes (long (:retained-bytes limits))
                      :result-bytes   (long (:result-bytes limits))
                      :result-rows    (long (:result-rows limits))}
        check-limit! (fn [category charge]
                       (let [m    (long (maxima category))
                             used (long (get @usage category))]
                         (when-not (value/at-most? charge (- m used))
                           (value/fail! :query-source/limit :reserve
                                        {:category category :maximum m
                                         :attempted (value/add-charge
                                                      used charge)}))))
        flush!       (fn []
                       (let [r @retained n @rows b @result-bytes]
                         (vreset! retained 0)
                         (vreset! rows 0)
                         (vreset! result-bytes 0)
                         (aset charges 0 0)
                         (when-not (and (= 0 r) (= 0 n))
                           (retain! (source/reserve!
                                      control
                                      (cond-> {:retained-bytes r}
                                        (pos? (long n))
                                        (assoc :result-rows n
                                               :result-bytes b)))))
                         (vreset! usage (control/usage control))))]
    (fn charge!
      ([] (flush!) nil)
      ([x] (charge! x false))
      ([x result?]
       (let [base     @retained
             base-out @result-bytes
             bytes    (volatile! copy-overhead)
             ;; A result row is retained twice: as a result and as a copy.
             held     #(if result? (value/multiply-charge 2 @bytes) @bytes)
             ;; The same live checks as charge-value!, with the pending
             ;; charges added: size hooks may reserve during the walk.
             check!   (fn []
                        (source/check-active! control)
                        (vreset! usage (control/usage control))
                        (check-limit! :retained-bytes
                                      (value/add-charge base (held)))
                        (when (and result? final?)
                          (check-limit! :result-bytes
                                        (value/add-charge base-out @bytes))))
             ;; A zero increment adds no bytes. A size hook that reserves
             ;; is charged next, and that nonzero increment rereads the
             ;; ledger before any child is visited.
             observe! (fn [increment]
                        (if (zero? (long increment))
                          (source/check-active! control)
                          (do (vreset! bytes (value/add-charge (long @bytes)
                                                               increment))
                              (check!))))]
         (check!)
         (when (and result? final?)
           (check-limit! :result-rows (value/add-charge @rows 1)))
         (value/copy-charge x observe!)
         (let [copy (when result?
                      (value/owned-copy x #(source/check-active! control)))]
           ;; Limits were checked for both charges before copying.
           (vreset! retained (value/add-charge @retained
                                               (if (identical? copy x)
                                                 @bytes
                                                 (held))))
           (when (and result? final?)
             (vreset! rows (value/add-charge @rows 1))
             (vreset! result-bytes (value/add-charge @result-bytes @bytes)))
           (let [n (inc (aget charges 0))]
             (aset charges 0 n)
             (when (or (<= 1024 n)
                       (not (value/at-most? @retained 1048576)))
               (flush!)))
           copy))))))

(defn with-runtime-context
  "Bind an already owned runtime and its shared query-key budget. Nested query
  invocations inherit this control's limits and deadline. Restore the previous
  thread budget on every exit; the caller retains cleanup ownership."
  [runtime f]
  (let [ctl       (:control runtime)
        remaining (control/remaining-time-ms ctl)
        deadline  (timeout/min-millis (:deadline runtime)
                                      (timeout/effective-deadline remaining))
        runtime   (assoc runtime :deadline deadline)
        previous  (QueryKey/setBudget
                    (reify QueryKey$Budget
                      (check [_] (source/check-active! ctl))
                      (reserve [_ bytes]
                        (let [token (source/reserve! ctl
                                                     {:retained-bytes bytes})]
                          (reify QueryKey$Workspace
                            (close [_] (source/release! token)))))))]
    (binding [*runtime*          runtime
              *context-control*  ctl
              timeout/*deadline* deadline]
      (try (f runtime) (finally (QueryKey/setBudget previous))))))

(defn with-runtime [options f]
  (let [control (control/create (assoc options :parent (:control *runtime*)))
        runtime {:control control :query-id (UUID/randomUUID) :cleanup (atom [])
                 :redacted-errors (atom #{})}
        primary (atom nil)]
    (binding [*runtime* runtime]
      (try
        (let [result (with-runtime-context runtime f)]
          (source/check-active! control)
          result)
        (catch Throwable e
          (let [e     (active-error runtime e)
                error (redacted-error runtime (or (:phase (ex-data e))
                                                  :execution) e)]
            (reset! primary error)
            (control/cancel! control (control/reason (ex-data error)))
            (throw error)))
        (finally
          (let [cleanup-error (atom nil)]
            (doseq [close (reverse @(:cleanup runtime))]
              (try (close)
                   (catch Throwable e
                     (let [error (redacted-error runtime :close e)]
                       (if-let [original (or @primary @cleanup-error)]
                         (.addSuppressed ^Throwable original error)
                         (let [^Throwable cancelled
                               (try (source/check-active! control) nil
                                    (catch Throwable e
                                      (redacted-error runtime
                                        (or (:phase (ex-data e)) :execution)
                                                      e)))
                               error (if cancelled
                                       (doto cancelled (.addSuppressed error))
                                       error)]
                           ;; Cancellation can first become visible during
                           ;; cleanup. Its category still precedes cleanup
                           ;; errors.
                           (reset! cleanup-error error)
                           (control/cancel!
                             control (control/reason (ex-data error)))))))))
            (reset! (:cleanup runtime) [])
            (if (or @primary @cleanup-error)
              (control/close! control)
              (try (control/complete! control)
                   (catch Throwable e
                     (reset! cleanup-error
                             (redacted-error runtime (or (:phase (ex-data e))
                                                         :execution) e)))))
            (when @cleanup-error (throw @cleanup-error))))))))
