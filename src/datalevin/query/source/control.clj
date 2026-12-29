;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.control
  "Invocation-owned controls, cancellation deadlines, and shared resource
  ledger."
  (:require
   [datalevin.query.source.value :as value :refer [fail!]]
   [datalevin.util :as u])
  (:import
   [java.math BigInteger]
   [java.util.concurrent CompletableFuture ScheduledThreadPoolExecutor
    TimeUnit ScheduledFuture]
   [java.util.concurrent.atomic AtomicBoolean]))

(def default-limits
  {:batch-rows          4096
   :batch-bytes         1048576
   ;; Providers declare their own per-open maxima. These bound one batch of
   ;; keys, which a relational fragment can send as one statement.
   :binding-rows        8192
   :binding-bytes       16777216
   :in-flight-batches   2
   :retained-bytes      1073741824
   :spill-bytes         1073741824
   :result-rows         1000000
   :result-bytes        67108864
   :external-requests   1024
   :concurrent-requests 4})

(def ledger-keys
  (disj (set (keys default-limits))
        :batch-rows :batch-bytes :binding-rows :binding-bytes))

;; `stopped` is shared by a control tree, like `state`, and is set once the tree
;; is cancelled or its root closed, so an active check reads one flag. Closing
;; a control closes its registered children, so its own `closed` flag also
;; covers its ancestors.
(deftype Control [limits deadline state timer parent closed children
                  ^AtomicBoolean stopped])
(deftype Registration [control callback])
(deftype Reservation [control charges status])

(defonce ^:private scheduler
  (delay
    (doto (ScheduledThreadPoolExecutor.
            1 (u/daemon-thread-factory "datalevin-source-deadline"))
      (.setRemoveOnCancelPolicy true))))

(declare cancel! check-active!)

(defn- remaining-nanos
  ^BigInteger [deadline]
  (.max BigInteger/ZERO
        (.subtract (biginteger deadline) (biginteger (System/nanoTime)))))

(defn- capped-long
  ^long [^BigInteger n]
  (.longValue (.min (biginteger Long/MAX_VALUE) n)))

(defn create
  ([] (create {}))
  ([{:keys [limits timeout-ms parent]}]
   (when parent (check-active! parent))
   (when-not (and
               (or (nil? limits) (map? limits))
               (every?
                 (set (keys default-limits))
                 (keys limits))
               (every?
                 (fn [[k v]]
                   (and (integer? v)
                        (<= 0 v Long/MAX_VALUE)
                        (or (not (#{:batch-rows :batch-bytes :binding-rows
                                    :binding-bytes :in-flight-batches
                                    :concurrent-requests}
                                   k))
                            (pos? (long v))))) limits)
               (or (nil? timeout-ms)
                   (and (integer? timeout-ms)
                        (<= 0 timeout-ms Long/MAX_VALUE))))
     (fail! :query-source/invalid :context))
   (let [local-deadline (when timeout-ms
                          (.add (biginteger (System/nanoTime))
                                (.multiply (biginteger timeout-ms)
                                           (biginteger 1000000))))
         ;; Normal deadlines fit in a long. Preserve exact arithmetic for huge
         ;; timeouts, without allocating BigInteger comparisons at every value.
         local-deadline (if (and local-deadline
                                 (<= (.bitLength ^BigInteger local-deadline)
                                     63))
                          (.longValue ^BigInteger local-deadline)
                          local-deadline)
         deadlines      (keep identity
                              [local-deadline (when parent
                                                (.-deadline ^Control parent))])
         control
         (Control.
           (if parent
             (merge-with min (.-limits ^Control parent) limits)
             (merge default-limits limits))
           (when (seq deadlines) (apply min deadlines))
           (if parent
             (.-state ^Control parent)
             (atom {:usage         (zipmap ledger-keys (repeat 0))
                    :registrations #{} :reservations #{}}))
           (atom nil) parent (atom false) (atom #{})
           (if parent (.-stopped ^Control parent) (AtomicBoolean. false)))]
     ;; Register the child and its timer atomically with parent closure. A child
     ;; that loses this race must never leave a scheduled task or reservation.
     (locking (.-state control)
       (when parent (check-active! parent))
       (when-let [deadline (.-deadline control)]
         (reset! (.-timer control)
                 (.schedule ^ScheduledThreadPoolExecutor @scheduler
                            ^Runnable #(cancel! control {:error :query/timeout
                                                         :phase :execution})
                            (capped-long (remaining-nanos deadline))
                            TimeUnit/NANOSECONDS)))
       (when parent (swap! (.-children ^Control parent) conj control)))
     control)))

(defn limits [^Control control] (.-limits control))

(defn usage [^Control control] (:usage @(.-state control)))

(defn cancelled? [^Control control] (boolean (:reason @(.-state control))))

(defn remaining-time-ms
  [^Control control]
  (when-let [deadline (.-deadline control)]
    (capped-long (.divide (remaining-nanos deadline) (biginteger 1000000)))))

(defn- dispatch!
  [^Registration registration reason]
  (CompletableFuture/runAsync
    ^Runnable (fn [] (try ((.-callback registration) reason)
                         (catch Throwable _ nil)))))

(defn- closed?
  [^Control control]
  (or @(.-closed control)
      (when-let [parent (.-parent control)] (closed? parent))))

(defn reason
  "The cancellation reason for a failure's redacted ex-data: its error and
  phase, and a limit's category, maximum and attempted size."
  [data]
  (select-keys data [:error :phase :category :maximum :attempted]))

(defn cancel!
  [^Control control cause]
  (let [state  (.-state control)
        reason (reason cause)
        registrations
        (locking state
          (when-not (or (:reason @state)
                        (:closed? @state)
                        @(.-closed control))
            (let [registrations (:registrations @state)]
              (swap! state assoc :reason reason :registrations #{})
              (.set ^AtomicBoolean (.-stopped control) true)
              (.notifyAll ^Object state)
              registrations)))]
    (doseq [registration registrations] (dispatch! registration reason)))
  nil)

(defn- inactive!
  [^Control control]
  (let [state (.-state control)]
    (when (or (:closed? @state) (closed? control))
      (fail! :query-source/invalid :context {:state :closed}))
    (when-let [reason (:reason @state)]
      (fail! (:error reason) (:phase reason)
             (dissoc reason :error :phase)))))

(defn check-active!
  [^Control control]
  ;; Hot path: one shared flag and this control's own closed flag.
  (when (or (.get ^AtomicBoolean (.-stopped control))
            (.deref ^clojure.lang.Atom (.-closed control)))
    (inactive! control))
  (when (u/interrupted?)
    (cancel! control {:error :query-source/cancelled :phase :execution})
    (inactive! control))
  (let [deadline (.-deadline control)]
    (when (and (some? deadline)
               (if (instance? Long deadline)
                 (<= (long deadline) (System/nanoTime))
                 (value/at-most? deadline (System/nanoTime))))
      (cancel! control {:error :query/timeout :phase :execution})
      (inactive! control)))
  nil)

(defn register-cancel!
  [^Control control callback]
  (when-not (fn? callback) (fail! :query-source/invalid :context))
  (let [state        (.-state control)
        registration (Registration. control callback)
        reason
        (locking state
          (when (or (:closed? @state) (closed? control))
            (fail! :query-source/invalid :context {:state :closed}))
          (if-let [reason (:reason @state)] reason
                  (do (swap! state update :registrations conj registration)
                      nil)))]
    (when reason (dispatch! registration reason))
    registration))

(defn unregister-cancel!
  [^Registration registration]
  (let [state (.-state ^Control (.-control registration))]
    (locking state (swap! state update :registrations disj registration)))
  nil)

(defn- valid-charge? [_ category amount]
  (if (and (ledger-keys category)
           (value/nonnegative-long? amount))
    true
    (reduced false)))

(defn- charged-usage
  [usage limits charges required?]
  ;; A child can have a tighter limit on a resource already held by its
  ;; parent. Check the whole shared ledger, including unchanged categories.
  (reduce-kv
    (fn [updated category used]
      (let [amount  (long (get charges category 0))
            maximum (long (get limits category))
            used    (long used)]
        (cond
          (> amount (- maximum used))
          (if required?
            (fail! :query-source/limit :reserve
                   {:category  category
                    :maximum   maximum
                    :attempted (+' used amount)})
            (reduced nil))

          (zero? amount) updated
          :else (assoc updated category (+ used amount)))))
    usage usage))

(defn- reserve* [^Control control charges required?]
  (when-not (and (map? charges)
                 (reduce-kv valid-charge? true charges))
    (fail! :query-source/invalid :reserve))
  (let [state (.-state control)]
    (locking state
      (check-active! control)
      (let [current @state
            usage   (charged-usage (:usage current) (.-limits control)
                                   charges required?)]
        (when usage
          (let [token (Reservation. control charges (atom :owned))]
            (reset! state (assoc current :usage usage
                                  :reservations (conj (:reservations current)
                                                      token)))
            token))))))

(defn try-reserve!
  "Reserve all charges atomically, returning nil only for insufficient quota.
  Invalid charges, cancellation, timeout and closed controls still throw."
  [control charges]
  (reserve* control charges false))

(defn reserve!
  "Reserve all charges atomically or throw with the failing limit."
  [control charges]
  (reserve* control charges true))

(defn release!
  [^Reservation token]
  (let [state (.-state ^Control (.-control token))]
    (locking state
      (when-not (= :released @(.-status token))
        (reset! (.-status token) :released)
        (swap! state
               (fn [s]
                 (-> s
                     (update :usage
                             #(merge-with - % (dissoc (.-charges token)
                                                      :external-requests)))
                     (update :reservations disj token))))
        (.notifyAll ^Object state))))
  nil)

(defmacro with-reservations
  "Bind a function that records and returns each reservation and a volatile
  holding the tokens in order. On normal return the body takes ownership,
  even for nil or false results. On failure release every recorded token
  and rethrow the original error."
  [[own! tokens] & body]
  `(let [~tokens (volatile! [])
         ~own!   (fn [token#]
                   (vswap! ~tokens conj token#)
                   token#)]
     (try
       ~@body
       (catch Throwable error#
         (doseq [token# @~tokens]
           (u/close-suppressing! error# #(release! token#)))
         (throw error#)))))

(defn accept!
  "Validate query ownership and transfer a live batch reservation exactly once."
  [^Control control token bytes]
  (let [state (.-state control)]
    (locking state
      (check-active! control)
      (when-not (and
                  (instance? Reservation token)
                  (identical? control (.-control ^Reservation token))
                  (= :owned @(.-status ^Reservation token))
                  (value/at-most?
                    bytes
                    (long (get (.-charges ^Reservation token)
                               :retained-bytes 0)))
                  (>= (long (get (.-charges ^Reservation token)
                                 :in-flight-batches 0))
                      1))
        (fail! :query-source/invalid :batch))
      (reset! (.-status ^Reservation token) :transferred)))
  nil)

(defn close!
  "Release this control and every descendant, including their deadline tasks."
  [^Control control]
  (let [state (.-state control)]
    (locking state
      (when-not @(.-closed control)
        (reset! (.-closed control) true)
        (when-let [timer @(.-timer control)]
          (.cancel ^ScheduledFuture timer false))
        (doseq [child @(.-children control)] (close! child))
        (doseq [^Reservation token (:reservations @state)
                :when              (or (nil? (.-parent control))
                                       (identical? control (.-control token)))]
          (release! token))
        (if-let [parent (.-parent control)]
          (do
            (swap! (.-children ^Control parent) disj control)
            (swap! state update :registrations
                   #(into #{}
                          (remove
                            (fn [^Registration r]
                              (identical? control (.-control r))))
                          %)))
          (do (swap! state assoc :closed? true :registrations #{})
              (.set ^AtomicBoolean (.-stopped control) true)))
        (.notifyAll ^Object state))))
  nil)

(defn complete!
  "Close a successful invocation atomically with its last cancellation check.
  A deadline/cancellation that wins the race fails the invocation; cleanup still
  releases its ledger and timers. Later cancellation cannot reopen completion."
  [^Control control]
  (locking (.-state control)
    (try (check-active! control)
         (finally (close! control)))))
