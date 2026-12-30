;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.cursor
  "Provider cursor execution and captured v2 access plans. Batches are
  borrowed only during delivery. A retaining operator must own its output."
  (:require
   [datalevin.inline :as inl]
   [datalevin.join :as join]
   [datalevin.parser]
   [datalevin.query.access :as access]
   [datalevin.query.source :as source]
   [datalevin.query.source.batch :as batch]
   [datalevin.query.source.binding :as binding]
   [datalevin.query.source.common :refer [retain-all!]]
   [datalevin.query.source.contract :refer [context-keys]]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.diagnostics :as diagnostics]
   [datalevin.query.source.permissions :as permissions]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :as value
    :refer [ensure! fail! nonnegative-long? unsupported!]]
   [datalevin.relation :as relation]
   [datalevin.util :as u])
  (:import
   [datalevin.utl QueryKey]
   [java.io Closeable]
   [java.util BitSet Iterator List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- matching-column? [column supplied]
  (when (and (value/plain-map? column)
             (= 3 (count column)))
    (let [{:keys [variable type nullable?]} column]
      (and variable
           type
           (some? nullable?)
           (= variable (:variable supplied))
           (= type (:type supplied))
           (= nullable? (:nullable? supplied))))))

(defn- matching-columns?
  "Compare the ordered layout, ignoring provider annotations on typed columns."
  [planned columns]
  (and (vector? planned)
       (vector? columns)
       (let [n (count planned)]
         (and (= n (count columns))
              (loop [i 0]
                (or (= i n)
                    (and (matching-column? (nth planned i) (nth columns i))
                         (recur (inc i)))))))))

(defn- captured!
  "Bind the selected plan to this invocation and construct its open request."
  [runtime group path dependent?]
  (control/check-active! (:control runtime))
  (let [{:keys [method options]}      path
        {:keys [request alternative]} (:capture options)
        context                       (:context group)]
    (ensure! (and (= :query-source method)
                  (identical? (:control runtime) (:control context))
                  (= (:query-id runtime) (:query-id context))
                  (= 2 (:spi-version context))
                  (identical? (:consumption options) (:consumption group))
                  (inl/implements-protocol? source/IQuerySourceSession
                                            (:session group))
                  (= context (select-keys request context-keys)))
             :open)
    (let [{:keys [source-symbol region-id scope-id alternative-id]}
          options
          descriptor (:source-descriptor request)]
      (ensure! (and (= source-symbol (:source-symbol request))
                    (= region-id (:region-id request))
                    (nonnegative-long? region-id)
                    (= scope-id (:scope-id request) (:scope-id alternative)
                       (get-in descriptor [:scope :id]))
                    (= alternative-id (:id alternative))
                    (some? (:plan alternative))
                    (= :all-bindings (:completion alternative)))
               :open)
      (let [entry (some #(when (= source-symbol (:symbol %)) %)
                        (:entries group))]
        (ensure! (and entry
                      (identical? descriptor (:descriptor entry))) :open))
      (ensure! (and (matching-columns? (:requires options)
                                       (:requires alternative))
                    (= dependent? (boolean (seq (:requires alternative))))
                    (matching-columns? (:columns options)
                                       (:columns alternative)))
               :open)
      {:alternative alternative
       :request (cond-> (assoc context
                               :alternative-id (:id alternative) :plan
                               (:plan alternative)
                               :source-symbol source-symbol
                               :definition-fingerprint
                               (:definition-fingerprint descriptor)
                               :scope-id scope-id :region-id region-id)
                  (contains? (:properties alternative) :consumption-group)
                  (assoc :consumption-group
                         (get-in alternative
                                 [:properties :consumption-group])))})))

(defn- fetch-batches!
  [runtime cursor trace alternative consume! done?]
  (let [ctl          (:control runtime)
        limits       (control/limits ctl)
        fetch        {:control   ctl
                      :max-rows  (:batch-rows limits)
                      :max-bytes (:batch-bytes limits)}
        next!        #(source/-next-batch! cursor fetch)
        ;; Fragments take bindings but return group keys. Only dependent
        ;; access alternatives require binding IDs in the returned batch.
        binding-ids? (boolean (seq (:requires alternative)))
        deliver!
        (fn [batch]
          (try
            (consume! batch)
            (control/check-active! ctl)
            (finally
              (when-let [token (:reservation batch)]
                (control/release! token)))))]
    (loop []
      (let [batch (rt/invoke runtime :fetch next!)]
        (batch/accept! runtime (:columns alternative) binding-ids?
                       fetch batch deliver!)
        (diagnostics/batch! runtime trace (:row-count batch)
                            (:byte-count batch))
        (cond
          (:exhausted? batch) true
          (and done?
               (done?))       false
          :else               (recur))))))

(defn- finish!
  [runtime primary close]
  (try
    (close)
    (catch Throwable e
      (if primary
        (u/suppress! primary (rt/redacted-error runtime :close e))
        (let [error (rt/redacted-error runtime :close e)
              cancelled
              (try
                (control/check-active! (:control runtime))
                nil
                (catch Throwable active
                  (rt/redacted-error
                    runtime (or (:phase (ex-data active))
                                :execution)
                    active)))
              error
              (if cancelled
                (doto ^Throwable cancelled (.addSuppressed error))
                error)]
          (control/cancel!
            (:control runtime)
            (control/reason (ex-data error)))
          (throw error))))))

(defn run-cursor!
  "Open and close one provider cursor under its consumption permission.
  consume! borrows each validated batch until it returns. Check done? between
  batches and return true on exhaustion or false on an early stop."
  [runtime group alternative request
   {:keys [open! consume! done? invalid-phase]
    :or   {open! source/-open-cursor invalid-phase :open}}]
  (let [ctl              (:control runtime)
        trace            (diagnostics/cursor!
                           runtime request (contains? request :bindings))
        permission       (permissions/reserve-open!
                           (:consumption group) alternative request)
        close-permission (rt/own! runtime #(.close ^Closeable permission))
        close            (volatile! close-permission)
        primary          (volatile! nil)]
    (try
      (let [cursor (rt/invoke runtime :open #(open! (:session group) request))]
        (ensure! (inl/implements-protocol? source/IQuerySourceCursor cursor)
                 invalid-phase)
        ;; Own the returned resource before checking a cancellation that won
        ;; the handoff race. Keep concurrency reserved through provider close.
        (vreset! close
                 (rt/own!
                   runtime
                   #(try
                      (source/-close-cursor! cursor)
                      (finally (close-permission)))))
        (control/check-active! ctl)
        (let [exhausted? (fetch-batches! runtime cursor trace alternative
                                         consume! done?)]
          (diagnostics/cursor-metrics! runtime trace cursor)
          exhausted?))
      (catch Throwable e
        (let [e     (rt/active-error runtime e)
              error (rt/redacted-error
                      runtime (or (:phase (ex-data e)) :execution) e)]
          (vreset! primary error)
          (control/cancel!
            ctl (control/reason (ex-data error)))
          (throw error)))
      (finally (finish! runtime @primary @close)))))

(defn- emit-all!
  [runtime emit! & args]
  (control/check-active! (:control runtime))
  (when (reduced? (apply emit! args))
    (fail! :query-source/incomplete :execution))
  (control/check-active! (:control runtime)))

(defn- scan-captured!
  [runtime group {:keys [alternative request]} emit!]
  (rt/with-context
    runtime request
    (fn [runtime]
      (run-cursor!
        runtime group alternative request
        {:consume! (fn [batch]
                     (doseq [row (:rows batch)]
                       (emit-all! runtime emit! row)))})
      nil)))

(defn scan!
  "Exhaust one input-free access. emit! borrows one row until it returns.
  This path constructs no binding IDs, input vectors, or association indexes."
  [runtime group plan emit!]
  (scan-captured! runtime group (captured! runtime group (:path plan) false)
                  emit!))

(defn- lookup-keys!
  [runtime group {:keys [alternative request]} ids collect! emit!]
  (rt/with-context
    runtime request
    (fn [runtime]
      (with-open [^Closeable keys
                  (binding/collect! runtime @ids (:requires alternative))]
        (collect! runtime keys (:requires alternative))
        (let [opens (:opens (permissions/planning-permission
                              (:consumption group) alternative))
              n     (binding/seal! keys (:constraints alternative) opens)]
          (dotimes [i n]
            (run-cursor!
              runtime group alternative
              (assoc request :bindings (binding/batch-inputs keys i))
              {:consume!
               (fn [batch]
                 (binding/consume!
                   keys i (:columns alternative) (:rows batch)
                   (:binding-ids batch)
                   (:exhausted? batch)
                   #(emit-all! runtime emit! %1 %2)))}))
          (when-not (binding/complete? keys)
            (fail! :query-source/incomplete :execution)))))))

(defn lookup!
  "Collect all outer bindings before any lookup, then exhaust each legal
  distinct-key batch once. ids is the invocation's shared lazy ID space.
  emit! borrows [outer row]; retaining operators must copy/account separately."
  [runtime group plan ids outer-bindings emit!]
  (lookup-keys!
    runtime group (captured! runtime group (:path plan) true) ids
    (fn [runtime keys requires]
      (let [^Iterator iterator (clojure.lang.RT/iter outer-bindings)]
        (while (.hasNext iterator)
          (let [outer (.next iterator)]
            (control/check-active! (:control runtime))
            (ensure! (and (value/plain-map? outer)
                          (every?
                            #(contains? outer (:variable %))
                            requires))
                     :open)
            (binding/add!
              keys (mapv
                     #(get outer (:variable %))
                     requires)
              outer)))))
    emit!))

(defn- collect-tuples!
  "The collector owns each witness before an upstream iterator can reuse it.
  Build no row maps or separately retained intermediate witness collection."
  [input-cols tuples runtime keys requires]
  (let [positions (zipmap input-cols (range))
        required  (mapv #(get positions (:variable %)) requires)
        width     (count input-cols)
        ctl       (:control runtime)]
    (ensure! (every? some? required) :execution)
    (let [^Iterator iterator (clojure.lang.RT/iter tuples)]
      (while (.hasNext iterator)
        (let [tuple (.next iterator)]
          (control/check-active! ctl)
          (let [array? (instance? u/object-array-class tuple)
                n      (if array?
                         (alength ^objects tuple)
                         (when (vector? tuple) (count tuple)))]
            (ensure! (= width n) :execution)
            (let [bytes   (value/indexed-row-charge (+ width (count required)))
                  scratch (control/reserve! ctl {:retained-bytes bytes})]
              (try
                (let [outer (mapv
                              #(if array?
                                 (aget ^objects tuple (long %))
                                 (nth tuple %))
                              (range width))]
                  (binding/add! keys (mapv #(nth outer %) required) outer))
                (finally
                  (control/release! scratch))))))))))

(defn- execute-shared!
  [runtime group path demand bounds work ids input-cols output-cols tuples]
  (control/with-reservations [own! tokens]
    (let [ctl        (:control runtime)
          dependent? (boolean (seq (get-in path [:options :requires])))
          columns    (get-in path [:options :columns])
          check!     #(control/check-active! ctl)
          ;; Owned rows are charged one by one but reserved in chunks.
          charge!    (rt/chunked-charger runtime own!)
          ;; Scratch for one row at a time, held for the whole access.
          scratch    (fn [bytes]
                       (let [held (volatile! false)]
                         #(when-not @held
                            (own! (control/reserve! ctl
                                                    {:retained-bytes bytes}))
                            (vreset! held true))))]
      ;; This adapter implements complete regions only. Final windows belong
      ;; downstream, and cannot authorize a prefix of a dependent access.
      (ensure!
        (and (= :exact (:quality demand))
             (empty? (:ordering demand))
             (zero? (long (or (:offset bounds) 0)))
             (nil? (:limit bounds))
             (nil? (:required-count bounds))
             (nil? (:max-candidates work)))
        :execution)
      (let [capture         (captured! runtime group path dependent?)
            _               (own! (control/reserve! ctl {:retained-bytes 2048}))
            output          (FastList.)
            ;; Own input rows once under admission, including a
            ;; streaming/reused input tuple. Collector deduplication never
            ;; reads a mutable outer tuple again. Input-free cross products
            ;; also keep owned witnesses.
            outer-input?    (or (seq input-cols) (some? tuples))
            unit-input?     (and (empty? input-cols)
                                 (instance? List tuples)
                                 (= 1 (.size ^List tuples)))

            _               (when unit-input?
                              (let [tuple (.get ^List tuples 0)]
                                (ensure!
                                  (or
                                    (and (instance? u/object-array-class tuple)
                                         (zero? (alength ^objects tuple)))
                                    (and (vector? tuple)
                                         (empty? tuple)))
                                  :execution)))

            input-positions (zipmap input-cols (range))
            returned-positions
            (zipmap (map :variable columns) (range))
            shared          (into []
                                  (keep
                                    (fn [[v i]]
                                      (when-some [j (get input-positions v)]
                                        [j i])))
                                  returned-positions)
            projection      (mapv
                              (fn [v]
                                (if-some [i (get returned-positions v)]
                                  [true i]
                                  [false (get input-positions v)]))
                              output-cols)

            _
            (ensure! (every? (comp some? second) projection) :execution)

            tuple-scratch!  (scratch (+ 256 (* 64 (count projection))))
            save-tuple!
            (fn [outer row]
              (check!)
              (when (every?
                      (fn [[a b]] (QueryKey/equals (nth outer a) (nth row b)))
                      shared)
                (tuple-scratch!)
                (let [values (mapv
                               (fn [[returned? i]]
                                 (nth (if returned? row outer) i))
                               projection)]
                  (charge! values)
                  (.add output
                        (object-array (value/owned-copy values check!))))))
            map-scratch!    (scratch (+ 256 (* 96 (+ (count input-cols)
                                                     (count columns)))))
            save!
            (fn [outer row]
              (check!)
              (map-scratch!)
              (let [returned (zipmap (map :variable columns) row)]
                (when (every?
                        (fn [[k x]]
                          (check!)
                          (or (not (contains? outer k))
                              (QueryKey/equals (get outer k) x)))
                        returned)
                  (let [values (mapv (merge outer returned) output-cols)]
                    ;; Includes the object array, list slot and the
                    ;; transient owned vector in the conservative copy.
                    (charge! values)
                    (.add output
                          (object-array
                            (value/owned-copy values check!)))))))
            result
            (cond
              dependent?
              (do (lookup-keys!
                    runtime group capture ids
                    (partial collect-tuples! input-cols tuples)
                    save-tuple!)
                  output)
              unit-input?
              (do (scan-captured! runtime group capture #(save-tuple! [] %))
                  output)
              outer-input?
              (let [left-rows  (FastList.)
                    right-rows (FastList.)
                    right-cols (mapv :variable columns)
                    width      (count input-cols)
                    ;; The rows of an earlier step are owned and charged
                    ;; through the invocation: their immutable values are
                    ;; borrowed. Other input, such as a reused tuple,
                    ;; charges every value it holds.
                    borrowed?  (instance? List tuples)
                    reserved   (volatile! 0)
                    ^Iterator iterator (clojure.lang.RT/iter tuples)]
                (own! (control/reserve! ctl {:retained-bytes 2048}))
                ;; Own each input row once, before the provider runs.
                (while (.hasNext iterator)
                  (check!)
                  (let [tuple  (.next iterator)
                        array? (instance? u/object-array-class tuple)
                        size   (.size left-rows)]
                    (ensure! (= width (if array?
                                        (alength ^objects tuple)
                                        (when (vector? tuple)
                                          (count tuple))))
                             :execution)
                    ;; Row containers are reserved in chunks that grow with
                    ;; the rows held: 16 rows, then up to 1024.
                    (when (= size (long @reserved))
                      (let [n (min 1024 (max 16 size))]
                        (own! (rt/reserve-container!
                                runtime n (value/rows-charge n width)))
                        (vreset! reserved (+ size n))))
                    (let [values (if array? (vec tuple) tuple)
                          held   (if borrowed?
                                   (filterv
                                     #(not (value/immutable-leaf? %))
                                     values)
                                   values)]
                      (when (seq held) (charge! held))
                      (.add left-rows
                            (object-array
                              (value/owned-copy values check!))))))
                (if (.isEmpty left-rows) output
                    (do
                      (scan-captured!
                        runtime group capture
                        (fn [row]
                          (charge! row)
                          (.add right-rows
                                (object-array
                                  (value/owned-copy row check!)))))
                      ;; Reserve the right rows before the join retains
                      ;; them.
                      (charge!)
                      (let [joined
                            (join/hash-join-bounded
                              (relation/relation!
                                (zipmap input-cols (range))
                                left-rows)
                              (relation/relation!
                                (zipmap right-cols (range))
                                right-rows)
                              {:check!  check!
                               :reserve!
                               (fn [^long rows bytes]
                                 (when (> rows Integer/MAX_VALUE)
                                   (fail! :query-source/limit :reserve))
                                 (control/reserve!
                                   ctl {:retained-bytes bytes}))
                               :retain! own! :release! control/release!})]
                        (ensure!
                          (= output-cols (mapv key
                                               (sort-by
                                                 val (:attrs joined))))
                          :execution)
                        (:tuples joined)))))
              :else (do (scan-captured! runtime group capture #(save! {} %))
                      output))]
        (charge!)
        (check!)
        ;; Shared operators may retain these tuples after cursor/session
        ;; close. Their independent reservations last through invocation.
        (retain-all! runtime @tokens)
        result))))

(defprotocol IWitnessLookup
  (-matching-inputs! [method plan input-cols tuples qualifies?]
    "Exhaust a captured dependent lookup and return the borrowed input tuples
     with a qualifying witness. qualifies? borrows the outer tuple and the
     returned row only during delivery of the current batch."))

(defn- matching-inputs!
  [runtime group ids plan input-cols ^List tuples qualifies?]
  (let [options   (get-in plan [:path :options])
        returned  (mapv :variable (:columns options))
        positions (zipmap input-cols (range))
        required  (mapv (comp positions :variable) (:requires options))
        shared    (into []
                        (keep-indexed
                          (fn [j v] (when-some [i (positions v)] [i j])))
                        returned)
        n         (.size tuples)
        ctl       (:control runtime)]
    ;; One bit and at most one borrowed output slot per input. Reserve the
    ;; output list, bitmap and key projection scratch before allocating.
    (rt/retain-bytes!
      runtime (+ 2048 (* 16 n) (* 128 (+ (count input-cols) (count returned)))))
    (let [matched (BitSet. n)]
      (lookup-keys!
        runtime group (captured! runtime group (:path plan) true) ids
        (fn [_ keys _]
          (dotimes [i n]
            (control/check-active! ctl)
            ;; Input is the materialized, distinct correlation relation owned
            ;; by the enclosing negation. Only its index crosses the collector.
            (let [^objects tuple (.get tuples i)]
              (binding/add! keys (mapv #(aget tuple (int %)) required) i))))
        (fn [i row]
          (let [idx            (int i)
                ^objects outer (.get tuples idx)]
            ;; Run residual checks even after a match. Errors on later rows
            ;; and incomplete cursors must still fail the invocation.
            (when (and (every?
                         (fn [[a b]]
                           (QueryKey/equals (aget outer (int a)) (nth row b)))
                         shared)
                       (qualifies? outer row))
              (.set matched idx)))))
      (let [output (FastList. (.cardinality matched))]
        (loop [i (.nextSetBit matched 0)]
          (when (<= 0 i)
            (control/check-active! ctl)
            (.add output (.get tuples i))
            (recur (.nextSetBit matched (inc i)))))
        output))))

(defn method
  "Shared AccessStep implementation for already acquired/captured v2 paths.
  Pass the SAME delay of binding/id-space! to all methods in one invocation.
  No source detection, planning callback, or ID space is created by this
  factory."
  [runtime group ids]
  (reify
    access/IAccessMethod
    (-access-plans [_ _] (unsupported!))
    (-open-access [_ _ _ _ _ _] (fail! :query-source/unsupported :open))
    (-frontier-satisfies? [_ _ _ _ _] false)
    IWitnessLookup
    (-matching-inputs! [_ plan input-cols tuples qualifies?]
      (matching-inputs! runtime group ids plan input-cols tuples qualifies?))
    access/IBatchedAccessMethod
    (-execute-batched-access [_ path demand bounds work _ input-cols output-cols
                              tuples]
      (execute-shared!
        runtime group path demand bounds work ids input-cols output-cols
        tuples))))
