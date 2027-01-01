;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.options
  "Internal optimizer controls. Execution disables some optimizations for
  correctness. Tests also use these controls to exercise fallback paths.
  Keep eligibility proofs and prices in their planners. Replay equivalent
  legal rewrites with datalevin.query.plan-cases/visit-plans!.")

(def ^:private defaults
  {;; Required by production execution
   ;; count-plan* disables distinct projection to count every assignment.
   :live-projection? true
   ;; execute-plan disables this scan for merged datoms because a local
   ;; index alone may omit datoms visible to the query.
   :singleton-domain-scan? true

   ;; Producers and access paths
   :column-top-k? true          ; Select top rows over columns.
   :posting-projection? true    ; Drive functional joins from short postings.
   :reference-chain? true       ; Project bounded two-hop reference paths.
   :or-branches? true           ; Plan disjunction branches separately.
   :tuple-pipeline? true        ; Lower a chain of tuple operations.
   :tuples? true                ; Run the physical tuple kernel.
   :witness? true               ; Probe for existence on correlated keys.

   ;; Aggregation and terminal collection
   :factored-count? true                ; Count product factors separately.
   :fused-aggregate? true               ; Aggregate during a scan.
   :unique-group-aggregation? true      ; Exploit unique grouping keys.
   :keyed-group-reduction? true         ; Reduce directly into keyed groups.
   :keyed-group-virtual-producers? true ; Consume virtual group producers.

   ;; Generated aggregation code
   :compile-rows? true    ; Compile row expressions.
   :compile-columns? true ; Compile column expressions.
   :direct-updates? true  ; Update aggregate cells in the compiled loop.

   ;; Rules
   :magic-rewrite? true               ; Propagate bindings into recursion.
   :specialize-eav? true              ; Use native reference traversals.
   :bound-transitive-full-scan? true  ; Scan a dense frontier.
   :bound-transitive-saturation? true ; Stop a saturated traversal.
   :bulk-scalar-reads? true           ; Project or batch recurrence inputs.
   :fuse-scalars? true                ; Combine scalar recurrences.
   :compile-recursive-loops? true     ; Compile eligible recurrences.
   :compile-joins? true               ; Compile joins in rule bodies.
   :compile-singletons? true          ; Compile singleton inputs.
   :compile-suffixes? true            ; Compile rule suffixes.
   :fuse-reductions? true})           ; Fuse reductions into rule loops.

(def ^:dynamic *options*
  "Enabled by default. Use with-options for scoped overrides or overriding
  inside a binding with other dynamic vars. Both preserve enclosing choices."
  defaults)

(defn plan-cache-key
  "Omit defaults, including when nested overrides restore them."
  []
  (let [options *options*]
    (when-not (= options defaults) options)))

(defn- check-option! [options option]
  (when-not (contains? options option)
    (throw (ex-info (str "Unknown optimizer option " option)
                    {:error ::unknown-option :option option}))))

(defn enabled? [option]
  (let [options *options*]
    (check-option! options option)
    (get options option)))

(defn overriding
  "Validate overrides and preserve enclosing choices in a mixed binding."
  [overrides]
  (reduce-kv (fn [options option value]
               (check-option! defaults option)
               (assoc options option value))
             *options* overrides))

(defmacro with-options
  "Override only the supplied flags for the dynamic extent of body.
  Cached plans are shared across calls with the same effective options."
  [overrides & body]
  `(binding [*options* (overriding ~overrides)]
     ~@body))
