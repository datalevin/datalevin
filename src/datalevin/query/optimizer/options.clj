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
  "Internal controls for exercising fallback implementations. Keep eligibility
  proofs and prices in their planners. Equivalent legal rewrites can instead
  be replayed with datalevin.query.plan-cases/visit-plans!.")

(def ^:dynamic *options*
  "Enabled by default. Bind with with-options to preserve enclosing choices."
  {;; Producers and access paths
   :column-top-k? true          ; Select top rows over columns.
   :live-projection? true       ; Drop columns after their final use.
   :or-branches? true           ; Plan disjunction branches separately.
   :singleton-domain-scan? true ; Scan a singleton domain in the resolver.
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

(defn enabled? [option]
  (get *options* option))

(defmacro with-options
  "Override only the supplied flags for the dynamic extent of body."
  [overrides & body]
  `(binding [*options* (merge *options* ~overrides)]
     ~@body))
