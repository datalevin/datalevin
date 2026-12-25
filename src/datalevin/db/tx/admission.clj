;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.admission
  "Admit write requests, stamp prepared plans and build transaction reports."
  (:refer-clojure :exclude [update assoc])
  (:require
   [datalevin.datom :refer [datom?]]
   [datalevin.db :as db :refer [observe-tx-compiler!]]
   [datalevin.db.read-cache :as cache]
   [datalevin.db.tx.add :as txadd]
   [datalevin.db.tx.bind :as txbind]
   [datalevin.db.tx.common :as txcommon]
   [datalevin.db.tx.compile :as txcompile]
   [datalevin.db.tx.compile.blind :as blind]
   [datalevin.db.tx.compile.scalar :as scalar]
   [datalevin.db.tx.compile.shared :as shared]
   [datalevin.db.tx.dynamic :as txdynamic]
   [datalevin.db.tx.execute :as txexec]
   [datalevin.db.tx.plan :as txplan]
   [datalevin.db.tx.prepare :as txprep]
   [datalevin.inline :refer [update assoc]]
   [datalevin.interface :as i
    :refer [init-max-eid last-modified max-tx opts rschema schema]]
   [datalevin.lmdb :as l]
   [datalevin.prepare :as prepare]
   [datalevin.storage :as s]
   [datalevin.util :as u :refer [raise]]
   [datalevin.validate :as vld])
  (:import
   [datalevin.db DB]
   [datalevin.db.tx.plan BlindRows BlindTemplate MixedOperands TxPlan]
   [datalevin.storage Store]
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- remote-tx-result
  [res]
  (if (map? res)
    (let [{:keys [tx-data tempids new-attributes]} res]
      [tx-data (dissoc tempids :max-eid) (tempids :max-eid) new-attributes])
    (let [[tx-data tempids] (split-with datom? res)
          tempids           (into {} tempids)]
      [tx-data (dissoc tempids :max-eid) (:max-eid tempids) nil])))

(defn- resolved-remote-db-info
  [store db db-info max-eid simulated?]
  {:max-eid       (or max-eid
                      (:max-eid db-info)
                      (:max-eid db)
                      (when-not simulated? (init-max-eid store)))
   :max-tx        (or (:max-tx db-info)
                      (when-not simulated? (max-tx store))
                      (:max-tx db))
   :last-modified (or (:last-modified db-info)
                      (when-not simulated? (last-modified store))
                      0)})

(defn- remote-tx-input
  "Retain recognized materialized input for server compilation. Such forms
  cannot be Entity objects requiring client-side expansion. Other inputs keep
  the existing sequence demand and expansion; compilation remains server-owned."
  [forms]
  (if (txcompile/literal-request-shape forms)
    forms
    (sequence (mapcat txprep/expand-transactable-entity) forms)))

(defn ^:no-doc blind-local-tx-unique-values-absent?
  "Check a prepared batch's unique values against the current store snapshot.
   The caller invokes this after opening its LMDB write transaction, so all
   probes share that transaction and no concurrent insert can race the check."
  [db prepared]
  (txexec/blind-unique-values-absent?
    db (:unique-avs prepared) (::txcompile/unique-av-proof prepared)))

(defn- blind-keys-distinct?
  [prepared]
  (blind/blind-unique-avs-distinct?
    (:unique-avs prepared) (::txcompile/unique-av-proof prepared)))

(defn- current-plan?
  [store plan]
  (txplan/current? (:ctx plan) (schema store) (opts store)))

(defn ^:no-doc blind-local-tx-valid?
  [^DB db prepared]
  (let [store (.-store db)]
    (and (identical? :blind (:strategy prepared))
         (current-plan? store prepared)
         (blind-keys-distinct? prepared))))

(defn- stamp-blind-inserts
  ([db prepared tx-meta] (stamp-blind-inserts db prepared tx-meta false))
  ([db prepared tx-meta fused?]
   (let [entries (:entries prepared)
         initial (db/->TxReport db db [] {} tx-meta)
         report  (if (instance? BlindRows entries)
                   (txexec/execute-flat-inserts
                     initial entries (when fused? (:schema (:ctx prepared))))
                   (txexec/execute-blind-inserts
                     initial entries (:auto-entity-time? prepared)))]
     (observe-tx-compiler! :execute-blind prepared)
     ;; Unlike ordered execution, blind inserts can emit many-valued datoms
     ;; without first consulting the resolver. Use the validated plan here.
     ;; Fused inserts drain the pending writes only after conditional success.
     (when (and (not fused?)
                (:has-many? prepared))
       (txcommon/materialize-pending-scalars! db))
     report)))

(defn- stamp-blind-upserts
  [^DB db prepared tx-meta first-owner]
  (let [entries      (:entries prepared)
        bound?       (::db/bound-operands? prepared)
        identity-avs (when (:independent-identity-upserts? prepared)
                       (:unique-avs prepared))]
    (when (and (not (:auto-entity-time? prepared))
               (not (:has-many? prepared))
               (:has-unique? prepared)
               (= (count entries) (.size ^List (:unique-avs prepared)))
               (or bound? identity-avs))
      (when-let [report (txexec/execute-blind-upserts
                          (db/->TxReport db db [] {} tx-meta)
                          entries
                          identity-avs (:schema (:ctx prepared))
                          (:identity-upsert-reads prepared)
                          (::txcompile/unique-av-proof prepared)
                          first-owner)]
        (observe-tx-compiler! :execute-blind-upsert prepared)
        report))))

(defn ^:no-doc stamp-blind-local-upsert-tx
  "Reuse a collided blind batch's normalized scalar values. Independent maps
   with one identity each can resolve insert versus upsert under the same
   writer. Repeated owners and ambiguous identities retain general resolution."
  [db prepared tx-meta]
  (when (blind-local-tx-valid? db prepared)
    (stamp-blind-upserts db prepared tx-meta nil)))

(defn- stamp-blind-batch
  [db plan tx-meta identity-upsert?]
  (if-let [first-owner (txexec/first-blind-owner db (:unique-avs plan))]
    (when identity-upsert?
      (when-let [report (stamp-blind-upserts db plan tx-meta first-owner)]
        [report true]))
    [(stamp-blind-inserts db plan tx-meta) false]))

(defn- stamp-blind-identity
  [db prepared tx-meta recheck-after-probe?]
  (when-let [[identity-attr identity-value] (:identity-upsert-av prepared)]
    (if-some [eid (txcommon/av-first-e db identity-attr identity-value)]
      (let [report (txexec/execute-blind-identity-upsert
                     (db/->TxReport db db [] {} tx-meta)
                     (.get ^FastList (:entries prepared) 0)
                     identity-attr eid (:identity-upsert-read prepared))]
        (observe-tx-compiler! :execute-blind-upsert prepared)
        [report true])
      [(when (or (not recheck-after-probe?) (blind-local-tx-valid? db prepared))
         (stamp-blind-inserts db prepared tx-meta))
       false])))

(defn ^:no-doc stamp-blind-local-identity-tx
  "Probe a simple identity plan through a supplied store. A standalone store
  adapter can change the epoch during owner lookup, so recheck before insert."
  [db prepared tx-meta]
  (when (blind-local-tx-valid? db prepared)
    (stamp-blind-identity db prepared tx-meta true)))

(defn ^:no-doc stamp-direct-blind-upsert
  "Validate once under the native writer before resolving identity owners."
  [db prepared tx-meta]
  (when (blind-local-tx-valid? db prepared)
    (or (stamp-blind-identity db prepared tx-meta false)
        (when-let [report (stamp-blind-upserts db prepared tx-meta nil)]
          [report true]))))

(defn ^:no-doc scalar-update-tx-valid?
  [^DB db ^TxPlan prepared]
  (let [store (.-store db)]
    (and (::db/bound-operands? prepared)
         (identical? :scalar (:strategy prepared))
         (current-plan? store prepared))))

(defn- bind-scalar-entities
  "Attach writer-bound operands/layouts to the adapter-owned representation."
  [db {:keys [entries] :as prepared} store-schema]
  (when-let [entries (txbind/resolve-scalar-update-entries db entries)]
    (assoc prepared
           :entries entries
           :entity-reads
           (when (and (> (count entries) 1)
                      (not (:single-attribute? prepared)))
             (scalar/scalar-update-entity-reads store-schema entries)))))

(def ^:dynamic *specialize-scalar-stamping?*
  "Internal comparison switch for resolved scalar stamping."
  true)

(defn- binding-context
  "Capture metadata after the caller's shape/ID preflight."
  [db]
  (let [store         (:store db)
        store-schema  (schema store)
        store-opts    (opts store)
        store-rschema (rschema store)]
    (prepare/->PrepareCtx store-schema store-rschema store-opts)))

(defn- bind-admitted-operands
  "Bind admitted operands at their established caller checkpoint. Scalar/blind
  correction retains explicit runtime provenance; patch operands use the pure
  patch rule. Results carry ::db/bound-operands? to select the binding adapter.
  Ownership and old-value reads remain current-writer work."
  [db forms {:keys [strategy defer-entity-resolution?
                    allow-small-unique? check-unique-avs? entity-kinds
                    scalar-decision]
             :or   {check-unique-avs? true}}]
  (case strategy
    :scalar
    (let [prepare-plan
          (fn []
            (let [ctx        (or (:ctx scalar-decision) (binding-context db))
                  candidates (:binding scalar-decision)]
              (when-let [entries
                         (if (instance? FastList candidates)
                           (txbind/bind-resolved-scalar-candidates
                             db ctx candidates)
                           (txbind/prepare-scalar-operands
                             db ctx forms defer-entity-resolution?))]
                (let [deferred? (and defer-entity-resolution?
                                     (some #(not (integer? (first %)))
                                           entries))]
                  (cond->
                      (assoc (txplan/->TxPlan
                               ctx :scalar entries
                               (when-not deferred?
                                 (scalar/scalar-update-entity-reads
                                   (:schema ctx) entries)))
                             ::db/bound-operands? true)
                    deferred? (assoc :deferred-entity-resolution? true))))))]
      (if defer-entity-resolution?
        (prepare-plan)
        (txcommon/with-lookup-ref-cache db (prepare-plan))))

    :blind
    (when (txbind/blind-entity-kinds forms entity-kinds)
      (let [ctx (binding-context db)]
        (when-let [template (blind/compile-blind-template
                              ctx forms
                              {:caller-bound?       true
                               :allow-small-unique? allow-small-unique?})]
          (when-let [prepared (txbind/bind-blind-operands
                                template check-unique-avs?)]
            (assoc prepared ::db/bound-operands? true)))))
    :patch
    (when-let [prepared (txbind/prepare-patch-operands
                          (binding-context db) forms)]
      (assoc prepared ::db/bound-operands? true))
    nil))

(defn- resume-scalar-admission
  "Apply deferred correction at the caller's binding checkpoint. A changed
  epoch leaves the captured fallback for the authoritative writer to recompile."
  [db forms decision checkpoint]
  (if (:binding decision)
    ;; Ordered rules precede runtime binding only inside an owned writer.
    (or (when (and (not (and (identical? checkpoint :owned)
                             (identical? :ordered
                                         (:strategy (:fallback decision)))))
                   (current-plan? (:store db) decision))
          (bind-admitted-operands
            db forms {:strategy                 :scalar
                      :scalar-decision          decision
                      :defer-entity-resolution? (identical? checkpoint
                                                            :collected)}))
        (dissoc decision :binding))
    decision))

(defn ^:no-doc stamp-direct-blind-insert
  "Validate once on the active writer before probing for unique owners.
  Fused inserts enforce ownership during the native write."
  [db prepared tx-meta fused?]
  (when (and (blind-local-tx-valid? db prepared)
             (or fused?
                 (nil? (txexec/first-blind-owner db (:unique-avs prepared)))))
    (stamp-blind-inserts db prepared tx-meta fused?)))

(defn ^:no-doc stamp-prepared-request
  "Execute shared scalar/blind/patch operands against the current writer
  snapshot.
  Bound scalar operands retain epoch and entity-binding checks. Request adapters
  use the authoritative compiler hook with their original forms."
  [db prepared tx-meta]
  (case (:strategy prepared)
    :scalar
    (when-let [prepared (when (scalar-update-tx-valid? db prepared)
                          (if (:deferred-entity-resolution? prepared)
                            (bind-scalar-entities
                              db prepared (:schema (:ctx prepared)))
                            prepared))]
      (txexec/execute-scalar-report
        (db/->TxReport db db [] {} tx-meta)
        (:entries prepared) (:entity-reads prepared)
        (inc (long (:max-tx db))) *specialize-scalar-stamping?*))

    :blind
    (when (blind-local-tx-valid? db prepared)
      (stamp-blind-inserts db prepared tx-meta))
    :patch
    (when (current-plan? (:store db) prepared)
      (txexec/execute-patch-region
        (db/->TxReport db db [] {} tx-meta) prepared))
    nil))

(defn initial-request-shape
  "Classify once at entry. :general selects a route without specifying a
  shape. A nil result leaves mutable input for the writer to snapshot."
  [tx-data kind outcome]
  (or (when-not (identical? :general kind) kind)
      (when-not outcome (txcompile/stable-request-shape tx-data))))

(defn- published-literal-ids?
  "A caller-side decision can rely on a literal ID only up to the published
  allocation floor. An alias or a writer-bound plan still needs resolution."
  [db forms entity-id]
  (let [max-eid (long (:max-eid db))]
    (every? (fn [form]
              (let [e (entity-id form)]
                (or (not (instance? Long e))
                    (<= (.longValue ^Long e) max-eid))))
            forms)))

(defn- compile-at-checkpoint
  [ctx forms checkpoint shape options]
  (txcompile/compile-tx
    ctx forms
    (case checkpoint
      :isolated {:literal-shape shape}
      (:standalone :capture)
      {:request-shape       shape
       :allow-small-unique? (get options :allow-small-unique? true)
       :check-unique-avs?   (get options :check-unique-avs? true)
       :ordered?            (get options :ordered? true)
       :scalar-admission?   (:scalar-admission? options)
       :capture-decline?    (:capture-decline? options)}
      :owned
      {:request-shape       shape
       :allow-small-unique? true
       :scalar-admission?   (some? shape)
       :dynamic?            true}
      :resolve
      {:request-shape shape :allow-small-unique? true :dynamic? true})))

(defn- admit-isolated-scalars
  [db forms]
  (when (and (identical? clojure.lang.PersistentVector (class forms))
             (pos? (count forms))
             (nil? (l/explicit-transaction-timeout))
             (db/standalone-local-kv db)
             ;; Reject before collection if validation may require correction.
             (not (:validate-data? (opts (:store db)))))
    (when-let [shape (scalar/literal-scalar-shape forms)]
      (let [ctx (prepare/make-prepare-ctx db)]
        ;; Recheck against the options snapshot used by the compiler.
        (when-let [outcome (when-not (:validate-data? (:opts ctx))
                             (compile-at-checkpoint ctx forms :isolated shape
                                                    nil))]
          (when (or (instance? TxPlan outcome)
                    (published-literal-ids?
                      db forms #(long (if (map? %) (:db/id %) (nth % 1)))))
            (let [outcome (if (instance? TxPlan outcome)
                            outcome
                            (assoc outcome :origin :standalone-local :isolated?
                                   true))]
              (observe-tx-compiler! :prepared outcome)
              outcome)))))))

(defn- captured-decline?
  [outcome]
  (or (identical? :scalar-decline (:outcome outcome))
      (txcompile/family-decline? outcome)))

(defn- capture-admission
  [db original checkpoint {:keys [request-shape retain-declines?]
                            :or {retain-declines? true} :as options}]
  (let [standalone? (identical? :standalone checkpoint)]
    (when (if standalone?
            (db/standalone-local-kv db)
            (instance? Store (:store db)))
      (let [forms (shared/snapshot-request original)
            shape (or request-shape (txcompile/literal-request-shape forms))]
        (when (and shape
                   (not (txcompile/dynamic-request-shape? shape))
                   (or (not standalone?)
                       (and (not (identical? :ordered shape))
                            (or (nil? (l/explicit-transaction-timeout))
                                (#{:scalar :scalar-operations :scalar-aliases
                                   :explicit-additions} shape)))))
          (let [options (if standalone?
                          ;; A snapshot of mutable input cannot carry its
                          ;; decline to a writer that takes its own snapshot.
                          (let [keep? (and request-shape
                                           retain-declines?
                                           (identical? original forms))]
                            {:ordered?          false
                             :scalar-admission? keep?
                             :capture-decline?  keep?})
                          options)
                outcome (compile-at-checkpoint
                          (prepare/make-prepare-ctx db) forms checkpoint shape
                          options)]
            (if (captured-decline? outcome)
              outcome
              (when (and (instance? TxPlan outcome)
                         (or (not (:explicit-tx? outcome))
                             (published-literal-ids? db (:entries outcome)
                                                     first)))
                (observe-tx-compiler! :prepared outcome)
                outcome))))))))

(defn- admit-writer-forms
  [db forms request-shape bind-patch?]
  (let [plan (compile-at-checkpoint (prepare/make-prepare-ctx db) forms
                                    :owned request-shape nil)]
    (or (when (and bind-patch?
                   (identical? :dynamic (:strategy plan)))
          (bind-admitted-operands db forms {:strategy :patch}))
        (do
          (observe-tx-compiler! :prepared plan
                                (not (identical? :scalar-decline
                                                 (:outcome plan))))
          plan))))

(defn- resume-blind-admission
  "Resume blind binding at its existing correction checkpoint. Literal and
  mixed selection have already run for this request under the captured epoch."
  [db forms decision allow-small-unique? check-unique-avs?]
  (if (and (identical? (:input decision) forms)
           (current-plan? (:store db) decision))
    (if-let [^BlindTemplate template (:blind-template decision)]
      (or (when (or allow-small-unique? (> (count forms) 1)
                    (not (.-identity? template)))
            (when-let [plan (txbind/bind-blind-operands
                              template check-unique-avs?)]
              (assoc plan ::db/bound-operands? true)))
          (dissoc decision :blind-template))
      (let [fallback (txcompile/continue-declined-family decision forms)]
        ;; A structural attribute rejection applies to both blind adapters.
        ;; Deferred runtime references may still succeed at caller binding.
        (if (identical? :ordered (:strategy fallback))
          (do (observe-tx-compiler! :prepared fallback)
              fallback)
          (or (when-not (:blind-attribute-declined? decision)
                ;; The carried shape admits implicit IDs and tempids.
                (bind-admitted-operands
                  db forms {:strategy            :blind
                            :entity-kinds        1
                            :allow-small-unique? allow-small-unique?
                            :check-unique-avs?   check-unique-avs?}))
              (assoc decision :fallback fallback)))))
    decision))

(defn- admit-classified-blind
  "Prepare an admitted blind request without a failed literal probe followed by
  another operand walk. Canonical input still produces a literal plan; runtime
  values bind the collected template. Other families retain normal selection."
  [db forms {:keys [allow-small-unique? check-unique-avs? ordered?
                    request-shape]
             :or   {allow-small-unique? true check-unique-avs? true
                    ordered?            true}}]
  (let [shape      (or request-shape (txcompile/stable-request-shape forms))
        options    {:allow-small-unique? allow-small-unique?
                    :request-shape       shape
                    :check-unique-avs?   check-unique-avs? :ordered? ordered?}
        attempted? (and (instance? Store (:store db))
                        (identical? :blind shape))
        candidate  (when attempted?
                     (txcompile/compile-blind-preparation
                       (prepare/make-prepare-ctx db)
                       forms (assoc options :request-shape :blind)))]
    (cond
      (instance? TxPlan candidate)
      (do (observe-tx-compiler! :prepared candidate)
          candidate)
      (instance? BlindTemplate candidate)
      (when-let [prepared (txbind/bind-blind-operands
                            candidate check-unique-avs?)]
        (assoc prepared ::db/bound-operands? true))
      candidate
      (throw (IllegalStateException. "Unexpected blind preparation result"))
      :else
      ;; Family selection already ran under this context for admitted blind
      ;; shapes. Proceed directly to caller binding in that case.
      (or (when-not attempted? (capture-admission db forms :capture options))
          (bind-admitted-operands db forms (assoc options :strategy :blind))))))

(defn- admit-local
  [db forms checkpoint {:keys [outcome kind request-shape patch-idoc?
                               allow-small-unique? fuse-unique?]}]
  (let [owned?              (identical? :owned checkpoint)
        check-unique-avs?   (and owned?
                                 (not fuse-unique?))
        allow-small-unique? (or owned? allow-small-unique?)
        outcome             (if owned? outcome
                                (resume-scalar-admission db forms outcome
                                                         :direct))
        prepared
        (cond
          (and (txcompile/family-decline? outcome)
               (identical? :blind (:request-shape outcome)))
          (resume-blind-admission db forms outcome allow-small-unique?
                                  check-unique-avs?)

          outcome outcome

          (identical? :blind kind)
          (admit-classified-blind
            db forms {:request-shape :blind
                      :allow-small-unique? allow-small-unique?
                      :check-unique-avs? check-unique-avs?})

          owned?
          (admit-writer-forms db forms request-shape
                             (and patch-idoc?
                                  (identical? :patch kind)))

          (#{:scalar :scalar-operations :scalar-aliases} kind)
          (bind-admitted-operands db forms {:strategy :scalar})

          (and patch-idoc?
               (identical? :patch kind))
          (bind-admitted-operands db forms {:strategy :patch}))]
    (if owned? (resume-scalar-admission db forms prepared :owned) prepared)))

(defn ^:no-doc admit
  "Select or resume the compiler outcome at the caller's checkpoint. The
  checkpoint determines when operands can be bound and which declines may
  travel to the writer. A captured request shape can be supplied as input."
  ([db forms checkpoint] (admit db forms checkpoint nil))
  ([db forms checkpoint options]
   (case checkpoint
     :isolated (admit-isolated-scalars db forms)
     (:standalone :capture) (capture-admission db forms checkpoint options)
     (:direct :owned) (admit-local db forms checkpoint options)
     :collected (resume-scalar-admission db forms (:outcome options) :collected)
     :server-binding
     (or (bind-admitted-operands db forms {:strategy :scalar
                                           :defer-entity-resolution? true})
         (bind-admitted-operands db forms
                                 {:strategy :blind :allow-small-unique? true}))
     :resolve
     (compile-at-checkpoint (:ctx options) forms :resolve
                            (:request-shape options) nil)
     :bound (bind-admitted-operands db forms options)
     :classified-blind (admit-classified-blind db forms options))))

;; The focused compiler suites also probe individual admission stages.
(defn ^:no-doc prepare-local-request
  [db forms origin]
  (when (identical? :standalone-local origin)
    (admit db forms :isolated)))

(defn ^:no-doc prepare-compiled-request
  ([db forms] (admit db forms :capture))
  ([db forms options] (admit db forms :capture options)))

(defn ^:no-doc prepare-local-compiled-request
  ([db forms] (prepare-local-compiled-request db forms nil))
  ([db forms request-shape] (prepare-local-compiled-request
                              db forms request-shape nil))
  ([db forms request-shape retain-declines?]
   (admit db forms :standalone {:request-shape request-shape
                               :retain-declines? retain-declines?})))

(defn ^:no-doc prepare-admitted-request
  [db forms options]
  (admit db forms :bound options))

(defn ^:no-doc prepare-classified-blind-request
  [db forms options]
  (admit db forms :classified-blind options))

(defn ^:no-doc finish-scalar-admission
  [db forms decision checkpoint]
  (resume-scalar-admission db forms decision checkpoint))

(defn- single-identity-entity?
  [db forms]
  (let [entities (seq forms)
        entity   (first entities)]
    (and entities
         (nil? (next entities))
         (map? entity)
         (some #(db/-is-attr? db % :db.unique/identity) (keys entity)))))

(defn ^:no-doc prepare-standalone-request
  "Finish caller admission and select the standalone executor and its writer
  fallback. A declined fast path retains its original binding checkpoint."
  [db forms outcome kind request-shape wal? identity-upsert? patch-idoc?]
  (let [declined?        (txcompile/family-decline? outcome)
        request-shape    (if declined? (:request-shape outcome) request-shape)
        kind             (if declined? request-shape (or kind request-shape))
        bind-blind?      (and (identical? :blind kind)
                              (or declined? (nil? outcome)))
        single-identity? (and bind-blind?
                              (not wal?)
                              identity-upsert?
                              (single-identity-entity? db forms))
        prepared         (admit db forms :direct
                               {:outcome outcome :kind kind
                                :allow-small-unique? (or wal? single-identity?)
                                :patch-idoc? (and wal?
                                                  patch-idoc?)})
        outcome          (if (and outcome
                                  (not declined?)) prepared outcome)
        route
        (txcompile/request-route prepared (and identity-upsert?
                                               (or outcome wal?
                                                   single-identity?)))
        native?
        (cond
          declined?
          (or (not bind-blind?)
              (and (identical? :ordered route)
                   (not single-identity?)))

          outcome (not (identical? :scalar-decline (:outcome outcome)))

          :else (or (#{:mixed :explicit-additions} kind)
                    (#{:mixed :ordered} route)))
        fallback-plan
        (cond
          native? prepared
          (and declined?
               (or (identical? :ordered route)
                   (txcompile/family-decline? prepared))) prepared
          :else outcome)]
    {:route (case route
              (:blind-insert :identity-upsert :scalar-update) route
              :patch-idoc (when-not outcome route)
              nil)
     :plan prepared
     :request-shape request-shape
     :fallback (if native? :native :general)
     :fallback-plan fallback-plan}))

(def ^:private fresh-request-keys
  #{:db-before :db-after :tx-data :tempids :tx-meta ::txexec/max-eid-before})

(defn- fresh-request-report?
  [report]
  (and (txcommon/fresh-report? report)
       (every? fresh-request-keys (keys report))))

(defn ^:no-doc compiled-request-route [report] (::db/compiled-route report))

(defn ^:no-doc clear-compiled-request-route
  [report]
  (dissoc report ::db/compiled-route ::db/independent-scalar?))

(defn ^:no-doc request-storage-independent?
  "Validate resolved scalar-transition evidence against its exact logical trace
  and current storage schema. An input plan alone supplies neither proof."
  [report]
  (let [proof (::db/independent-scalar? report)]
    (and (vector? proof)
         (= 2 (count proof))
         (identical? (nth proof 1) (:tx-data report))
         (identical? (nth proof 0) (schema (:store (:db-after report)))))))

(defn ^:no-doc seed-request-storage-attributes!
  "Apply the compiler's metadata-reuse decision to the existing group table.
  Seeding copies encoding fields under the current schema epoch; no request
  cache, dynamic binding or lookup provider is introduced."
  [db plan]
  (when (and txcommon/*batch-prepare*
             (instance? TxPlan plan)
             (identical? :mixed (:strategy plan))
             (.-storage? ^MixedOperands (:entries plan)))
    (s/seed-group-storage-attributes!
      (:store db) (:schema (:ctx plan))
      (.-infos ^MixedOperands (:entries plan)))))

(defn- compiled-report
  "Finalize an executor report. Executors that start their own report also
  need the original caller context restored."
  ([report route independent? ctx]
   (when report
     (cond-> (-> report
                 (dissoc ::txexec/max-eid-before ::db/independent-scalar?)
                 (assoc ::db/compiled-route route))
       independent? (assoc ::db/independent-scalar?
                           [(:schema ctx) (:tx-data report)]))))
  ([initial report route independent? ctx]
   (when report
     (compiled-report (assoc (merge initial report)
                             :db-before (:db-before initial)
                             :tx-meta (:tx-meta initial))
                      route independent? ctx))))

(defn- request-execution-report
  "Give ordered work its own resolver overlays. Collected preparation owns its
  pending indexes and restore boundary; other DB values retain their old view."
  [report]
  (if (txcommon/resolver-index-active? (:db-after report))
    report
    (update report :db-after txcommon/copy-resolver-indexes)))

(defn- execute-current-request-plan
  "Dispatch after selection has established the plan's schema and options."
  [initial plan {:keys [owned-max-eid identity-upsert? tx-time request-route]
                 :or   {identity-upsert? true}}]
  (when (::db/bound-operands? plan)
    (assert (true? (::db/bound-operands? plan))
            "Expected caller-bound transaction operands")
    (when-not (case (:strategy plan) (:scalar :blind :patch) true false)
      (throw (IllegalArgumentException.
               (str "Unsupported caller-bound transaction strategy: "
                    (:strategy plan))))))
  (if (identical? :dynamic (:strategy plan))
    (let [report (txdynamic/execute-dynamic-region
                   (request-execution-report initial) plan tx-time)]
      (observe-tx-compiler! :execute-dynamic plan)
      (assoc report ::db/compiled-route :compiled-dynamic))
    (let [db       (:db-after initial)
          before   (max (long (:max-eid db))
                        (long (or owned-max-eid
                                  (::txexec/max-eid-before initial)
                                  (i/init-max-eid (:store db)))))
          db       (assoc db :max-eid before)
          initial  (assoc initial :db-after db)
          tx-id    (inc (long (:max-tx db)))
          strategy (:strategy plan)
          route    (or request-route (txcompile/request-route
                                       plan identity-upsert?))]
      (case route
        :scalar-update
        (when-let [report
                   (if (identical? :scalar-map strategy)
                     (txexec/execute-scalar-map-report
                       initial (:entries plan) tx-id)
                     (let [offset (if (identical? :scalar-operations strategy)
                                    1 0)
                           bound  (if (or (identical? :scalar-aliases strategy)
                                          (:deferred-entity-resolution? plan))
                                    (bind-scalar-entities
                                      db plan (:schema (:ctx plan)))
                                    (when (txexec/scalar-plan-within-bound?
                                            plan before)
                                      plan))]
                       (when bound
                         (txexec/execute-scalar-report
                           initial (:entries bound) (:entity-reads bound) tx-id
                           (and *specialize-scalar-stamping?*
                                (not (:explicit-tx? plan))) offset))))]
          (observe-tx-compiler! :execute-scalar plan)
          (compiled-report
            report :compiled-scalar
            (and txcommon/*batch-prepare*
                 (> (count (:tx-data report)) 2)) (:ctx plan)))

        :scalar-map-sequence
        (when-let [report (txexec/execute-scalar-map-report
                            initial (:entries plan) tx-id)]
          (observe-tx-compiler! :execute-scalar-sequence plan)
          (compiled-report report :compiled-ordered false (:ctx plan)))

        :scalar-sequence
        (let [operands (:entries plan)]
          (when (txexec/scalar-plan-within-bound? plan before)
            (let [report (txexec/execute-scalar-sequence initial operands
                                                         tx-id)]
              (observe-tx-compiler! :execute-scalar-sequence plan)
              (compiled-report
                report :compiled-ordered false (:ctx plan)))))

        :scalar-program
        (when-let [bound (if (:resolve-ids? plan)
                           (txbind/resolve-scalar-program db plan)
                           plan)]
          (let [operands (:entries bound)]
            (when (txexec/scalar-plan-within-bound? bound before)
              (let [report (txexec/execute-scalar-program
                             initial operands tx-id)]
                (observe-tx-compiler! :execute-scalar-program bound)
                (compiled-report
                  report :compiled-ordered false (:ctx plan))))))

        (:blind-insert :identity-upsert)
        (when-let [[report upsert?]
                   (when (blind-keys-distinct? plan)
                     (if (identical? :identity-upsert route)
                       (stamp-blind-identity db plan (:tx-meta initial) false)
                       (stamp-blind-batch db plan (:tx-meta initial)
                                          identity-upsert?)))]
          (compiled-report
            initial report (if upsert? :identity-upsert :blind-insert)
            (or upsert? (false? (:has-many? plan))) (:ctx plan)))

        :ordered
        (let [report (txdynamic/execute-ordered-region
                       (request-execution-report initial) plan tx-time)]
          (observe-tx-compiler! :execute-ordered plan)
          (compiled-report initial report :compiled-ordered false (:ctx plan)))

        :ordered-program
        (let [report (txdynamic/execute-bound-program
                       (request-execution-report initial) plan tx-time)]
          (observe-tx-compiler! :execute-ordered-program plan)
          (compiled-report initial report :compiled-ordered false (:ctx plan)))

        :patch-idoc
        (when-let [report (txexec/execute-patch-region initial plan)]
          (observe-tx-compiler! :execute-patch plan)
          (compiled-report report :patch-idoc false (:ctx plan)))

        :mixed
        (do
          (seed-request-storage-attributes! db plan)
          (when-let [report (txadd/execute-current-additions
                              initial plan before)]
            (observe-tx-compiler! :execute-mixed plan)
            (compiled-report report :mixed-add true (:ctx plan))))
        nil))))

(defn- execute-request-plan
  "Validate a plan supplied directly to the dispatcher."
  [initial plan options]
  (when (current-plan? (:store (:db-after initial)) plan)
    (execute-current-request-plan initial plan options)))

(defn ^:no-doc execute-bound-request
  "Execute only operand layouts supported by the caller-binding adapter."
  [initial plan options]
  (assert (true? (::db/bound-operands? plan))
          "Expected caller-bound transaction operands")
  (execute-request-plan initial plan options))

(defn ^:no-doc execute-compiled-request
  "Execute a compiler plan after rejecting caller-bound operands."
  [initial plan options]
  (assert (not (::db/bound-operands? plan))
          "Caller-bound plan cannot enter the compiler route")
  (execute-request-plan initial plan options))

(defn- mark-simulated-tx-cache!
  [report]
  ;; Reuse the resolver's last-transition rules, including supplied stamps.
  ;; Keep simulated writes in the report's own indexes.
  (binding [txcommon/*batch-prepare* nil]
    (txcommon/stage-batch-datoms! (:db-after report) (:tx-data report) nil))
  report)

(defn- resume-captured-plan
  [outcome forms]
  (if (captured-decline? outcome)
    (let [fallback (if (txcompile/family-decline? outcome)
                     (txcompile/continue-declined-family outcome forms)
                     (:fallback outcome))]
      (observe-tx-compiler! :prepared fallback)
      fallback)
    outcome))

(defn- prepare-local-report*
  [initial forms tx-time outcome
   {:keys [stage? route? simulated? retain-staging?]
    :as options}]
  (let [db                 (:db-after initial)
        preserve-overlays? (txcommon/resolver-index-active? db)
        valid?
        (and outcome
             (or (not (txcompile/family-decline? outcome))
                 (identical? (:input outcome) forms))
             (current-plan? (:store db) outcome))
        eligible?
        (and (instance? Store (:store db))
             (fresh-request-report? initial)
             ;; Queryable simulation inside a live batch still uses
             ;; the established pending-view/flush integration.
             (not (and stage?
                       txcommon/*batch-prepare*)))
        ctx
        (if (and eligible?
                 valid?)
          (:ctx outcome)
          (prepare/make-prepare-ctx (if eligible? db (:db-before initial))))
        selected
        (when eligible?
          (if valid?
            (resume-captured-plan outcome forms)
            (let [forms (txplan/request-forms forms)]
              (when outcome (observe-tx-compiler! :recompile forms))
              (let [selected (admit db forms :resolve
                                    {:ctx ctx
                                     :request-shape (:request-shape options)})]
                (when (and selected
                           (nil? outcome))
                  (observe-tx-compiler! :prepared selected))
                selected))))
        prepared
        (when (instance? TxPlan selected)
          (let [options (cond-> (assoc options :tx-time tx-time)
                          (and (:request-route options)
                               (not (identical? selected outcome)))
                          (dissoc :request-route))]
            (if (identical? ctx (:ctx selected))
              (execute-current-request-plan initial selected options)
              (execute-request-plan initial selected options))))
        report
        (or prepared
            (do
              (when outcome
                (txcommon/materialize-pending-scalars! db))
              (let [program (if (identical? :dynamic (:strategy selected))
                              selected
                              (txcompile/compile-program
                                ctx (txplan/request-forms forms)
                                (:request-shape options)))
                    report  (txdynamic/execute-dynamic-region
                              (request-execution-report initial) program
                              tx-time)]
                (observe-tx-compiler! :execute-dynamic program)
                (cond-> report
                  route? (assoc ::db/compiled-route :compiled-dynamic)))))]
    (cond
      (and stage?
           prepared
           (not= :dynamic (:strategy selected)))
      (txexec/stage-compiled-report! report preserve-overlays?)

      simulated? (mark-simulated-tx-cache! report))
    (cond-> report
      (and (::txexec/staged-resolver-trace report)
           (not retain-staging?))
      (dissoc ::txexec/staged-resolver-trace)
      (not route?) (dissoc ::db/compiled-route)
      stage?       (dissoc ::db/independent-scalar?))))

(defn- prepare-local-report
  [initial forms tx-time outcome options]
  (let [view (:db-after initial)]
    (if (and (nil? txcommon/*batch-prepare*)
             (not (identical? txcommon/*resolver-index* (:eavt view)))
             (db/pending-tx-cache? view))
      (let [owned (txcommon/copy-resolver-indexes view)]
        (binding [txcommon/*resolver-index* (:eavt owned)]
          (prepare-local-report*
            (assoc initial :db-after owned) forms tx-time outcome options)))
      (prepare-local-report* initial forms tx-time outcome options))))

(defn ^:no-doc prepare-local-tx-data
  "Resolve one request through shared compilation and writer execution.
  Three-argument preparation returns a queryable request-local view; writer
  adapters may reuse a captured outcome and retain the existing commit staging."
  ([initial forms]
   (prepare-local-tx-data initial forms (System/currentTimeMillis)))
  ([initial forms tx-time]
   (prepare-local-report initial forms tx-time nil {:stage? true}))
  ([db forms tx-meta tx-time outcome]
   (prepare-local-tx-data db forms tx-meta tx-time outcome nil))
  ([db forms tx-meta tx-time outcome initial]
   (prepare-local-tx-data db forms tx-meta tx-time outcome initial
                          {:stage? false :owned-max-eid (:max-eid db)}))
  ([db forms tx-meta tx-time outcome initial options]
   (prepare-local-report (or initial (db/->TxReport db db [] {} tx-meta))
                         forms tx-time outcome options)))

(defn ^:no-doc remote-tx-report
  "Publish an ordinary remote transaction result through shared metadata and
  read-cache invalidation, including failures with an indeterminate outcome."
  [initial-report simulated? execute]
  (let [^DB db (:db-before initial-report)
        store  (.-store db)]
    (try
      (let [res     (execute)
            db-info (when (map? res) (:db-info res))
            res     (if db-info (dissoc res :db-info) res)
            [tx-data tempids max-eid new-attributes]
            (remote-tx-result res)
            info    (resolved-remote-db-info
                      store db (or db-info {}) max-eid simulated?)]
        (when-not simulated?
          (cache/invalidate-cache store tx-data (:last-modified info)
                                  (:max-tx info)))
        (cond->
            (assoc initial-report
                   :db-after
                   (-> (db/carry-runtime-opts (db/new-db store info db) db)
                       (assoc :max-eid (:max-eid info))
                       ;; A simulated no-op spends no transaction ID.
                       (#(if (and simulated?
                                  (seq tx-data))
                           (update % :max-tx u/long-inc)
                           %)))
                   :tx-data tx-data
                   :tempids tempids)
          (seq new-attributes) (assoc :new-attributes new-attributes)
          simulated?           mark-simulated-tx-cache!))
      (catch Throwable e
        (when-not simulated? (cache/invalidate-remote-cache! store))
        (throw e)))))

(defn transact-tx-data
  "Resolve transaction data. owned-max-eid may be supplied only for a current
  local DB view whose native writer is owned by the caller."
  ([initial-report initial-es simulated?]
   (transact-tx-data initial-report initial-es simulated? nil))
  ([initial-report initial-es simulated? owned-max-eid]
   (transact-tx-data initial-report initial-es simulated? owned-max-eid nil))
  ([initial-report initial-es simulated? owned-max-eid request-shape]
   (transact-tx-data initial-report initial-es simulated? owned-max-eid
                     request-shape nil))
  ([initial-report initial-es simulated? owned-max-eid request-shape outcome]
   (let [^DB db  (:db-before initial-report)
         store   (.-store db)
         tx-time (System/currentTimeMillis)]
     (if (db/remote-store? store)
       (remote-tx-report
         initial-report simulated?
         #(i/tx-data store (remote-tx-input initial-es) simulated?))
       (let [initial-report (cond-> initial-report
                              (some? owned-max-eid)
                              (assoc ::txexec/max-eid-before owned-max-eid))
             options        {:stage? true :request-shape request-shape}]
         (if simulated?
           (do
             (txcommon/flush-batch-prepare!)
             (let [after  (:db-after initial-report)
                   source (cond (db/pending-tx-cache? after) after
                                (db/pending-tx-cache? db)    db)
                   owned  (if source
                            (txcommon/copy-resolver-indexes
                              source (assoc after :store store))
                            (db/transfer after store))]
               (binding [txcommon/*batch-prepare*  nil
                         txcommon/*resolver-index* (:eavt owned)]
                 (prepare-local-report
                   (assoc initial-report :db-after owned) initial-es tx-time nil
                   (assoc options :simulated? true)))))
           (let [report (prepare-local-report
                          initial-report initial-es tx-time outcome options)]
             (assoc report :db-after
                    (db/commit-prepared-tx-data!
                      (:db-after report) (:tx-data report) report)))))))))

(defn transact-ack
  "Transact on a remote store without fetching a transaction report.
   Return the refreshed DB view after clearing cached reads."
  [^DB db tx-data]
  (vld/validate-tx-data-shape tx-data)
  (let [store (.-store db)
        txs   (remote-tx-input tx-data)]
    (try
      (let [response (i/tx-data-ack store txs)
            info     (:db-info response)]
        (when-not (= :transacted (:result response))
          (raise "Invalid transaction acknowledgement" {:response response}))
        (cache/invalidate-remote-ack! store info)
        (db/carry-runtime-opts (db/new-db store info db) db))
      (catch Throwable e
        (cache/invalidate-remote-cache! store)
        (throw e)))))

(defn tx-data->simulated-report
  [db tx-data]
  {:pre [(db/db? db)]}
  (vld/validate-tx-data-shape tx-data)
  (transact-tx-data (db/->TxReport db db [] {} nil) tx-data true))
