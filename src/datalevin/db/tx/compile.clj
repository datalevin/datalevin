;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.compile
  "Transaction analysis and owned operand lowering. compile-tx is a pure probe
  without a database, writer, entity allocation, pending view or callbacks."
  (:require
   [datalevin.datom :as d]
   [datalevin.db.tx.compile.blind :as blind]
   [datalevin.db.tx.compile.mixed :as mixed]
   [datalevin.db.tx.compile.ordered :as ordered]
   [datalevin.db.tx.compile.scalar :as scalar]
   [datalevin.db.tx.compile.shared :as shared
    :refer [application-add-metadata? ctx-attr-info literal-long-id?
            literal-scalar-alias? literal-tempid-key positive-literal-id?
            snapshot-request]]
   [datalevin.db.tx.plan :as plan]
   [datalevin.prepare
    :refer [inert-scalar-value?]])
  (:import
   [datalevin.datom Datom]
   [datalevin.db.tx.plan AttrInfo BlindTemplate]
   [java.util HashMap]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def attribute-info!
  "Bind an attribute in the request's shared metadata table."
  shared/attribute-info!)

(defn scalar-update-strategy?
  [strategy]
  (case strategy
    (:scalar :scalar-operations :scalar-aliases :scalar-map) true
    false))

(defn request-route
  "Select an executor for the prepared operands. Identity ownership still
  resolves on the writer and can turn an upsert candidate into an insert."
  [plan identity-upsert?]
  (let [strategy (:strategy plan)]
    (case strategy
      :blind (if (and identity-upsert?
                      (:identity-upsert-av plan))
               :identity-upsert
               :blind-insert)
      :patch :patch-idoc
      (if (scalar-update-strategy? strategy) :scalar-update strategy))))

(defn- needs-ordinary-insert-plan?
  "Select the shared ordinary loop only for reference/tuple work that
  the blind rule cannot handle. Full eligibility remains in the region compiler;
  ordinary blind-policy declines do not acquire a different proof."
  [ctx forms]
  (when (and (identical? clojure.lang.PersistentVector (class forms))
             (nil? (meta forms)))
    (let [schema  (:schema ctx)
          sources (:db/attrTuples (:rschema ctx))]
      (boolean
        (some
          (fn [form]
            (when (and (plan/plain-map? form)
                       (nil? (meta form)))
              (reduce-kv
                (fn [_ attr value]
                  (if (and (keyword? attr)
                           (let [props (schema attr)
                                 type  (:db/valueType props)]
                             (or (contains? sources attr)
                                 (identical? :db.type/tuple type)
                                 (and (identical? :db.type/ref type)
                                      (literal-tempid-key value)))))
                    (reduced true)
                    false))
                false form))) forms)))))

(defn independent-request-shape
  "Select one materialized request family without schema reads or host methods."
  [forms]
  (when (and (identical? clojure.lang.PersistentVector (class forms))
             (nil? (meta forms))
             (pos? (count forms)))
    (loop [index 0
           kinds 0]
      (if (< index (count forms))
        (let [form (nth forms index)
              kind
              (cond
                (identical? clojure.lang.PersistentVector (class form))
                (let [n           (count form)
                      annotations (meta form)]
                  (when (and (or (= n 4) (= n 5))
                             (identical? :db/add (nth form 0))
                             (or (nil? annotations)
                                 (application-add-metadata? annotations)))
                    (let [e    (nth form 1)
                          kind (cond (positive-literal-id? e)  4
                                     (literal-scalar-alias? e) 8)]
                      (when kind
                        (cond
                          (and (= n 4)
                               (nil? annotations)) kind
                          (or (= n 4) (nil? (nth form 4))
                              (positive-literal-id? (nth form 4)))
                          (bit-or (long kind) 16))))))

                (identical? Datom (class form))
                (when (and (pos? (.-e ^Datom form))
                           (d/datom-added form)) 20)

                (plan/plain-map? form)
                (let [explicit? (contains? form :db/id)
                      eid       (:db/id form)
                      kind      (cond
                                  (or (not explicit?)
                                      (literal-tempid-key eid))     2
                                  (and (> (count form) 1)
                                       (positive-literal-id? eid))  1
                                  ;; Map IDs accept lookup refs, but unlike
                                  ;; operation
                                  ;; vectors their syntax excludes bare ident
                                  ;; keywords.
                                  (and (> (count form) 1)
                                       (vector? eid)
                                       (literal-scalar-alias? eid)) 8)]
                  (when kind
                    (cond
                      ;; New-map binding ignores annotations and retains its
                      ;; implicit-ID allocation checkpoint when compilation
                      ;; declines.
                      (= kind 2)         kind
                      (nil? (meta form)) kind
                      (application-add-metadata? (meta form))
                      (bit-or (long kind) 16)))))]
          (when kind
            (let [kinds (bit-or kinds (long kind))]
              ;; New entities mixed with aliases or supplied transaction IDs
              ;; still require ordered resolution and allocation.
              (when-not (and (pos? (bit-and kinds 2))
                             (pos? (bit-and kinds 24)))
                (recur (unchecked-inc index) kinds)))))
        (cond
          (pos? (bit-and kinds 16)) :explicit-additions
          (pos? (bit-and kinds 8))  :scalar-aliases
          (pos? (bit-and kinds 2))  (if (pos? (bit-and kinds 5)) :mixed :blind)
          (pos? (bit-and kinds 1))  :scalar
          :else                     (scalar/scalar-operations-shape forms))))))

(defn- inert-patch-value?
  [value]
  (or (nil? value) (inert-scalar-value? value)
      (and (plan/plain-map? value)
           (reduce-kv
             (fn [_ key value]
               (if (and (inert-patch-value? key)
                        (inert-patch-value? value))
                 true (reduced false)))
             true value))
      (and
        (or (identical? clojure.lang.PersistentVector (class value))
            (identical? clojure.lang.APersistentVector$SubVector (class value)))
        (every? inert-patch-value? value))))

(defn patch-attribute-info
  "Select the ordinary patch worker while leaving patch operands undemanded."
  [ctx attr operations]
  (when (and (keyword? attr)
             (not (:auto-entity-time? (:opts ctx))))
    (let [^AttrInfo info (ctx-attr-info ctx nil attr)]
      (when (and (.-patch? info)
                 ;; Lazy or host operands retain their writer checkpoint.
                 (or (nil? operations)
                     (and (vector? operations)
                          (inert-patch-value? operations))))
        info))))

(defn compile-patch-region
  "Own inert single-document patch operands. The binding adapter retains
  opaque sequence/numeric conversion at its established caller checkpoint."
  [ctx source e attr operations]
  (when (and (instance? Long e)
             (pos? (.longValue ^Long e))
             (patch-attribute-info ctx attr operations))
    (plan/patch-plan ctx source e attr operations)))

(defn- declarative-entity-syntax?
  "Keep host IDs and overflowing numbers outside admission without resolving
  IDs."
  [value]
  (or (string? value) (keyword? value)
      (literal-long-id? value)
      (and (identical? clojure.lang.PersistentVector (class value))
           (nil? (meta value))
           (= 2 (count value))
           (keyword? (nth value 0))
           (let [key (nth value 1)]
             (or (inert-scalar-value? key)
                 (and (identical? clojure.lang.PersistentVector (class key))
                      (nil? (meta key))
                      (<= 1 (count key) 8)
                      (every? #(or (nil? %) (inert-scalar-value? %)) key)))))))

(defn- declarative-map-syntax?
  [form]
  (and (plan/plain-map? form)
       (or (not (contains? form :db/id))
           (and (not (keyword? (:db/id form)))
                (declarative-entity-syntax? (:db/id form))))
       (or (nil? (meta form))
           ;; New annotated maps retain the blind normalizer's allocation path.
           (and (application-add-metadata? (meta form))
                (let [id (:db/id form)]
                  (or (positive-literal-id? id)
                      (identical? clojure.lang.PersistentVector
                                  (class id))))))))

(defn- literal-patch-form
  "Prove patch syntax once; also validate an explicitly supplied shape hint."
  [forms]
  (when (and (identical? clojure.lang.PersistentVector (class forms))
             (nil? (meta forms))
             (= 1 (count forms)))
    (let [form (nth forms 0)]
      (when (and (identical? clojure.lang.PersistentVector (class form))
                 (= 4 (count form))
                 (identical? :db.fn/patchIdoc (nth form 0))
                 (positive-literal-id? (nth form 1))
                 (keyword? (nth form 2))
                 (or (nil? (nth form 3)) (sequential? (nth form 3))))
        form))))

(defn- declarative-form-shape [form]
  (cond
    (identical? Datom (class form)) :ordered
    (plan/plain-map? form) (when (declarative-map-syntax? form) :ordered)
    (identical? clojure.lang.PersistentVector (class form))
    (let [op (nth form 0 nil)
          n  (count form)]
      (if (and (keyword? op)
               (case op
                 :db/add                                  (<= 4 n 5)
                 :db/retract                              (<= 3 n 4)
                 (:db.fn/cas :db/cas)                     (= n 5)
                 :db.fn/retractAttribute                  (= n 3)
                 (:db.fn/retractEntity :db/retractEntity) (= n 2)
                 false))
        (when
          (and (or (nil? (meta form)) (application-add-metadata? (meta form)))
               (declarative-entity-syntax? (nth form 1 nil)))
          :ordered)
        ;; Ordinary operations are four- or five-operand :db/add vectors.
        :dynamic-non-ordinary))
    ;; Preserve the runtime metadata checkpoint of an opaque IMeta form.
    (not (instance? clojure.lang.IMeta form)) :dynamic-non-ordinary))

(defn- classify-request [forms]
  (or (independent-request-shape forms)
      (when (literal-patch-form forms) :patch)
      (when (and (identical? clojure.lang.PersistentVector (class forms))
                 (nil? (meta forms))
                 (seq forms))
        (reduce (fn [_ form]
                  (let [shape (declarative-form-shape form)]
                    (if (identical? :ordered shape) shape (reduced shape))))
                :ordered forms))))

(defn dynamic-request-shape?
  "Whether admission ruled out the independently compiled request families."
  [shape]
  (or (identical? :dynamic shape) (identical? :dynamic-non-ordinary shape)))

(defn- non-ordinary-shape? [shape]
  ;; The scalar-aliases classifier saw a lookup ref or ident entity operand.
  (or (identical? :dynamic-non-ordinary shape)
      (identical? :scalar-aliases shape)))

(defn literal-request-shape
  "Recognize an independent family or declarative program without demanding
  input."
  [forms]
  (let [shape (classify-request forms)]
    (when-not (identical? :dynamic-non-ordinary shape) shape)))

(defn stable-request-shape
  "Carry a structural decision for immutable input. :dynamic-non-ordinary
  distinguishes a proven ordinary decline from an unclassified :dynamic input.
  Mutable FastLists need a writer snapshot."
  [forms]
  (when-not (identical? FastList (class forms))
    (or (classify-request forms) :dynamic)))

(defn compile-program
  "Retain original input for demanded execution. The optional shape must
  describe these same forms under this context."
  ([ctx forms] (plan/->TxPlan ctx :dynamic forms nil))
  ([ctx forms shape]
   (cond-> (compile-program ctx forms)
     (and (non-ordinary-shape? shape)
          (identical? clojure.lang.PersistentVector (class forms)))
     (assoc :ordinary-preflight-declined? true))))

(defn- compile-fallback
  [ctx forms original infos ordered? dynamic? fallback-shape]
  (let [result (when ordered?
                 (ordered/compile-ordered-region
                   ctx forms infos
                   (and dynamic?
                        (identical? forms original)
                        (not (non-ordinary-shape? fallback-shape)))))]
    (if (identical? :dynamic-non-ordinary result)
      (compile-program ctx forms result)
      ;; A declined snapshot must not freeze the live dynamic cursor.
      (or result
          (when dynamic? (compile-program ctx original fallback-shape))))))

(defn family-decline?
  [decision]
  (identical? :family-decline (:outcome decision)))

(defn continue-declined-family
  "Resume ordered/dynamic selection after an immutable request's independent
  rules declined under the same metadata snapshot."
  [decision forms]
  (or (:fallback decision)
      (let [shape (:fallback-shape decision)]
        (compile-fallback (:ctx decision) forms forms nil
                          (not (dynamic-request-shape?
                                 (:request-shape decision)))
                          true shape))))

(defn- compile-scalar-family
  [ctx forms original shape infos literal? admission?]
  (let [aliases? (identical? shape :scalar-aliases)
        full?    (or aliases? (not literal?))
        binding  (when admission? (volatile! :source))
        scalar   (scalar/compile-scalar-plan
                   ctx forms shape full? full? aliases? nil infos binding)]
    (or (when (instance? datalevin.db.tx.plan.TxPlan scalar) scalar)
        ;; A mixed update-only region requires a tuple. A completed scalar
        ;; operand buffer excludes tuples, and a repeated E/A also excludes
        ;; mixed.
        (when-not (or scalar literal? aliases?
                      (and binding
                           (or (instance? FastList @binding)
                               (identical? :duplicate @binding))))
          (mixed/compile-mixed-region ctx forms infos))
        (if admission?
          (let [decline {:outcome :scalar-decline
                         :ctx     ctx
                         :fallback
                         (or scalar
                             (compile-fallback ctx forms original infos
                                               true true shape))}]
            (if (or (:auto-entity-time? (:opts ctx))
                    (identical? :ineligible @binding)
                    (identical? :duplicate @binding))
              decline
              (assoc decline :binding @binding)))
          scalar))))

(defn compile-tx
  "Select an independent or ordered rule from a pure structural decision.
  With :dynamic? true, retain remaining input for demanded execution.
  Admission options retain declined families and pending binding work for
  this request and metadata snapshot."
  ([ctx forms] (compile-tx ctx forms {}))
  ([ctx forms {:keys [literal-shape request-shape capture-decline?]
               :as   options}]
   (let [original         forms
         forms            (snapshot-request forms)
         capture-decline? (and capture-decline?
                               (identical? original forms))
         shape            (or literal-shape request-shape
                              (classify-request forms))
         ;; Reuse each multi-form independent rule's existing metadata table if
         ;; selection proceeds to mixed/ordered rules. Singletons keep direct
         ;; attribute binding; each table belongs to this captured context.
         infos
         (when (and (identical? clojure.lang.PersistentVector (class forms))
                    (> (count forms) 1)
                    (#{:scalar :scalar-operations :scalar-aliases
                       :explicit-additions :mixed} shape))
           (HashMap.))
         selected
         (case shape
           :explicit-additions
           (scalar/compile-explicit-additions ctx forms infos)
           :patch
           (when-let [form (if (or literal-shape request-shape)
                             (literal-patch-form forms)
                             (nth forms 0))]
             (compile-patch-region
               ctx form (long (nth form 1)) (nth form 2) (nth form 3)))
           (:scalar :scalar-operations :scalar-aliases)
           (compile-scalar-family
             ctx forms original shape infos (some? literal-shape)
             (:scalar-admission? options))
           :blind
           (let [candidate (when-not (:skip-blind? options)
                             (blind/compile-blind-candidate
                               ctx forms options capture-decline?))]
             (cond
               (instance? BlindTemplate candidate)
               ;; A complete template excludes tuples and unresolved refs,
               ;; which are the only blind shapes that can use the mixed rule.
               {:outcome        :family-decline
                :ctx            ctx
                :input          forms
                :request-shape  shape
                :fallback-shape shape
                :blind-template candidate}

               (and candidate
                    (not (identical? blind/attribute-decline candidate)))
               candidate

               :else
               (or (when (needs-ordinary-insert-plan? ctx forms)
                     (mixed/compile-mixed-region ctx forms))
                   (when (identical? blind/attribute-decline candidate)
                     {:outcome                   :family-decline
                      :ctx                       ctx
                      :input                     forms
                      :request-shape             shape
                      :fallback-shape            shape
                      :blind-attribute-declined? true}))))
           :mixed
           (mixed/compile-mixed-region ctx forms infos)
           nil)
         small-unique?    (identical? blind/small-unique-decline selected)
         non-ordinary?    (identical? :dynamic-non-ordinary selected)
         fallback-shape   (if non-ordinary? selected shape)]
     (cond
       (and selected
            (not small-unique?)
            (not non-ordinary?))
       selected

       (and capture-decline?
            (#{:blind :mixed :explicit-additions} shape)
            (not small-unique?))
       {:outcome        :family-decline
        :ctx            ctx
        :input          forms
        :request-shape  shape
        :fallback-shape fallback-shape}

       (not literal-shape)
       (compile-fallback
         ctx forms original infos
         (and (not (dynamic-request-shape? shape))
              (not= false (:ordered? options))
              (not small-unique?))
         (:dynamic? options) fallback-shape)))))

(defn compile-blind-preparation
  "Select a literal plan or runtime-binding template in one operand walk.
  Call only at an admitted binding checkpoint. Annotated maps retain raw
  operands for binding; structural declines keep normal family selection.
  The pure compile-tx entry never returns a runtime-binding template."
  [ctx forms options]
  (let [candidate (blind/compile-blind-candidate ctx forms options true)]
    (cond
      (identical? blind/small-unique-decline candidate) nil
      (and candidate
           (not (identical? blind/attribute-decline candidate)))
      candidate
      ;; This same captured attempt has already declined the blind rule. Keep
      ;; normal mixed/ordered priority without rebuilding its blind operands.
      :else
      (compile-tx ctx forms (assoc options :skip-blind? true)))))
