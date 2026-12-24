;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.envelope
  "Revised flat EAV planning envelopes. Only explicit :plan handles are opaque.
  Public source execution admits captured envelopes through this boundary."
  (:require
   [clojure.set :as set]
   [datalevin.query.access.dependency :as dependency]
   [datalevin.query.shape :as shape]
   [datalevin.query.source.contract :as contract :refer [by-variable columns!]]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.descriptor :as descriptor]
   [datalevin.query.source.permissions :as permissions]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :as value
    :refer [ensure! fail! fields! nonnegative-long? positive-long?
            unsupported!]])
  (:import
   [datalevin.utl QueryKey]))

(def ^:private request-fields
  (into (set contract/context-keys)
        [:source-symbol :source-descriptor :region-id :scope-id :clauses
         :bindings :available-inputs :required-vars :demand
         :max-alternatives]))

(def ^:private scan-numeric
  #{:startup-ns :run-ns :rows :row-bytes :requests-per-open :transfer-bytes
    :peak-retained-bytes})

(def ^:private lookup-numeric
  #{:startup-ns :per-binding-ns :rows-per-binding :row-bytes :requests-per-open
    :requests-per-binding :transfer-bytes-per-binding :peak-retained-bytes})

(defn- id? [x] (or (and (keyword? x)
                        (seq (name x))) (and (string? x)
                                             (seq x))))

(defn- pattern-types
  [request clauses check!]
  (reduce
    (fn [types clause]
      (if (= :pattern (:kind clause))
        (reduce
          (fn [types [term column]]
            (if (= :var (first term))
              (let [variable (second term)]
                (when-let [previous (get types variable)]
                  (ensure! (= (:type previous) (:type column)) :planning))
                (assoc types variable
                       (assoc column
                              :variable variable
                              :nullable?
                              (and (:nullable? column)
                                   (get-in types [variable :nullable?] true)))))
              types))
          types
          (map vector
               (:terms clause)
               (contract/pattern-columns
                 (contract/pattern-source-info request clause) clause check!)))
        types))
    {} clauses))

(defn- region-descriptors!
  [sources source-symbol primary descriptor! check!]
  (ensure! (and (vector? sources)
                (<= 2 (count sources) 32))
           :planning)
  (let [by-symbol
        (reduce
          (fn [by-symbol {:keys [symbol descriptor] :as entry}]
            (check!)
            (fields! entry #{:symbol :descriptor} #{} :planning)
            (ensure! (and (shape/source? symbol)
                          (not (contains? by-symbol symbol)))
                     :planning)
            (when-not (identical? descriptor primary)
              (descriptor! descriptor check!)
              (ensure!
                (and (= (:source-instance-id primary)
                        (:source-instance-id descriptor))
                     (= (:compute-context-id primary)
                        (:compute-context-id descriptor)))
                :planning))
            (assoc by-symbol symbol descriptor))
          {} sources)]
    (ensure! (identical? primary (get by-symbol source-symbol)) :planning)
    by-symbol))

(defn- pattern-vars!
  [visible clause primary by-symbol check!]
  (fields! clause #{:id :kind :terms} (if by-symbol #{:source-symbol} #{})
           :planning)
  (let [info    (if by-symbol
                  (or (get by-symbol (:source-symbol clause))
                      (fail! :query-source/invalid :planning))
                  primary)
        columns (contract/pattern-columns info clause check!)
        terms   (:terms clause)]
    (reduce-kv
      (fn [visible i column]
        (let [[tag x] (nth terms i)]
          (case tag
            :var    (conj visible x)
            ;; Constants may compare equal across numeric representations.
            :const
            (do (ensure!
                  (not (value/disjoint-constant? (:type column) x check!))
                  :planning)
                visible)
            :ignore visible)))
      visible columns)))

(defn- predicate-vars!
  [needed {:keys [operator semantics-version args] :as clause} descriptor
   check!]
  (fields! clause #{:id :kind :operator :semantics-version :args} #{} :planning)
  (when-not (and (#{:= :not= :< :<= :> :>= :like :not-like :like-any :in
                    :not-in}
                   operator)
                 (= 1 semantics-version))
    (unsupported!))
  (ensure! (and (vector? args)
                (= 2 (count args)))
           :planning)
  (when (= :like-any operator)
    (ensure!
      (contains? (:datalevin.query.source/predicate-prefilters descriptor)
                 :like-any)
      :planning))
  (reduce
    (fn [needed term]
      (check!)
      (ensure! (and (vector? term)
                    (= 2 (count term)))
               :planning)
      (let [[tag x] term]
        (case tag
          :var   (do (ensure! (shape/free-var? x) :planning) (conj needed x))
          :const (do (value/value-charge x (fn [_] (check!))) needed)
          (fail! :query-source/invalid :planning))))
    needed args))

(defn- request-clauses!
  [{:keys [clauses available-inputs required-vars bindings source-descriptor]}
   by-symbol check!]
  (columns! available-inputs check!)
  (loop [i              0
         by-id          {}
         visible        (into #{} (map :variable) available-inputs)
         predicate-vars #{}
         pattern?       false]
    (if (< i (count clauses))
      (let [clause (nth clauses i)
            id     (:id clause)]
        (check!)
        (ensure! (and (nonnegative-long? id)
                      (not (contains? by-id id)))
                 :planning)
        (let [by-id (assoc by-id id clause)]
          (case (:kind clause)
            :pattern
            (recur (inc i) by-id
                   (pattern-vars!
                     visible clause source-descriptor by-symbol check!)
                   predicate-vars true)
            :predicate
            (recur (inc i) by-id visible
                   (predicate-vars!
                     predicate-vars clause source-descriptor check!)
                   pattern?)
            (fail! :query-source/invalid :planning))))
      (do
        ;; A predicate can precede the pattern that supplies its variables.
        (ensure! (and pattern?
                      (set/subset? required-vars visible)
                      (set/subset? predicate-vars visible))
                 :planning)
        (doseq [[variable x] bindings]
          (ensure! (contains? visible variable) :planning)
          (value/value-charge x (fn [_] (check!))))
        by-id))))

(defn- request*!
  [runtime request descriptor!]
  (let [ctl    (:control runtime)
        check! #(control/check-active! ctl)
        {:keys [source-symbol source-descriptor features clauses bindings
                required-vars]}
        request]
    (check!)
    (fields! request request-fields #{} :planning)
    (ensure!
      (and (= 2 (:spi-version request))
           (identical? ctl (:control request))
           (= (:query-id runtime) (:query-id request))
           (= (control/limits ctl) (:limits request))
           (#{:snapshot :statement :best-effort} (:consistency request))
           (set? features)
           (every? keyword? features))
      :planning)
    (ensure!
      (and (shape/source? source-symbol)
           (nonnegative-long? (:region-id request))
           (= (:scope-id request) (get-in source-descriptor [:scope :id]))
           (positive-long? (:max-alternatives request))
           (= {:quality :exact :ordering [] :offset 0 :limit nil}
              (:demand request)))
      :planning)
    (ensure! (and (vector? clauses)
                  (pos? (count clauses))
                  (value/plain-map? bindings)
                  (set? required-vars))
             :planning)
    (descriptor! source-descriptor check!)
    (ensure! (and (set/subset? features (:features source-descriptor))
                  (set/subset? (:required-features source-descriptor)
                               features))
             :planning)
    (let [by-symbol
          (when-let [sources (:datalevin.query.source/region-sources request)]
            (region-descriptors!
              sources source-symbol source-descriptor descriptor! check!))]
      {:request    request :check! check!
       :by-id      (request-clauses! request by-symbol check!)
       :available  (by-variable (:available-inputs request))
       :bound-vars (set (keys bindings))})))

(defn request!
  "Validate an admitted request and its descriptors at the public boundary."
  [runtime request]
  (:request (request*! runtime request descriptor/source-info!)))

(defn- validate-captured-request!
  "Validate a core-built request using descriptors already owned and validated
  by capture!. The supplied entries must be the compilation/session entries;
  require object identity, so a replacement descriptor cannot bypass checks."
  [runtime request entries]
  (request*! runtime request
    (fn [info check!]
      (check!)
      (ensure! (some #(identical? info (:descriptor %)) entries) :planning))))

(defn captured-request-index!
  "Retain a validated core request index until schedule selection finishes."
  [runtime request entries]
  (let [index (validate-captured-request! runtime request entries)
        size  (+ 256
                 (* 64 (+ (count (:by-id index))
                          (count (:available index))
                          (count (:bound-vars index)))))]
    (assoc index :release! (rt/retain-bytes! runtime size))))

(defn captured-request!
  [runtime request entries]
  (:request (validate-captured-request! runtime request entries)))

(defn estimate!
  "Validate the two revised estimate shapes without replacing unknowns or
  converting them into native optimizer scores. Staleness is advisory."
  [estimate dependent? check!]
  (let [numeric (if dependent? lookup-numeric scan-numeric)]
    (fields! estimate (into numeric [:confidence :provenance]) #{} :planning)
    (ensure! (#{:unknown :low :medium :high} (:confidence estimate)) :planning)
    (doseq [key numeric]
      (check!)
      (let [n (get estimate key)]
        (ensure!
          (or (nil? n)
              (and (number? n)
                   (cond (instance? Double n) (Double/isFinite (double n))
                         (instance? Float n)  (Float/isFinite (float n))
                         :else                true)
                   (not (neg? (compare n 0)))))
          :planning)))
    (when (every? #(nil? (get estimate %)) numeric)
      (ensure! (= :unknown (:confidence estimate)) :planning))
    (let [provenance (:provenance estimate)]
      (fields! provenance #{:kind :id :observed-at-ms :valid-for-ms} #{}
               :planning)
      (ensure!
        (and (#{:exact :statistics :heuristic :unknown} (:kind provenance))
             (or (nil? (:id provenance)) (string? (:id provenance)))
             (every?
               #(or (nil? %) (nonnegative-long? %))
               [(:observed-at-ms provenance) (:valid-for-ms provenance)]))
        :planning))
    estimate))

(defn- alternative!
  [{:keys [request available bound-vars check!] clauses :by-id} alternative
   consumption]
  (fields! alternative #{:id :plan :covers :prefilters :requires :columns
                         :properties :estimate :explain
                         :scope-id :completion :constraints :access} #{}
           :planning)
  (let [{:keys [covers prefilters requires columns properties constraints
                access]} alternative]
    (ensure!
      (and (id? (:id alternative))
           (some? (:plan alternative))
           (= (:scope-id request) (:scope-id alternative))
           (= :all-bindings (:completion alternative))
           (set? covers)
           (set? prefilters))
      :planning)
    (ensure! (every? #(contains? clauses %) covers) :planning)
    (ensure! (every? #(and (not (contains? covers %))
                           (= :predicate (:kind (clauses %))))
                     prefilters)
             :planning)
    (columns! requires check!)
    (columns! columns check!)
    (fields! properties #{:replay :ordering :blocking-state}
             #{:consumption-group}
             :planning)
    (ensure!
      (and (#{:identical :unstable} (:replay properties))
           (= [] (:ordering properties))
           (= :none (:blocking-state properties)))
      :planning)
    (fields! constraints #{:max-binding-rows :max-binding-bytes
                           :max-request-binding-rows} #{}
             :planning)
    (ensure!
      (every? positive-long?
              (map constraints [:max-binding-rows :max-binding-bytes
                                :max-request-binding-rows]))
      :planning)
    (fields! access #{:kind :anchor-clause} #{} :planning)
    (let [patterns     (filterv #(= :pattern (:kind %)) (map clauses covers))
          anchor       (clauses (:anchor-clause access))
          required     (by-variable requires)
          output       (by-variable columns)
          types        (pattern-types request patterns check!)
          supplied     (into (into bound-vars (keys required)) (keys output))
          covered-vars (into #{}
                             (mapcat contract/variables)
                             (map clauses covers))
          needed       (if (= (count covers) (count clauses))
                         (:required-vars request)
                         (into (:required-vars request)
                               (comp (remove #(contains? covers (:id %)))
                                  (mapcat contract/variables))
                               (vals clauses)))]
      (ensure!
        (and (contains? covers (:anchor-clause access))
             (= :pattern (:kind anchor))
             (#{:entity-lookup :value-lookup :attribute-enumeration :join}
               (:kind access)))
        :planning)
      (when (= :join (:kind access))
        (ensure!
          (and (:datalevin.query.source/region-sources request)
               (seq requires)
               (> (count (set (map :source-symbol patterns))) 1))
          :planning))
      (when (and (not= :join (:kind access))
                 (> (count patterns) 1))
        (let [[tag x] (first (:terms anchor))
              entity-type
              (:type (first
                       (contract/pattern-columns
                         (contract/pattern-source-info request anchor)
                         anchor check!)))]
          (ensure!
            (and (#{:var :const} tag)
                 (every?
                   (fn [pattern]
                     (let [[other-tag y] (first (:terms pattern))]
                       (and (= tag other-tag)
                            (= entity-type
                               (:type (first
                                        (contract/pattern-columns
                                          (contract/pattern-source-info
                                            request pattern)
                                          pattern check!))))
                            (if (= :const tag)
                              (QueryKey/equiv x y)
                              (= x y)))))
                   patterns))
            :planning)))
      (doseq [[variable column] required]
        (check!)
        (ensure! (dependency/supplies? (get available variable) column)
                 :planning))
      (doseq [[variable column] output]
        (check!)
        (let [expected (or (get types variable) (get required variable))]
          (ensure!
            (and expected
                 (= (:type expected) (:type column))
                 (= (:nullable? expected) (:nullable? column)))
            :planning)))
      (ensure! (set/subset? (set/intersection covered-vars needed) supplied)
               :planning)
      (doseq [id    (set/union covers prefilters)
              :let  [clause (clauses id)]
              :when (= :predicate (:kind clause))]
        (ensure! (set/subset? (contract/variables clause) supplied) :planning))
      (when-let [position (case (:kind access)
                            :entity-lookup 0
                            :value-lookup  2
                            nil)]
        (let [[tag x] (nth (:terms anchor) position)]
          (ensure!
            (or (= :const tag)
                (and (= :var tag)
                     (or (contains? (:bindings request) x)
                         (contains? required x))))
            :planning))))
    (permissions/planning-permission consumption alternative)
    (estimate! (:estimate alternative) (boolean (seq requires)) check!)
    (fields! (:explain alternative) #{:label} #{} :planning)
    (ensure!
      (and (string? (get-in alternative [:explain :label]))
           (seq (get-in alternative [:explain :label])))
      :planning)
    alternative))

(defrecord ^:private CapturedResponse [control query-id state])

(defn capture-indexed-response!
  "Admit and validate every candidate, including discarded vector backing.
  Capture detached envelopes while leaving :plan handles opaque and borrowed.
  No cursor, request permit or one-shot consumption is acquired here."
  [runtime {:keys [request] :as index} response consumption]
  (let [ctl       (:control runtime)
        check!    #(control/check-active! ctl)
        transient (volatile! [])
        copies    (volatile! [])
        container (volatile! nil)
        success?  (volatile! false)
        admit!
        (fn [metadata overhead]
          (vswap! transient conj (rt/charge-metadata!
                                   runtime metadata :planning overhead)))]
    (try
      (check!)
      (ensure!
        (and (identical? ctl (:control request))
             (= (:query-id runtime) (:query-id request)))
        :planning)
      (fields! response #{:alternatives} #{} :planning)
      (let [alternatives (:alternatives response)]
        (ensure!
          (and (vector? alternatives)
               (<= (count alternatives) (long (:max-alternatives request))))
          :planning)
        (admit! (dissoc response :alternatives) 512)
        ;; A subvector's hidden alternatives remain reachable until capture.
        ;; Inspect every retained parent; only each explicit plan slot is
        ;; opaque.
        (loop [items alternatives]
          (admit! (meta items) (+ 320 (* 64 (count items))))
          (doseq [alternative items]
            (ensure! (value/plain-map? alternative) :planning)
            (admit! (dissoc alternative :plan) 512))
          (when-let [parent (value/vector-parent items)] (recur parent)))
        (ensure! (= (count alternatives) (count (set (map :id alternatives))))
                 :planning)
        (doseq [alternative alternatives]
          (check!)
          (alternative! index alternative consumption))
        (vreset! container (control/reserve!
                             ctl {:retained-bytes
                                  (+ 1024 (* 128 (count alternatives)))}))
        (let [owned    (mapv
                         (fn [alternative]
                           (let [metadata (dissoc alternative :plan)
                                 token    (rt/charge-copy! runtime metadata)]
                             (vswap! copies conj token)
                             (assoc (value/owned-copy metadata check!)
                                    :plan (:plan alternative))))
                         alternatives)
              ;; Only the core planning path owns a retained request index.
              state    (atom {:phase        :captured
                              :index        (when (:release! index) index)
                              :alternatives owned
                              :container    @container
                              :charges      (zipmap (map :id owned) @copies)})
              captured (->CapturedResponse ctl (:query-id runtime) state)]
          (rt/own!
            runtime
            #(let [previous (first
                              (swap-vals! state
                                          (constantly {:phase :closed})))]
               (when-let [token (:container previous)]
                 (control/release! token))
               (doseq [token (vals (:charges previous))]
                 (control/release! token))))
          (vreset! success? true)
          captured))
      (finally
        (doseq [token @transient] (control/release! token))
        (when-not @success?
          (when-let [token @container] (control/release! token))
          (doseq [token @copies] (control/release! token)))))))

(defn capture-response!
  "Validate a raw request and capture its provider response."
  [runtime request response consumption]
  (capture-indexed-response!
    runtime (request*! runtime request descriptor/source-info!)
    response consumption))

(defn- response-state
  [runtime captured]
  (control/check-active! (:control runtime))
  (ensure! (and (instance? CapturedResponse captured)
                (identical? (:control runtime) (:control captured))
                (= (:query-id runtime) (:query-id captured)))
           :planning)
  (let [state @(:state captured)]
    (ensure! (not= :closed (:phase state)) :planning)
    state))

(defn alternatives
  "Borrow captured envelopes until selection or runtime close."
  [runtime captured]
  (:alternatives (response-state runtime captured)))

(defn indexed-alternatives
  "Borrow validated alternatives for the same index, before selection."
  [runtime index captured]
  (let [state (response-state runtime captured)]
    (ensure! (and index
                  (= :captured (:phase state))
                  (identical? index (:index state)))
             :planning)
    (:alternatives state)))

(defn select!
  "Retain only selected envelopes and release discarded candidates. Selection
  is final; all response validation and complete-query audits precede this
  call."
  [runtime captured selected-ids]
  (let [candidates (alternatives runtime captured)
        state      (:state captured)
        ids        (set selected-ids)
        by-id      (into {} (map (juxt :id identity)) candidates)]
    (ensure! (and (vector? selected-ids)
                  (= (count selected-ids) (count ids))
                  (set/subset? ids (set (keys by-id))))
             :planning)
    (let [before   @state
          selected (mapv by-id selected-ids)
          container
          (if (= (count selected) (count candidates))
            (:container before)
            (do (control/release! (:container before))
                (control/reserve!
                  (:control runtime)
                  {:retained-bytes (+ 1024 (* 128 (count selected)))})))
          after    {:phase        :selected
                    :alternatives selected
                    :container    container
                    :charges      (select-keys (:charges before) ids)}]
      (try
        (ensure!
          (and (= :captured (:phase before))
               (compare-and-set! state before after))
          :planning)
        (catch Throwable e
          (control/release! container)
          (throw e)))
      (doseq [[id token] (:charges before)
              :when      (not (contains? ids id))]
        (control/release! token))
      selected)))
