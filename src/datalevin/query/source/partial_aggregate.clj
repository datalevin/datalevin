;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.partial-aggregate
  "Distribute a grouped decimal SUM over explicitly disjoint union witnesses."
  (:require
   [clojure.set :as set]
   [datalevin.parser :as parser]
   [datalevin.query.source.contract :as contract]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.diagnostics :as diagnostics]
   [datalevin.query.source.region :as region]
   [datalevin.query.source.relational :as relational]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.session :as session]
   [datalevin.relation :as relation])
  (:import
   [datalevin.parser Constant Function Predicate]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- sum-union
  [{:keys [sites parsed rules]}]
  (when (and (= 1 (count sites))
             (= 1 (count (:qwhere parsed)))
             (seq (:qwith parsed))
             (empty? (:qhaving parsed))
             (empty? rules))
    (let [site (first sites)]
      (when (and (= :union (:kind site))
                 (= 0 (:parent-region site))
                 (empty? (:required-inputs site))
                 (<= 2 (count (:branches site)) 8))
        site))))

(defn- grouped-sum-elements
  [parsed]
  (let [elements (mapv relational/projection
                       (parser/find-elements (:qfind parsed)))
        sum?     #(= :sum (:operator %))]
    (when (and (< 1 (count elements))
               (= 1 (count (filter sum? elements)))
               (every? #(or (= :variable (:kind %)) (sum? %)) elements))
      elements)))

(defn- branch-tag
  [region]
  (let [[clause & others] (remove #(instance? Predicate (:node %))
                                  (:core-clauses region))
        ground            (:node clause)]
    (when (and (instance? Function ground)
               (empty? others)
               (= 'ground (get-in ground [:fn :symbol])))
      (let [[arg :as args] (:args ground)]
        (when (and (= 1 (count args))
                   (instance? Constant arg)
                   (int? (:value arg)))
          [(get-in ground [:binding :variable :symbol])
           (:value arg)])))))

(defn- disjoint-tags
  [regions witnesses]
  (let [tags     (mapv branch-tag regions)
        variable (ffirst tags)]
    (when (and (contains? witnesses variable)
               (every? #(= variable (first %)) tags))
      (let [values (mapv second tags)]
        (when (apply distinct? values)
          {:variable variable :values values})))))

(defn- branch-request
  [region entries tag required template]
  (let [patterns (mapv #(assoc (:clause %) :source-symbol (:source-symbol %))
                       (:patterns region))
        types    (contract/variable-types entries patterns)
        elements (:find template)]
    (when (and (not (contains? types tag))
               (every? #(contains? types %) required)
               (every? #(= 1 (count %)) (vals types))
               (every?
                 (fn [{:keys [variable kind]}]
                   (if (= kind :aggregate) (= #{:bigdec} (types variable))
                       (#{#{:long} #{:string}} (types variable))))
                 elements))
      ;; The tag accounts for one core clause. Every other clause must lower
      ;; to a predicate before the provider can compute the subtotal.
      (let [n       (dec (count (:core-clauses region)))
            filters (when (pos? n)
                      (region/predicate-clauses region (set (keys types))))]
        (when (= n (count filters))
          (assoc template
                 :columns
                 (mapv
                   (fn [{:keys [variable kind]}]
                     {:variable  variable
                      :nullable? false
                      :type      (if (= kind :aggregate)
                                   :data
                                   (first (types variable)))})
                   elements)
                 :sources (mapv #(select-keys % [:descriptor :symbol])
                                entries)
                 :clauses (into patterns filters)))))))

(defn- branch-plan!
  [runtime groups region tag required template parsed]
  (let [facts (:patterns region)]
    (when-let [group (groups (:source-symbol (first facts)))]
      (let [aliases (into #{} (map :source-symbol) facts)
            entries (filterv #(aliases (:symbol %)) (:entries group))]
        ;; Prepared groups have one entry per source alias.
        (when (= (count entries) (count aliases))
          (when-let [request (branch-request
                               region entries tag required template)]
            (relational/local-plan!
              runtime group (:source (first entries))
              (merge (:request group) request) parsed)))))))

(defn- run-plans!
  [runtime prepared parsed outputs tag plans execute? finish!]
  (let [sessions (session/acquire! runtime prepared)
        acquired (session/groups-by-alias sessions)
        result
        (when execute?
          (let [rows (FastList.)
                vars (conj outputs tag)]
            (doseq [plan plans
                    :let [alias  (get-in plan [:request :sources 0 :symbol])
                          values (relational/rows!
                                   runtime (assoc plan :group (acquired alias)))
                          token  (control/reserve!
                                   (:control runtime)
                                   {:retained-bytes
                                    (* (count values)
                                       (+ 128 (* 16 (count vars))))})
                          _      (rt/own! runtime #(control/release! token))]
                    row  values]
              (control/check-active! (:control runtime))
              (.add rows (object-array (conj row (:tag-value plan)))))
            ;; Equal subtotals on two channels must both enter the final sum.
            (finish! (assoc parsed :qwith [(parser/->Variable tag)])
                     (relation/relation! (zipmap vars (range)) rows))))]
    (when (:diagnostics runtime)
      (diagnostics/sources! runtime (session/explain! runtime sessions))
      (diagnostics/region!
        runtime
        {:program-id (diagnostics/program! runtime)
         :region-id  0
         :policy     :distributed-sum
         :selection  :planner
         :steps
         (mapv
           (fn [plan]
             {:source-symbol  (get-in plan [:request :sources 0 :symbol])
              :alternative-id "grouped-sum"
              :covers         (set (map :id (get-in plan [:request :clauses])))
              :access         {:kind :relational}
              :columns        (get-in plan [:request :columns])}) plans)
         :operators  []}))
    {:result result}))

(defn- plan-union!
  [runtime compiled prepared site elements execute? finish!]
  (let [parsed    (:parsed compiled)
        outputs   (mapv :variable elements)
        wanted    (set outputs)
        witnesses (into #{} (map :symbol) (:qwith parsed))
        regions   (:regions compiled)]
    (when (and (= (count elements) (count wanted))
               (set/subset? (into witnesses wanted) (:exports site))
               (every? #(<= (count (:patterns %)) 48) regions))
      (let [branches (mapv #(nth regions %) (:branches site))]
        (when-let [{tag :variable values :values}
                   (disjoint-tags branches witnesses)]
          (let [pattern-count (long
                                (reduce + (map #(count (:patterns %)) regions)))
                reservation   (control/reserve!
                                (:control runtime)
                                {:retained-bytes (+ 8192
                                                    (* 2048 pattern-count))})
                _             (rt/own! runtime #(control/release! reservation))
                groups        (session/groups-by-alias (:groups prepared))
                with          (disj witnesses tag)
                required      (into with wanted)
                template      {:mode              :relational
                               :semantics-version 1
                               :bindings          {}
                               :find              elements
                               :with              (vec (sort with))}
                branch-query  (parser/map->Query
                                {:qfind (parser/->FindRel
                                          (mapv parser/->Variable outputs))})
                plans
                (reduce
                  (fn [plans [branch value]]
                    (if-let [plan (branch-plan!
                                    runtime groups branch tag required template
                                    branch-query)]
                      (conj plans (assoc plan :tag-value value))
                      (reduced nil)))
                  [] (map vector branches values))]
            (when plans
              (run-plans!
                runtime prepared parsed outputs tag plans execute?
                finish!))))))))

(defn try-plan!
  [runtime {:keys [compiled prepared]} input execute? finish!]
  (when (< 1 (count (:groups prepared)))
    (when-let [site (sum-union compiled)]
      (when (and (relational/independent-input? input)
                 (nil? *math-context*)
                 (empty? (:native-extrema prepared))
                 (empty? (:ignore-nil-extrema prepared)))
        (when-let [elements (grouped-sum-elements (:parsed compiled))]
          (plan-union!
            runtime compiled prepared site elements execute? finish!))))))
