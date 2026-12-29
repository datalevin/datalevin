;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.domains
  "Bounded, query-local dimension domains for selective planning. Original
  patterns remain in the query: inferred membership is only a necessary filter."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.estimates
    :refer [estimate-link-cost materialized-output-cost selective-anchor-cost]]
   [datalevin.query.optimizer.plan-cost :refer [final-plan-cost]]
   [datalevin.query.optimizer.producer-trace :as trace]
   [datalevin.query.optimizer.schedule :as schedule]
   [datalevin.query.plan :as qplan])
  (:import
   [datalevin.parser Pattern]
   [java.nio.charset StandardCharsets]))

(def ^:private ^:const max-domain-size 128)
(def ^:private ^:const max-producer-rows 512)
(def ^:private ^:const max-path-length 4)
(def ^:private ^:const max-paths 64)
(def ^:private ^:const min-consumer-rows 4096)

(defn- index-value?
  "Limit literal domains to scalar keys whose bounded lookup does not fall
  back to a full giant-key collision scan."
  [x]
  (or (int? x) (boolean? x)
      (and (or (string? x) (keyword? x))
           (<= (alength (.getBytes ^String (str x) StandardCharsets/UTF_8))
               128))))

(defn- patterns
  [{:keys [parsed-q sources]}]
  (into []
        (keep-indexed
          (fn [idx [parsed form]]
            (when (and (instance? Pattern parsed)
                       (vector? form))
              (let [src    (dp/source-symbol (:source parsed))
                    source (get sources src)
                    [e a v :as pattern]
                    (shape/pattern-form form)
                    schema (when (db/native-tuples? source)
                             (get (db/-schema source) a))]
                (when (and (= 3 (count pattern))
                           (shape/binding-var? e)
                           (keyword? a)
                           (:db/aid schema)
                           (not (:db/noindex schema))
                           (#{:db.type/long :db.type/ref :db.type/string
                              :db.type/keyword :db.type/boolean}
                             (:db/valueType schema))
                           (or (shape/binding-var? v) (index-value? v)))
                  {:source source :src src :entity e :attr a :value v
                   :value-type (:db/valueType schema)
                   :unique? (boolean (:db/unique schema))
                   :many? (= :db.cardinality/many (:db/cardinality schema))
                   :idx idx :form form})))))
        (map vector (:qwhere parsed-q) (:qorig-where parsed-q))))

(defn- equality-classes
  "Normalize proof variables, without renaming query outputs or scoped forms."
  [patterns]
  (reduce
    (fn [classes group]
      (let [vars (mapv :value (filter #(shape/binding-var? (:value %)) group))
            members
            (into #{} (mapcat #(get classes % #{%})) vars)]
        (reduce #(assoc %1 %2 members) classes members)))
    {} (vals (group-by (juxt :src :entity :attr)
                       (remove :many? patterns)))))

(defn- representative [classes v]
  (if-let [members (classes v)] (first (sort members)) v))

(defn- population ^long [source attr value]
  (evidence/scan-size
    (evidence/planner-population source nil {:attr attr :val value})))

(defn- paths-from
  [patterns classes start]
  (let [canon #(representative classes %)
        edges (mapcat
                (fn [{:keys [source entity attr value unique?] :as pattern}]
                  (when (shape/binding-var? value)
                    (cond->
                        [(assoc pattern :from (canon entity) :to (canon value)
                                :direction :eav)]
                      ;; A short path through a fact table is not a small
                      ;; dimension producer. Reject it before reading values.
                      ;; Counts only gate admission; bounded reads still prove
                      ;; completeness if statistics underestimate the fanout.
                      (or unique?
                          (<= (population source attr nil)
                              max-producer-rows))
                      (conj (assoc pattern :from (canon value)
                                   :to (canon entity)
                                   :direction :ave)))))
                patterns)
        edges (group-by :from edges)
        start (canon start)]
    (loop [pending [[start []]]
           seen    #{start}
           result  []]
      (if (or (empty? pending) (<= max-paths (count result)))
        result
        (let [[v path]   (first pending)
              next-edges (when (< (count path) max-path-length)
                           (->> (get edges v)
                                (remove #(seen (:to %)))
                                (group-by :to) vals (map first)
                                (sort-by :to)
                                (take (- max-paths (count result)))))
              next-paths (mapv #(vector (:to %) (conj path %)) next-edges)]
          (recur (into (subvec pending 1) next-paths)
                 (into seen (map first next-paths))
                 (into result next-paths)))))))

(defn- first-bound-index
  [trace var]
  (first (keep-indexed
           (fn [i node]
             (when (some? (qplan/find-index
                            var (some-> node :steps last :cols))) i))
           trace)))

(defn candidates
  "Find short dimension paths whose key is available before a large expansion
  in the baseline plan. This discovery performs no domain materialization."
  [context]
  (let [patterns (patterns context)]
    (->> (for [[src ps]   (group-by :src patterns)
               :let       [classes (equality-classes ps)]
               trace      (get-in context [:plan src])
               anchor     ps
               :when      (not (shape/binding-var? (:value anchor)))
               :let       [anchor-idx
                           (first-bound-index trace (:entity anchor))]
               :when      (and anchor-idx
                               (< 1 (long anchor-idx)))
               [key path] (paths-from ps classes (:entity anchor))
               target     ps
               :when      (and (shape/binding-var? (:value target))
                               (= key (representative classes (:value target)))
                               (= (:value-type target)
                                  (if (= :ave (:direction (peek path)))
                                    :db.type/long (:value-type (peek path)))))
               :let       [idx (first-bound-index trace (:value target))]
               :when      (and idx
                               (< (inc (long idx)) (long anchor-idx))
                               (= idx
                                  (first-bound-index trace (:entity target))))
               :let       [idx        (long idx)
                           anchor-idx (long anchor-idx)
                           rows       (long (or (:size (nth trace idx)) 0))
                           before
                           (final-plan-cost (subvec (vec trace) 0 (inc idx)))
                           downstream
                           (- (double (final-plan-cost
                                        (subvec (vec trace) 0 anchor-idx)))
                              (double before))
                           expansion
                           (long (reduce max
                                         0
                                         (map
                                           #(long (or (:size %) 0))
                                           (subvec (vec trace)
                                                   (inc idx) anchor-idx))))]
               :when      (and (<= min-consumer-rows rows)
                               (< rows expansion)
                               (< (* rows (double c/magic-cost-pred) 4.0)
                                  downstream))]
           {:anchor          anchor :target target :path path :input-rows rows
            :downstream-cost downstream
            :equality-vars   (vec (sort (get classes (:value target)
                                             #{(:value target)})))})
         (sort-by #(count (:path %))))))

(defn next-trial
  "Budget one trial among the shortest proofs. Compare their avoidable
  work before reading any domain. Bind the anchor by clause position."
  [planned]
  (when-let [options (seq (candidates planned))]
    (let [depth   (count (:path (first options)))
          pending (get-in planned [:parsed-q :qorig-where])
          choices (for [{:keys [anchor] :as option} options
                        :while (= depth (count (:path option)))]
                    (assoc option :idx (:idx anchor) :clause (:form anchor)))
          price   (fn [{:keys [downstream-cost input-rows]}]
                    {:cost (- (double downstream-cost)) :size input-rows})]
      (schedule/next-clause :domain-trial pending choices price))))

(defn- bounded-values
  [source direction attr inputs budget]
  (let [budget (long budget)]
    (loop [inputs (seq inputs)
           values #{}
           rows   0
           probes 0]
      (if (seq inputs)
        (let [input (first inputs)]
          (when (and (< rows budget)
                     (index-value? input)
                     (or (= direction :ave)
                         (and (int? input)
                              (not (neg? (long input))))))
            (let [limit  (inc (min max-domain-size (- budget rows)))
                  datoms (if (= direction :ave)
                           (db/probe-datoms source :ave attr input nil limit)
                           (db/probe-datoms source :eav input attr nil limit))
                  n      (count datoms)
                  result
                  (into values (map (if (= direction :ave) :e :v)) datoms)]
              (when trace/*trial*
                (trace/charge! n (- (count result) (count values))))
              (when (and (< n limit)
                         (<= (count result) max-domain-size)
                         (every? index-value? result))
                (recur (next inputs) result (+ rows n) (inc probes))))))
        {:values (vec (sort values)) :rows rows :probes probes}))))

(defn seed-cost
  "Price the known point lookup before discovering its dependent keys."
  ^double [{{:keys [source attr value]} :anchor}]
  (selective-anchor-cost (population source attr value)))

(defn materialize
  "Produce a complete necessary domain within a fixed lookup/row budget.
  An overflowing prefix is discarded, never used as a membership restriction."
  [{:keys [anchor path trial-budget] :as candidate}]
  (let [{:keys [source attr value]} anchor
        budget (double (or trial-budget Double/POSITIVE_INFINITY))]
    (when-let [seed (bounded-values source :ave attr [value] max-producer-rows)]
      (loop [values (:values seed)
             steps  path
             rows   (long (:rows seed))
             cost   (+ (double (estimate-link-cost (:probes seed) (:rows seed)))
                       (materialized-output-cost (:rows seed) 1))
             stages [(assoc (dissoc seed :values) :pattern (:form anchor))]]
        (when (< cost budget)
          (if-let [{:keys [direction attr form]} (first steps)]
            (when-let [result (bounded-values source direction attr values
                                              (- max-producer-rows rows))]
              (recur (:values result) (next steps)
                     (+ rows (long (:rows result)))
                     (+ cost (double (estimate-link-cost
                                       (:probes result) (:rows result)))
                        (materialized-output-cost (:rows result) 1))
                     (conj stages (assoc (dissoc result :values)
                                         :pattern form))))
            (assoc candidate :values values :producer-cost cost
                   :producer-rows rows :stages stages)))))))

(defn profitable?
  "Use existing attribute counts to price membership and downstream savings.
  Counts select an alternative; only complete index reads establish its domain."
  [{:keys [target values producer-cost downstream-cost input-rows]}]
  (let [{:keys [source attr]} target
        producer-cost         (double producer-cost)
        downstream-cost       (double downstream-cost)
        input-rows            (long input-rows)
        total                 (population source attr nil)
        matched
        (reduce (fn [^long n value]
                  (+ n (population source attr value)))
                0 values)
        fraction              (if (pos? total)
                                (min 1.0 (/ (double matched) total))
                                1.0)
        saving                (* downstream-cost (- 1.0 fraction))
        cost                  (+ producer-cost
                                 (* input-rows (double c/magic-cost-pred)))]
    (< (* 2.0 cost) saving)))

(defn restrict-context
  [context {:keys [target values]}]
  (let [form [(list 'in (:value target) values)]]
    (-> context
        (update-in [:parsed-q :qorig-where] conj form)
        (update-in [:parsed-q :qwhere] into (dp/parse-where [form])))))
