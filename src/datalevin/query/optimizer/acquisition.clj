;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.acquisition
  "Optional planning work on a database view. Neither callback can
  authorize a semantic shortcut or change the rows read by execution."
  (:require
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.pipe :as pipe]
   [datalevin.query.optimizer.degree :as degree]
   [datalevin.query.optimizer.population :as pop])
  (:import
   [java.util List Map]))

(defn install [database role id f]
  (when-not (and (keyword? id)
                 (ifn? f))
    (throw (ex-info "Expected a component name and function" {:id id})))
  (db/with-runtime-opts
    database (assoc (db/runtime-opts database) role {:id id :invoke f})))

(defn provider [database] (db/runtime-opt database ::provider))
(defn policy [database] (db/runtime-opt database ::policy))

(defn configured? [database]
  (let [opts (db/runtime-opts database)]
    (or (::provider opts) (::policy opts))))

(defn decide
  "Ask only about optional work. The caller specifies the legal choices
  for this scope, including the default if the policy declines."
  [database request default choices]
  (if-let [{:keys [id invoke]} (policy database)]
    (let [answer (invoke (assoc request :default default :choices choices))]
      (cond
        (nil? answer) default
        (contains? choices answer) answer
        :else (throw (ex-info "Invalid evidence acquisition decision"
                              {:policy id :quantity (:quantity request)
                               :decision answer :choices choices}))))
    default))

(defn supply
  "Keep the cost of an invocation even when its answer delegates to native
  acquisition. Only an absent provider returns no response."
  [database request]
  (when-let [{:keys [id invoke]} (provider database)]
    {:answer (invoke request) :source id :work {:provider-reads 1}}))

(defn cardinality ^long [x]
  (when-not (and (int? x)
                 (<= 0 (long x)))
    (throw (ex-info "Expected a nonnegative long cardinality" {:value x})))
  (long x))

(defn supplied-count [{:keys [answer source work]}]
  (when (some? answer)
    (let [{:keys [kind value]} answer]
      (when-not (#{:exact :lower-bound :upper-bound} kind)
        (throw (ex-info "Invalid count observation" {:kind kind})))
      {:kind kind :value (cardinality value)
       :authority :advisory :source source :work work})))

(defn- read-prior
  "The search owns the ratio table. Bare attributes identify native
  population means, separate from the vector keys for observed edges."
  ^double [database ^Map ratios attr]
  (let [value (double (db/-default-ratio database attr))]
    (when ratios (.put ratios attr value))
    value))

(defn native-fanout ^double [database ^Map ratios attr]
  (if-some [prior (when ratios (.get ratios attr))]
    (double prior)
    (if (allowance/admit-prior!)
      (read-prior database ratios attr)
      (double c/magic-link-ratio))))

(defn fanout [database request ^Map ratios]
  (let [{:keys [answer source work]} (supply database request)
        attr                         (:attr request)]
    ;; Only the native prior is independent of the join population.
    (cond
      (some? answer)
      (do
        (when-not (and (number? answer)
                       (Double/isFinite (double answer))
                       (not (neg? (compare answer 0))))
          (throw (ex-info "Invalid fanout ratio" {:value answer})))
        {:kind :estimate :source source
         :value (double answer) :authority :advisory :work work})

      (and ratios
           (.containsKey ratios attr))
      {:kind :estimate :source :reuse :authority :advisory
       :value (.get ratios attr) :work (assoc work :ratio-reuses 1)}

      (not (allowance/admit-prior!))
      {:kind :unknown :source :budget :work (or work {})}

      :else
      {:kind :estimate :source :native :authority :advisory
       :value (read-prior database ratios attr)
       :work (assoc work :default-ratios 1)})))

(defn sample-ranks
  "Validate a provider's ordered, distinct ranks in the live AVE span.
  Only the engine reads the corresponding rows."
  [response {:keys [population limit]}]
  (when-some [ranks (:answer response)]
    (when-not (and (vector? ranks)
                   (<= 1 (count ranks) (long limit))
                   (every? int? ranks)
                   (apply < -1 (conj ranks population)))
      (throw (ex-info "Invalid sample ranks" {:limit limit})))
    (long-array ranks)))

(defn star-request [database e node revision population]
  (let [{:keys [attr] :as clause} (get-in node (:mpath node))]
    {:quantity   :star-sample
     :revision   revision
     :entity     (pop/describe e)
     :attr       attr
     :scope      (pop/clause clause)
     :population population
     :limit      c/init-exec-size-threshold
     :policy     (:id (policy database))}))

(defn join-context
  "One candidate owns its work ledger. The observation scope inherits
  the join's producer, target, keys and witnesses."
  [request]
  (volatile! (assoc request :observations [] :work {:degree-lookups 0})))

(defn observe! [context fact work]
  (vswap! context
          (fn [request]
            (-> request
                (update :observations conj (assoc fact :work work))
                (update :work #(merge-with + % work))))))

(defn- read-work [method n]
  (case method
    :or-build {:or-builds n}
    :or-reuse {:or-build-reuses n}
    :batch {:degree-batches 1 :batch-keys n}
    :reuse {:summary-reuses 1}
    (:scalar :cursor) {:degree-lookups n}
    :provider {:degree-values n}
    {}))

(defn- degree-values [database request keys report!]
  (when-let [{:keys [answer work]} (supply database (assoc request :keys keys))]
    (report! work)
    (when (some? answer)
      (when-not (and (vector? answer)
                     (= (count keys) (count answer)))
        (throw (ex-info "Expected one degree per key position"
                        {:positions (count keys)})))
      (mapv cardinality answer))))

(defn- supplied-degrees [database request rows index report!]
  (when (provider database)
    (let [keys (mapv #(pop/describe (aget ^objects % index)) rows)]
      (when-some [values (degree-values database request keys report!)]
        (let [total (reduce +' 0 values)]
          {:n (count values) :hits (count (filter pos? values))
           :sum (when (int? total) total)})))))

(defn conditioning [context]
  (when context
    (assoc (select-keys @context [:revision :producer :target :join-key
                                  :additional-keys :witnesses])
           :link (:scope @context))))

(defn- degree-observation
  "Decide before resolving any keys. Both direct and disjunctive lookups
  preserve the multiplicity of the producer in their posting totals.
  A nil provider sum records overflow and leaves pricing to the usual
  fallback."
  [context database attr scope charge-family measure]
  (let [request  (assoc (conditioning context)
                        :quantity :degrees :attr attr :scope scope)
        decision (decide database request :native #{:native :full :skip})
        base     (assoc (select-keys request [:quantity :revision :attr :scope])
                        :decision decision :policy (:id (policy database)))]
    (if (= :skip decision)
      (do (observe! context (assoc base :kind :unknown :source :policy) {})
          nil)
      (let [admitted (or (nil? charge-family)
                         (allowance/admit! :positions charge-family
                                           (:positions scope)))
            measured (volatile! {})
            report!  (fn
                       ([work] (vswap! measured merge work))
                       ([method n]
                        (vswap! measured merge (read-work method n)
                                {::method method})))
            summary  (when admitted (measure request decision report!))
            method   (::method @measured)
            supplied (= :provider method)
            overflow (and supplied
                          (nil? (:sum summary)))
            source   (if supplied (:id (provider database)) :index)
            fact     (assoc base :source source :method method)
            fact     (cond
                       (nil? summary)
                       (assoc base :kind :unknown :source :budget)
                       overflow
                       (assoc fact :kind :unknown :reason :overflow)
                       (:max-degree (meta summary))
                       (merge fact (meta summary) {:kind :upper-bound})
                       (zero? (long (:n summary)))
                       (assoc fact :kind :unknown)
                       :else
                       (assoc (merge fact summary)
                              :kind (if (= :result (:input scope))
                                      :exact :sample)))]
        (observe! context
                  (cond-> fact supplied (assoc :authority :advisory))
                  (dissoc @measured ::method))
        (when-not overflow summary)))))

(defn- acquire-degrees
  [context database cache tuples attr index floor side input purpose]
  (let [rows      (pipe/remove-end-scan tuples)
        n         (.size ^List rows)
        family    (if (= purpose :coverage) :coverage :degrees)
        complete? (and (= input :result)
                       (= purpose :visits))
        ;; A provider inspects keys even if it delegates. Otherwise a
        ;; native summary only needs a reservation on a cache miss.
        reserve?  (or complete? (provider database))]
    (degree-observation
      context database attr
      {:side side :input input :positions n :purpose purpose}
      (when reserve? family)
      (fn [request decision report!]
        (if-some [summary
                  (supplied-degrees database request rows index report!)]
          (do (report! :provider n) summary)
          (if complete?
            {:n n :sum (degree/total database rows attr index report!)}
            (degree/summary-cached
              database cache rows attr index
              (when (= :native decision) floor) report!
              (when-not reserve? family))))))))

(defn sample-degrees [context db cache rows attr index floor]
  (if context
    (acquire-degrees context db cache rows attr index floor
                     :producer :sample :visits)
    (degree/summary-cached db cache rows attr index floor nil :degrees)))

(defn degree-work
  "Logical count operations. One Java batch submission calls DLMDB to
  create, finish iteration and destroy the batch, plus next and count
  for each distinct hit. Quote all distinct keys until hits are known."
  [access n runs groups]
  (assoc (case access
           :posting {:degree-lookups 1}
           :ranks   {:boundary-ranks 2}
           :scalar  {:degree-lookups n}
           :cursor  {:cursor-setups 1 :degree-lookups runs}
           :batch   {:degree-batches 1 :batch-keys n
                     :batch-native-calls (+ 3 (* 2 (long groups)))})
         :degree-draws n))

(defn degree-preparer
  "Draw once before quoting. The search retains the batch across
  deferrals. Preparation is sunk even if the planner never buys it."
  [context db rows index]
  (let [draw (degree/batch-draw rows)]
    (fn [start n]
      (let [batch (draw start n)]
        (when context
          (vswap! context update :work (partial merge-with +)
                  {:degree-preparations 1 :degree-prepared-positions n}))
        (when-let [quote (degree/prepare-batch (:store db) batch index)]
          (assoc quote :rows batch))))))

(defn degree-reader
  "Read only the offered access method over the prepared positions.
  Unavailable storage paths cannot silently substitute scalar probes."
  [context db attr index]
  (fn [{:keys [access] :as offer} start]
    (when-let [summary
               (when (allowance/admit! :positions :degree-batch
                                       (long (:positions offer)))
                 (degree/read-prepared db attr index offer context))]
      (when context
        (let [{:keys [n probes matches]} summary]
          (observe! context
                    (assoc (dissoc summary :degrees)
                           :quantity :degrees :attr attr
                           :kind :sample :source :index :method access
                           :scope {:side :producer :input :sample
                                   :purpose :visits :offset start
                                   :positions n})
                    (degree-work access n probes matches))))
      (if (:degrees summary) summary (:sum summary)))))

(defn complete-total [context db cache rows attr index]
  (if context
    (:sum (acquire-degrees context db cache rows attr index nil
                           :producer :result :visits))
    (when (allowance/admit! :positions :degrees (.size ^List rows))
      (degree/total db rows attr index nil))))

(defn coverage [context db cache rows attr side input]
  (if context
    (acquire-degrees context db cache rows attr 0 nil side input :coverage)
    (degree/summary-cached db cache rows attr 0 nil nil :coverage)))

(defn or-total
  "The policy sees producer positions before resolution. A provider sees
  the distinct resolved free values, one degree per key."
  [context db sources rules cache rows link index input]
  (let [n (.size ^List rows)]
    (if context
      (let [supply? (provider db)]
        (:sum
          (degree-observation
            context db (:tgt-attr link)
            {:side :producer :input input :via :or-join
             :positions n :purpose :visits}
            :or-degrees
            (fn [request _ report!]
              (let [supply! (when supply?
                              (fn [keys]
                                (degree-values db request
                                               (mapv pop/describe keys)
                                               report!)))]
                {:n n :sum (degree/or-total db sources rules cache rows link
                                             index report! supply!)})))))
      (when (allowance/admit! :positions :or-degrees n)
        (degree/or-total db sources rules cache rows link index nil)))))

(defn ratio!
  "A reused ratio prices a new input. It cannot establish a degree bound."
  [context attr value]
  (observe! context
            {:quantity :fanout-ratio :kind :estimate :attr attr
             :revision (:revision @context) :source :reuse :value value
             :scope (:scope @context)}
            {:ratio-reuses 1}))

(defn reused-fraction [context attr purpose value]
  (when context
    (observe! context
              {:quantity :selectivity :kind :estimate :attr attr
               :purpose purpose :source :reuse :value value
               :scope (:scope @context) :revision (:revision @context)}
              {:ratio-reuses 1}))
  value)
