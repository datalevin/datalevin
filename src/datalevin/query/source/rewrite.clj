;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.rewrite
  "Place and execute aggregate and rule alternatives of a captured query."
  (:require
   [datalevin.inline :as inl]
   [datalevin.parser :as parser]
   [datalevin.query.source :as source]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.input-program :as input-program]
   [datalevin.query.source.pre-aggregate :as pre-aggregate]
   [datalevin.query.source.program :as program]
   [datalevin.query.source.relational :as relational]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.session :as session]
   [datalevin.spill :as spill])
  (:import
   [clojure.lang IPersistentCollection]
   [datalevin.parser Aggregate And FindExpr Function Not Or Pattern Predicate
    RuleExpr SrcVar Variable]))

(defn- estimate!
  [runtime query arguments]
  (rt/with-workspace runtime
    #(:estimate (program/price-stage! % query arguments nil))))

(defn- call-shape
  "Show parsed operators and variables. A literal is opaque even when its
  value looks like query syntax."
  [node]
  (letfn [(argument [arg]
            (cond
              (or (instance? Variable arg) (instance? SrcVar arg))
              (:symbol arg)
              (or (instance? Aggregate arg) (instance? FindExpr arg))
              (call-shape arg)
              :else '_))]
    (apply list (get-in node [:fn :symbol] '_) (map argument (:args node)))))

(defn- clause-shape
  [form node]
  (let [src    (get-in node [:source :symbol])
        prefix (if src [src] [])]
    (cond
      (instance? Pattern node)
      (into prefix
            (map-indexed
              (fn [i term]
                (if (and (= 1 i)
                         (keyword? (:value term)))
                  (:value term)
                  (:symbol term '_))))
            (:pattern node))

      (instance? RuleExpr node)
      (apply list (into (conj prefix (get-in node [:name :symbol]))
                        (map #(:symbol % '_)) (:args node)))

      (instance? Predicate node) [(call-shape node)]
      (instance? Function node)
      [(call-shape node) (parser/source (:binding node))]

      (or (instance? Not node) (instance? Or node) (instance? And node))
      ;; The validated prefix contains only the optional source, logical
      ;; operator and join variables. Only the body consists of clauses.
      (let [body           (:clauses node)
            [header forms] (split-at (- (count form) (count body)) form)]
        (apply list (concat header (map clause-shape forms body))))

      :else '_)))

(defn- structure
  "Show generated query structure without options or literal arguments."
  [{:keys [where having] :as query}]
  (let [clauses (when where (input-program/parse! parser/parse-where where))
        preds   (input-program/parse! parser/parse-having having)]
    (cond-> (select-keys query [:find :with :in])
      where  (assoc :where (mapv clause-shape where clauses))
      having (assoc :having (mapv #(vector (call-shape %)) preds)))))

(def ^:private semijoin-key :datalevin.query.source/semijoin-values)

(def ^:private max-key-values
  "Most key rows a key pass returns; with more, the part runs unnarrowed."
  65536)

(def ^:private key-retained-bytes
  "The key pass's retained-bytes cap, below the query's own."
  (* 256 1024 1024))

(def ^:private key-ratio
  "Hand key values to a source only when its estimated groups outnumber
  them this many times."
  8)

(defn- key-rows
  "Read narrowing keys on the same sessions as the query they restrict.
  Hold back excess workspace during this pass to enforce its smaller cap."
  [runtime query outer-args]
  (let [ctl    (:control runtime)
        limit  (long (:retained-bytes (control/limits ctl)))
        excess (max 0 (- limit (long key-retained-bytes)))
        token  (control/reserve! ctl {:retained-bytes excess})]
    (try
      (let [rows (program/stage!
                   (assoc runtime :intermediate? true)
                   (-> query
                       (assoc :limit (inc (long max-key-values)))
                       (assoc-in [:query-source :planning :prefer-joins?] true))
                   outer-args)]
        (when (<= (count rows) (long max-key-values))
          (mapv vec rows)))
      (finally (control/release! token)))))

(defn- key-query
  [entries {:keys [source] :as part}]
  (let [entry (some #(when (= source (:symbol %)) %) entries)]
    (when (and (relational/supports-values? entry)
               (inl/implements-protocol? source/IRelationalQuerySource
                                         (:source entry)))
      (pre-aggregate/rest-keys part))))

(defn- key-pass
  "Defer the read until the selected aggregate has a usable estimate.
  Only failures during the optional read allow a retry without keys."
  [runtime plan retry {:keys [source outer-args]} {:keys [query variables]}]
  (when (and query
             (inl/implements-protocol?
               source/IRelationalEstimateSession
               (get-in runtime [::session/groups source :session]))
             (session/repeatable-inputs? runtime (:in query)))
    {:variables variables
     :read! (fn []
              (vreset! retry [:keys plan])
              (let [rows (key-rows runtime query outer-args)]
                (vreset! retry nil)
                rows))}))

(defn- source-part
  "Use the priced plan unless semijoin keys change the source request."
  [runtime {:keys [inner inner-args priced]} pass explain-options]
  (let [price  (or priced
                   (when pass
                     (program/price-stage! runtime inner inner-args
                                           explain-options)))
        groups (get-in price [:estimate :rows])
        tuples (when (and pass
                          groups
                          (pos? (double groups)))
                 ((:read! pass)))
        values (when (and tuples
                          (< (* (long key-ratio) (count tuples))
                             (double groups)))
                 {:variables (:variables pass) :tuples tuples})]
    {:execute (if (and price
                       (not values))
                (:execute price)
                #(program/stage! (cond-> runtime
                                   values (assoc semijoin-key values))
                                 inner inner-args
                                 {:explain-options explain-options
                                  :with-result? true}))
     :key-values (when values (count tuples))}))

(defn- pre-aggregated
  [runtime {:keys [inner outer outer-args] :as part} mode pass]
  (let [explain (:explain-options mode)
        stage   (source-part (assoc runtime :intermediate? true)
                             part pass explain)
        result  ((:execute stage))
        rows    (if explain (or (second result) []) result)
        final   (program/stage! runtime outer (conj outer-args rows) mode)]
    (cond-> final
      explain
      (assoc :pre-aggregate {:inner       (first result)
                             :inner-query (structure inner)
                             :outer-query (structure outer)
                             :key-values  (:key-values stage)}))))

(defn- fused-key-pass
  "Read keys for a fused pair only if it can use both variants' keys on the
  key variables they share, under the present variant's names. The fused
  attribute's own variable cannot narrow it, since the absent variant's
  rows have it nil. Nil without both variants' keys or a shared one."
  [variants {:keys [present absent inner at]} passes]
  (let [p (get passes present)
        a (get passes absent)]
    (when (and p
               a)
      (let [at      (long at)
            found   (:find inner)
            v       (nth found at)
            ;; The absent variant's :find is the present one's without ?v.
            rename  (into {}
                          (map-indexed (fn [j x]
                                         [x (nth found (if (< (long j) at)
                                                         j
                                                         (inc (long j))))]))
                          (:find (:inner (variants absent))))
            a-vars  (mapv rename (:variables a))
            shared  (filterv (set a-vars) (remove #{v} (:variables p)))
            project (fn [variables tuples]
                      (let [idx (mapv #(.indexOf ^java.util.List variables %)
                                      shared)]
                        (map (fn [t] (mapv #(nth t %) idx)) tuples)))]
        (when (seq shared)
          {:variables shared
           :read!
           (fn []
             (when-let [ps ((:read! p))]
               (when-let [as ((:read! a))]
                 (into [] (distinct)
                       (concat (project (:variables p) ps)
                               (project a-vars as))))))})))))

(defn- fused-plans
  [runtime variants pairs passes]
  (into []
        (keep
          (fn [{:keys [present inner] :as pair}]
            (let [args (:inner-args (variants present))]
              (when-let [price (program/price-stage! runtime inner args nil)]
                (merge pair
                       (source-part runtime
                                    {:inner inner :inner-args args
                                     :priced price}
                                    (fused-key-pass variants pair passes)
                                    nil))))))
        pairs))

(defn- fused-rows
  "Read a fused pair once, then join each share with its own outer plan."
  [runtime variants {:keys [present absent at execute]}]
  (let [at     (long at)
        parts  (group-by #(nil? (nth % at)) (execute))
        absent-rows (mapv (fn [row]
                            (let [row (vec row)]
                              (into (subvec row 0 at)
                                    (subvec row (inc at)))))
                          (get parts true))
        outer  (fn [{:keys [outer outer-args]} partials]
                 (program/stage! runtime outer (conj outer-args partials)))]
    {present (outer (variants present) (vec (get parts false)))
     absent  (outer (variants absent) absent-rows)}))

(defn- variant-rows
  [runtime variants fused passes]
  (let [done (into {} (map #(fused-rows runtime variants %)) fused)]
    (into []
          (mapcat
            (fn [i]
              (let [rows (if (contains? done i)
                           (done i)
                           (pre-aggregated runtime (variants i) nil
                                           (get passes i)))]
                (map #(conj (vec %) i) rows))))
          (range (count variants)))))

(defn- combined
  "Combine disjoint partial aggregates, keeping each variant's witness."
  [runtime {:keys [variants combine fused]} mode passes]
  (let [staged  (assoc runtime :intermediate? true)
        plans   (fused-plans staged variants fused passes)
        explain (:explain-options mode)
        rows    (if (or (nil? explain) (:run? explain))
                  (variant-rows staged variants plans passes)
                  [])
        result  (program/stage! runtime combine [rows] mode)]
    (cond-> result
      explain
      (assoc :pre-aggregate
             {:variants (mapv (fn [{:keys [inner outer]}]
                                {:inner-query (structure inner)
                                 :outer-query (structure outer)})
                              variants)
              :fused (mapv #(select-keys % [:present :absent :at :key-values])
                           plans)
              :combine-query (structure combine)}))))

(defn- unioned
  "Charge each branch's output, including duplicates. Count the same
  distinct rows for an executed explanation as for the query."
  [runtime variants explain-options]
  (let [ctl   (:control runtime)
        run?  (or (nil? explain-options) (:run? explain-options))
        rows  (when run?
                (spill/new-spillable-set nil {:spill-threshold Long/MAX_VALUE}))
        add!  (fn [branch]
                (doseq [row branch]
                  (control/check-active! ctl)
                  (.cons ^IPersistentCollection rows row)))]
    (if (nil? explain-options)
      (do
        (doseq [{:keys [query arguments]} variants]
          (add! (program/stage! runtime query arguments)))
        rows)
      (let [mode {:explain-options explain-options :with-result? true}
            plans
            (mapv (fn [{:keys [query arguments]}]
                    (let [[plan branch]
                          (program/stage! runtime query arguments mode)]
                      (when run? (add! branch))
                      {:query (structure query)
                       :plan  (cond-> plan
                                run? (assoc :result-rows (count branch)))}))
                  variants)]
        (cond-> (assoc (:plan (first plans)) :rule-variants plans)
          run? (assoc :result-rows (count rows)))))))

(def ^:private group-ratio
  "Split first only when the groups are this many times fewer than the rows
  an unsplit plan reads."
  8)

(defn- priceable?
  [{:keys [filtered? native-rest? inner-args]}]
  (and (not filtered?)
       (not native-rest?)
       (inl/implements-protocol? source/IRelationalQuerySource
                                 (first inner-args))))

(defn- price-part
  [runtime {:keys [inner probe inner-args] :as part} explain]
  (let [priced  (program/price-stage! runtime inner inner-args explain)
        grouped (:estimate priced)
        groups  (:rows grouped)
        read    (when groups
                  (or (:join-rows grouped)
                      (:rows (estimate! runtime probe inner-args))))]
    (when (and groups
               read
               (< (* (double group-ratio) (double groups)) (double read)))
      (assoc part :priced priced))))

(defn- price-plan
  [runtime {:keys [split varied]} mode]
  (let [staged (assoc runtime :intermediate? true)]
    (if split
      (when-let [part (price-part staged split (:explain-options mode))]
        {:split part})
      (let [parts (reduce (fn [parts part]
                            (if-let [p (price-part staged part nil)]
                              (conj parts p)
                              (reduced nil)))
                          [] (:variants varied))]
        (when parts {:varied (assoc varied :variants parts)})))))

(defn- aggregate-plan
  [entries query args]
  (let [definitions (into {} (map (juxt :symbol :descriptor)) entries)]
    (if-let [part (pre-aggregate/split definitions query args)]
      {:split part :parts [part]}
      (when-let [variants (pre-aggregate/variants definitions query args)]
        {:varied variants :parts (:variants variants)}))))

(defn- alternative
  "Derive plans from the admitted bindings and validated descriptors only.
  Replay data is detached from the attempt's cleanup, including local facts."
  [{:keys [form prepared compilation]} reduction]
  (let [entries (:entries compilation)
        grouped (when (next entries) (pre-aggregate/candidate form))
        union   (when (and (nil? reduction)
                           (seq (:raw-rules prepared))
                           (nil? grouped))
                  (pre-aggregate/query-map form))]
    (when-let [qm (or grouped union)]
      (when-let [[query args] (input-program/replay qm prepared)]
        (when-let [plan (if grouped
                          (aggregate-plan entries query args)
                          (when-let [branches (pre-aggregate/rule-unions
                                               query args)]
                            {:unions branches}))]
          (assoc plan :query query :arguments args))))))

(defn- execute-plan!
  [runtime {:keys [split varied unions]} mode passes]
  (cond
    unions (unioned runtime unions (:explain-options mode))
    split  (pre-aggregated runtime split mode (first passes))
    :else  (combined runtime varied mode passes)))

(defn- placed!
  [runtime captured mode plan retry]
  ;; A streaming reducer may already have exposed rows when a later batch
  ;; fails. Disarm replay before the first call to application code.
  (vreset! retry [:placed plan])
  (let [step (get-in mode [:reduction :rf])
        mode (cond-> mode
               step (assoc-in [:reduction :rf]
                              (fn [acc row]
                                (vreset! retry nil)
                                (step acc row))))]
    (program/run-captured! runtime captured mode)))

(defn- try-priced!
  "Only an explicit decline on an active control permits ordinary placement.
  Release unselected plans before placing the original query."
  [runtime plan mode]
  (rt/with-workspace runtime
    (fn [workspace]
      (let [priced (try (price-plan workspace plan mode)
                        (catch clojure.lang.ExceptionInfo e
                          (when-not (= :query-source/unsupported
                                       (:error (ex-data e)))
                            (throw e))))]
        (control/check-active! (:control workspace))
        (when priced
          ;; An empty or nil result is still a selected plan.
          [(execute-plan! workspace priced mode nil)])))))

(defn- fallback!
  [runtime captured plan mode reason retry]
  (let [explain (:explain-options mode)
        parts   (:parts plan)
        entries (get-in captured [:compilation :entries])
        queries (when (and (= reason :placed)
                           (seq parts)
                           (or (nil? explain) (:run? explain)))
                  (mapv #(key-query entries %) parts))]
    (program/with-shared-sources! runtime captured
      (fn [owner _]
        (let [passes (when (some some? queries)
                       (mapv #(key-pass owner plan retry %1 %2) parts queries))]
          (execute-plan! owner plan mode passes))))))

(defn execute!
  "Choose after capture. Only the logical alternative and admitted inputs
  may cross an attempt boundary. Physical plans belong to their sessions."
  [runtime captured mode retry previous]
  (if-let [[reason saved] previous]
    (fallback! runtime captured saved mode reason retry)
    (if-let [plan (when (:pre-aggregate? mode)
                    (alternative captured (:reduction mode)))]
      (if (and (seq (:parts plan))
               (every? priceable? (:parts plan)))
        (do
          (vreset! retry [:placed plan])
          (program/with-shared-sources! runtime captured
            (fn [owner original]
              ;; A pricing failure must never start a fresh attempt.
              (vreset! retry nil)
              (if-let [result (try-priced! owner plan mode)]
                (first result)
                (placed! owner original mode plan retry)))))
        (placed! runtime captured mode plan retry))
      (program/run-captured!
        (cond-> runtime
          (pre-aggregate/drops-entity? (:form captured))
          (assoc :delegate-distinct? true))
        captured mode))))
