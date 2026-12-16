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
   [datalevin.query.source :as source]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.input-program :as input-program]
   [datalevin.query.source.pre-aggregate :as pre-aggregate]
   [datalevin.query.source.program :as program]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.session :as session]
   [datalevin.spill :as spill])
  (:import
   [clojure.lang IPersistentCollection]))

(defn- estimate!
  [runtime query arguments]
  (rt/with-workspace runtime
    #(:estimate (program/price-stage! % query arguments nil))))

(defn- structure
  "A generated query as explanations may show it: its shape only. Options
  such as authorization are dropped, and every constant in a clause becomes
  _, except attributes of patterns."
  [query]
  (let [constant? #(not (or (symbol? %) (coll? %)))
        clause    (fn clause [form]
                    (cond
                      (and (vector? form)
                           (not (coll? (first form))))
                      ;; A pattern: [src? e a v], with the attribute kept.
                      (let [at (if (and (symbol? (first form))
                                        (.startsWith (name (first form)) "$"))
                                 2
                                 1)]
                        (vec (map-indexed
                               (fn [i x]
                                 (cond (and (= i at) (keyword? x)) x
                                       (constant? x)               '_
                                       :else                       (clause x)))
                               form)))
                      (coll? form)
                      (into (empty form)
                            (map #(if (constant? %) '_ (clause %)))
                            (cond-> form (seq? form) reverse))
                      :else form))]
    (cond-> (select-keys query [:find :with :in])
      (:where query)  (assoc :where (mapv clause (:where query)))
      (:having query) (assoc :having (mapv clause (:having query))))))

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
  [runtime {:keys [outer] :as part}]
  (when-let [{:keys [query variables]}
             (when (session/repeatable-inputs? runtime (:in outer))
               (pre-aggregate/rest-keys part))]
    (let [ctl    (:control runtime)
          limit  (long (:retained-bytes (control/limits ctl)))
          excess (max 0 (- limit (long key-retained-bytes)))
          token  (control/reserve! ctl {:retained-bytes excess})]
      (try
        (let [rows (program/stage!
                     (assoc runtime :intermediate? true)
                     (-> query
                         (assoc :limit (inc (long max-key-values)))
                         (assoc-in [:query-source :planning :prefer-joins?]
                                   true))
                     (:outer-args part))]
          (when (<= (count rows) (long max-key-values))
            {:variables variables :tuples (mapv vec rows)}))
        (finally (control/release! token))))))

(defn- source-part
  "Use the priced plan unless semijoin keys change the source request."
  [runtime {:keys [inner inner-args priced]} values explain-options]
  (let [price  (or priced
                   (when values
                     (program/price-stage! runtime inner inner-args
                                           explain-options)))
        groups (get-in price [:estimate :rows])
        narrow (and values
                    groups
                    (< (* (long key-ratio) (count (:tuples values)))
                       (double groups)))]
    {:execute (if (and price
                       (not narrow))
                (:execute price)
                #(program/stage! (cond-> runtime
                                   narrow (assoc semijoin-key values))
                                 inner inner-args
                                 {:explain-options explain-options
                                  :with-result? true}))
     :key-values (when narrow (count (:tuples values)))}))

(defn- pre-aggregated
  [runtime {:keys [inner outer outer-args] :as part} mode values]
  (let [explain (:explain-options mode)
        stage   (source-part (assoc runtime :intermediate? true)
                             part values explain)
        result  ((:execute stage))
        rows    (if explain (or (second result) []) result)
        final   (program/stage! runtime outer (conj outer-args rows) mode)]
    (cond-> final
      explain
      (assoc :pre-aggregate {:inner       (first result)
                             :inner-query (structure inner)
                             :outer-query (structure outer)
                             :key-values  (:key-values stage)}))))

(defn- fused-values
  "Key values for a fused pair's source part: both variants' keys on the
  key variables they share, under the present variant's names. The fused
  attribute's own variable cannot narrow it, since the absent variant's
  rows have it nil. Nil without both variants' keys or a shared one."
  [variants {:keys [present absent inner at]} values]
  (let [p (get values present)
        a (get values absent)]
    (when (and p a)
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
           :tuples    (into [] (distinct)
                            (concat (project (:variables p) (:tuples p))
                                    (project a-vars (:tuples a))))})))))

(defn- fused-plans
  [runtime variants pairs values]
  (into []
        (keep
          (fn [{:keys [present inner] :as pair}]
            (let [args (:inner-args (variants present))]
              (when-let [price (program/price-stage! runtime inner args nil)]
                (merge pair
                       (source-part runtime
                                    {:inner inner :inner-args args
                                     :priced price}
                                    (fused-values variants pair values)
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
  [runtime variants fused values]
  (let [done (into {} (map #(fused-rows runtime variants %)) fused)]
    (into []
          (mapcat
            (fn [i]
              (let [rows (if (contains? done i)
                           (done i)
                           (pre-aggregated runtime (variants i) nil
                                           (get values i)))]
                (map #(conj (vec %) i) rows))))
          (range (count variants)))))

(defn- combined
  "Combine disjoint partial aggregates, keeping each variant's witness."
  [runtime {:keys [variants combine fused]} mode values]
  (let [staged  (assoc runtime :intermediate? true)
        plans   (fused-plans staged variants fused values)
        explain (:explain-options mode)
        rows    (if (or (nil? explain) (:run? explain))
                  (variant-rows staged variants plans values)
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
  "Keep each branch's result charges on the owner, including duplicates."
  [runtime variants explain-options]
  (let [ctl (:control runtime)]
    (if (nil? explain-options)
      (let [rows (spill/new-spillable-set
                   nil {:spill-threshold Long/MAX_VALUE})]
        (doseq [{:keys [query arguments]} variants
                row (program/stage! runtime query arguments)]
          (control/check-active! ctl)
          (.cons ^IPersistentCollection rows row))
        rows)
      (let [plans
            (mapv (fn [{:keys [query arguments]}]
                    (let [before (:result-rows (control/usage ctl))
                          plan   (program/stage!
                                   runtime query arguments
                                   {:explain-options explain-options})]
                      {:query (structure query)
                       :plan  (cond-> plan
                                (:run? explain-options)
                                (update :result-rows - before))}))
                  variants)]
        (assoc (:plan (first plans)) :rule-variants plans)))))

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
  [runtime {:keys [split varied unions]} mode values]
  (cond
    unions (unioned runtime unions (:explain-options mode))
    split  (pre-aggregated runtime split mode (first values))
    :else  (combined runtime varied mode values)))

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
  [runtime plan mode reason retry]
  (let [explain (:explain-options mode)
        values  (when (and (= reason :placed)
                           (seq (:parts plan))
                           (or (nil? explain) (:run? explain)))
                  (vreset! retry [:keys plan])
                  (mapv #(key-rows runtime %) (:parts plan)))]
    (vreset! retry nil)
    (execute-plan! runtime plan mode values)))

(defn execute!
  "Choose after capture. Only the logical alternative and admitted inputs
  may cross an attempt boundary. Physical plans belong to their sessions."
  [runtime captured mode retry previous]
  (if-let [[reason saved] previous]
    (program/with-shared-sources! runtime captured
      (fn [owner _] (fallback! owner saved mode reason retry)))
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
