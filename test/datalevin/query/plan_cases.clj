(ns datalevin.query.plan-cases
  "Replay optimizer decisions on one reader, using normal query execution."
  (:require
   [datalevin.db :as db]
   [datalevin.query :as q]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.memo.choice :as mc]
   [datalevin.query.optimizer.memo.cost :as cost]
   [datalevin.query.optimizer.options :as o]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.plan-cache :as pc]
   [datalevin.util :as u])
  (:import
   [datalevin.utl LRUCache]))

(defn- next-path [decisions]
  ;; Increment the last decision with an unvisited sibling. Later decisions
  ;; depend on this choice and must be discovered again on the next run.
  (loop [ds decisions]
    (when-let [{:keys [index choices]} (peek ds)]
      (if (< (inc (long index)) (long choices))
        (update-in ds [(dec (count ds)) :index] inc)
        (recur (pop ds))))))

(defn- record-choice! [decisions path key n]
  ;; Independent nodes may be priced on workers in a different order.
  ;; Reserve the prefix's slots by decision key before appending new ones.
  (locking decisions
    (let [used   @decisions
          slot   (or (first (keep-indexed
                              (fn [i prior]
                                (when (and (= key (:key prior))
                                           (nil? (used i)))
                                  i))
                              path))
                     (count used))
          prior  (get path slot)
          choice {:key key :choices n :index (:index prior 0)}]
      (when (and prior
                 (not= prior choice))
        (throw (ex-info "Plan choices changed during replay"
                        {:prior prior :choice choice})))
      (vswap! decisions assoc slot choice)
      (:index choice))))

(defn- run-path [{:keys [decision-key] :as opts} query database args path]
  (let [decisions (volatile! (vec (repeat (count path) nil)))
        select
        (fn [key winner rivals]
          (if-let [others (when (or (nil? decision-key) (= decision-key key))
                            (seq rivals))]
            (let [plans (into [winner] others)]
              (plans (record-choice! decisions path key (count plans))))
            winner))]
    (binding [mc/*select-plan* select
              mc/*join-search* (:join-search opts)
              pc/*plan-cache*  (LRUCache. 16)]
      (let [report (apply q/explain
                          (assoc (dissoc opts :decision-key :join-search)
                                 :run? true)
                          query database args)]
        (when (some nil? @decisions)
          (throw (ex-info "Plan replay missed a decision" {:path path})))
        (assoc report :decisions @decisions)))))

(defn visit-plans!
  "Visit the winner first, then all combinations of executable memo choices
  and retained join orders, cheapest siblings first. Supply :max-plans to
  bound the number of executions or :decision-key to vary one decision
  while keeping other winners. The last report has :plans-truncated? true
  only if the limit prevents visiting another known decision path.
  :join-search defaults to retained orders. :final-offers also replays
  priced final extensions of retained prefixes. :all-orders disables
  subset and width pruning for at most eight nodes. Both keep the normal
  edge implementations, eligibility rules and evidence policy."
  [{:keys [max-plans join-search] :as opts} query database args visit!]
  {:pre [(or (nil? max-plans) (pos-int? max-plans))
         (or (nil? join-search) (#{:final-offers :all-orders} join-search))]}
  (db/with-read-view database
    (fn []
      (binding [q/*cache?*                  false
                u/*reservoir-sampling-seed* 404]
        (loop [path []
               run  1]
          (let [report (run-path (dissoc opts :max-plans)
                                 query database args path)
                more   (next-path (:decisions report))
                stop?  (= run max-plans)]
            (visit! (cond-> report
                      (and more
                           stop?) (assoc :plans-truncated? true)))
            (when (and more
                       (not stop?))
              (recur more (inc run)))))))))

(defn replay
  "Return reports for one decision, winner first. An ineligible rewrite
  produces just the ordinary report."
  [key query database & args]
  (let [reports (volatile! [])]
    (visit-plans! {:decision-key key} query database args
                  #(vswap! reports conj %))
    @reports))

(defn- run-ordinary [f]
  (let [changed? (volatile! false)
        observed (atom #{})
        plain    #(when (= :conventional (:kind %)) %)
        select
        (fn [_ winner rivals]
          (swap! observed conj (:kind winner))
          (or (plain winner)
              (when-let [rival (some plain rivals)]
                (vreset! changed? true)
                rival)
              winner))]
    (binding [mc/*select-plan* select
              pc/*plan-cache*  (LRUCache. 16)
              q/*cache?*       false]
      (let [result (f)]
        {:result result :rival? @changed? :winners @observed}))))

(defn with-ordinary
  "Run f with conventional rivals selected. Require at least one actual
  change of plan so an equivalence check cannot silently test the winner
  against itself."
  [f]
  (let [{:keys [result rival? winners]} (run-ordinary f)]
    (when-not rival?
      (throw (ex-info "No conventional rival selected"
                      {:error ::no-conventional-rival :winners winners})))
    result))

(defn with-simple-plan
  "Run f with optimizer switches off and prefer conventional choices when
  offered. Return :result and whether a retained rival was selected. A
  simple query may already use the same implementation by default."
  [f]
  (o/with-options (update-vals o/*options* (constantly false))
    (select-keys (run-ordinary f) [:result :rival?])))

(defn ordinary
  "Run a query with conventional rivals and the normal result processor."
  [query & inputs]
  (with-ordinary #(apply q/q query inputs)))

(defn- check-prices! [report expected]
  (doseq [[op winner] expected]
    (when-not (= winner (get-in report [:decisions op :winner]))
      (let [trace (select-keys report [:planning-price :planning-pass
                                       :decisions :plan-cache])]
        (throw (ex-info "Planning price missed expected decision"
                        (assoc trace :operation op :expected winner))))))
  report)

(defn- cached-run [query database args pass]
  ;; Evidence mode replaces the cache. Trace the allowance alone and give
  ;; each execution its own budget, including the hits.
  (binding [allowance/*account* (allowance/account true)]
    (let [opts   {:run? true :clause-schedule? true}
          report (apply q/explain opts query database args)
          work   (allowance/report)
          events (get-in work [:decisions :plan-cache])
          paid?  (= :explore (get-in work [:prices :replan-search :winner]))
          event  (case pass
                   (:before :cold) :miss
                   :refresh :replan
                   :reuse (if paid? :replan :hit)
                   :hit)
          trace  {:planning-price cost/*planning-per-pattern*
                  :planning-pass  pass
                  :plan-cache     events
                  :decisions      (:prices work)}]
      (when-not (get events event)
        (throw (ex-info "Missing plan cache event"
                        (assoc trace :expected event))))
      (merge report trace))))

(defn- visit-price! [price expected query database args visit!]
  (binding [cost/*planning-per-pattern* price
            pc/*plan-cache*             (LRUCache. 16)]
    (let [opts   {:run? true :evidence? true :clause-schedule? true}
          report (apply q/explain opts query database args)
          prices (get-in report [:evidence :allowance :prices])
          traced (assoc report :planning-price price :planning-pass :evidence
                        :decisions prices)
          cold   (dissoc expected :replan-search)
          ;; Producer decisions run again even on a baseline hit.
          warm   (select-keys expected [:replan-search :producer-search
                                        :producer-trial])
          run    #(cached-run query database args %)]
      (visit! (check-prices! traced cold))
      (visit! (check-prices! (run :cold) cold))
      (let [reuse (check-prices! (run :reuse) warm)]
        (visit! reuse)
        (when (get-in reuse [:plan-cache :replan])
          (visit! (check-prices! (run :settled) {:replan-search nil})))))))

(defn visit-planning-costs!
  "Check each price in evidence mode, then on a miss and a reuse of an
  isolated cache. Only the reuse can make a :replan-search decision."
  [expectations query database args visit!]
  (db/with-read-view database
    (fn []
      (binding [q/*cache?*                  false
                ;; Measure enumeration even if a direct batch is legal.
                o/*options*                 (o/overriding
                                              {:posting-projection? false})
                mc/*select-plan*            nil
                pricing/*profile*           nil
                allowance/*account*         nil
                u/*reservoir-sampling-seed* 404]
        (doseq [[price expected] expectations]
          (visit-price! price expected query database args visit!))))))

(defn visit-plan-refresh!
  "Keep a provisional plan across a commit. Each explain must release its
  reader before the next invocation can observe the new revision."
  [query database args commit! visit!]
  (binding [pc/*plan-cache*             (LRUCache. 16)
            o/*options*                 (o/overriding
                                          {:posting-projection? false})
            cost/*planning-per-pattern* 1.0e12
            allowance/*account*         nil
            mc/*select-plan*            nil
            pricing/*profile*           nil]
    (let [run #(cached-run query %1 args %2)]
      (visit! (check-prices! (run database :before)
                             {:join-search :execute}))
      (let [updated (commit!)]
        (visit! (check-prices! (run updated :refresh)
                               {:join-search :execute :replan-search nil}))
        (visit! (check-prices! (run updated :refreshed)
                               {:replan-search :execute}))))))
