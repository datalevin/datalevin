(ns datalevin.query.plan-cases
  "Replay optimizer decisions on one reader, using normal query execution."
  (:require
   [datalevin.db :as db]
   [datalevin.query :as q]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.memo.cost :as cost]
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

(defn- run-path [opts query database args path]
  (let [decisions (volatile! (vec (repeat (count path) nil)))
        select
        (fn [key winner rivals]
          (if-let [others (seq rivals)]
            (let [plans (into [winner] others)]
              (plans (record-choice! decisions path key (count plans))))
            winner))]
    (binding [memo/*select-plan* select
              pc/*plan-cache*    (LRUCache. 16)]
      (let [report (apply q/explain (assoc opts :run? true)
                          query database args)]
        (when (some nil? @decisions)
          (throw (ex-info "Plan replay missed a decision" {:path path})))
        (assoc report :decisions @decisions)))))

(defn visit-plans!
  "Visit the winner first, then all combinations of executable memo choices
  and retained join orders, cheapest siblings first. Supply :max-plans to
  bound the number of executions. The visitor receives each explain report."
  [{:keys [max-plans] :as opts} query database args visit!]
  {:pre [(or (nil? max-plans) (pos-int? max-plans))]}
  (db/with-read-view database
    (fn []
      (binding [q/*cache?*                  false
                u/*reservoir-sampling-seed* 404]
        (loop [path []
               run  1]
          (let [report (run-path (dissoc opts :max-plans)
                                 query database args path)]
            (visit! report)
            (when (or (nil? max-plans) (< run (long max-plans)))
              (when-let [path (next-path (:decisions report))]
                (recur path (inc run))))))))))

(defn visit-planning-costs!
  "Vary only the planning price on one reader. Forced memo selections,
  injected estimates and pricing profiles bypass early stopping. Evidence
  mode gives each execution a fresh plan cache and records the decisions."
  [expectations query database args visit!]
  (db/with-read-view database
    (fn []
      (binding [q/*cache?*                  false
                memo/*select-plan*          nil
                pricing/*profile*           nil
                allowance/*account*         nil
                u/*reservoir-sampling-seed* 404]
        (doseq [[price expected] expectations]
          (binding [cost/*planning-per-pattern* price]
            (let [opts   {:run? true :evidence? true :clause-schedule? true}
                  report (apply q/explain opts query database args)
                  prices (get-in report [:evidence :allowance :prices])]
              (doseq [[op winner] expected]
                (when-not (= winner (get-in prices [op :winner]))
                  (throw (ex-info "Planning price missed expected decision"
                                  {:price price :operation op
                                   :expected winner :prices prices}))))
              (visit! (assoc report :planning-price price
                             :decisions prices)))))))))
