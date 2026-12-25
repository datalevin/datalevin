(ns datalevin.query.plan-cases
  "Replay optimizer decisions on one reader, using normal query execution."
  (:require
   [datalevin.db :as db]
   [datalevin.query :as q]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.plan-cache :as pc]
   [datalevin.util :as u])
  (:import
   [datalevin.utl LRUCache]))

(defn- next-path [decisions]
  ;; Increment the last decision with an unvisited sibling. Later decisions
  ;; depend on this choice and must be discovered again on the next run.
  (loop [ds decisions]
    (when-let [{:keys [index choices]} (peek ds)]
      (if (< (inc index) choices)
        (conj (mapv :index (pop ds)) (inc index))
        (recur (pop ds))))))

(defn- run-path [opts query database args path]
  (let [decisions (atom [])
        select
        (fn [key winner rivals]
          (if-let [others (seq rivals)]
            (let [plans (into [winner] others)
                  slot  (count (first (swap-vals! decisions conj
                                        {:key key :choices (count plans)})))
                  index (get path slot 0)]
              (swap! decisions assoc-in [slot :index] index)
              (plans index))
            winner))]
    (binding [memo/*select-plan* select
              pc/*plan-cache*    (LRUCache. 16)]
      (let [report (apply q/explain (assoc opts :run? true)
                          query database args)]
        (when (< (count @decisions) (count path))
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
      (binding [q/*cache?*                false
                u/*reservoir-sampling-seed* 404]
        (loop [path []
               run  1]
          (let [report (run-path (dissoc opts :max-plans)
                                 query database args path)]
            (visit! report)
            (when (or (nil? max-plans) (< run max-plans))
              (when-let [path (next-path (:decisions report))]
                (recur path (inc run))))))))))
