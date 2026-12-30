(ns datalevin.jepsen.fencing-replay
  "Check a local single-failover history without starting a cluster."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [datalevin.jepsen.workload.fencing :as fencing]
   [jepsen.checker :as checker]
   [jepsen.history :as h]))

(defn- require-evidence [condition message]
  (when-not condition
    (throw (ex-info message {}))))

(defn- transition [events f field]
  (let [matches (filter #(and (= :nemesis (:process %))
                              (= :info (:type %))
                              (= f (:f %))
                              (get-in % [:value field]))
                        events)]
    (require-evidence (= 1 (count matches)) (str "Expected one completed " f))
    (first matches)))

(defn- leader-sample [snapshot node]
  (let [{:keys [ha-authority-term ha-authority-owner-node-id
                ha-lease-until-ms ha-role]} (:authority snapshot)]
    (require-evidence
      (and (= node (:authoritative-leader snapshot))
           (= :leader ha-role)
           (pos-int? ha-authority-term)
           (pos-int? ha-authority-owner-node-id)
           (pos-int? ha-lease-until-ms)
           (= :written (get-in snapshot [:writes node :status]))
           (= :admitted (get-in snapshot [:nodes node :status])))
      (str "Missing leader and lease evidence for " node))
    (:authority snapshot)))

(defn replay
  "Validate complete probe pairs, a single handoff and recovered data."
  [events]
  (require-evidence (= (range (count events)) (map :index events))
                    "Missing or reordered events")
  (let [history (h/history events)
        kill    (transition history :kill-leader :stopped)
        restart (transition history :restart-node :restarted)
        old     (get-in kill [:value :stopped])
        new     (get-in kill [:value :leader])
        probes  (filterv #(= :probe (:f %)) history)
        initial (second probes)
        final   (peek probes)
        after   (:value final)]
    (require-evidence
      (and (seq probes)
           (every? (fn [op]
                     (case (:type op)
                       :invoke (= :ok (:type (h/completion history op)))
                       :ok (some? (h/invocation history op))
                       false))
                   probes))
      "Unpaired or unsuccessful probe")
    (require-evidence
      (and (= :initial (get-in initial [:value :phase]))
           (= :final (:phase after))
           (string? new)
           (not= old new)
           (= old (get-in restart [:value :restarted]))
           (< (long (:index initial))
              (long (:index (h/invocation history kill)))
              (long (:index kill))
              (long (:index restart))
              (long (:index (h/invocation history final)))))
      "Expected an initial write, failover, restart and final read in order")
    (let [before (leader-sample (:value initial) old)
          now    (leader-sample after new)
          result (checker/check (:checker (fencing/workload {}))
                                {} history nil)]
      (require-evidence
        (and (< (long (:ha-authority-term before))
                (long (:ha-authority-term now)))
             (not= (:ha-authority-owner-node-id before)
                   (:ha-authority-owner-node-id now)))
        "No lease owner change in a newer term")
      ;; Overlapping operations can straddle the handoff. Check only
      ;; attempts begun after Jepsen confirmed the new leader.
      (doseq [op probes
              :when (and (= :invoke (:type op))
                         (> (long (:index op)) (long (:index kill))))]
        (let [value (:value (h/completion history op))]
          (require-evidence
            (and (not= :written (get-in value [:writes old :status]))
                 (not= :admitted (get-in value [:nodes old :status])))
            "Former leader accepted a post-failover operation")))
      (require-evidence
        (and (= :rejected (get-in after [:writes old :status]))
             (= :rejected (get-in after [:nodes old :status])))
        "Missing rejection from the restarted node")
      (when-not (true? (:valid? result))
        (throw (ex-info "Fencing history failed validation" result)))
      {:before before :after now :probes (:probe-count result)
       :audit (:audit result)})))

(defn -main [path]
  (with-open [reader (io/reader path)]
    (prn (replay (mapv edn/read-string (line-seq reader))))))
