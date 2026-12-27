(ns datalevin.jepsen.cli
  (:require
   [clojure.string :as str]
   [datalevin.jepsen.core :as core]
   [jepsen.cli :as cli]
   [jepsen.control :as control]
   [jepsen.core :as jepsen-core]
   [jepsen.random :as rand]
   [jepsen.store :as store]
   [taoensso.timbre :as log]))

(def ^:private supported-nemesis-labels
  (->> (concat [:none :failover :kill :pause :pause-any :pause-multi
                :partition :asymmetric :degraded
                :io-stall :disk-full :rejoin :quorum :clock-skew
                :clock-leader-fast :clock-leader-slow :clock-mixed]
               core/supported-nemeses)
       (map name)
       sort
       (str/join ", ")))

(def cli-opts
  [[nil "--control-backend BACKEND" "HA control-plane backend: sofa-jraft"
    :parse-fn keyword
    :default :sofa-jraft
    :validate [#{:sofa-jraft}
               "Must be: sofa-jraft"]]

   [nil "--db-name NAME" "Database name to create for the workload"
    :default "jepsen-append"]

   [nil
    "--remote-config PATH" (clojure.core/str
                             "Run against a real remote Jepsen cluster "
                             "described by this shared EDN config")]

   [nil "--work-dir DIR" "Base work directory for local cluster data"]

   [nil "--keep-work-dir" "Keep local cluster work directories after success"]

   [nil "--key-count NUM" "Number of active workload keys when applicable"
    :default 8
    :parse-fn parse-long
    :validate [pos? "Must be a positive integer"]]

   [nil "--account-balance NUM"
    "Initial per-account balance for the bank workload"
    :default 100
    :parse-fn parse-long
    :validate [pos? "Must be a positive integer"]]

   [nil "--max-transfer NUM" "Maximum transfer amount for the bank workload"
    :default 5
    :parse-fn parse-long
    :validate [pos? "Must be a positive integer"]]

   [nil "--max-writes-per-key NUM" "Upper bound for append values per key"
    :default 32
    :parse-fn parse-long
    :validate [pos? "Must be a positive integer"]]

   [nil "--min-txn-length NUM" "Minimum transaction length"
    :default 1
    :parse-fn parse-long
    :validate [pos? "Must be a positive integer"]]

   [nil "--max-txn-length NUM" "Maximum transaction length"
    :default 1
    :parse-fn parse-long
    :validate [pos? "Must be a positive integer"]]

   [nil
    "--nemesis FAULTS" (clojure.core/str
                         "Comma-separated faults. Supported faults and "
                         "aliases are shown in the validation error.")
    :parse-fn core/parse-nemesis-spec
    :default []
    :validate [(partial every? core/supported-nemeses)
               (str "Supported faults: " supported-nemesis-labels)]]

   [nil "--pause-resume-delay-s SECONDS"
    "Seconds to leave pause nemeses active before resuming nodes"
    :parse-fn parse-long
    :validate [pos? "Must be a positive integer"]]

   ["-r" "--rate HZ" "Approximate request rate"
    :default 20
    :parse-fn read-string
    :validate [pos? "Must be a positive number"]]

   ["-w" "--workload NAME" "Workload to run"
    :parse-fn keyword
    :default :append
    :validate [core/workloads (cli/one-of core/workloads)]]

   ["-v" "--verbose" "Enable verbose Datalevin server logging"]])

(defn all-tests
  [opts]
  (for [i (range (:test-count opts))]
    (core/datalevin-test (assoc opts :test-index i))))

(defn- apply-env-log-level!
  []
  (when-let [level (some-> (System/getenv "DTLV_JEPSEN_LOG_LEVEL")
                           str/trim
                           not-empty)]
    (let [level*      (-> level
                          (str/replace-first #"^:" "")
                          str/lower-case
                          keyword)
          slf4j-level (ch.qos.logback.classic.Level/toLevel
                       (str/upper-case (name level*)))]
      (log/set-min-level! level*)
      (doseq [logger-name ["jepsen.cli" "jepsen.core"]]
        (when-let [logger (org.slf4j.LoggerFactory/getLogger logger-name)]
          (when (instance? ch.qos.logback.classic.Logger logger)
            (.setLevel ^ch.qos.logback.classic.Logger logger slf4j-level)))))))

(defn- control-remote-backend
  []
  (case (some-> (System/getenv "DTLV_JEPSEN_CONTROL_REMOTE")
                str/trim
                not-empty
                str/lower-case)
    "clj-ssh" control/clj-ssh
    control/ssh))

(defn- run-single!
  [{:keys [options]}]
  (log/info "Test options" options)
  (dotimes [_ (:test-count options)]
    (case (get-in (core/run! (core/datalevin-test options)) [:results :valid?])
      false    (System/exit 1)
      :unknown (System/exit 2)
      nil)))

(defn- run-suite!
  [{:keys [options]}]
  (log/info "CLI options" options)
  (rand/with-seed (or (:seed options) (System/currentTimeMillis))
    (->> (all-tests options)
         (reduce
           (fn [results test]
             (let [test   (jepsen-core/prepare-test
                            (assoc test :seed (rand/long)))
                   status (try
                            (get-in (core/run! test) [:results :valid?])
                            (catch Exception e
                              (log/warn e "Test crashed")
                              :crashed))]
               (update results status (fnil conj [])
                       (.getPath (store/path test)))))
           {})
         cli/test-all-print-summary!
         cli/test-all-exit!)))

(defn -main
  [& args]
  (apply-env-log-level!)
  (control/with-remote (control-remote-backend)
    (let [single (cli/single-test-cmd {:test-fn  core/datalevin-test
                                       :opt-spec cli-opts})
          suite  (cli/test-all-cmd {:tests-fn all-tests
                                    :opt-spec cli-opts})]
      (cli/run! (-> (merge single suite (cli/serve-cmd))
                    (assoc-in ["test" :run] run-single!)
                    (assoc-in ["test-all" :run] run-suite!))
                args))))
