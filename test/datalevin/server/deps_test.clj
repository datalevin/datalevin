(ns datalevin.server.deps-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.server :as server]
   [datalevin.server.connection :as connection]
   [datalevin.server.deps :as deps]))

(def ^:private sample-value 42)

(def ^:private contract
  {:callbacks #{:a :b}
   :values    {:c map?}})

(defn- validation-error
  [deps & [opts]]
  (try
    (deps/validate ::contract contract deps (or opts {}))
    nil
    (catch clojure.lang.ExceptionInfo e e)))

(deftest validate-accepts-a-complete-map-test
  (let [deps {:a (fn []) :b (fn []) :c {}}]
    (is (identical? deps (deps/validate ::contract contract deps)))))

(deftest validate-rejects-missing-keys-test
  (let [ex (validation-error {})]
    (is (instance? clojure.lang.ExceptionInfo ex))
    (is (= :server/deps-invalid (:error (ex-data ex))))
    (is (= #{:a :b :c} (set (:missing (ex-data ex)))))))

(deftest validate-rejects-non-callable-test
  (let [ex (validation-error {:a 1 :b (fn []) :c {}})]
    (is (= [:a] (:not-fn (ex-data ex))))))

(deftest validate-rejects-wrong-value-type-test
  (let [ex (validation-error {:a (fn []) :b (fn []) :c []})]
    (is (= [:c] (mapv first (:invalid (ex-data ex)))))))

(deftest validate-strict-mode-rejects-unexpected-keys-test
  (let [ex (validation-error {:a (fn []) :b (fn []) :c {} :extra 1}
                             {:strict? true})]
    (is (= [:extra] (:unexpected (ex-data ex))))))

(deftest value-resolves-vars-and-passes-plain-values-test
  (is (= sample-value (deps/value {:k #'sample-value} :k)))
  (is (= 7 (deps/value {:k 7} :k)))
  (is (nil? (deps/value {} :k))))

(deftest connections-use-the-same-writer
  (let [handlers @#'server/handler-deps
        dispatch @#'server/dispatch-deps]
    (is (identical? #'connection/write-message! (:write-message handlers)))
    (is (identical? #'connection/write-message! (:write-message-fn dispatch)))))

(deftest callbacks-observe-bindings-after-server-setup
  (let [ha      @#'server/ha-deps
        session @#'server/session-deps]
    (binding [server/*consensus-ha-opts-fn* (constantly ::opts)
              server/*ha-renew-step-fn* vector
              server/*ensure-udf-readiness-state-fn* #(assoc % :ready? true)]
      (doseq [callbacks [ha session]]
        (is (= ::opts ((:consensus-ha-opts-fn callbacks) nil))))
      (is (= ["db" {}] ((:ha-renew-step-fn ha) "db" {})))
      (is (= {:ready? true} ((:ensure-udf-readiness-state-fn ha) {}))))))

(deftest data-dependencies-reference-current-vars
  (is (identical? #'server/message-handler-map
                  (:message-handler-map @#'server/dispatch-deps)))
  (is (identical? #'server/udf-admission-exempt-write-types
                  (:udf-admission-exempt-write-types @#'server/ha-deps))))
