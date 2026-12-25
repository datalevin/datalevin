(ns datalevin.query.metamorphic-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.metamorphic :as m]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.plan-cache :as pc]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]
   [java.util.concurrent.atomic AtomicLong]))

(use-fixtures :each db-fixture)

(def ^:private opts {:wal? false :cache-limit 0})

(deftest equivalent-queries-agree
  (with-open [^Closeable conn (d/create-conn nil m/schema opts)]
    (d/transact! conn (m/entities 403 257))
    (binding [q/*cache?*      false
              pc/*plan-cache* (LRUCache. 128)]
      (m/check-rewrites! @conn 403))))

(defn- estimated-view [db mode seen]
  ;; #371. Missing statistics still permit mandatory existence probes.
  (if (= :absent mode)
    (evidence/with-acquisition-policy
      db mode
      (fn [{:keys [choices]}]
        (when-let [choice (some choices [:skip :probe])]
          (reset! seen true)
          choice)))
    (evidence/with-estimator
      db mode
      (fn [{:keys [quantity attr]}]
        (when (= :scan-entries quantity)
          (reset! seen true)
          (case mode
            :zero 0
            :stale (if (= :score attr) 1 1000000)))))))

(defn- cached-rows [db query outcome]
  (binding [allowance/*account* (allowance/account true)]
    (let [result (m/rows db query)
          cache  (get-in (allowance/report) [:decisions :plan-cache])]
      (is (pos? (long (get cache outcome 0))) (pr-str cache))
      result)))

(deftest advisory-statistics-and-cache-reuse-preserve-answers
  (with-open [^Closeable conn (d/create-conn nil m/schema opts)]
    (d/transact! conn (m/entities 371 513))
    (binding [q/*cache?* false]
      (doseq [query [m/joined m/correlated m/alternatives]
              :let [expected (m/rows @conn query)]
              mode  [:native :absent :stale :zero]]
        (testing (pr-str [mode query])
          (let [seen (atom false)
                db   (if (= mode :native)
                       @conn
                       (estimated-view @conn mode seen))]
            (binding [pc/*plan-cache* (LRUCache. 16)]
              (m/same! expected (cached-rows db query :miss))
              (m/same! expected (cached-rows db query :hit))
              (when-not (= mode :native)
                (is @seen "The optimizer must consult the view")))))))))

(defn- best-time [db query expected]
  ;; Warm each plan, then use the best of three to tolerate scheduler pauses.
  (letfn [(run []
            (let [start (System/nanoTime)
                  rows  (m/rows db query)
                  nanos (- (System/nanoTime) start)]
              (m/same! expected rows)
              nanos))]
    (run)
    (reduce min (repeatedly 3 run))))

(deftest computed-join-cost-survives-reordering
  ;; #406. Every order has the same answers on these safe inputs. The
  ;; linear work bound applies when the call precedes its potential guard.
  (let [n      512
        schema (zipmap [:a :p :b :q] (repeat {:db/valueType :db.type/long}))
        body   '[[?x :a ?a] [?x :p ?p] [(inc ?a) ?b]
                 [?y :b ?b] [?y :q ?q]]
        query  {:find '[?x ?y] :timeout 10000
                :where (conj body '[(not= ?p ?q)])}]
    (with-open [^Closeable conn (d/create-conn nil schema opts)]
      (d/transact! conn
                   (mapv (fn [^long i]
                           {:db/id (inc i) :a i :p (mod i 7)
                            :b (inc i) :q (mod i 5)})
                         (range n)))
      (binding [q/*cache?* false]
        (let [db          @conn
              expected    (m/rows db query)
              baseline    (long (best-time db query expected))
              link        '[(inc ?a) ?b]
              link-first? (fn [^java.util.List order pred]
                            (< (.indexOf order link) (.indexOf order pred)))]
          (is (seq expected))
          (doseq [order (rest (m/orders (:where query) 406))]
            (testing (pr-str order)
              (let [q    (assoc query :where order)
                    pred '[(not= ?p ?q)]]
                (if (link-first? order pred)
                  (let [elapsed (long (best-time db q expected))]
                    (is (<= elapsed (max 500000000 (* 20 baseline)))
                        (pr-str {:base-ns baseline :elapsed-ns elapsed})))
                  (let [plan (d/explain {:run? true} q db)]
                    (m/same! expected (:result plan))
                    (is (= [pred link] (:late-clauses plan))))))))
          ;; Keep the predicate in the shuffle. Counting calls detects a
          ;; product even on machines where it beats the timing threshold.
          (doseq [order (m/orders (conj body '[(?keep ?p ?q)]) 406)]
            (testing (pr-str order)
              (let [calls (AtomicLong.)
                    keep? (fn [p q] (.incrementAndGet calls) (not= p q))
                    q     (assoc query :in '[$ ?keep] :where order)]
                (m/same! expected (m/rows db q keep?))
                (when (link-first? order '[(?keep ?p ?q)])
                  (is (<= 1 (.get calls) n)))))))))))
