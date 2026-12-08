(ns datalevin.query.search-budget-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.query.optimizer.plan-build :as build]
   [datalevin.query.plan :as plan]))

(deftest frontier-preserves-directed-edge-order
  (let [ids   (zipmap (range 64) (range 64))
        ;; The last representable edge and node both exercise the sign bit.
        pairs (vec (concat (for [i (range 63)] [i (mod (inc i) 64)])
                           [[63 0] [63 12]]))]
    (doseq [edge-count [0 1 63 64 65]
            node-ids [ids nil]
            members [#{} #{0} #{63} #{0 1 2 63} (set (range 64))]]
      (let [edges (mapv (fn [[s t]] (#'build/->SearchEdge s t s t [] nil))
                        (subvec pairs 0 edge-count))
            visit (#'build/frontier-reducer edges node-ids)
            key   (when node-ids
                    (datalevin.utl.DPKey/canonical (reduce bit-set 0 members)))
            expected
            (filterv #(and (members (:source %))
                           (not (members (:target %)))) edges)]
        (is (= expected (visit conj [] key members))
            (pr-str [edge-count (boolean node-ids) members]))))))

(deftest wide-layer-budget
  (let [layer (into (sorted-map) (for [i (range 128)]
                                   [i {:cost (- 200 (long i))}]))
        wide  (assoc layer 128 {:cost 0})]
    (is (identical? layer (#'build/limit-wide-layer layer)))
    (is (= (set (range 97 129)) (set (keys (#'build/limit-wide-layer wide)))))
    (testing "equal costs retain the first entries in traversal order"
      (is (= (range 32) (keys (#'build/limit-wide-layer
                                (into (sorted-map) (map (fn [k] [k {:cost 1}])
                                                        (keys wide))))))))
    (testing "a pruned dead end requests a retry, a genuine dead end does not"
      (let [extend (fn [plans]
                     (cond (= {:root {}} plans) wide
                           (contains? plans 0) {:complete {:cost 201}}
                           :else {}))
            search (fn [extend budget?]
                     (#'build/plan-tables
                       3 {:root {}}
                       (fn [prev]
                         (let [layer
                               (extend prev)
                               kept (if budget? (#'build/limit-wide-layer layer)
                                      layer)]
                           [kept (not (identical? kept layer))]))))]
        (is (nil? (search extend true)))
        (is (= {:complete {:cost 201}} (last (search extend false))))
        (is (= {} (last (search (constantly {}) true))))))))

(deftest build-steps-only-for-surviving-orders
  (let [entry (fn [out cost keep?]
                (let [steps (if keep?
                              [(plan/map->InitStep {:cols ['?e] :vars ['?e]
                                                    :out out})]
                              ;; Resolving provenance on a discarded entry would
                              ;; throw.
                              [nil])
                      choice
                      (plan/->Plan steps cost 1 0)]
                  (#'build/->PendingExtension cost 1 nil '?e out choice)))]
    (testing
      "a tie in one subset keeps the later order and canonicalizes its output"
      (let [layer       (array-map [:a :b] (entry [:a :b] 1 false)
                                   [:b :a] (entry [:b :a] 1 true))
            [kept cut?] (#'build/finish-layer nil layer nil 1 true)]
        (is (false? cut?))
        (is (= #{:a :b} (get-in kept [#{:a :b} :steps 0 :out])))))
    (testing "the width budget builds only the retained orders"
      (let [layer (into {} (for [i (range 129)] [[i] (entry [i] i (< i 32))]))
            [kept cut?]
            (#'build/finish-layer nil layer nil 200 true)]
        (is cut?)
        (is (= (set (map vector (range 32))) (set (keys kept))))
        (is (= [31] (get-in kept [[31] :steps 0 :out])))))))


(deftest plan-a-component-with-more-than-twenty-entities
  (with-open [^java.io.Closeable conn
              (d/create-conn nil {:edge/to {:db/valueType :db.type/ref}}
                             {:background-sampling? false})]
    (d/transact! conn (mapv (fn [e] [:db/add e :edge/to (inc (long e))])
                            (range 1 21)))
    (let [vars (mapv #(symbol (str "?v" %)) (range 21))
          path (mapv (fn [from to] [from :edge/to to]) vars (rest vars))]
      (is (= #{[1 21]} (d/q (into [:find (first vars) (peek vars) :where] path)
                            @conn))))))

(deftest equally-priced-parallel-links-keep-the-later-link
  (let [prefix (plan/->Plan [(plan/map->InitStep
                               {:cols '[?earlier ?source] :strata
                                '[#{?earlier} #{?source}]
                                :out '[?earlier ?source]})]
                            1 5 -1)
        target (plan/->Plan [(plan/map->InitStep {:cols '[?target]})] 1 2 0)
        link   (fn [a] {:type :_ref :attr a :tgt '?target})
        ratios (doto (java.util.concurrent.ConcurrentHashMap.)
                 (.put [:_ref :a] 2.0)
                 (.put [:_ref :b] 2.0))]
    (doseq [attrs [[:a :b] [:b :a]]]
      (let [links  (mapv link attrs)
            edge   (#'build/->SearchEdge '?source '?target 0 1 links nil)
            choice (#'build/binary-plan nil {} {} {['?target] target} ratios
                                        (java.util.IdentityHashMap.) prefix edge
                                        '[?earlier ?source ?target])]
        (is (= (peek links) (:link choice)))))))
