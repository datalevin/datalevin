(ns datalevin.query.plan-invariants-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query.corpus :as corpus]
   [datalevin.query.plan-invariants :as inv]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(defn- inspect [{:keys [schema query datoms args]} f]
  (with-open [^Closeable conn
              (d/create-conn nil schema {:wal? false :cache-limit 0})]
    (d/transact! conn (mapv #(into [:db/add] %) datoms))
    (let [plan  (apply d/explain {:run? false :clause-schedule? true}
                       query @conn args)
          check #(inv/check-plan! query args schema %)]
      (is (not (contains? plan :result)))
      (is (check plan))
      (f @conn plan check))))

(defn- violation [check report]
  (try
    (check report)
    nil
    (catch clojure.lang.ExceptionInfo e (:invariant (ex-data e)))))

(defn- example [id]
  (or (some #(when (= id (:id %)) %) corpus/seeds)
      (throw (ex-info "Missing issue case" {:id id}))))

(deftest malformed-plans
  (testing "a negation must wait for its outer function or rule binding"
    (doseq [id ["403/function" "403/regex" "403/branches"]]
      (inspect (example id)
               (fn [_ plan check]
                 (is (= :unbound-input
                        (violation check (update plan :late-clauses reverse)))
                     id))))
    (inspect (example "403/later")
             (fn [_ plan check]
               (let [moved (mapv (vec (:late-clauses plan)) [0 2 1])]
                 (is (= :captured-local
                        (violation check (assoc plan :late-clauses moved))))))))
  (testing "logical multiplicity and physical filters are both checked"
    (inspect (example "402.06/filtered")
             (fn [_ plan check]
               (is (= :clause-coverage
                      (violation check (update plan :opt-clauses rest))))
               (is (= :clause-coverage
                      (violation check (update plan :opt-clauses
                                               #(conj % (first %))))))
               (is (= :missing-scan
                      (violation check (assoc-in plan
                                                 [:clause-schedule :components]
                                                 []))))
               (let [clear (fn [node]
                             (update node :free
                                     #(mapv (fn [f] (dissoc f :pred)) %)))
                     plan  (update-in plan [:query-graph '$] update-vals clear)]
                 (is (= :missing-predicate (violation check plan))))))
    (inspect (example "402.12/greater")
             (fn [_ plan check]
               (let [drop-filters #(filterv (comp nil? :clause) %)
                     broken       (update-in plan [:clause-schedule :components]
                                             #(mapv drop-filters %))]
                 (is (= :clause-coverage (violation check broken)))))))
  (testing "both the logical and lowered scan must retain strict endpoints"
    (inspect (example "404/32-16/open")
             (fn [_ plan check]
               (let [graph [:query-graph '$ '?e :free 0 :range 0 0 0]
                     scan  [:clause-schedule :components 0 0 :range 0 0 0]]
                 (is (= :scan-bounds
                        (violation check (assoc-in plan graph :closed))))
                 (is (= :physical-bounds
                        (violation check (assoc-in plan scan :closed)))))))))

(deftest product-before-a-pending-join
  ;; A pending pattern connects the two inputs without evaluating a
  ;; speculative arithmetic call. A predicate cannot bridge them first.
  (let [body   '[[?x :p ?p] [?y :q ?q] [?x :edge ?y] [(not= ?p ?q)]]
        query  {:find '[?x ?y] :where body}
        report {:clause-schedule {:before body :after body :where body
                                  :relations [] :components []}
                :opt-clauses [] :late-clauses body}
        check  #(inv/check-plan! query [] {} %)]
    (is (check report))
    (let [broken (assoc report :late-clauses (mapv body [0 1 3 2]))]
      (is (= :premature-product (violation check broken))))))

(deftest intermediate-size-includes-unfiltered-products
  (doseq [^long n [64 128]]
    (let [{:keys [query datoms] :as seed} (second (corpus/computed-joins n))]
      (inspect seed
               (fn [db _ _]
                 (let [run      #(d/explain {:run? true} % db)
                       joined   (run query)
                       ;; Remove the key, then reject every pair. The result
                       ;; is empty but the predicate sees n squared rows.
                       unlinked (into '[:find ?x ?y :where]
                                      (remove #{'[(+ ?a 1) ?b]})
                                      (subvec (pop query) 4))
                       product  (run (conj unlinked '[(< (+ ?p ?q) 0)]))]
                   (is (= n (inv/check-peak! query datoms joined)))
                   (is (not (contains? (d/explain {:run? true
                                                  :intermediate-counts? false}
                                                 query db)
                                       :max-intermediate-size)))
                   (is (empty? (:result product)))
                   (is (= (* n n) (:max-intermediate-size product)))
                   (is (= :intermediate-size
                          (violation #(inv/check-peak! query datoms %)
                                     product)))))))))

(deftest executed-order-cannot-skip-a-computed-key
  (let [start  '[(inc ?a) ?tmp]
        finish '[(identity ?tmp) ?b]
        pred   '[(not= ?p ?q)]
        query  (conj '[:find ?x ?y :where
                       [?x :t ?a] [?x :p ?p] [?y :t2 ?b] [?y :q ?q]]
                     start finish pred)
        seed   (assoc (second (corpus/computed-joins 8)) :query query)]
    (inspect seed
             (fn [db _ _]
               (let [opts  {:run? true :clause-schedule? true}
                     run   (d/explain opts query db)
                     check inv/check-schedule!
                     bad   #(violation check (assoc run :late-clauses %))]
                 (is (seq (:result run)))
                 (is (check run))
                 (is (= :missing-schedule
                        (violation check (dissoc run :clause-schedule))))
                 (is (= :unbound-input (bad [finish start pred])))
                 (is (= :premature-product (bad [pred start finish])))
                 (is (= :premature-product (bad [start pred finish]))))))))

(deftest computed-key-order-respects-source-guards
  (let [seed   (second (corpus/computed-joins 8))
        guard  '[(not= ?p ?q)]
        link   '[(+ ?a 1) ?b]
        early  (assoc seed :query
                      '[:find ?x ?y :where [?x :t ?a] [?x :p ?p]
                        [?y :t2 ?b] [?y :q ?q] [(not= ?p ?q)] [(+ ?a 1) ?b]])]
    (inspect seed
             (fn [_ plan check]
               (is (= [link guard] (:late-clauses plan)))
               (is (= :premature-product
                      (violation check (assoc plan :late-clauses
                                             [guard link]))))))
    (inspect early
             (fn [_ plan _]
               (is (= [guard link] (:late-clauses plan)))))))
