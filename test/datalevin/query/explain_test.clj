(ns datalevin.query.explain-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.test.core :refer [server-fixture]]))

(use-fixtures :once server-fixture)

(deftest remote-explain-preserves-range-and-residuals
  (let [uri    "dtlv://datalevin:datalevin@localhost/explain"
        schema {:score {:db/valueType :db.type/long}}
        opts   {:client-opts {:pool-size 1 :time-out 5000}}
        query  '[:find ?e ?x :where [?e :score ?x]
                 [(< 0 ?x 5)] [(even? ?x)] [(not= ?x 4)]]]
    (with-open [^java.io.Closeable conn (d/create-conn uri schema opts)]
      (d/transact! conn [{:db/id 1 :score 1} {:db/id 2 :score 2}
                         {:db/id 3 :score 4} {:db/id 4 :score 6}])
      (doseq [run? [false true]]
        (let [plan (d/explain {:run? run?} query @conn)
              scan (get-in plan [:query-graph '$ '?e :free 0])]
          (is (= [[[:open 0] [:open 5]]] (:range scan)))
          (is (= '[(even? ?x) (not= ?x 4)] (:pred scan)))
          (when run?
            (is (= #{[2 2]} (set (:result plan)))))))
      (is (= #{[2 2]} (d/q query @conn))))))
