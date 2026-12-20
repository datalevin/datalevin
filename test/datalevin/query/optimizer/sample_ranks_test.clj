(ns datalevin.query.optimizer.sample-ranks-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.interpret :as inter]
   [datalevin.query.optimizer.evidence :as ev]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.util :as u])
  (:import
   [java.io Closeable]
   [java.util ArrayList]))

(use-fixtures :each db-fixture)

(deftest ranks-address-the-concatenated-scan
  (let [schema {:v {:db/valueType :db.type/long}
                :x {:db/valueType :db.type/ref}}
        values (mapv #(* 2 %) (range 64))]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn
        (mapv #(hash-map :db/id %1 :v %2 :x %1) (range 1 65) values))
      (let [store  (:store @conn)
            spans  [[[:open 0] [:closed 4]]
                    [[:closed 5] [:open 6]]
                    [[:closed 8] [:open 16]]]
            ranks  (long-array [1 2 5])
            out    (ArrayList.)
            query  {:find '[?e ?v ?b]
                    :where ['[?e :v ?v] [(list 'in '?v values)]
                            '[?b :x ?e]]}]
        (i/ave-tuples store out :v spans nil true ranks)
        (is (= [[3 4] [5 8] [8 14]] (mapv vec out)))
        (is (= [1 2 5] (vec ranks)))
        (binding [c/init-exec-size-threshold 32]
          (is (= [2 4 8 10 12 14]
                 (mapv second
                       (i/sample-ave-tuples-list store :v 9 spans nil true))))
          (doseq [seed [0 9]]
            (binding [u/*reservoir-sampling-seed* seed]
              (let [info  (d/explain {:run? true :evidence? true} query @conn)
                    facts (get-in info [:evidence :observations])
                    work  (some #(when (and (= :star-rows (:quantity %))
                                            (= '?e (:entity %)))
                                   (:work %)) facts)]
                (is (= 64 (count (:result info)) (:range-requests work)))
                (is (= 32 (:acquired-rows work) (:sample-rows work)))))))))))

(deftest open-start-excludes-the-entire-posting
  (let [schema {:v {:db/valueType :db.type/long}}
        span   [[[:open 1] [:open 4]]]]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn (mapv #(hash-map :v %) [1 1 1 2 2 3 4 4]))
      (let [store (:store @conn)
            out   (ArrayList.)]
        (i/ave-tuples store out :v span nil true (long-array [0 2 3]))
        (is (= [2 3] (mapv second out)))
        (is (= [2 2 3]
               (mapv second
                     (i/sample-ave-tuples-list store :v 8 span nil true))))))))

(defn- sample [db value ranks]
  (let [query [:find '?o '?e :where ['?o :payload value] '[?e :owner ?o]]
        view  (ev/with-provider
                db :ranks
                #(when (= :star-sample (:quantity %)) ranks))
        plan  (d/explain {:evidence? true} query view)]
    (some #(when (and (= :star-rows (:quantity %))
                      (= '?o (:entity %)))
             (first (:observations %)))
          (get-in plan [:evidence :observations]))))

(defn- point-sample [db value ranks get-v?]
  (let [out   (ArrayList.)
        bound [:closed value]]
    (i/ave-tuples (:store db) out :payload [[bound bound]] nil get-v?
                  (long-array ranks))
    (mapv vec out)))

(deftest giant-point-ranks-count-only-matching-values
  (let [schema {:payload {:db/valueType :db.type/string}
                :owner   {:db/valueType :db.type/ref}}
        n      (+ 7 (long c/init-exec-size-threshold))
        prefix (.repeat "shared" 150)
        value  (str prefix "target")]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? false :cache-limit 0})]
      ;; The first physical key shares the prefix but fails full equality.
      (d/transact! conn [{:db/id 1 :payload (str prefix "other")}])
      (d/transact! conn (mapv #(hash-map :db/id % :payload value)
                              (range 2 (+ n 2))))
      (d/transact! conn [{:db/id (+ n 2) :owner 2}])
      (testing "provider ranks cover the logical population"
        (doseq [ranks [[0] [0 1 2] [0 (dec n)]]]
          (let [fact (sample @conn value ranks)]
            (is (= :ranks (:source fact)))
            (is (= n (:population fact)))
            (is (= (count ranks) (:root-rows fact) (:output-rows fact))))))
      (testing "the selected rows retain order, gaps and projected values"
        (is (= [[2 value] [4 value] [(inc n) value]]
               (point-sample @conn value [0 2 (dec n)] true)))))))

(deftest custom-point-ranks-skip-other-values-with-the-same-order-key
  (with-open [^Closeable conn (d/create-conn nil nil {:wal? false})]
    (d/register-type conn :app/item
                     {:index {:type :long
                              :order-fn (inter/inter-fn [v] (:order v))}})
    (d/update-schema conn {:payload {:db/valueType :app/item}})
    (let [value {:order 1 :name "target"}]
      (d/transact! conn [{:db/id 1 :payload {:order 1 :name "other"}}
                         {:db/id 2 :payload value}
                         {:db/id 3 :payload value}
                         {:db/id 4 :payload value}])
      (is (= [[2] [4]] (point-sample @conn value [0 2] false)))
      (is (empty? (point-sample @conn value [] false))))))
