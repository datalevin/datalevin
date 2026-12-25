(ns datalevin.query.optimizer.sample-ranks-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.interpret :as inter]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as ev]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan :as plan]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.util :as u])
  (:import
   [java.io Closeable]
   [java.util ArrayList]))

(use-fixtures :each db-fixture)

(defn- root-fact [plan quantity]
  (some #(when (and (= quantity (:quantity %))
                    (= '?e (:entity %))
                    (not= :unknown (:kind %))) %)
        (get-in plan [:evidence :observations])))

(deftest predicate-yield-uses-one-entity-draw
  (let [draws (atom 0)
        store (reify i/IStore
                (dir [_] "uncached-entity-draw")
                (rschema [_] {})
                (e-sample [_ _]
                  (swap! draws inc)
                  [[1] [2] [3] [4]])
                (eav-scan-v-list [_ in _ attrs]
                  (let [pred (get-in attrs [0 1 :pred])]
                    (filterv #(pred (first %)) in))))
        view  (db/map->DB {:store store :max-eid 10 :max-tx 1})
        node  {:free [{:attr :v :var '?v :pred even? :count 10}]
               :mpath [:free 0] :mcount 10}]
    (binding [c/init-exec-size-threshold 4
              allowance/*limits* {:positions 8}]
      (binding [allowance/*account* (allowance/account true)]
        (is (nil? (get-in (scan/base-plan view {'?e node} '?e)
                          [:steps 0 :sample])))
        (is (zero? @draws))))
    (binding [c/init-exec-size-threshold 4
              allowance/*limits* {:positions 9}]
      (binding [allowance/*account* (allowance/account true)]
        (let [init (first (:steps (scan/base-plan view {'?e node} '?e)))]
          (is (= 1 @draws))
          (is (= 4 (:sample-input-size init)))
          (is (= [[2] [4]] (:sample init))))))))

(deftest advisory-population-still-honors-sample-policy
  (with-open [^Closeable conn (d/create-conn
                               nil {:v {:db/valueType :db.type/long}})]
    (d/transact! conn (mapv #(hash-map :v %) (range 10)))
    (let [calls (atom [])
          ranks (atom 0)
          view  (ev/with-provider @conn :ranks
                  (fn [_] (swap! ranks inc) [0]))
          skip  (ev/with-acquisition-policy view :skip
                  (fn [request]
                    (swap! calls conj (select-keys request
                                                   [:quantity :population]))
                    :skip))
          node  {:free [{:attr :v ::scan/count-kind :estimate :count 10}]
                 :mpath [:free 0]}
          steps [(plan/map->InitStep {:attr :v :vars '[?e ?v] :mcount 10})]
          draw  (fn [database]
                  (#'scan/sample-base-steps steps database node))]
      (binding [c/init-exec-size-threshold 4]
        (is (= steps (draw skip)))
        (is (= [{:quantity :star-sample :population nil}] @calls))
        (is (= 4 (count (:sample (first (draw view))))))
        (is (zero? @ranks))))))

(deftest ranks-address-the-concatenated-scan
  (let [schema {:v {:db/valueType :db.type/long}
                :x {:db/valueType :db.type/ref}}
        values (mapv #(* 2 (long %)) (range 64))]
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
          (testing "a declined recount leaves the complete scan available"
            (binding [allowance/*limits* {:positions 64}]
              (let [plan (d/explain {:run? true :evidence? true} query @conn)
                    root (root-fact plan :star-rows)]
                (is (= 64 (count (:result plan))))
                (is (= :skipped (:acquisition root)))
                (is (nil? (get-in root [:work :range-requests]))))))
          (doseq [seed [0 9]]
            (binding [u/*reservoir-sampling-seed* seed]
              (let [info  (d/explain {:run? true :evidence? true} query @conn)
                    work  (:work (root-fact info :star-rows))]
                (is (= 64 (count (:result info)) (:range-requests work)))
                (is (= 32 (:acquired-rows work) (:sample-rows work)))
                ;; The other root draws 32 entities and checks their values.
                (is (= 161 (get-in info [:evidence :allowance :charges
                                         :star-sample :positions])))))))))))

(deftest open-range-prices-use-the-population-actually-sampled
  (let [schema {:v {:db/valueType :db.type/long}
                :x {:db/valueType :db.type/ref}}
        query  '[:find ?e ?v ?b :where
                 [?e :v ?v] [(> ?v 1)] [?b :x ?e]]]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn
                   (mapv (fn [^long id]
                           {:db/id id :v (if (<= id 100) 1 2) :x id})
                         (range 1 106)))
      (binding [c/init-exec-size-threshold 16]
        (let [opts {:run? true :evidence? true}
              info (d/explain opts query @conn)
              root (root-fact info :star-rows)]
          (is (= (set (for [id (range 101 106)] [id 2 id]))
                 (set (:result info))))
          (is (= 105 (:value (root-fact info :scan-entries))))
          (is (= 2 (get-in root [:work :range-requests])))
          (is (= 51 (get-in info [:evidence :allowance :charges
                                  :star-sample :positions])))
          (is (= 5 (:value root) (get-in root [:observations 0 :population])
                 (get-in root [:work :acquired-rows])))
          (testing "an advisory scan price does not change the draw"
            (let [view (ev/with-estimator
                         @conn :prior
                         #(when (and (= :scan-entries (:quantity %))
                                     (= :v (:attr %))) 42))
                  plan (d/explain opts query view)
                  star (root-fact plan :star-rows)]
              (is (= (set (:result info)) (set (:result plan))))
              (is (= 42 (:value star)))
              (is (= 5 (get-in star [:observations 0 :population])))))
          (testing "an empty draw keeps a positive planning price"
            (let [form '[:find ?e ?v ?b :where
                         [?e :v ?v] [(< ?v 1)] [?b :x ?e]]
                  plan (d/explain opts form @conn)
                  star (root-fact plan :star-rows)]
              (is (empty? (:result plan)))
              (is (= 1 (:value star)))
              (is (zero? (get-in star [:observations 0 :population]))))))))))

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

(deftest string-postings-preserve-values-and-order
  (let [schema {:payload {:db/valueType :db.type/string}}
        prefix (.repeat "shared" 150)
        giant  (str prefix "target")
        point  (fn [v] [[:closed v] [:closed v]])]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :payload "λ"}
                         {:db/id 2 :payload (str prefix "other")}
                         {:db/id 3 :payload "λ"}
                         {:db/id 4 :payload giant}
                         {:db/id 5 :payload "?"}])
      (let [store (:store @conn)
            read! #(mapv vec (i/ave-tuples-list store :payload % nil true))]
        (is (= [[1 "λ"] [3 "λ"] [4 giant]]
               (read! [(point "λ") (point "missing") (point giant)])))
        (is (= [[5 "?"]] (read! [(point (str (char 0xd800)))])))
        (is (= [[3 "λ"]] (point-sample @conn "λ" [1] true)))))))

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
