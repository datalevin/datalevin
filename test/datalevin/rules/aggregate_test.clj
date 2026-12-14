(ns datalevin.rules.aggregate-test
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.rules :as rules]))

(def ^:private facts
  [[1 :k :a] [1 :v 4] [1 :other 4]
   [2 :k :a] [2 :v 4]
   [3 :k :b] [3 :v 8] [3 :other 2]])

(def ^:private totals
  '[[(total ?k (sum ?v) (avg ?v) (count ?v) :with ?e)
     [?e :k ?k] [?e :v ?v]]
    [(size (count ?e)) [?e :v _]]
    [(distinct-total ?k (sum ?v)) [?e :k ?k] [?e :v ?v]]])

(deftest aggregate-heads-match-find
  (doseq [source [facts []]]
    (is (= (set (d/q '[:find ?k (sum ?v) (avg ?v) (count ?v)
                       :with ?e :where [?e :k ?k] [?e :v ?v]] source))
           (d/q '[:find ?k ?s ?a ?n :in $ %
                  :where (total ?k ?s ?a ?n)] source totals)))
    (is (= (set (d/q '[:find (count ?e) :where [?e :v _]] source))
           (d/q '[:find ?n :in $ % :where (size ?n)] source totals))))
  (is (= #{[:a 4] [:b 8]}
         (d/q '[:find ?k ?s :in $ % :where (distinct-total ?k ?s)]
              facts totals)))
  (is (= #{[8]}
         (d/q '[:find ?s :in $ % :where (total :a ?s _ _)] facts totals)))
  (is (= #{[:a 8 4.0 2] [:b 8 8.0 1]}
         (d/q '[:find ?k ?s ?a ?n :in $ % :where (total ?k ?s ?a ?n)]
              facts (pr-str totals)))))

(deftest union-before-reduction
  (let [program '[[(total ?k (sum ?v) :with ?e) [?e :k ?k] [?e :v ?v]]
                  [(total ?g (sum ?x) :with ?id)
                   [?id :k ?g] [?id :other ?x]]]]
    (is (= #{[:a 8] [:b 10]}
           (d/q '[:find ?k ?s :in $ % :where (total ?k ?s)] facts program)))
    (is (= #{[:a]}
           (d/q '[:find ?k :in $ % :where (total ?k 8)] facts program)))
    (is (= #{[:b]}
           (d/q '[:find ?k :in $ % ?s :where (total ?k ?s)]
                facts program 10)))
    (is (empty? (d/q '[:find ?k :in $ % :where (total ?k 4)]
                     facts program)))))

(deftest shared-numeric-contract
  (let [cases   (edn/read-string (slurp (io/resource
                                          "data/numeric-aggregates.edn")))
        program '[[(stats (sum ?v) (avg ?v) :with ?e) [?e :v ?v]]]
        run     (fn [xs]
                  (d/q '[:find [?s ?a] :in $ % :where (stats ?s ?a)]
                       (mapv vector (range) (repeat :v) xs) program))]
    (doseq [[xs [s a]] (concat (:floating cases) (:long cases))]
      (let [[sum avg] (run xs)]
        (is (.equals ^Object s sum))
        (is (.equals ^Object a avg))))
    (is (thrown? ArithmeticException (run [Long/MAX_VALUE 1])))))

(deftest native-grouped-aggregates
  (let [schema {:k {:db/valueType :db.type/keyword}
                :v {:db/valueType :db.type/long}}]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:db/id 1 :k :a :v 4}
                         {:db/id 2 :k :a :v 4}
                         {:db/id 3 :k :b :v 8}])
      (is (= #{[:a 8 4.0 2] [:b 8 8.0 1]}
             (d/q '[:find ?k ?s ?a ?n :in $ % :where (total ?k ?s ?a ?n)]
                  @conn totals)))
      (is (= #{[:a 8]}
             (d/q '[:find ?k ?s :in $ % :where
                    [?e :k ?k] (total ?k ?s ?a 2) [(< ?a ?s)]]
                  @conn totals))))))

(deftest complete-contribution-identity
  (let [program '[[(stats (sum ?v) ?k (count ?tag))
                   [?e :k ?k] [?e :v ?v] [?e :tag ?tag]]]
        rows    (into facts [[1 :tag 1] [2 :tag 2] [3 :tag 1]])]
    (is (= #{[8 :a 2] [8 :b 1]}
           (d/q '[:find ?s ?k ?n :in $ % :where (stats ?s ?k ?n)]
                rows program)))))

(deftest aggregate-results-are-rule-outputs
  (let [program '[[(amount ?e ?v) [?e :v ?v]]
                  [(summary ?k (count ?v) (sum ?v) :with ?e)
                   [?e :k ?k] (amount ?e ?v)]
                  [(large ?k) (summary ?k ?c ?s) [(> ?s 7)] [(> ?c 1)]]
                  [(equal ?k (sum ?v) (count ?v) :with ?e)
                   [?e :k ?k] [?e :other ?v]]]]
    (is (= #{[:a]}
           (d/q '[:find ?k :in $ % :where (large ?k)] facts program)))
    (is (= #{[:b 2]}
           (d/q '[:find ?k ?x :in $ % :where (equal ?k ?x ?x)]
                (conj facts [4 :k :b] [4 :other 0]) program)))))

(deftest completed-recursive-inputs
  (let [edges   [[1 :edge 2] [2 :edge 3] [1 :edge 3]]
        program '[[(reach ?a ?b) [?a :edge ?b]]
                  [(reach ?a ?b) [?a :edge ?c] (reach ?c ?b)]
                  [(degree ?a (count ?b)) (reach ?a ?b)]
                  [(total (sum ?n) :with ?a) (degree ?a ?n)]
                  [(step ?t) (total ?t)]
                  [(step ?next) (step ?t) [(< ?t 5)] [(inc ?t) ?next]]]]
    (is (= #{[1 2] [2 1]}
           (d/q '[:find ?a ?n :in $ % :where (degree ?a ?n)] edges program)))
    (is (= #{[3] [4] [5]}
           (d/q '[:find ?t :in $ % :where (step ?t)] edges program)))))

(deftest correlated-required-inputs
  (let [program '[[(scaled [?a ?b] (sum ?x) :with ?e)
                   [?e :v ?v] [(/ ?v ?b) ?part] [(* ?part ?a) ?x]]]]
    (is (= #{[1 1 16] [2 1 32] [2 2 16]}
           (d/q '[:find ?a ?b ?s :in $ % [[?a ?b]]
                  :where (scaled ?a ?b ?s)]
                facts program [[1 1] [2 1] [2 2]])))
    (is (= #{[1 16] [2 16]}
           (d/q '[:find ?a ?s :in $ % [?a ...] :where (scaled ?a ?a ?s)]
                facts program [1 2])))))

(deftest required-inputs
  (let [program '[[(scaled [?scale] ?k (sum ?x) :with ?e)
                   [?e :k ?k] [?e :v ?v] [(* ?scale ?v) ?x]]]]
    (is (= #{[:a 16] [:b 16]}
           (d/q '[:find ?k ?s :in $ % :where (scaled 2 ?k ?s)]
                facts program)))
    (is (= #{[2 16] [3 24]}
           (d/q '[:find ?scale ?s :in $ % [?scale ...]
                  :where (scaled ?scale :a ?s)]
                facts program [2 3])))
    (is (thrown-with-msg? Exception #"Insufficient bindings"
                          (d/q '[:find ?s :in $ % :where (scaled ?x :a ?s)]
                               facts program))))
  (testing "a leading list of input variables remains a required binding"
    (is (= #{[3]}
           (d/q '[:find ?y :in % :where (plus 2 ?y)]
                '[[(plus (?x) ?y) [(inc ?x) ?y]]])))))

(deftest reject-unsafe-aggregate-heads
  (doseq [program '[[[(t (min ?x)) [?e :v ?x]]]
                    [[(t (sum ?x ?e)) [?e :v ?x]]]
                    [[(t (count 1)) [?e :v ?x]]]
                    [[(t (count ?x) :with) [?e :v ?x]]]
                    [[(t (count ?x) :with ?x) [?e :v ?x]]]
                    [[(t (sum ?x) :with ?id) [?e :v ?x]]]
                    [[(t (sum ?x)) [?e :v _] [(> ?x 0)]]]
                    [[(t ?g (sum ?x)) [?e :v ?x]]]
                    [[(t (sum ?x)) [?e :v ?x]] [(t ?x) [?e :v ?x]]]
                    [[(t (sum ?x)) [?e :v ?x]] [(t (avg ?x)) [?e :v ?x]]]
                    [[(t (sum ?x)) [?e :v ?x]]
                     [(t (sum ?x) :with ?e) [?e :v ?x]]]
                    [[(t (sum ?x)) (t ?x)]]
                    [[(t (sum ?x)) (u ?x)] [(u ?x) (t ?x)]]
                    [[(t (sum ?x)) [?e :v ?x] (not (t ?x))]]]]
    (is (thrown? clojure.lang.ExceptionInfo (rules/parse-rules program))
        (pr-str program))))

(deftest scalar-contributions
  (let [rows    [[1 :v 1] [1 :v 1] [2 :v 1] [3 :v 3]]
        program '[[(stats ?k (sum ?x) (avg ?x) (count ?x) :with ?id)
                   [?id :v ?v]
                   [(< ?v 2) ?small]
                   [(get {false :big true :small} ?small) ?k]
                   [(* ?v ?v) ?x]]
                  [(only (sum ?x) :with ?id)
                   [?id :v ?v]
                   [(< ?v 2) ?small]
                   [(get {false 2} ?small) ?d]
                   [(/ ?v ?d) ?x]]
                  [(unique (sum ?x))
                   [?id :v ?v] [(* ?v ?v) ?x]]
                  [(checked (sum ?x) :with ?id)
                   [?id :v ?v] [(inc ?v) ?u] [(* ?u ?u) ?x]]
                  [(matched (sum ?v) :with ?id)
                   [?id :v ?v] [(+ ?v 0) ?same] [(* ?same ?same) ?v]]]]
    (is (= #{[:small 2 1.0 2] [:big 9 9.0 1]}
           (d/q '[:find ?k ?s ?a ?n :in $ % :where (stats ?k ?s ?a ?n)]
                rows program)))
    (is (= #{[3/2]} (d/q '[:find ?x :in $ % :where (only ?x)] rows program)))
    (is (= #{[10]} (d/q '[:find ?x :in $ % :where (unique ?x)] rows program)))
    (is (= #{[2]} (d/q '[:find ?x :in $ % :where (matched ?x)] rows program)))
    (is (thrown? ArithmeticException
                 (d/q '[:find ?x :in $ % :where (checked ?x)]
                      [[1 :v Long/MAX_VALUE]] program)))))

(deftest overlapping-contribution-witnesses
  (let [program '[[(parts ?dst (count ?q) :with ?src)
                   [?src :edge ?dst] [?src :value ?v] [(/ ?v 2) ?q]]
                  [(parts ?to (count ?z) :with ?id)
                   [?to :node _] [(ground :zero) ?id] [(ground 0) ?z]]]
        rows    [[:zero :edge 4] [:zero :value 0] [4 :node true]
                 [1 :edge 4] [1 :edge 4] [1 :value 2]
                 [2 :edge 4] [2 :value 2]]]
    (is (= #{[4 3]}
           (d/q '[:find ?d ?n :in $ % :where (parts ?d ?n)] rows program)))))
