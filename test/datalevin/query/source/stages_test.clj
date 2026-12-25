(ns datalevin.query.source.stages-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.parser :as parser]
   [datalevin.query.source.access :as access]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.fragment :as fragment]
   [datalevin.query.source.native-rules :as rules]
   [datalevin.query.source.planning :as planning]
   [datalevin.query.source.program :as program]
   [datalevin.query.source.region :as region]
   [datalevin.query.source.runtime :as rt]))

(deftest closing-annotations-releases-prefilter-reservations
  (rt/with-runtime {}
    (fn [runtime]
      (let [query    (parser/parse-query
                       '[:find ?e :in $s
                         :where [$s ?e :row/name ?name]
                         (or [(like ?name "A%")] [(like ?name "B%")])])
            retained #(:retained-bytes (control/usage (:control runtime)))
            before   (retained)
            result   (region/annotate! runtime query
                                       [{:symbol '$s :native []}] [] {} #{})]
        (is (= :like-any (get-in result
                                 [:regions 0 :source-prefilters 0 :operator])))
        (is (< (long before) (long (retained))))
        ((:close result))
        (is (= before (retained)))))))

(deftest empty-branches-disable-only-their-descendants
  (let [regions [{:region-id 0}
                 {:region-id 1 :empty? true}
                 {:region-id 2}
                 {:region-id 3}]
        sites   [{:parent-region 0 :branches [1 3]}
                 {:parent-region 1 :branches [{:region-id 2}]}]
        result  (#'region/resolve-region-liveness regions sites (fn []))]
    (is (= [nil 0 1 0] (mapv :parent-region result)))
    (is (= [true false false true] (mapv :live? result)))))

(deftest negation-keeps-more-specific-seed-counts
  (let [compiled {:regions [{:region-id 0}]
                  :sites   [{:kind :negation :branches [1 2]}
                            {:kind :union :branches [3]}]}
        planning {:seed-rows {1 8}}]
    (is (= {0 4 1 8 2 2}
           (:seed-rows (#'planning/seed-planning compiled planning 4))))
    (is (= {1 8 2 2}
           (:seed-rows (#'planning/seed-planning compiled planning 1))))))

(deftest native-key-preferences-propagate-without-adding-seeds
  (let [read-op (fn [id input output]
                  {:id id :step {:binding-inputs #{input}}
                   :columns [{:variable output}]})
        reads   [(read-op 0 '?a '?b)
                 (read-op 1 '?b '?c)
                 (read-op 2 '?missing '?d)]]
    (is (= ['#{?a} {0 1 1 2}]
           (#'access/native-dependency-ranks
             reads (fn []) [] '#{?a} (constantly false))))))

(deftest only-native-aggregate-witnesses-cross-the-fragment-boundary
  (let [inputs (fn [aggregate? native-with]
                 (mapv :variable
                       (#'fragment/fragment-inputs
                         {} '{?k :long} aggregate? '[?k] native-with
                         '?group '?witness)))]
    (is (= '[?k ?group] (inputs false '[?e])))
    (is (= '[?k ?group] (inputs true [])))
    (is (= '[?k ?group ?witness] (inputs true '[?e])))))

(deftest a-literal-output-becomes-a-single-required-input
  (let [x    {:variable '?x :type :long :nullable? false}
        y    {:variable '?y :type :long :nullable? false}
        spec {:requires [y x] :columns [y]}]
    (is (= spec (#'program/require-literal-output spec nil)))
    (is (= {:requires [x {:variable '?y :type :data :nullable? true}]
            :columns []}
           (#'program/require-literal-output spec '?y)))))

(deftest rule-variants-widen-only-disagreeing-columns
  (let [n {:type :long :nullable? false}
        s {:type :string :nullable? true}]
    (is (= {:r [n {:type :data :nullable? true}]}
           (#'rules/logical-columns
             {:r {:head-vars '[?x ?y]}} [:r] {:r [:a :b]}
             {:a [n n] :b [n s]})))))
