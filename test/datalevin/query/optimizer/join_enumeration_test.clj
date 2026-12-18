(ns datalevin.query.optimizer.join-enumeration-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-enumeration :as enumeration]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build :as build]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.utl LRUCache]
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(defn- prefix []
  (plan/->Plan
    [(plan/map->InitStep
       {:out '[?p] :cols '[?p] :strata '[#{?p}] :seen-or-joins #{}})]
    7 100 0))

(defn- extensions [previous live]
  (let [link {:type :_ref :attr :owner :tgt '?order}
        init (plan/map->InitStep {:attr :owner :vars '[?order ?p]
                                  :cols '[?order #{:owner ?p}]})
        base (plan/->Plan [init] 0 1000 0)
        rows (evidence/with-price-origin [1000 1000] :expansion)]
    (enumeration/alternatives '[?p ?order] previous link 0 base rows live)))

(deftest retained-joins-preserve-their-cardinality-origins
  (binding [c/hash-join-min-input-size          0
            c/magic-cost-hash-join              0.0
            c/magic-cost-hash-join-output-tuple 0.0
            c/magic-cost-hash-join-output-cell  0.0
            evidence/*trace*                    (atom {})]
    (let [previous (evidence/with-price-origin (prefix) :prefix)
          choices  (extensions previous '[?p])]
      (is (= [:hash :semi] (mapv :kind choices)))
      (is (= [1000 100] (mapv :size choices)))
      (doseq [order [choices (vec (rseq choices))]]
        (let [best (memo/winner order)]
          (is (= :hash (:kind best)))
          (is (= :semi (:kind (memo/smaller-rival best order))))))
      (is (= [:expansion :prefix]
             (mapv (comp evidence/price-origin :plan) choices)))
      (is (= [:hash] (mapv :kind (extensions previous '[?p ?order]))))
      (is (= [:hash] (mapv :kind (extensions previous nil))))
      (doseq [{:keys [logical-key properties plan]} choices]
        (is (= '[?p ?order] logical-key))
        (is (= '#{?p} (:bindings properties)))
        (is (nil? (:steps plan)))
        (is (nil? (:physical-ir plan)))
        (let [built (enumeration/materialize nil previous '?p logical-key plan)
              ir    (:join-ir built)]
          (is (= (plan/-type (first (:steps built)))
                 (:kernel (ir/analyze ir))))
          (is (nil? (ir/analyze (assoc-in ir [:operators 0 :key] 1)))))))))

(deftest expansion-and-existence-have-different-output-contracts
  (binding [c/hash-join-min-input-size Long/MAX_VALUE]
    (doseq [[live kind sink] [[nil :indexed :extend-prefix]
                              [[] :semi :keep-prefix]
                              ['[?order] :indexed :extend-prefix]]]
      (let [previous (prefix)
            choices  (extensions previous live)
            selected (first choices)
            built    (enumeration/materialize nil previous '?p '[?p ?order]
                                              (:plan selected))
            program  (:join-ir built)]
        (is (= [kind] (mapv :kind choices)))
        (is (= sink (get-in program [:sink :op])))
        (is (= 0 (:key (ir/analyze program))))
        (is (nil? (ir/analyze (assoc program :operators []))))
        (is (nil? (ir/analyze (assoc-in program [:operators 0 :link]
                                        :or-join))))
        (is (nil? (ir/analyze
                    (assoc-in program [:sink :op]
                              (if (= kind :semi)
                                :extend-prefix :keep-prefix)))))))))

(deftest a-projection-cannot-erase-a-leaf-requirement
  (let [nodes    '{?order {:links [{:tgt ?p}]
                           :free [{:var ?p} {:var ?sku}]}}
        target   {:steps [{:cols '[?order #{:owner ?p}]}]}
        required (join/semi-join-required-vars
                   nodes '{?order 1} '#{?sku} '?p '?order target)]
    (is (= '[?sku] required))
    (is (empty? (extensions (prefix) required))))
  (binding [c/hash-join-min-input-size Long/MAX_VALUE]
    (let [previous (prefix)
          choice   (enumeration/select (extensions previous '[?order]))
          ;; Simulate lowering a projection that lost the requested slot.
          stale    (assoc-in choice [:link :tgt] '?other)]
      (is (thrown-with-msg?
            clojure.lang.ExceptionInfo #"Invalid native join extension"
            (enumeration/materialize nil previous '?p '[?p ?order] stale))))))

(deftest cached-join-preserves-with-witnesses
  (let [schema {:owner {:db/valueType :db.type/ref}
                :name  {:db/valueType :db.type/string}}
        cache  (LRUCache. 8)
        form   '[:find ?name :with ?order
                 :where [?p :name ?name] [?order :owner ?p]]]
    (with-open [^Closeable conn (d/create-conn nil schema
                                               {:cache-limit 0 :wal? false})]
      (d/transact! conn [{:db/id 1 :name "Alice"}
                         {:db/id 2 :owner 1}
                         {:db/id 3 :owner 1}])
      (binding [q/*cache?*     false
                q/*plan-cache* cache]
        (is (= [["Alice"] ["Alice"]] (vec (d/q form @conn))))
        (let [key     (first (.keys cache))
              entry   (.get cache key)
              info    (d/explain {:run? true} form @conn)
              joins   (keep :join-ir (get-in info [:plan '$ 0]))
              program (first joins)]
          (is (some? entry))
          (is (identical? entry (.get cache key)))
          (is (= [["Alice"] ["Alice"]] (vec (:result info))))
          (is (= 1 (count joins)))
          (is (= :extend-prefix (get-in program [:sink :op])))
          (is (#{:index-join :hash-join} (:kernel (ir/analyze program)))))))))

(deftest contiguous-groups-and-order-are-different-properties
  (let [grouped '{:grouping #{?a ?b}}
        ordered '{:ordering [?b :desc ?a :asc ?c :asc]}]
    (is (memo/properties-satisfy? ordered grouped))
    (is (memo/properties-satisfy? grouped grouped))
    (is (not (memo/properties-satisfy? grouped ordered)))
    (is (not (memo/properties-satisfy? ordered '{:grouping #{?a}})))
    (is (not (memo/properties-satisfy? ordered '{:grouping #{?b ?c}})))
    (is (not (memo/properties-satisfy? grouped '{:grouping #{?a}})))))

(deftest a-prediction-is-never-a-proof
  (let [consumer '{:preference {:grouping #{?k}}}
        hint     (memo/opportunity consumer '{:ordering [?k :asc]})
        stale    (assoc hint :expected '{:ordering [?v :asc]})
        cheapest {:cost 1 :size 2}
        rival    {:cost 2 :size 2 :prefix-opportunity stale}]
    (is (nil? (memo/opportunity consumer (:expected stale))))
    (is (nil? (memo/prefix-opportunity rival)))
    (is (= cheapest (memo/merge-prefixes memo/cheaper cheapest rival)))
    (is (not (memo/properties-satisfy? {:opportunity hint}
                                        (:preference consumer))))))

(deftest cheap-hash-does-not-dominate-an-ordered-lookup
  (binding [c/hash-join-min-input-size          0
            c/magic-cost-hash-join              0.0
            c/magic-cost-hash-join-output-tuple 0.0
            c/magic-cost-hash-join-output-cell  0.0]
    (let [props    (memo/opportunity '{:preference {:grouping #{?p}}}
                                     '{:ordering [?p :asc]})
          previous (assoc (prefix) :prefix-opportunity props)
          frontier (extensions previous '[?order])
          best     (enumeration/select frontier)]
      (is (= [:indexed :hash] (mapv :kind frontier)))
      (is (not (memo/alternative-satisfies? (first frontier)
                                             '{:ordering [?p :asc]})))
      (is (empty? (extensions previous '[?missing])))
      (is (= :hash (:kind best)))
      (is (nil? (:prefix-opportunity best)))
      (is (= props (:prefix-opportunity (::memo/rival best))))
      (is (= :indexed (:kind (::memo/rival best))))
      (is (= :semi (:kind (::memo/rival
                             (enumeration/select (extensions previous []))))))
      (let [other (assoc-in previous [:steps 0 :cols] '[?other ?p])]
        (is (= [:hash] (mapv :kind (extensions other '[?order]))))))))

(deftest order-pruning-retains-the-right-predecessor
  (let [props (memo/opportunity '{:preference {:grouping #{?k}}}
                                '{:ordering [?k :asc]})
        root  (fn [v]
                (plan/->Plan [(plan/map->InitStep
                                {:vars [v] :cols [v] :out [v]})]
                             1 10 0))
        roots {'[?a] (root '?a) '[?b] (root '?b)}
        entry
        (fn [[a b :as out] cost]
          (let [step (plan/map->LinkStep {:in [a] :out out :cols [a b]})
                plan (plan/->Plan [step] cost 10 0)]
            (#'build/->PendingExtension cost 10 (roots [a]) a out plan)))
        cheap (entry '[?b ?a] 5)]
    (binding [c/magic-cost-hash-join-output-cell 1.0]
      (doseq [[cost expected] [[10 '?a] [16 '?b]]
              limit           [0 2]]
        (let [ordered (assoc (entry '[?a ?b] cost) :prefix-opportunity props)
              layer   (array-map '[?a ?b] ordered '[?b ?a] cheap)
              [kept]  (#'build/finish-layer nil layer nil limit false)
              stages  (#'build/trace-steps [roots kept] 1 nil)]
          (is (= expected (get-in (first stages) [:steps 0 :vars 0])))
          (is (= expected (get-in (last stages) [:steps 0 :in 0])))
          (is (not-any? ::memo/rival stages)))))))
