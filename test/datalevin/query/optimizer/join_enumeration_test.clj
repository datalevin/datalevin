(ns datalevin.query.optimizer.join-enumeration-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-enumeration :as enumeration]
   [datalevin.query.optimizer.memo :as memo]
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
