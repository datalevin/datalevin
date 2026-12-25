(ns datalevin.query.optimizer.join-enumeration-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query :as q]
   [datalevin.query.execute :as execute]
   [datalevin.query.execute.late :as late]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-enumeration :as enumeration]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build :as build]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.rewrite :as rewrite]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan-cache :as pc]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.query.resolve :as resolve]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.utl DPKey LRUCache]
   [java.io Closeable]
   [java.util IdentityHashMap]
   [java.util.concurrent ConcurrentHashMap]))

(use-fixtures :each db-fixture)

(deftest subset-search-keeps-the-cheapest-prefixes
  (let [layer   (fn [key]
                  (into {} (for [i (range 40)] [(key i) {:cost i}])))
        ordered (layer #(DPKey/ordered %))
        subsets (layer #(DPKey/canonical (bit-set 0 %)))]
    (is (identical? ordered (#'build/limit-wide-layer ordered)))
    (is (= (set (range 32))
           (set (map :cost (vals (#'build/limit-wide-layer subsets))))))))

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

(deftest keyed-extensions-read-the-proved-prefix-slot
  (let [previous (prefix)
        output   '[?p ?group]
        group    '{:owner ?p :id ?group :selectivity 0.25
                   :clauses [{:attr :sku :var ?sku}]}
        choice   (enumeration/attribute-group previous output group)
        plan     (enumeration/materialize nil previous '?p output choice)
        program  (:join-ir plan)]
    (is (enumeration/choice? choice))
    (is (= 25 (:size plan)))
    (is (= {:kernel :attribute-group :key 0} (ir/analyze program)))
    (is (= '[?p #{:sku ?sku}] (:cols (peek (:steps plan)))))
    (is (nil? (ir/analyze (assoc-in program [:operators 0 :key] 1))))
    (is (nil? (enumeration/materialize
                nil (assoc-in previous [:steps 0 :cols] '[?q])
                '?p output choice)))
    ;; Missing owners decline before selectivity or witness reads are needed.
    (is (nil? (enumeration/attribute-group previous output '{:owner ?q})))
    (is (nil? (enumeration/or-join
                nil {} {} nil nil previous '?p output
                '{:type :or-join :bound-var ?q} nil)))))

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
      (is (nil? (enumeration/materialize
                  nil previous '?p '[?p ?order] stale))))))

(deftest in-range-slots-must-name-the-driving-variable
  (let [previous (assoc-in (prefix) [:steps 0 :cols] '[?p #{:owner ?other}])
        output   '[?p ?order]
        bind     #(enumeration/materialize nil previous '?p output %)]
    (is (nil? (join/index-by-link '[?p #{:owner ?other}] '?p
                                  '{:type :ref :tgt ?missing :attr :owner})))
    (is (nil? (join/index-by-link
                '[?p #{:owner ?other}] '?p
                '{:type :val-eq :var ?missing :attrs {?p :owner}})))
    (doseq [kind [:indexed :hash :semi]]
      (let [choice (assoc (enumeration/select (extensions previous []))
                          :kind kind)
            valid  (bind choice)
            wrong  (assoc-in (:join-ir valid) [:operators 0 :key] 1)]
        (is (some? valid))
        (is (= 1 (:key (ir/analyze wrong))))
        (is (nil? (bind (assoc choice :index 1))))))
    (let [choice  (enumeration/select (extensions previous '[?order]))
          pending #(#'build/->PendingExtension
                     (:cost %) (:size %) previous '?p output %)
          finish  #(get (first (#'build/finish-layer
                                 nil {output %} nil 1 false)) output)
          control (finish (pending choice))]
      (is (= '[?p #{:owner ?other} ?order]
             (:cols (peek (:steps control)))))
      (doseq [bad [(assoc choice :index 1) (assoc choice :kind :semi)]]
        (let [retry (assoc (pending bad) ::memo/rival (pending choice))]
          (is (nil? (finish (pending bad))))
          (is (= control (finish retry))))))))

(deftest intermediate-targets-keep-the-next-consumers-bindings
  (let [nodes  '{?p {:links [{:type :_ref :tgt ?order :attr :owner}]}
                 ?order {:mcount 3
                         :links [{:type :ref :tgt ?p :attr :owner}
                                 {:type :ref :tgt ?team :attr :team}]
                         :free [{:var ?p} {:var ?team} {:var ?amount}
                                {:var ?item} {:var ?unused}]}}
        edge   (first (#'build/prepare-edges
                        '[[?p ?order]] nil nodes {} {}
                        '#{?item ?amount} {}))
        prior  (prefix)
        base   {:steps [{:cols '[?order #{:owner ?p} #{:team ?team}
                                 #{:amount ?amount} #{:item ?item}]}]}
        offer  #(enumeration/alternatives
                  '[?p ?order] prior (first (:links edge)) 0 % [1000 1000]
                  false (:live edge))
        choice (assoc (enumeration/select (offer base)) :kind :indexed)]
    (is (nil? (:semi-vars edge)))
    (is (= '#{?order ?p ?team ?amount ?item} (:live edge)))
    (is (seq (offer base)))
    (is (empty? (offer (update-in base [:steps 0 :cols] pop))))
    ;; A lowering that only emits the link loses the next join key, the
    ;; filter input and the witness despite pricing all three.
    (is (nil? (enumeration/materialize nil prior '?p '[?p ?order] choice)))))

(deftest a-shared-key-must-survive-on-both-hash-inputs
  (let [nodes    '{?a {:free [{:var ?k}]} ?b {:free [{:var ?k}]}}
        live     (#'build/plan-materialized-vars nodes #{})
        bindings (req/join-bindings nodes (keys nodes) live)
        bases    '{[?a] {:steps [{:cols [?a #{:x ?k}]}]}
                   [?b] {:steps [{:cols [?b #{:y ?k}]}]}}]
    (is (#'build/bases-deliver? bases bindings))
    (doseq [side '[?a ?b]]
      (let [missing (update-in bases [[side] :steps 0 :cols] pop)]
        (is (false? (#'build/bases-deliver? missing bindings)))))))

(deftest a-declined-graph-replays-the-whole-query
  (let [schema {:a {:db/valueType :db.type/long}
                :b {:db/valueType :db.type/long}}
        form   '[:find ?k (count ?a) :with ?b
                 :where [?a :a ?k] [?b :b ?k] [(> ?k 3)] [(< ?a ?b)]
                 :order-by [?k :asc]]
        parsed (dp/parse-query form)]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :a 3} {:db/id 2 :b 3}
                         {:db/id 3 :b 4} {:db/id 4 :a 4}
                         {:db/id 5 :b 4} {:db/id 6 :b 4}])
      (d/with-read-transaction [db conn]
        (let [initial (-> (plan/make-context parsed true)
                          (resolve/resolve-ins [db])
                          rewrite/build-graph)
              ;; Leave both attributes in place but take away the key.
              stale   (reduce #(assoc-in %1 [:graph '$ %2 :links 0 :var]
                                         '?missing)
                              initial '[?a ?b])
              retry   (-> stale build/build-plan build/plan-not-joins
                          late/sort-planned-late-clauses)]
          (is (seq (:graph initial)))
          (is (nil? (:result-set retry)))
          (is (nil? (:plan retry)))
          (is (= (frequencies (:qorig-where parsed))
                 (frequencies (:late-clauses retry))))
          (is (= [[4 2]] (d/q form db)
                 (#'execute/execute-planned-query retry [db]))))))))

(deftest private-value-witnesses-do-not-expand-the-prefix
  (let [schema {:key   {:db/valueType :db.type/long}
                :label {:db/valueType :db.type/string}
                :seed  {:db/valueType :db.type/boolean}}
        form   '[:find ?e ?label ?key
                 :where [?w :seed true] [?w :key ?key]
                        [?e :key ?key] [?e :label ?label]]
        ids    (range 1 501)]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn
        (mapv (fn [id]
                {:db/id id :label (str id) :key (mod id 5) :seed (even? id)})
              ids))
      (binding [c/hash-join-min-input-size 0
                q/*cache?*                 false]
        (let [info (d/explain {:run? true} form @conn)]
          (is (= (set (map #(vector % (str %) (mod % 5)) ids))
                 (:result info)))
          (is (= 500 (get-in info [:terminal-result-collection
                                   :input-tuples]))))
        (is (= 25000 (count (d/q (into form '[:with ?w]) @conn))))
        (d/transact! conn [[:db/add 501 :key 6] [:db/add 501 :label "new"]])
        (is (= 500 (count (d/q form @conn))))
        (d/transact! conn [[:db/add 502 :key 6] [:db/add 502 :seed true]])
        (is (contains? (d/q form @conn) [501 "new" 6]))))))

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
      (binding [q/*cache?*      false
                pc/*plan-cache* cache]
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

(deftest point-unions-price-survivors-separately-from-visits
  (let [schema {:owner {:db/valueType :db.type/ref}
                :tag   {:db/valueType :db.type/string}}
        ranges [[[:closed "x"] [:closed "x"]]
                [[:closed "y"] [:closed "y"]]]
        init   (plan/map->InitStep
                 {:attr :tag :vars '[?i ?v] :cols '[?i #{:tag ?v}]
                  :range ranges :mcount 8})
        parent (plan/map->InitStep {:vars '[?p] :cols '[?p]})
        target (fn [step]
                 (get (join/prepare-join-targets
                        {'?i {:size 8 :steps [step]}}) '?i))]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn
                   (for [i (range 32)]
                     {:db/id (+ 10 i)
                      :owner (cond (< i 16) 1 (< i 20) 2 :else 7)
                      :tag   (cond (< i 4) "x" (< i 8) "y" :else "z")}))
      (let [price
            (fn [step ids]
              (let [rows (mapv #(object-array [%]) ids)]
                (join/estimate-join-size
                  @conn nil nil '?p '{:type :_ref :attr :owner :tgt ?i}
                  (ConcurrentHashMap.) (IdentityHashMap.)
                  {:size (count ids) :steps [(assoc parent :result rows)]}
                  0 (target step))))
            residual (assoc init :pred #(not= "x" %))
            pred     (:pred (scan/merge-pred-options '?v residual))]
        (is (= [16 4] (price init [1])))
        (is (= [16 16] (price residual [1])))
        (is (= [4 3] (price init [2 3 4])))
        (binding [c/hash-join-min-input-size 3]
          (is (= [4 4] (price init [2 3 4])))
          (is (= [16 16] (price init [1 3 4 5 6]))))
        (is (= ["y"] (filter pred ["x" "y" "z"])))
        ;; The correlated owner actually has all eight matches.
        (is (= 8 (count (d/q '[:find ?i ?v :where
                                [?i :owner 1] [?i :tag ?v]
                                [(in ?v ["x" "y"])]]
                              @conn))))))))

(deftest posting-membership-uses-the-current-reader
  (let [schema {:owner {:db/valueType :db.type/ref}
                :tag   {:db/valueType :db.type/string}
                :area  {:db/valueType :db.type/string}}
        form   '[:find ?item
                 :where [?p :area "a"] [?item :owner ?p] [?item :tag ?v]
                 [(in ?v ["x" "y"])]]
        rows   (for [i (range 50)]
                 {:db/id (+ i 10) :owner (if (< i 10) 1 2)
                  :tag (nth ["x" "y" "z"] (mod i 3))})
        before #{[10] [11] [13] [14] [16] [17] [19]}]
    (with-open [^Closeable conn (d/create-conn nil schema
                                               {:cache-limit 0 :wal? false})]
      (d/transact! conn (into [{:db/id 1 :area "a"} {:db/id 2 :area "b"}]
                              rows))
      (binding [q/*cache?*      false
                pc/*plan-cache* (LRUCache. 8)]
        (let [info (d/explain {:run? true} form @conn)
              join (get-in info [:plan '$ 0 1 :join-ir])]
          (is (= :posting-membership (:kernel (ir/analyze join))))
          (is (= [:tag] (:posting-memberships info)))
          (is (= before (set (:result info)))))
        (d/with-read-transaction [db conn]
          (let [writer (future
                         (d/transact! conn [{:db/id 10 :tag "z"}
                                            {:db/id 12 :tag "y"}
                                            {:db/id 54 :tag "x"}])
                         :done)]
            (is (= :done (deref writer 10000 :timeout)))
            (is (= before (set (d/q form db))))))
        (let [after (conj (disj before [10]) [12])]
          (is (= after (set (d/q form @conn))))
          ;; The cached estimate fits, but the postings grew from 34 to 35.
          (binding [c/posting-membership-limit 34]
            (let [info (d/explain {:run? true} form @conn)]
              (is (empty? (:posting-memberships info)))
              (is (= after (set (:result info))))))
          (let [project (assoc form 1 '?v)
                info    (d/explain {:run? true} project @conn)]
            (is (empty? (:posting-memberships info)))
            (is (= #{["x"] ["y"]} (set (:result info))))))))))

(deftest forward-reference-posting-membership
  (let [schema {:area  {:db/valueType :db.type/string}
                :batch {:db/valueType :db.type/long}
                :owner {:db/valueType :db.type/ref}}
        form   '[:find ?item ?owner
                 :where [?item :batch 1]
                 [?item :owner ?owner]
                 [?owner :area "a"]]
        rows   (for [i (range 2048)]
                 {:db/id (+ 10 i) :owner (inc (mod i 2))
                  :batch (if (< i 64) 1 2)})
        hits   (fn [owner]
                 (set (for [i (range 64)
                            :when (= owner (inc (mod i 2)))]
                        [(+ 10 i) owner])))]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn (into [{:db/id 1 :area "a"} {:db/id 2 :area "b"}]
                              rows))
      (binding [q/*cache?*                false
                c/hash-join-min-input-size 32
                pc/*plan-cache*            (LRUCache. 8)]
        (let [info (d/explain {:run? true} form @conn)
              join (get-in info [:plan '$ 0 1 :join-ir])]
          (is (= :posting-membership (:kernel (ir/analyze join))))
          (is (= [:area] (:posting-memberships info)))
          (is (= (hits 1) (set (:result info)))))
        (d/transact! conn [{:db/id 1 :area "b"} {:db/id 2 :area "a"}])
        (is (= (hits 2) (set (d/q form @conn))))
        (d/transact! conn [{:db/id 1 :area "a"}])
        (binding [c/posting-membership-limit 1]
          (let [info (d/explain {:run? true} form @conn)]
            (is (empty? (:posting-memberships info)))
            (is (= (into (hits 1) (hits 2)) (set (:result info))))))))))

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

(deftest smaller-prefix-survives-merging-and-order-pruning
  (let [cheap   {:cost 10 :size 1000}
        small   {:cost 11 :size 1}
        wide    {:cost 11 :size 2000}
        ordered (assoc wide :prefix-opportunity
                       (memo/opportunity '{:preference {:grouping #{?k}}}
                                         '{:ordering [?k :asc]}))
        merge   #(memo/merge-prefixes memo/cheaper %1 %2)
        pending #(#'build/offer-extension %1 (prefix) '?p '[?p ?q] %2)]
    (doseq [[a b] [[cheap small] [small cheap]]]
      (let [layer (array-map '[?p ?q] a '[?q ?p] b)
            kept  (first (vals (#'build/shrink-space layer nil)))
            entry (reduce pending nil [a b])]
        (is (= (assoc cheap ::memo/rival small) kept))
        (is (= cheap (:choice entry)))
        (is (= small (:choice (::memo/rival entry))))))
    (is (= cheap (merge cheap wide)))
    (is (= small (::memo/rival (merge cheap (assoc wide ::memo/rival small)))))
    (doseq [order [[cheap small ordered] [ordered small cheap]]]
      (is (= ordered (::memo/rival (reduce merge order)))))
    (let [bound-rival
          (fn [other]
            (let [entry (reduce pending nil [cheap other])]
              (::memo/rival (#'build/bind-prefixes nil entry false))))]
      (is (= small (select-keys (bound-rival small) [:cost :size])))
      (is (nil? (bound-rival (assoc small :cost 1000000))))
      (is (= (:prefix-opportunity ordered)
             (:prefix-opportunity (bound-rival ordered)))))))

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
