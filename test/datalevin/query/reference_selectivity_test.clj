(ns datalevin.query.reference-selectivity-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.core :as d]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.range :as range]
   [datalevin.query.optimizer.reference-filters :as filters]
   [datalevin.query.plan :as p]
   [datalevin.util :as u])
  (:import
   [java.util IdentityHashMap]
   [java.util.concurrent ConcurrentHashMap]))

(deftest price-incoming-references-by-posting-count
  (with-open [conn (d/create-conn nil {:group {:db/valueType :db.type/long}
                                       :amount {:db/valueType :db.type/long}
                                       :edge {:db/valueType :db.type/ref}}
                                  {:background-sampling? false})]
    (d/transact! conn
      (concat (for [i (range 16)] {:db/id (inc i) :group (quot i 8)})
              (for [i (range 64)] {:db/id (+ 100 i) :amount (mod i 4)
                                   :edge (if (< i 16) (inc (mod i 8)) 9)})))
    (let [init (p/map->InitStep '{:attr :group :vars [?target ?group]
                                  :cols [?target #{:group ?group}]
                                  :range [[[:closed 0] [:closed 0]]] :mcount 8})
          rows (vec (p/step-execute init @conn nil))
          fact (p/map->InitStep '{:attr :edge :vars [?child ?target]})
          dimension
          {:links [{:type :_ref} {:type :_ref}]}
          size (fn [step node prefix]
                 (let [base (get (join/prepare-join-targets
                                   {'?target {:steps [step]}}
                                   {'?target node}) '?target)]
                   (second (join/estimate-join-size
                             @conn nil nil '?child
                             {:type :ref :attr :edge :tgt '?target}
                             (ConcurrentHashMap.) (IdentityHashMap.)
                             {:size 64 :steps [prefix]} 0 base))))]
      (is (= 8 (count rows)))
      ;; Half the targets qualify, but they own just a quarter of the postings.
      (is (= 16 (size (assoc init :result rows) dimension fact)))
      (let [amount (p/map->InitStep '{:attr :amount :vars [?child ?x]
                                      :cols [?child #{:amount ?x}]
                                      :range [[[:closed 1] [:closed 2]]]
                                      :mcount 32})
            target (get (join/prepare-join-targets
                          {'?target {:size 8
                                     :steps [(assoc init :result rows)]}}
                          {'?target dimension}) '?target)
            expand (fn [dimension-plan step]
                     (join/estimate-join-size
                       @conn nil nil '?target {:type :_ref :attr :edge
                                               :tgt '?child}
                       (ConcurrentHashMap.) (IdentityHashMap.) dimension-plan 0
                       {:size 32 :steps [step]}))]
        ;; Read all 16 postings. Only eight facts satisfy the amount range.
        (is (= [16 8] (expand target amount)))
        (is (= [16 8] (expand {:size 8 :steps [(assoc init :result rows)]}
                              amount)))
        (is (= [16 16] (expand target (dissoc amount :range)))))
      (is (= 16 (size (assoc init :sample (subvec rows 0 4)) dimension fact)))
      (is (= 64 (size (assoc init :sample (subvec rows 0 2)) dimension fact)))
      (is (= 64 (size (assoc init :pred even? :result rows) dimension fact)))
      (is (= 64 (size (assoc init :result rows)
                      {:links [{:type :_ref} {:type :ref}]} fact)))
      (is (= 64 (size (assoc init :result rows) dimension
                      (p/map->LinkStep '{:type :_ref :var ?child
                                         :in [?a ?b]}))))
      (let [ratios (ConcurrentHashMap.)
            cache  (IdentityHashMap.)
            init   (assoc init :range [[[:closed 0] [:closed 1]]] :mcount 16)
            all    (vec (p/step-execute init @conn nil))
            sampled-root
            (fn [n node]
              (let [sample (into (subvec all 0 n) (subvec all 9 (+ 9 n)))
                    base   {:size 16 :steps [(assoc init :sample sample)]}]
                (get (join/prepare-join-targets {'?target base} {'?target node})
                     '?target)))
            expand (fn [plan]
                     (first (join/estimate-join-size
                              @conn nil nil '?target
                              {:type :_ref :attr :edge :tgt '?child}
                              ratios cache plan 0 {:steps []})))]
        ;; Half the sampled keys match. Retain the attribute-wide degree
        ;; (64 postings / 9 matching keys) even though the sample missed
        ;; the heavy ninth key. ceil(16 * 1/2 * 64/9) = 57.
        (is (= 57 (expand (sampled-root 4 dimension))))
        (is (< 57 (expand {:size 16 :steps [init]})))
        (is (< 57 (expand (sampled-root 2 dimension))))
        (is (< 57 (expand (sampled-root 4 {:links [{:type :ref}]}))))))))

(deftest sample-point-dimension-across-posting-ranks
  (with-open [conn (d/create-conn nil {:bucket {:db/valueType :db.type/boolean}
                                       :dense  {:db/valueType :db.type/long}
                                       :sparse {:db/valueType :db.type/long}
                                       :edge   {:db/valueType :db.type/ref}
                                       :self   {:db/valueType :db.type/ref}})]
    (d/transact! conn (for [id (range 1 2049)]
                        (cond-> {:db/id id :bucket false :dense id :self id
                                 :edge 1}
                          (zero? (mod id 4)) (assoc :sparse id))))
    (let [steps (fn [attr ref-attr]
                  (:steps
                    (scan/base-plan
                      @conn {'?e {:links [{:type :_ref :attr ref-attr}]
                                  :mpath [:bound 0] :mcount 2048
                                  :bound [{:attr :bucket :val false
                                           :count 2048}]
                                  :free [{:attr attr :var '?v}]}} '?e)))]
      (doseq [seed [41 9733]]
        (binding [u/*reservoir-sampling-seed* seed]
          (let [[init projected] (steps :dense :edge)
                ids              (mapv #(aget ^objects % 0) (:sample init))]
            (is (= 256 (count ids) (count (:sample projected))))
            ;; An interval is eight ranks wide. Consecutive draws can be
            ;; at most fifteen ranks apart, including across the wrap.
            (is (every? #(<= 1 % 15)
                        (map - (conj (subvec ids 1) (+ 2048 (first ids)))
                             ids))))
          ;; A reference covering the whole dimension keeps the shuffled sample.
          (let [[init] (steps :dense :self)]
            (is (not (apply < (map #(aget ^objects % 0) (:sample init))))))
          (let [[init projected] (steps :sparse :edge)]
            (is (> (count (:sample init)) 256))
            (is (every? #(zero? (mod (aget ^objects % 0) 4))
                        (:sample projected)))
            (is (pos? (count (:sample projected))))))))))

(deftest disjoint-range-filters-can-be-sampled
  (let [props   {:db/valueType :db.type/long}
        clause  {:range [[[:closed 1] [:closed 1]] [[:closed 3] [:closed 3]]]}
        options (scan/merge-pred-options '?v clause)]
    (is (filters/safe-check? props options))
    (is (nil? (:range-pred? options)))
    (is (= [true false true] (mapv (comp boolean (:pred options)) [1 2 3])))
    (is (not (filters/safe-check? props (scan/merge-pred-options
                                          '?v (assoc clause :pred odd?)))))))

(deftest move-a-filter-after-its-reference-is-bound
  (with-open [conn (d/create-conn nil {:kind {:db/valueType :db.type/long}
                                       :parent {:db/valueType :db.type/ref}
                                       :address {:db/valueType :db.type/ref}
                                       :customer {:db/valueType :db.type/ref}
                                       :label {:db/valueType :db.type/long}
                                       :state {:db/valueType :db.type/long}}
                                  {:background-sampling? false})]
    (d/transact! conn
      (concat [{:db/id 1 :kind 1} {:db/id 2 :state 1 :label 42}
               {:db/id 3 :state 2}]
              (for [i (range 100)]
                {:db/id (+ 100 i) :parent 1 :address (if (< i 20) 2 3)})
              (for [i (range 400)]
                {:db/id (+ 1000 i) :customer (+ 100 (mod i 100))})))
    (let [init  (p/map->InitStep '{:attr :kind :val 1 :vars [?p] :cols [?p]
                                   :out [?p]})
          root  (assoc init :result (p/step-execute init @conn nil))
          child (p/map->LinkStep '{:type :_ref :index 0 :attr :parent :var ?c
                                   :in [?p] :out [?p ?c] :cols [?p ?c]})
          addr  (p/map->MergeScanStep '{:index 1 :vars [?a]
                                        :attrs-v [[:address {:skip? false}]]
                                        :in [?p ?c] :out [?p ?c]
                                        :cols [?p ?c ?a]})
          sale  (p/map->LinkStep '{:type :_ref :index 1 :attr :customer :var ?s
                                   :in [?p ?c] :out [?p ?c ?s]
                                   :cols [?p ?c ?a ?s]})
          opts  (scan/merge-pred-options '?state
                                         {:range [[[:closed 1] [:closed 1]]
                                                  [[:closed 3] [:closed 3]]]})
          state (p/map->MergeScanStep
                  {:index 2 :attrs-v [[:state (assoc opts :skip? true)]]
                   :in (:out sale) :out '[?p ?c ?s ?a] :cols (:cols sale)})
          trace [(p/->Plan [root] 1 1 0) (p/->Plan [child addr] 10000 2000 0)
                 (p/->Plan [sale] 500000 8000 0)
                 (p/->Plan [state] 550000 8000 0)]
          moved (filters/order-filters @conn trace)
          run   (fn [stages]
                  (frequencies
                    (map vec (:tuples (p/execute-steps
                                        nil @conn (mapcat :steps stages))))))]
      (is (= [:state] (mapv first (get-in moved [2 :steps 0 :attrs-v]))))
      (is (= 400 (:size (moved 2))))
      (is (= (run trace) (run moved)))
      (is (= 80 (count (run moved))))
      (let [lookup   (-> state
                         (update :attrs-v conj [:label {:skip? false}])
                         (assoc :vars '[?label] :cols
                                (conj (:cols state) '#{:label ?label})))
            original (assoc-in trace [3 :steps] [lookup])
            ordered  (filters/order-filters @conn original)
            check    (peek (:steps (nth ordered 1)))
            fetch    (peek (:steps (peek ordered)))]
        (is (= (count original) (count ordered)))
        (is (= [:state] (mapv first (:attrs-v check))))
        (is (= (:cols addr) (:cols check)))
        (is (= [:label] (mapv first (:attrs-v fetch))))
        (is (= (:cols lookup) (:cols fetch)))
        (is (= (run original) (run ordered)))
        (is (= {42 80} (frequencies (map peek (keys (run ordered)))))))
      (d/transact! conn [{:db/id 2 :state 2}])
      ;; A hundred rows checked just two addresses.
      (is (= trace (filters/order-filters @conn trace)))
      (d/transact! conn (for [id (range 100 200)]
                          {:db/id id :address id :state 2}))
      (let [ordered (filters/order-filters @conn trace)]
        (is (= [:state] (mapv first (get-in ordered [2 :steps 0 :attrs-v]))))
        (is (= 60 (:size (ordered 2))))
        ;; A zero-hit planning sample still emits matches at execution.
        (d/transact! conn [{:db/id 199 :state 1}])
        (is (= 4 (count (run ordered))))
        (is (= (run trace) (run ordered)))))))

(deftest probe-a-shared-key-before-expanding-postings
  (with-open [conn (d/create-conn nil {:left   {:db/valueType :db.type/ref}
                                      :right  {:db/valueType :db.type/ref}
                                      :target {:db/valueType :db.type/ref}}
                                 {:background-sampling? false})]
    (d/transact! conn
      (concat (for [i (range 32)]
                {:db/id (+ 100 i) :left (inc (mod i 4))
                 :target (if (< i 16) 10 20)})
              [{:db/id 201 :right 1 :target 10}
               {:db/id 202 :right 1 :target 30}
               {:db/id 203 :right 5}]))
    (let [rows    (mapv #(object-array [%]) (take 160 (cycle [1 2 3 4 5])))
          root    (p/map->InitStep {:cols '[?p] :out '[?p] :result rows})
          left    (p/map->LinkStep '{:type :_ref :attr :left :var ?l
                                     :in [?p] :out [?p ?l] :cols [?p ?l]
                                     :index 0})
          right   (p/map->LinkStep '{:type :_ref :attr :right :var ?r
                                     :in [?p ?l] :out [?p ?l ?r]
                                     :cols [?p ?l ?r] :index 0})
          trace   [(p/->Plan [root] 1 2000 0)
                   (p/->Plan [left] 50000 16000 0)
                   (p/->Plan [right] 100000 32000 0)]
          ordered (filters/order-filters @conn trace)
          guarded (get-in ordered [1 :steps 0])
          run     (fn [stages]
                    (frequencies
                      (map vec (:tuples (p/execute-steps
                                         nil @conn (mapcat :steps stages))))))]
      (is (= :right (:posting-guard guarded)))
      (is (= 1024 (count (p/step-execute left @conn rows))))
      (is (= 256 (count (p/step-execute guarded @conn rows))))
      (is (= (run trace) (run ordered)))
      (is (= 512 (reduce + (vals (run ordered)))))
      ;; Both arms of the diamond must still reach the same target.
      (let [project (p/map->MergeScanStep
                      '{:index 1 :cols [?p ?l ?t] :vars [?t]
                        :attrs-v [[:target {:skip? false}]]})
            expand  (assoc right :cols '[?p ?l ?t ?r])
            check   (p/map->MergeScanStep
                      '{:index 3 :cols [?p ?l ?t ?r]
                        :attrs-v [[:target {:skip? true :fidx 2}]]})
            diamond (-> trace
                        (assoc-in [1 :steps] [left project])
                        (assoc-in [2 :steps] [expand check]))
            delayed (filters/order-filters @conn diamond)]
        (is (= :right (get-in delayed [1 :steps 0 :posting-guard])))
        (is (= (run diamond) (run delayed)))
        (is (= 128 (reduce + (vals (run delayed))))))
      ;; A dependent link cannot reject a parent before its child is known.
      (doseq [other [(assoc-in trace [2 :steps 0 :index] 1)
                     (assoc-in trace [2 :steps 0 :fidx] 1)
                     (assoc-in trace [1 :size] 2000)]]
        (is (= other (filters/order-filters @conn other))))
      ;; A reused plan must read current postings, including former misses.
      (d/transact! conn [{:db/id 204 :right 2} {:db/id 205 :right 3}
                         {:db/id 206 :right 4}])
      (is (= 1024 (count (p/step-execute guarded @conn rows))))
      (is (= (run trace) (run ordered)))
      (is (= trace (filters/order-filters @conn trace))))))

(deftest probe-an-independent-key-before-expanding-postings
  (with-open [conn (d/create-conn nil {:edge {:db/valueType :db.type/ref}}
                                 {:background-sampling? false})]
    (d/transact! conn (for [id (range 100 132)]
                        {:db/id id :edge (if (< id 130) 1 2)}))
    ;; The same expansion key has both hits and misses, in both orders.
    (let [rows    (mapv object-array
                        (take 1024 (cycle [[1 3] [1 2] [1 2] [1 4]])))
          root    (p/map->InitStep {:cols '[?a ?b] :result rows})
          left    (p/map->LinkStep '{:type :_ref :attr :edge :var ?l
                                     :cols [?a ?b ?l] :index 0})
          right   (p/map->LinkStep '{:type :_ref :attr :edge :var ?r
                                     :cols [?a ?b ?l ?r] :index 1})
          trace   [(p/->Plan [root] 1 1024 0)
                   (p/->Plan [left] 1 30720 0)
                   (p/->Plan [right] 1 30720 0)]
          ordered (filters/order-filters @conn trace)
          guarded (get-in ordered [1 :steps 0])
          run     (fn [stages]
                    (frequencies
                      (map vec (:tuples (p/execute-steps
                                         nil @conn (mapcat :steps stages))))))]
      (is (= :edge (:posting-guard guarded)))
      (is (= 1 (:posting-guard-index guarded)))
      (is (= 15360 (count (p/step-execute guarded @conn rows))))
      (is (= (run trace) (run ordered)))
      (is (= 30720 (p/count-steps @conn (vec (mapcat :steps ordered)))))
      ;; Reject too little saved work and long lists on the surviving rows.
      (let [sample (fn [keys]
                     (mapv #(object-array [1 %]) (take 128 (cycle keys))))
            path   [0 :steps 0 :sample]]
        (doseq [other [(assoc-in trace path (sample [3 2 2 2]))
                       (assoc-in trace path (sample [3 1 1]))
                       (assoc-in trace [0 :steps 0 :cols] '[?a ?different])
                       (assoc-in trace [2 :steps 0 :index] 2)
                       (assoc-in trace [2 :steps 0 :index] 0)]]
          (is (= other (filters/order-filters @conn other)))))
      (d/transact! conn [{:db/id 132 :edge 3} {:db/id 133 :edge 4}])
      (is (= trace (filters/order-filters @conn trace)))
      (is (= 30720 (count (p/step-execute guarded @conn rows)))))))

(deftest correlated-intervals-preserve-branch-conditions
  (let [form  '(or (and (= ?tag "a")
                        (>= ?x 1)
                        (<= ?x 3))
                   (and (in ?tag ["b"])
                        (>= ?x 7)
                        (<= ?x 9)))
        infer #'range/inferred-interval
        query (fn [pred] [:find '?x :where '[?e :tag ?tag] '[?e :x ?x] [pred]])]
    (is (= '[?x :db.type/long [[:closed 1] [:closed 9]]] (infer form)))
    (doseq [other '[(and (= ?tag "c")
                         (>= ?x 15))
                    (and (= ?tag "c")
                         (>= ?y 15)
                         (<= ?y 18))
                    (and (= ?tag "c")
                         (>= ?x 1.0)
                         (<= ?x 3.0))
                    (and (custom ?tag)
                         (>= ?x 1)
                         (<= ?x 3))]]
      (is (nil? (infer (list 'or (second form) other)))))
    (with-open [conn (d/create-conn nil {:x {:db/valueType :db.type/long}
                                         :tag {:db/valueType :db.type/string}})]
      (d/transact! conn (mapv (fn [[x tag]] {:x x :tag tag})
                              [[0 "a"] [1 "a"] [3 "a"] [5 "a"] [7 "a"]
                               [8 "b"] [9 "b"] [10 "b"] [15 "c"]]))
      (let [graph (:query-graph (d/explain {} (query form) @conn))]
        (is (some #(and (= :x (:attr %))
                        (= [[[:closed 1] [:closed 9]]] (:range %)))
                  (tree-seq coll? seq graph))))
      (is (= #{[1] [3] [8] [9]} (d/q (query form) @conn)))
      (is (= #{[1] [3] [15]}
             (d/q (query (list 'or (second form) '(= ?tag "c"))) @conn))))))
