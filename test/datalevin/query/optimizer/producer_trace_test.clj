(ns datalevin.query.optimizer.producer-trace-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.plan-build.producer :as producer]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.producer-trace :as trace]
   [datalevin.query.optimizer.selective :as selective]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(defn- outcomes [decision]
  (mapv :outcome (:alternatives decision)))

(deftest span-order-is-the-planners-tie-order
  (let [node   {:free [{:attr :x :count 3}
                       {:attr :x :count 3 :pred pos?}
                       {:attr :y :count 3}
                       {:attr :z :count 4}]}
        choose #(#'scan/choose-span '?e node %)]
    (doseq [[deferred? expected] [[false [:free 1]] [true [:free 2]]]]
      (let [control (choose deferred?)
            sink    (trace/new-trace)
            plan    (binding [trace/*trace* sink] (choose deferred?))
            [event] (:decisions @sink)
            choices (:alternatives event)]
        (is (= control plan))
        (is (= expected (:mpath plan)))
        (is (= :choose-span (:stage event)))
        (is (= deferred? (:deferred? event)))
        (is (= [expected] (mapv :path (filter #(= :selected (:outcome %))
                                               choices))))
        (is (= {:selected 1 :tie 2 :dominated 1}
               (frequencies (outcomes event))))
        (is (not-any? :pred choices))))))

(deftest trial-priority-keeps-duplicate-occurrences-and-declines
  (let [forms   '[[?e :a 1] [?e :b 2] [?e :a 1] [?e :c 3]]
        context {:parsed-q {:qorig-where forms}}
        choices (mapv (fn [i]
                        {:clause-idx i :key (forms i)
                         :clause (if (= i 3) '[?wrong :c 3] (forms i))
                         :saving (if (= i 3) 42.0 7.0)})
                      (range 4))
        next!   #(#'selective/next-trial % context choices)]
    (doseq [kind [:value-trial :rule-trial]]
      (let [sink    (trace/new-trace)
            control (next! kind)
            traced  (binding [trace/*trace* sink] (next! kind))
            [event] (:decisions @sink)]
        (is (= control (dissoc traced ::trace/trial-id)))
        (is (= 2 (:clause-idx traced)))
        (is (= (:id event) (::trace/trial-id traced)))
        (is (= [3 2 1 0] (mapv :clause-idx (:alternatives event))))
        (is (= (if (= :value-trial kind)
                 [:unsupported-lowering :selected :deferred :duplicate]
                 [:unsupported-lowering :selected :not-tried :not-tried])
               (outcomes event)))))))

(deftest residual-eligibility-precedes-price
  (let [sink   (trace/new-trace)
        choose #(producer/choose
                  {} 10.0
                  (producer/seed :value-anchor '#{?k}
                                 {:context %1 :materialization-cost %2
                                  :eligible? true :saving 10000.0}))]
    (binding [trace/*trace* sink]
      (doseq [[trial cost outcome]
              [[{} 1.0 :unsatisfied-properties]
               [{:result-set #{}} 10.0 :tie]
               [{:result-set #{}} 9.0 :selected]]]
        (let [result (trace/with-trial {::trace/trial-id 7}
                       (choose trial cost))
              event  (peek (:decisions @sink))]
          (is (= (choose trial cost) result))
          (is (= (= :selected outcome) (:selected? result)))
          (is (= 7 (:trial-id event)))
          (is (= outcome (second (outcomes event))))
          (when (= :unsatisfied-properties outcome)
            (is (nil? (get-in event [:alternatives 1 :cost])))))))))

(deftest a-rejected-projection-does-no-materialization
  (let [candidate {::trace/trial-id 3 :entity-sym '?e :fanout 500
                   :anchor-cost 10.0 :delayed-cost 10.0}]
    (binding [trace/*trace* (trace/new-trace)]
      (is (nil? (trace/with-trial candidate
                  (#'selective/decide-value-trial {} {} candidate 10.0))))
      (let [[event] (:decisions @trace/*trace*)]
        (is (= [:selected :materialization-budget] (outcomes event)))
        (is (= {:rows-read 0 :rows-materialized 0} (:work event)))))))

(deftest omitted-trials-still-contribute-their-work
  (binding [trace/*trace* (trace/new-trace)]
    (dotimes [_ 257]
      (trace/with-trial {::trace/trial-id 1}
        (do (trace/charge! 3 2)
            (trace/residual! :value-anchor nil :materialization-budget))))
    (is (= 256 (count (:decisions @trace/*trace*))))
    (is (= 1 (:omitted @trace/*trace*)))
    (is (= {:rows-read 771 :rows-materialized 514} (:work @trace/*trace*)))))

(def ^:private schema
  {:start/id {:db/valueType :db.type/long :db/unique :db.unique/identity}
   :knows/from {:db/valueType :db.type/ref}
   :knows/to {:db/valueType :db.type/ref}
   :tag/name {:db/valueType :db.type/string}
   :message/hasTag {:db/valueType :db.type/ref}
   :message/hasCreator {:db/valueType :db.type/ref}
   :message/marker {:db/valueType :db.type/keyword}})

(defn- messages [tag]
  (into '[:find ?message
          :where
          [?start :start/id 1]
          (or-join [?start ?person]
            (and [?k :knows/from ?start]
                 [?k :knows/to ?person])
            (and [?k1 :knows/from ?start]
                 [?k1 :knows/to ?mid]
                 [?k2 :knows/from ?mid]
                 [?k2 :knows/to ?person]))]
        [['?tag :tag/name tag]
         '[?message :message/hasTag ?tag]
         '[?message :message/hasCreator ?person]
         '[?message :message/marker _]]))

(defn- check-trial-work []
  (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
    (d/transact!
      conn
      (concat [{:db/id 1 :start/id 1}
               {:db/id 9001 :tag/name "rare"}
               {:db/id 9002 :tag/name "rare"}
               {:db/id 9999 :tag/name "common"}]
              (for [i (range 10)]
                {:db/id (+ 2000 (long i)) :knows/from 1
                 :knows/to (+ 100 (long i))})
              (for [i (range 100)]
                {:db/id (+ 10000 (long i))
                 :message/hasCreator (+ 100 (rem (long i) 10))
                 :message/hasTag (case (long i) 0 9001 1 9002 9999)
                 :message/marker :present})))
    (d/with-read-transaction [db conn]
      (doseq [[tag rows outcome] [["rare" (range 10000 10002) :selected]
                                  ["common" (range 10002 10100)
                                   :propagation-preflight]]]
        (let [query   (messages tag)
              control (d/explain {:run? true} query db)
              report  (d/explain {:run? true :evidence? true} query db)
              search  (:producer-search report)
              events  (:decisions search)
              trial   (first (filter #(= :next-trial (:stage %)) events))
              choice  (first (filter #(= :choose-residual (:stage %)) events))
              work    (:work choice)]
          (is (= (set (map vector rows)) (set (:result report))
                 (set (:result control)) (set (d/q query db))))
          (let [calls (atom [])
                view  (evidence/with-acquisition-policy
                        db :no-trial
                        (fn [request]
                          (when (= :materialization (:quantity request))
                            (swap! calls conj request)
                            :skip)))
                skip  (d/explain {:run? true :evidence? true} query view)]
            (is (some #(= :value-trial (:kind %)) @calls))
            (is (= (set (:result control)) (set (:result skip))
                   (set (d/q query view))))
            (is (zero? (long (get-in skip [:producer-search :work
                                           :rows-read])))))
          (binding [allowance/*limits* {:positions 0 :trials 0}]
            (let [zero (d/explain {:run? true :evidence? true} query db)
                  work (get-in zero [:evidence :allowance])]
              (is (= (set (:result control)) (set (:result zero))
                     (set (d/q query db)) (set ((d/prepare-q db query) []))))
              (is (= (:limits work) (:remaining work)))
              (is (pos? (long (:declines work))))
              (is (zero? (long (get-in zero [:producer-search :work
                                             :rows-read]))))))
          (is (nil? (:producer-search control)))
          (is (= (:pre-materialization-decisions control)
                 (:pre-materialization-decisions report)))
          (is (= :tag/name (get-in trial [:alternatives 0 :attr])))
          (is (= (:id trial) (:trial-id choice)))
          (is (= outcome (second (outcomes choice))))
          (is (= (:work search) work))
          (if (= :selected outcome)
            (is (= {:rows-read 12 :rows-materialized 10} work))
            (is (= {:rows-read 1 :rows-materialized 1} work))))))))

(deftest trial-work-includes-discarded-rows
  ;; The default hash join cost scales with CPU count. Use a fixed price
  ;; so the common tag exercises preflight rejection even on small hosts.
  (binding [c/magic-cost-hash-join 20.0]
    (check-trial-work)))

(deftest discarded-domain-includes-the-overflow-row
  (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
    (d/transact! conn (repeat 150 {:tag/name "many"}))
    (binding [trace/*trace* (trace/new-trace)]
      (let [anchor {:source @conn :src '$ :entity '?tag
                    :attr :tag/name :value "many"}
            result (trace/with-trial {:anchor anchor}
                     (#'selective/decide-domain {} {:anchor anchor}))
            [trial choice] (:decisions @trace/*trace*)]
        (is (:datalevin.query-optimizer/selective-preplanned? result))
        (is (= (:id trial) (:trial-id choice)))
        (is (= [:selected :producer-budget] (outcomes choice)))
        (is (= {:rows-read 129 :rows-materialized 129} (:work choice)))))))

(deftest scan-decisions-keep-the-source-of-a-shared-variable
  (let [schema {:n {:db/valueType :db.type/long}}
        query  '[:find ?e ?a ?b :in $left $right
                 :where [$left ?e :n ?a] [$right ?e :n ?b]]]
    (with-open [^Closeable left  (d/create-conn nil schema {:wal? false})
                ^Closeable right (d/create-conn nil schema {:wal? false})]
      (d/transact! left [{:db/id 1 :n 10} {:db/id 2 :n 20}])
      (d/transact! right [{:db/id 1 :n 30}])
      (let [report (d/explain {:run? true :evidence? true} query @left @right)
            events (get-in report [:producer-search :decisions])
            scans  (filter #(= :choose-span (:stage %)) events)]
        (is (= #{[1 10 30]} (set (:result report))))
        (is (= '#{[$left ?e 2] [$right ?e 1]}
               (set (map (juxt :source :entity
                               #(get-in % [:alternatives 0 :cost]))
                         scans))))))))

(deftest trial-families-compete-on-one-baseline
  (let [clauses '[[?e :a 1] (eligible ?e ?v) [?e :b 2]]
        context {:parsed-q {:qorig-where clauses}}
        trials  (mapv (fn [i kind]
                        {:trial-kind kind :clause (clauses i) :clause-idx i})
                      (range) [:value-trial :rule-trial :domain-trial])]
    (doseq [winner trials
            order [trials (reverse trials)]]
      (let [offers (map #(assoc % :saving (if (= winner %) 10.0 5.0)) order)
            chosen (#'selective/next-trial :mixed context offers)]
        (is (= (:trial-kind winner) (:trial-kind chosen)))
        (is (= (:clause-idx winner) (:idx chosen)))))))
