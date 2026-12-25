;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns datalevin.query.optimizer.root-reuse-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.parser :as parser]
   [datalevin.query :as query]
   [datalevin.query.execute :as execute]
   [datalevin.query.execute.factored-count :as factored]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.parallel :as workers]
   [datalevin.query.plan-cache :as pc]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.utl LRUCache]))

(use-fixtures :each db-fixture)

(deftest prepared-tuple-preserves-find-order-and-missing-fields
  (let [schema {:key {:db/unique :db.unique/identity}
                :a   {:db/valueType :db.type/long}
                :b   {:db/valueType :db.type/boolean}}]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn [{:db/id 1 :key "x" :a 10 :b false}
                         {:db/id 2 :key "y" :a 20}])
      (let [read-ab (d/prepare-q
                      @conn '[:find [?a ?b] :in $ ?k
                              :where [?e :key ?k] [?e :a ?a] [?e :b ?b]])
            read-ba (d/prepare-q
                      @conn '[:find [?b ?a] :in $ ?k
                              :where [?e :key ?k] [?e :a ?a] [?e :b ?b]])
            first-x (read-ab ["x"])]
        (is (= [10 false] first-x))
        (is (= [false 10] (read-ba ["x"])))
        (is (nil? (read-ab ["y"])))
        (is (nil? (read-ba ["absent"])))
        (d/transact! conn [[:db/retract 1 :key "x"]
                           [:db/add 2 :key "x"]
                           [:db/add 2 :b true]])
        (is (= [20 true] (read-ab ["x"])))
        (is (= [10 false] first-x))))))

(def ^:private schema
  {:g {:db/valueType :db.type/long}
   :v {:db/valueType :db.type/long}})

(def ^:private sums
  '[:find ?g (sum ?v) (count ?e)
    :having [(> (count ?e) 0)]
    :where [?e :g ?g] [?e :v ?v]])

(def ^:private counts
  '[:find ?g (count ?e) :where [?e :g ?g]])

(defn- populate! [conn width]
  (d/transact! conn (mapv (fn [i] {:db/id (inc i) :g (quot i width) :v 1})
                          (range (* 3 width)))))

(defn- modes [report kind]
  (let [plans (filter #(= kind (:kind %))
                      (:physical-plan-alternatives report))]
    (doseq [plan plans]
      (is (memo/alternative-satisfies? plan (:physical-plan-demand report))))
    (mapv :mode plans)))

(defn- observed [reader]
  (binding [allowance/*account* (allowance/account true)]
    (let [rows (set (reader []))
          work (allowance/report)]
      {:rows rows :work (:decisions work) :charges (:charges work)})))

(defn- controlled [db veto]
  (evidence/with-acquisition-policy
    db :root-replay #(when (= @veto (:quantity %)) :skip)))

(defn- bound-root [db form]
  (let [parsed  (parser/parse-query form)
        context (execute/plan-context* parsed [db])
        finish  (execute/result-processor parsed)]
    (fn []
      (d/with-read-transaction [_ db]
        (let [result (execute/execute-plan (assoc context :run? true))]
          {:rows     (set (finish parsed result))
           :fallback (:root-fallback result)
           :mode     (get-in result [:fused-aggregation-plan :access])})))))

(deftest competing-aggregate-roots
  (binding [query/*cache?* false
            fused/*min-input* 0
            fused/*columnar-min-input* 0
            fused/*min-scan-fraction* 0
            workers/*max-workers* 2
            workers/*scan-rows-per-worker* 256]
    (with-open [conn (d/create-conn nil schema)]
      (populate! conn 1500)
      (let [veto    (atom nil)
            db      (controlled @conn veto)
            run     #(d/explain {:run? true :evidence? true} % db)
            both    (run sums)
            grouped #{[0 1500 1500] [1 1500 1500] [2 1500 1500]}]
        (is (= [:hash :ordered] (modes both :fused-aggregate)))
        (is (= grouped (set (:result both))))
        (doseq [[skip mode] [[:aggregate-domain :ordered]
                             [:group-order :hash]]]
          (reset! veto skip)
          (let [one (run sums)]
            (is (= [mode] (modes one :fused-aggregate)))
            (is (= mode (get-in one [:executed-plan-alternative :mode])))
            (is (= grouped (set (:result one))))))
        (reset! veto nil)
        (dotimes [_ 2] (d/q sums db))
        (let [both (run counts)]
          (is (= [:ave :columns] (modes both :counts)))
          (is (= #{[0 1500] [1 1500] [2 1500]} (set (:result both)))))
        (reset! veto :distinct-values)
        (let [one (run counts)]
          (is (= [:columns] (modes one :counts)))
          (is (= :columns (get-in one [:executed-plan-alternative :mode])))
          (is (= #{[0 1500] [1 1500] [2 1500]} (set (:result one)))))))))

(deftest direct-planning-and-prepared-queries-share-the-bound-cache
  (with-open [conn (d/create-conn nil schema)]
    (populate! conn 100)
    (let [db     @conn
          reader (d/prepare-q db counts)
          cache  (LRUCache. 16)]
      (binding [query/*cache?*  false
                pc/*plan-cache* cache]
        (execute/plan-context* (parser/parse-query counts) [db])
        (is (not (.isEmpty cache)))
        (is (= 1 (get-in (observed reader) [:work :plan-cache :hit])))
        (binding [pc/*plan-cache* (LRUCache. 16)]
          (is (= 1 (get-in (observed reader) [:work :plan-cache :miss]))))
        (is (= 1 (get-in (observed reader) [:work :plan-cache :hit])))))))

(deftest prepared-count-rechecks-live-keys
  (binding [pc/*plan-cache* (LRUCache. 16)]
    (with-open [conn (d/create-conn nil schema {:cache-limit 512})]
      (populate! conn 1500)
      (let [veto   (atom nil)
            db     (controlled @conn veto)
            reader (d/prepare-q db counts)
            before #{[0 1500] [1 1500] [2 1500]}
            after  #{[0 1499] [1 1500] [2 1500] [3 1]}
            first  (observed reader)
            cached (observed reader)]
        (is (= before (:rows first) (:rows cached)))
        (is (= 4097 (get-in first [:charges :count-keys :positions])))
        (is (empty? (:work cached)))
        (is (empty? (:charges cached)))
        (binding [allowance/*limits* (select-keys allowance/defaults [:trials])]
          (is (= cached (observed reader)))
          (binding [query/*cache?* false]
            (is (= 1 (get-in (observed reader) [:work :plan-cache :hit])))))
        (binding [allowance/*limits* {:positions 0 :trials 0}]
          (let [limited (observed reader)]
            (is (= before (:rows limited)))
            (is (= 1 (get-in limited [:work :plan-cache :skip])))))
        (d/with-read-transaction [_ conn]
          (let [writer (future (d/transact! conn [[:db/add 1 :g 3]]) :done)]
            (is (= :done (deref writer 10000 :timeout))))
          (is (= before (:rows (observed reader)))))
        (reset! veto :count-keys)
        (let [changed (observed reader)]
          (is (= after (:rows changed)))
          (is (= 1 (get-in changed [:work :count-keys :skipped])))
          (is (= 1 (get-in changed [:work :root-retry :posting-counts]))))
        (reset! veto nil)
        (binding [query/*cache?* false]
          (let [again (observed reader)]
            (is (= after (:rows again)))
            (is (= 4097 (get-in again [:charges :count-keys :positions])))
            (is (= 1 (get-in again [:work :plan-cache :hit])))))))))

(deftest prepared-order-rebinds-boundaries
  (binding [query/*cache?* false
            pc/*plan-cache* (LRUCache. 16)
            fused/*min-input* 0
            fused/*min-scan-fraction* 0
            fused/*max-groups* 1
            workers/*max-workers* 2
            workers/*scan-rows-per-worker* 1]
    (with-open [conn (d/create-conn nil schema)]
      (populate! conn 100)
      (let [veto   (atom nil)
            reader (d/prepare-q (controlled @conn veto) sums)
            before #{[0 100 100] [1 100 100] [2 100 100]}
            first  (observed reader)
            ;; The replay uses different runtime options. Keep its plan from
            ;; replacing the prepared reader's entry for the same query.
            replay (binding [pc/*plan-cache* (LRUCache. 16)]
                     (bound-root @conn sums))]
        (is (= before (:rows first)))
        (is (= 1 (get-in first [:work :group-partitions :rank-read])))
        (reset! veto :group-partitions)
        (let [serial (observed reader)]
          (is (= before (:rows serial)))
          (is (= 1 (get-in serial [:work :plan-cache :hit])))
          (is (= 1 (get-in serial [:work :group-partitions :serial]))))
        (binding [allowance/*limits* {:positions 0 :trials 0}]
          (binding [allowance/*account* (allowance/account true)]
            (is (= before (:rows (replay))))
            (is (= 1 (get-in (allowance/report)
                             [:decisions :group-partitions :serial])))))
        (reset! veto nil)
        (d/with-read-transaction [_ conn]
          (is (= before (:rows (observed reader))))
          (is (= 1 (get-in (observed reader) [:work :plan-cache :hit]))))
        (d/transact! conn [[:db/add 151 :g 2]])
        ;; Ordinary calls reuse the component plan. The prepared reader
        ;; must still sample current order before partitioning the scan.
        (let [changed (observed reader)]
          (is (= #{[0 100 100] [1 99 99] [2 101 101]} (:rows changed)))
          (is (= 1 (get-in changed [:work :plan-cache :hit])))
          (is (= 256 (get-in changed [:work :group-order :rank-read])))
          (is (nil? (get-in changed [:work :group-partitions])))
          (let [old (replay)]
            (is (= :unordered-input (:fallback old)))
            (is (= (:rows changed) (:rows old))))
          (d/with-read-transaction [_ conn]
            (let [fresh (observed reader)]
              (is (= (:rows changed) (:rows fresh)))
              (is (= 1 (get-in fresh [:work :plan-cache :miss]))))))))))

(deftest bound-count-cannot-publish-a-truncated-domain
  (with-open [conn (d/create-conn nil schema)]
    (populate! conn 1500)
    (let [replay (bound-root @conn counts)
          first  (replay)]
      (is (= :ave (:mode first)))
      (is (= #{[0 1500] [1 1500] [2 1500]} (:rows first)))
      (d/transact! conn (mapv #(hash-map :g %) (range 3 4097)))
      (let [changed (replay)
            rows    (:rows changed)]
        (is (= :unavailable (:fallback changed)))
        (is (= 4097 (count rows)))
        (is (every? rows (:rows first)))
        (is (every? #(contains? rows [% 1]) (range 3 4097)))))))

(deftest graph-build-bounds-belong-to-one-reader
  (let [schema {:edge {:db/valueType :db.type/ref
                       :db/cardinality :db.cardinality/many}}
        query  '[:find ?a ?b ?c :where
                 [?a :edge ?b] [?b :edge ?c] [?c :edge ?a]]
        rows   (set (for [i (range 1 301)] [i i i]))]
    (with-open [conn (d/create-conn nil schema)]
      (d/transact! conn (mapv #(vector :db/add % :edge %) (range 1 301)))
      (let [parsed  (parser/parse-query query)
            context (execute/plan-context* parsed [@conn])
            finish  (execute/result-processor parsed)
            reader  (d/prepare-q @conn query)]
        (is (= :graph
               (get-in context [:property-memo :selected :plan :kernel])))
        (is (= rows (set (reader []))))
        (d/transact! conn [[:db/add 301 :edge 301]])
        (let [check (fn []
                      (let [result (execute/execute-plan
                                     (assoc context :run? true))]
                        (is (= :unavailable (:root-fallback result)))
                        (is (= (conj rows [301 301 301])
                               (set (finish parsed result))
                               (set (reader []))))))]
          (check)
          (d/with-read-transaction [_ conn] (check)))))))

(deftest factored-state-rechecks-the-bound-driver-and-selector
  (let [many     {:db/valueType :db.type/long
                  :db/cardinality :db.cardinality/many}
        query    '[:find ?e (count ?a) :with ?b :where [?e :a ?a] [?e :b ?b]]
        filtered (conj query '[?e :tag 9])]
    (with-open [conn (d/create-conn nil {:a many :b many :tag many})]
      (d/transact! conn [{:db/id 1 :a [1] :b [1 2] :tag 9}])
      (let [bind   #(execute/plan-context* (parser/parse-query %) [@conn])
            plain  (bind query)
            tagged (bind filtered)
            run    (fn [ctx limit]
                     (factored/execute
                       ctx (assoc (::factored/plan ctx) :state-limit limit)))]
        (is (= :a (get-in plain [::factored/plan :physical-ir
                                 :operators 0 :attribute])))
        (is (= :tag (get-in tagged [::factored/plan :selector :attr])))
        (d/transact! conn [[:db/add 1 :a 2] [:db/add 1 :a 3]
                           [:db/add 2 :tag 9]])
        (d/with-read-transaction [_ conn]
          ;; :b is smaller now, but the bound plan still allocates on :a.
          (is (nil? (run plain 2)))
          (is (nil? (run tagged 1)))
          (let [fresh (run tagged 2)]
            (is (= 5 (get-in fresh [:fused-aggregation-plan :scan-work])))
            (is (= [[1 6]] (get-in fresh [:fused-aggregation :rows]))))
          (binding [allowance/*limits* {:positions 3}]
            (binding [allowance/*account* (allowance/account true)]
              (let [result (run tagged 2)
                    work   (:charges (allowance/report))]
                (is (= :scan
                       (get-in result [:fused-aggregation-plan :access])))
                (is (= [[1 6]] (get-in result [:fused-aggregation :rows])))
                (is (= 1 (get-in work [:filtered-aggregate :declined])))))))))))

(deftest expired-column-lease-rebuilds-the-ordinary-input
  (binding [query/*cache?* false
            fused/*min-input* 0
            fused/*columnar-min-input* 0
            fused/*min-scan-fraction* 0]
    (with-open [conn (d/create-conn nil schema)]
      (populate! conn 10)
      (dotimes [_ 2] (d/q sums @conn))
      (let [query   '[:find ?e ?g :where [?e :g ?g] [?e :v ?v]
                      [(>= ?g 1)] [(>= ?v 1)]]
            parsed  (parser/parse-query query)
            context (execute/plan-context* parsed [@conn])
            finish  (execute/result-processor parsed)]
        (is (= :project
               (get-in context [:property-memo :selected :plan :kernel])))
        (d/transact! conn [[:db/add 11 :v 0] [:db/add 1 :g 2]])
        (let [result (execute/execute-plan (assoc context :run? true))]
          (is (= :unavailable (:root-fallback result)))
          (is (= (conj (set (for [e (range 12 31)] [e (quot (dec e) 10)]))
                       [1 2])
                 (set (finish parsed result)))))))))
