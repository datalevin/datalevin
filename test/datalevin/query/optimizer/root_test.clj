;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns datalevin.query.optimizer.root-test
  (:require
   [clojure.edn :as edn]
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.bits :as bits]
   [datalevin.core :as d]
   [datalevin.parser :as dp]
   [datalevin.query :as query]
   [datalevin.query.access :as access]
   [datalevin.query.access.ave :as ave]
   [datalevin.query.access.function :as function]
   [datalevin.query.aggregate :as aggregate]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.execute.column-top-k :as column]
   [datalevin.query.execute.fused-aggregate :as fused]
   [datalevin.query.execute.ordered-range :as ordered]
   [datalevin.query.execute.point-lookup :as point]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.direct :as direct]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.optimizer.root :as root]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.timeout :as timeout])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest large-windows-preserve-offset-and-limit
  (let [query   '[:find ?v ?k :in $ ?lo ?off ?n
                  :where [?e :k ?k] [(> ?k ?lo)] [?e :v ?v]
                  :order-by ?k :offset ?off :limit ?n]
        schema  {:k {:db/valueType :db.type/long
                     :db/unique    :db.unique/identity}
                 :v {:db/valueType :db.type/long}}
        grouped (dp/parse-query
                  '[:find ?k (count ?e) :where [?e :k ?k]
                    :order-by ?k :offset 1 :limit 9223372036854775807])]
    (doseq [demand [(access/limit-demand 1 Long/MAX_VALUE :exact nil)
                    (access/source-bounds Long/MAX_VALUE 1)
                    (req/grouped-count grouped)]]
      (is (= Long/MAX_VALUE (:required-count demand))))
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn [{:k 1 :v 10} {:k 2 :v 20} {:k 3 :v 30}])
      (let [db       @conn
            prepared (d/prepare-q db query)]
        (doseq [[offset limit expected] [[0 Long/MAX_VALUE [[20 2] [30 3]]]
                                         [1 Long/MAX_VALUE [[30 3]]]
                                         [Long/MAX_VALUE 2 []]]]
          (is (= expected (d/q query db 1 offset limit)))
          (is (= expected (prepared [1 offset limit])))
          (is (= expected
                 (:result (d/explain {:run? true :evidence? true}
                                     query db 1 offset limit)))))))))

(deftest conventional-root-checks-the-bound-layout
  (let [parsed (dp/parse-query '[:find ?p :with ?i :where [?p :i ?i]])
        demand (req/terminal parsed)
        choose (fn [cols extra]
                 (let [init (plan/map->InitStep
                              {:vars cols :attr :i :cols cols
                               :out cols :mcount 10})
                       base {:steps [init] :size 10 :cost 1}
                       ctx  {:parsed-q parsed :plan {'$ [[base]]}}]
                   (get-in (root/plan (merge ctx extra) demand false)
                           [:selected :kind])))]
    (is (nil? (choose '[?p] {})))
    (is (nil? (choose '[?p] {:late-clauses '[(not-join [?p] [?p :i ?i])]})))
    (is (nil? (choose '[?p] {:late-clauses '[[(inc ?missing) ?i]]})))
    (is (= :conventional (choose '[?p #{:i ?i}] {})))
    (is (= :conventional (choose '[?p] {:rels [{:attrs '{?i 0}}]})))
    (is (= :conventional (choose '[?p] {:late-clauses '[[(inc ?p) ?i]]})))
    (is (= :conventional (choose '[?p] {:result-set #{}})))))

(deftest retry-original-clauses-after-a-layout-decline
  (let [query   '[:find ?p :with ?i :where [?p :i ?i]]
        parsed  (dp/parse-query query)
        context (assoc (plan/make-context parsed true)
                       :sources {'$ [[1 :i 10] [1 :i 20]]}
                       :plan {'$ [[{:steps [{:cols '[?p]}]}]]})
        retried (#'execute/select-root context nil)
        inputs  (vals (:sources retried))]
    (is (nil? (:plan retried)))
    (is (= (:qorig-where parsed) (:late-clauses retried)))
    (is (= :conventional (get-in retried [:property-memo :selected :kind])))
    (is (= [[1] [1]] (#'execute/execute-planned-query retried inputs)))))

(deftest unresolved-clauses-keep-the-resolver-diagnostic
  (let [query '[:find ?e :where (or-join [[?e]] [?e :i 10])]
        db    [[1 :i 10]]]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Insufficient bindings"
                          (d/q query db)))))

(deftest conventional-price-is-independent-of-other-candidates
  (let [parsed  (dp/parse-query '[:find ?u :where [?u :x ?v]])
        demand  (req/with-result-processor (req/terminal parsed) parsed)
        context {:parsed-q parsed :plan {'$ [[{:cost 10 :size 2}]]}}
        legal   '{:summary {:operator :column-scan :cost 40}
                  :slot-vars [?u ?v] :symbols [?u]
                  :physical-ir {:sink {:outputs [0]}}}
        costly  (update legal :summary assoc :cost 99 :input-rows 1000
                        :conventional-cost 3000)
        invalid (assoc-in costly [:physical-ir :sink :outputs] [1])
        price   (fn [choices]
                  (memo/enumerate :root demand
                                  {:context context :choices choices}
                                  @#'root/family))
        base    (first (price []))]
    (is (= [:conventional] (mapv :kind (price [invalid]))))
    (is (= 20.0 (:cost base)))
    (doseq [extra [costly invalid]
            choices [[legal extra] [extra legal]]]
      (let [plans (price choices)]
        (is (= base (first plans)))
        (is (= base (memo/winner (memo/frontier plans))))))))

(defn- verify-program [plan kernel]
  (let [selected (:selected-plan-alternative plan)
        program  (:physical-ir selected)]
    (is (= selected (:executed-plan-alternative plan)))
    (is (some #(= (dissoc selected :physical-ir) %)
              (:physical-plan-alternatives plan)))
    (is (memo/alternative-satisfies? selected (:physical-plan-demand plan)))
    (is (= program (edn/read-string (pr-str program))))
    (is (= kernel (:kernel (ir/analyze program))))
    program))

(deftest conventional-components-and-projection
  (with-open [^Closeable conn (d/create-conn
                                nil {:id {:db/unique :db.unique/identity}
                                     :x {:db/valueType :db.type/long}
                                     :y {:db/valueType :db.type/long}})]
    (d/transact! conn [{:id "one" :x 2 :y 3} {:id "two" :x 4 :y 5}])
    (let [form    '[:find ?x ?y :where [?e :x ?x] [?e :y ?y]]
          plan    (d/explain {:run? true} form @conn)
          program (verify-program plan :conventional)]
      (is (= #{[2 3] [4 5]} (:result plan)))
      (is (nil? (ir/analyze (assoc program :operators []))))
      (is (nil? (ir/analyze (update program :operators into
                                    (:operators program))))))
    (let [form    '[:find [?y ?x] :in $ ?id
                    :where [?e :id ?id] [?e :x ?x] [?e :y ?y]]
          plan    (d/explain {:run? true} form @conn "one")
          program (verify-program plan :point-lookup-projection)]
      (is (= [3 2] (:result plan)))
      (is (= program (get-in (d/explain {} form @conn "two")
                             [:selected-plan-alternative :physical-ir])))
      (is (nil? (ir/analyze (assoc-in program [:sink :outputs] '[?x ?y])))))))

(deftest point-programs-check-input-and-projection
  (with-open [^Closeable conn (d/create-conn
                                nil {:n {:db/valueType :db.type/long}})]
    (d/transact! conn [{:db/id 1 :n 3}])
    (let [read-n  '[:find ?n . :in $ ?e :where [?e :n ?n] [(<= ?n 3)]]
          plan    (d/explain {:run? true} read-n @conn 1)
          program (verify-program plan :point-lookup-projection)
          check   [:operators 0 :comparison]]
      (is (= 3 (:result plan)))
      (is (= '<= (get-in program check)))
      (is (nil? (ir/analyze (assoc-in program check 'unknown))))
      (is (nil? (ir/analyze (assoc program :operators [])))))
    (let [by-n    '[:find ?e :where [?e :n 3]]
          plan    (d/explain {:run? true} by-n @conn)
          program (verify-program plan :point-lookup-projection)]
      (is (= #{[1]} (:result plan)))
      (is (nil? (ir/analyze (assoc-in program [:input :entity] '?other)))))))

(deftest prepared-tuple-reads-current-input-and-cache-settings
  (with-open [^Closeable conn
              (d/create-conn nil {:id {:db/unique :db.unique/identity}
                                  :x  {:db/valueType :db.type/long}
                                  :b  {:db/valueType :db.type/boolean}})]
    (d/transact! conn [{:id "a" :x 1 :b false} {:id "b" :x 2 :b true}])
    (let [read-pair (d/prepare-q
                      @conn '[:find [?b ?x] :in $ ?id
                              :where [?e :id ?id] [?e :x ?x] [?e :b ?b]])]
      (doseq [[outer inner] [[true true] [false true] [false false]]]
        (binding [query/*cache?* outer
                  cache/*cache?* inner]
          (is (= [false 1] (read-pair ["a"])))
          (is (= [true 2] (read-pair ["b"])))
          (is (nil? (read-pair ["missing"])))
          (is (thrown? Exception (read-pair [])))
          (is (= inner cache/*cache?*)))))))

(deftest having-reads-the-current-group
  (let [parsed (dp/parse-query
                 '[:find ?g (sum ?x) :with ?e
                   :having [(> (sum ?x) 10)] [(< ?g 3)]
                   :where [?e :group ?g] [?e :value ?x]])
        accept (aggregate/compile-having
                 (:qhaving parsed) (dp/find-elements (:qfind parsed)))
        row    (object-array 2)]
    (doseq [values [[1 11] [2 10] [3 12] [1 nil] [2 15]]]
      (aset row 0 (first values))
      (aset row 1 (second values))
      (is (= (boolean (accept values)) (boolean (accept row))
             (contains? #{[1 11] [2 15]} values))))))

(deftest bound-programs-retain-input-correlations
  (let [schema {:k {:db/valueType :db.type/long
                    :db/unique :db.unique/identity}
                :n {:db/valueType :db.type/long}}
        form   '[:find ?k ?n :in $ [[?min ?k]]
                 :where [?e :k ?k] [?e :n ?n] [(>= ?n ?min)]]]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn [{:k 10 :n 1} {:k 20 :n 2}])
      (let [args    [[2 10] [2 20] [3 20]]
            plan    (d/explain {:run? true} form @conn args)
            program (verify-program plan :point-lookup-projection)]
        (is (= #{[20 2]} (:result plan)))
        (is (= 1 (get-in program [:input :key-column])))
        (is (= 0 (get-in program [:sink :checks 0 :column])))
        (doseq [[path value] [[[:input :key-column] 2]
                              [[:sink :checks 0 :column] 2]
                              [[:operators 0 :e] '?missing]
                              [[:sink :outputs] '[?missing]]]]
          (is (nil? (ir/analyze (assoc-in program path value)))))))))

(deftest aggregation-competes-with-materialization
  (with-open [^Closeable conn (d/create-conn
                                nil {:g {:db/valueType :db.type/string}
                                     :v {:db/valueType :db.type/long}})]
    (d/transact! conn [{:g "a" :v 10} {:g "a" :v 10} {:g "missing"}])
    (binding [fused/*min-input* 0 fused/*min-scan-fraction* 0]
      (let [form    '[:find ?g (sum ?x) :with ?e
                      :where [?e :g ?g] [?e :v ?v] [(* ?v 2) ?x]]
            plan    (d/explain {:run? true} form @conn)
            raw     (binding [fused/*enabled?* false]
                      (d/explain {:run? true} form @conn))
            program (verify-program plan :fused-aggregate)
            demand  (:physical-plan-demand plan)
            winner  (:selected-plan-alternative plan)]
        (is (= #{["a" 40]} (set (:result plan)) (set (:result raw))))
        (is (= [:conventional :fused-aggregate]
               (mapv :kind (:physical-plan-alternatives plan))))
        (is (= '#{?g} (get-in winner [:properties :bindings])))
        (is (not (memo/alternative-satisfies?
                   winner (assoc-in demand [:reduction :with] #{}))))
        (is (nil? (ir/analyze
                    (assoc-in program [:sink :outputs 0 1] 99))))
        (is (nil? (ir/analyze (update program :operators conj nil))))
        (is (nil? (ir/analyze (assoc program :operators []))))))))

(deftest finite-proofs-are-scoped-to-the-requested-page
  (with-open [^Closeable conn (d/create-conn
                                nil {:link {:db/valueType :db.type/ref}})]
    (d/transact! conn [{:db/id 1 :link 2} {:db/id 2 :link 3}])
    (let [query   '[:find ?z :in $ ?x :where [?x :link ?y] [?y :link ?z]
                    :limit 1]
          plan    (d/explain {:run? true} query @conn 1)
          program (verify-program plan :bound-limit)
          winner  (:selected-plan-alternative plan)
          demand  (:physical-plan-demand plan)]
      (is (= [[3]] (:result plan)))
      (binding [allowance/*limits* {:positions 0 :trials 0}]
        (let [zero (d/explain {:run? true :evidence? true} query @conn 1)]
          (is (= [[3]] (d/q query @conn 1) ((d/prepare-q @conn query) [1])
                 (:result zero)))
          (is (= 1 (get-in zero [:evidence :allowance :charges
                                 :bound-limit :declined])))
          (is (nil? (:bound-limit zero)))))
      (is (not-any? #(contains? % :aid) (:operators program)))
      (is (nil? (ir/analyze (update program :operators #(vec (reverse %))))))
      (doseq [other [(dissoc demand :limit) (assoc demand :limit 2)
                     (assoc demand :offset 1) (assoc demand :complete? true)]]
        (is (not (memo/alternative-satisfies? winner other)))))))

(deftest ordered-count-retains-only-requested-witnesses
  (let [ref-type {:db/valueType :db.type/ref}
        schema   {:order/status {:db/valueType :db.type/keyword}
                  :order/team ref-type :member/team ref-type}
        form     '[:find ?team (count ?order)]
        clauses  '[:where [?order :order/status :open]
                   [?order :order/team ?team] [?member :member/team ?team]
                   :order-by [?team :asc]]]
    (doseq [wal? [false true]]
      (with-open [^Closeable conn (d/create-conn nil schema {:wal? wal?})]
        (d/transact! conn [{:db/id 1 :order/status :open :order/team 100}
                           {:db/id 2 :order/status :open :order/team 100}
                           {:db/id 3 :order/status :closed :order/team 100}
                           {:db/id 4 :order/status :open :order/team 200}
                           {:db/id 5 :member/team 100}
                           {:db/id 6 :member/team 100}
                           {:db/id 7 :member/team 100}])
        (d/with-read-transaction [db conn]
          (doseq [[with n] [[[] 2] ['[:with ?member] 6]]]
            (let [query    (into (into form with) clauses)
                  prepared (d/prepare-q db query)
                  plan     (d/explain {:run? true} query db)]
              (is (= [[100 n]] (d/q query db) (prepared []) (:result plan)))
              (is (memo/alternative-satisfies?
                    (:executed-plan-alternative plan)
                    (:physical-plan-demand plan))))))))))

(deftest ave-discovery-requires-a-free-indexed-default-pattern
  (let [schema {:r      {:db/valueType :db.type/ref}
                :v      {:db/valueType :db.type/long}
                :tag    {:db/valueType :db.type/keyword}
                :hidden {:db/valueType :db.type/long :db/noindex true}}
        page   '{:find [?e ?v] :where [[?e :v ?v] [(>= ?v 0)]]
                 :order-by [[?v :asc]] :limit 1}
        rows   [[99 :v 3]]]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn [{:db/id 1 :r 1 :v 9 :tag :ok :hidden 4}
                         {:db/id 2 :r 1 :v 5 :tag :ok :hidden 2}])
      (let [db @conn]
        (doseq [[query inputs expected]
                [['{:find [?e] :where [[?e :r ?e] [(>= ?e 1)]]
                    :order-by [[?e :asc]] :limit 1}
                  [db] [[1]]]
                 [(assoc page :where '[[?e :tag :ok] [?e :hidden ?v]
                                       [(>= ?v 0)]])
                  [db] [[2 2]]]
                 [(assoc page :in '[$ $x]) [rows db] [[99 3]]]
                 [(assoc page :in '[$x $]) [db rows] [[99 3]]]
                 [(assoc page :in '[$ [?e ...]]) [db [1]] [[1 9]]]
                 [(assoc page :in '[$ ?v]) [db 9] [[1 9]]]]]
          (doseq [form [query (dissoc query :order-by)]]
            (is (empty? (ave/discover-plans {:parsed-q (dp/parse-query form)
                                             :inputs inputs}))
                (pr-str form)))
          (let [info (apply d/explain {:run? true} query inputs)]
            (is (empty? (:access-plans info)))
            (is (= expected (:result info) (apply d/q query inputs)
                   (binding [execute/*access-methods* []]
                     (apply d/q query inputs)))))
          (when (identical? db (first inputs))
            (is (= expected ((d/prepare-q db query) (subvec inputs 1))))))))))

(deftest access-requires-a-static-call
  (let [query  '[:find ?n :in $ >= :where [?e :n ?n] [(>= ?n 8)]
                 :order-by [?n :asc] :limit 2]
        parsed (dp/parse-query query)
        schema {:n {:db/valueType :db.type/long}}]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn (mapv #(hash-map :n %) (range 1 12)))
      (let [db     @conn
            reader (d/prepare-q db query)]
        (is (empty? (ave/discover-plans {:parsed-q parsed :inputs [db <]})))
        (is (nil? (ordered/prepared-executor parsed)))
        (doseq [[op expected] [[< [[1] [2]]] [> [[9] [10]]]]]
          (is (= expected (reader [op]) (d/q query db op)
                 (:result (d/explain {:run? true} query db op))))))))
  (let [query '[:find ?e :in $ fulltext
                :where [(fulltext $ "red") [[?e _ _]]]]]
    (is (nil? (function/compile-function-access
                {:parsed-q (dp/parse-query query) :inputs [nil identity]}
                0 #{'fulltext})))))

(deftest ordered-pages-require-compatible-index-order
  ;; UTF-16 puts the surrogate pair first. UTF-8 puts the BMP value first.
  (doseq [props [{:db/valueType :db.type/string} {}]]
    (with-open [^Closeable conn (d/create-conn nil {:v props} {:cache-limit 0})]
      (d/transact! conn [{:db/id 1 :v "😀"} {:db/id 2 :v "Ａ"}])
      (let [db   @conn
            rows [[1 "😀"] [2 "Ａ"]]]
        (is (nil? (ave/ordered-path db :v :asc "")))
        (doseq [[pred dir] [['(>= ?v "") :asc]
                            ['(>= ?v "😀") :asc]
                            ['(<= ?v "Ａ") :desc]]
                offset [0 1]]
          (let [query    {:find '[?e ?v] :where ['[?e :v ?v] [pred]]
                          :order-by [['?v dir]] :limit 1 :offset offset}
                ordered  (if (= dir :asc) rows (rseq rows))
                expected [(nth ordered offset)]
                info     (d/explain {:run? true} query db)]
            (is (empty? (:access-plans info)))
            (is (= expected (:result info)
                   (d/q query db) ((d/prepare-q db query) [])))))))))

(deftest uuid-pages-use-signed-order-for-both-words
  (let [schema {:v {:db/valueType :db.type/uuid}}
        values [#uuid "80000000-0000-0000-0000-000000000000"
                #uuid "00000000-0000-0000-8000-000000000000"
                #uuid "00000000-0000-0000-0000-000000000000"]
        query  '{:find [?v] :in [$ ?lower ?offset]
                 :where [[?e :v ?v] [(>= ?v ?lower)]]
                 :order-by [?v] :limit 1 :offset ?offset}]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn (mapv #(hash-map :v %) values))
      (let [db     @conn
            reader (d/prepare-q db query)
            lower  (first values)]
        (is (nil? (ave/ordered-path db :v :asc lower)))
        (doseq [i (range (count values))]
          (is (= [[(values i)]] (d/q query db lower i) (reader [lower i]))))))))

(deftest frontier-certifies-only-the-requested-order
  (let [schema {:v {:db/valueType :db.type/long}}]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn [{:v 1} {:v 2}])
      (let [path   (ave/ordered-path @conn :v :asc 1 '?v)
            demand (access/top-k-demand '[?v :asc] 0 1)
            cursor (access/open-access path demand (access/access-work 1))]
        (try
          (let [frontier (:frontier (access/next-batch cursor))
                accepts? #(access/frontier-satisfies?
                            path % frontier {:primary-value 1})]
            (is (accepts? demand))
            (is (not (accepts? (assoc demand :ordering '[?v :desc]))))
            (is (not (accepts? (assoc demand :ordering '[?other :asc])))))
          (finally (access/close-cursor cursor)))))))

(deftest unique-keys-still-require-an-order-proof
  (let [schema {:v {:db/valueType :db.type/string :db/unique :db.unique/value}
                :n {:db/valueType :db.type/long}}
        query  '[:find ?v ?n :where [?e :v ?v] [?e :n ?n] [(>= ?v "")]
                 :order-by [?v :asc] :limit 1]
        parsed (dp/parse-query query)
        encode (ordered/prepared-encoded-executor parsed)]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn [{:v "😀" :n 1} {:v "Ａ" :n 2}])
      (is (identical? point/unsupported (encode parsed [@conn])))
      (is (= [["😀" 1]] ((d/prepare-q @conn query) [])))
      (let [result ((query/query-reader query) @conn [@conn] true)
            decode #(bits/deserialize (bits/serialize result))]
        (is (= [["😀" 1]] (decode)))
        (d/transact! conn [[:db/add [:v "😀"] :n 3]])
        (is (= [["😀" 3]] (decode)))))))

(deftest ordered-pages-recheck-numeric-endpoints
  (doseq [[type convert lower idx] [[:db.type/long long 0.5 1]
                                    [:db.type/float float 1.0000000001 2]]]
    (let [schema {:v {:db/valueType type :db/unique :db.unique/value}
                  :n {:db/valueType :db.type/long}}
          values (mapv convert (range 4))
          query  '{:find [?v ?n] :in [$ ?low]
                   :where [[?e :v ?v] [?e :n ?n] [(>= ?v ?low)]]
                   :order-by [?v :asc] :limit 1 :timeout 1000}
          parsed (dp/parse-query (dissoc query :timeout))
          encode (ordered/prepared-encoded-executor parsed)]
      (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
        (d/transact! conn (mapv #(hash-map :v %1 :n %2) values (range)))
        (let [db     @conn
              reader (d/prepare-q db query)]
          (is (nil? (ave/ordered-path db :v :asc lower)))
          (is (identical? point/unsupported (encode parsed [db lower])))
          (doseq [[bound i] [[(values 0) 0] [lower idx] [(values 3) 3]]]
            (is (= [[(values i) i]]
                   (reader [bound])
                   (d/q query db bound)
                   (:result (d/explain {:run? true} query db bound)))))
          (doseq [[pred expected]
                  [[(list '< lower '?v) (subvec values idx)]
                   [(list '<= '?v lower) (subvec values 0 idx)]]]
            (let [form {:find '[?v] :where ['[?e :v ?v] [pred]]}]
              (is (= (into #{} (map vector) expected)
                     (set (d/q form db)))))))))))

(deftest spent-key-page-declines-before-publishing-partial-results
  (let [schema {:v {:db/valueType :db.type/long :db/unique :db.unique/value}}
        demand (access/top-k-demand '[?v :asc] 0 2)]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn [{:v 0} {:v 1} {:v 2}])
      (let [path (ave/ordered-path @conn :v :asc 0 '?v)]
        ;; Reject one boundary with no allowance for a replacement.
        (binding [timeout/*deadline* (timeout/to-deadline 1000)]
          (is (nil? (#'ordered/select-key-page @conn path demand pos? 0 false)))
          (is (= 2 (count (#'ordered/select-key-page
                            @conn path demand pos? 0 true)))))))))

(deftest string-bounds-retain-the-decoded-predicate
  (let [schema {:v {:db/valueType :db.type/string}}
        values ["a" "b" "b\u0000\u0000" "c" "😀" "Ａ"]]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn (mapv #(hash-map :v %) values))
      (doseq [[pred expected] [['(>= ?v "b") (subvec values 1)]
                               ['(< ?v "b") ["a"]]
                               ['(<= "b" ?v "c") (subvec values 1 4)]]]
        (let [query {:find '[?v] :where ['[?e :v ?v] [pred]]
                     :order-by [['?v :asc]] :limit 10}]
          (is (= (mapv vector expected) (d/q query @conn))))))))

(deftest ordered-windows-compete-on-the-same-snapshot
  (let [schema {:g {:db/valueType :db.type/string}
                :p {:db/valueType :db.type/double}
                :v {:db/valueType :db.type/long}}
        warm   '[:find ?g (sum ?x) (count ?e)
                 :where [?e :g ?g] [?e :p ?p] [?e :v ?v] [(* ?p ?v) ?x]]
        page   '{:find [?e ?v ?g ?p]
                 :where [[?e :g ?g] [?e :p ?p] [?e :v ?v]]
                 :offset 2 :limit 7}]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn
        (mapv (fn [e] {:db/id e :g "a" :p 1.0 :v e}) (range 1 2049)))
      (binding [fused/*min-input* 0
                fused/*columnar-min-input* 0
                fused/*min-scan-fraction* 0
                fused/*compile-min-input* 0]
        (dotimes [_ 2] (d/q warm @conn))
        (doseq [[key bound winner] [['?v 1 :access] ['?p 1.0 :column-top-k]]]
          (let [form   (-> page
                           (update :where conj [(list '>= key bound)])
                           (assoc :order-by [[key :asc '?e :asc]]))
                info   (d/explain {:run? true :evidence? true} form @conn)
                paths  (:physical-plan-alternatives info)
                demand (:physical-plan-demand info)
                plain  (binding [column/*enabled?* false]
                         (d/explain {:run? true} form @conn))
                oracle (mapv (fn [e] [e e "a" 1.0]) (range 3 10))]
            (is (= oracle (:result plain) (:result info)
                   (d/q form @conn) ((d/prepare-q @conn form) [])))
            (binding [allowance/*limits* {:positions 0 :trials 0}]
              (is (= oracle (d/q form @conn) ((d/prepare-q @conn form) [])
                     (:result (d/explain {:run? true} form @conn)))))
            (let [events (get-in info [:evidence :allowance :decisions])]
              (is (some? (:access-root events)))
              (is (pos? (long (get-in events
                                      [:column-top-k
                                       (if (= winner :access)
                                         :retained-incumbent
                                         :completed)] 0)))))
            (is (= #{:conventional :access :column-top-k}
                   (set (map :kind paths))))
            (is (= (:conventional-plan-cost plain)
                   (:conventional-plan-cost info)))
            (is (every? #(memo/alternative-satisfies? % demand) paths))
            (is (= winner (get-in info [:executed-plan-alternative :kind])
                   (get-in (d/explain {} form @conn)
                           [:selected-plan-alternative :kind])))
            (when (= winner :column-top-k)
              (is (some #(pos? (double (get-in % [:cost-breakdown :restart]
                                               0.0))) paths)))))))))

(deftest check-bound-page-columns-against-the-consumer
  (let [parsed (dp/parse-query '[:find ?e ?n :where [?e :n ?n]
                                 :order-by [?n :desc ?e :asc] :limit 2])
        sink   {:op :top-k :outputs [0 1] :order [[1 :desc] [0 :asc]]
                :offset 0 :limit 2}
        shape  {:rows 10 :limit 2 :ordering (:qorder parsed)
                :slot-vars '[?e ?n] :sink sink}
        ir     (ir/terminal-plan {:n {:db/valueType :db.type/long}}
                                 [:n] true [] nil sink)
        choose (fn [program]
                 (is (= :top-k (:kernel (ir/analyze program))))
                 (direct/choose parsed :column-top-k
                                (assoc shape :physical-ir program)))]
    (is (some? (choose ir)))
    (doseq [bad [(assoc-in ir [:input :columns 1 :attribute] :m)
                 (assoc-in ir [:input :columns 0 :attribute] :n)
                 (update-in ir [:input :columns] reverse)
                 (-> ir
                     (assoc-in [:input :columns 0 :slot] 1)
                     (assoc-in [:input :columns 1 :slot] 0))]]
      (is (nil? (choose bad))))
    (doseq [bad [(assoc sink :outputs [1 0])
                 (assoc sink :order [[0 :desc] [1 :asc]])
                 (assoc sink :offset 1)
                 (assoc sink :limit 1)]]
      (is (nil? (choose (assoc ir :sink bad)))))))

(deftest check-bound-page-against-query-and-leased-columns
  (let [parsed (dp/parse-query '[:find ?n ?m
                                 :where [$ ?e :n ?n] [?e :m ?m]
                                 :order-by [?n :asc] :limit 2])
        sink   {:op :top-k :outputs [0 1] :order [[0 :asc]]
                :offset 0 :limit 2}
        schema {:n {:db/valueType :db.type/long}
                :m {:db/valueType :db.type/long}}
        choose (fn [attrs physical]
                 (direct/choose
                   parsed :column-top-k
                   {:rows 10 :limit 2 :ordering (:qorder parsed)
                    :attrs attrs :entity? false :slot-vars '[?n ?m] :sink sink
                    :physical-ir
                    (ir/terminal-plan schema physical false [] nil sink)}))]
    (is (some? (choose [:n :m] [:n :m])))
    (is (nil? (choose [:m :n] [:n :m])))
    (is (nil? (choose [:m :n] [:m :n])))))

(deftest check-bound-page-probe-against-the-consumer
  (let [parsed (dp/parse-query '[:find ?n ?v
                                 :where [?o :value ?v] [?e :owner ?o]
                                 [?e :number ?n]
                                 :order-by [?n :asc] :limit 2])
        sink   {:op :top-k :outputs [1 2] :order [[1 :asc]]
                :offset 0 :limit 2}
        join   {:key '?o :slot 0 :path [:value] :payload '?v :limit 100}
        attrs  [:owner :number]
        schema {:owner {:db/valueType :db.type/ref}
                :number {:db/valueType :db.type/long}}
        shape  {:rows 10 :limit 2 :ordering (:qorder parsed)
                :slot-vars '[?o ?n ?v] :sink sink :join join
                :attrs attrs :entity? false}
        ir     (ir/terminal-plan schema attrs false [] join sink)
        choose (fn [program]
                 (is (= :top-k (:kernel (ir/analyze program))))
                 (direct/choose parsed :column-top-k
                                (assoc shape :physical-ir program)))]
    (is (some? (choose ir)))
    (is (nil? (choose (assoc-in ir [:operators 0 :key] 1))))
    (is (nil? (choose (assoc-in ir [:operators 0 :build :path] [:other]))))
    (is (nil? (choose (assoc-in ir [:input :columns 0 :attribute] :other))))))

(deftest empty-store-and-simulated-writes-use-distinct-inputs
  (with-open [^Closeable conn (d/create-conn
                                nil {:n {:db/valueType :db.type/long}})]
    (let [form    '[:find ?n :where [?e :n ?n] [(> ?n 1)]]
          empty   (d/explain {:run? true} form @conn)
          overlay (:db-after (d/tx-data->simulated-report
                               @conn [[:db/add 1 :n 2]]))
          plan    (d/explain {:run? true} form overlay)
          program (verify-program plan :merged-datoms)]
      (is (empty? (:result empty)))
      (verify-program empty :empty)
      (is (= #{[2]} (:result plan) (d/q form overlay)))
      (is (nil? (ir/analyze (update program :operators pop)))))))
