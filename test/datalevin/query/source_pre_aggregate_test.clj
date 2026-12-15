(ns datalevin.query.source-pre-aggregate-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.query.source :as source]
   [datalevin.query.source.pre-aggregate :as pre]))

(defn- stub
  "A source that only describes itself; split never plans or reads."
  [context attributes]
  (let [info {:compute-context-id context
              :logical-schema
              {:attributes (into {}
                                 (map (fn [[a [c _]]] [a {:cardinality c}]))
                                 attributes)}
              :pattern-contract
              {:attributes (into {}
                                 (map (fn [[a [_ t]]] [a {:value-type t}]))
                                 attributes)}}]
    (reify source/IQuerySource
      (-source-info [_] info))))

(def txn
  (stub :bank {:txn/time [:one :instant] :txn/amount [:one :bigdec]
         :txn/user [:one :long] :txn/rate [:one :double]
         :txn/units [:one :long] :txn/tag [:many :long]
         :txn/zip [:one :long]}))

(def crm
  (stub :crm {:crm/position [:one :long] :crm/income [:one :long]
              :crm/zip [:one :long]}))

(def spend
  '{:find  [?pos (sum ?amt) ?inc]
    :with  [?t]
    :in    [$txn $crm ?lo ?hi]
    :where [[$txn ?t :txn/time ?ts] [(>= ?ts ?lo)] [(< ?ts ?hi)]
            [$txn ?t :txn/amount ?amt] [$txn ?t :txn/user ?pos]
            [$crm ?c :crm/position ?pos] [$crm ?c :crm/income ?inc]]})

(def args [txn crm 1 2])

(deftest grouped-source-part-aggregates-first
  (let [{:keys [inner inner-args outer outer-args]} (pre/split spend args)]
    (is (= '{:find  [?pos (sum ?amt)]
             :with  [?t]
             :in    [$txn ?lo ?hi]
             :where [[$txn ?t :txn/time ?ts] [(>= ?ts ?lo)] [(< ?ts ?hi)]
                     [$txn ?t :txn/amount ?amt] [$txn ?t :txn/user ?pos]]}
           inner))
    (is (= [txn 1 2] inner-args))
    ;; The source is gone from the outer query; its rows come last.
    (is (= '{:find  [?pos (sum ?__partial0_0) ?inc]
             :in    [$crm ?lo ?hi [[?pos ?__partial0_0]]]
             :where [[$crm ?c :crm/position ?pos] [$crm ?c :crm/income ?inc]]}
           outer))
    (is (= [crm 1 2] outer-args))))

(deftest counts-group-by-shared-keys-outside-the-result
  (let [q '{:find  [?inc (count ?t)]
            :in    [$txn $crm]
            :where [[$txn ?t :txn/user ?pos] [$crm ?c :crm/position ?pos]
                    [$crm ?c :crm/income ?inc]]}
        {:keys [inner outer]} (pre/split q [txn crm])]
    ;; ?t is the aggregated variable, so it needs no :with.
    (is (= '{:find [?pos (count ?t)] :in [$txn]
             :where [[$txn ?t :txn/user ?pos]]}
           inner))
    ;; Partials of different positions stay distinct in each income group.
    (is (= '[?inc (sum ?__partial0_0)] (:find outer)))
    (is (= '[?pos] (:with outer)))))

(deftest having-tests-the-combined-aggregates
  (let [q     (assoc spend :having '[[(> (sum ?amt) 10M)] [(< ?pos 9)]])
        outer (:outer (pre/split q args))]
    (is (= '[[(> (sum ?__partial0_0) 10M)] [(< ?pos 9)]] (:having outer)))))

(deftest single-body-rules-are-inlined-first
  (let [rules '[[(txn-customer ?t ?c)
                 [$txn ?t :txn/user ?pos] [$crm ?c :crm/position ?pos]]
                [(placed ?t ?p) [$txn ?t :txn/user ?p]]
                [(placed ?t ?p) [$txn ?t :txn/units ?p]]]
        q     '{:find  [?inc (count ?t)]
                :in    [$txn $crm %]
                :where [(txn-customer ?t ?c) [$crm ?c :crm/income ?inc]]}
        {:keys [inner outer]} (pre/split q [txn crm rules])]
    (is (= '[[$txn ?t :txn/user ?__rule1_0_pos]] (:where inner)))
    (is (= '[[$crm ?c :crm/position ?__rule1_0_pos]
             [$crm ?c :crm/income ?inc]]
           (:where outer)))
    (is (= '[$crm % [[?__rule1_0_pos ?__partial0_0]]] (:in outer)))
    ;; A rule with two bodies stays a call, and it uses ?t.
    (is (nil? (pre/split (update q :where conj '(placed ?t ?p))
                         [txn crm rules])))))

(deftest disjoint-rule-bodies-split-and-add
  ;; A transaction with a zip matches the first body only; one without, the
  ;; second only. Each body splits, and their counts add per group.
  (let [rules '[[(home ?t ?c) [$txn ?t :txn/zip ?z] [$crm ?c :crm/zip ?z]]
                [(home ?t ?c) (not [$txn ?t :txn/zip _])
                 [$txn ?t :txn/user ?u] [$crm ?c :crm/position ?u]]]
        q     '{:find   [?inc (count ?t)]
                :in     [$txn $crm %]
                :where  [(home ?t ?c) [$crm ?c :crm/income ?inc]]
                :having [[(> (count ?t) 1)]]}
        {:keys [variants combine]} (pre/variants q [txn crm rules])]
    (is (= 2 (count variants)))
    (is (= '[[$txn ?t :txn/zip ?__body1_0_z]]
           (:where (:inner (first variants)))))
    (is (= '[(not [$txn ?t :txn/zip _]) [$txn ?t :txn/user ?__body2_0_u]]
           (:where (:inner (second variants)))))
    (is (not-any? #(contains? (:outer %) :having) variants))
    (is (= '{:find   [?inc (sum ?__total1_0)]
             :with   [?__variant0]
             :in     [[[?inc ?__total1_0 ?__variant0]]]
             :where  []
             :having [[(> (sum ?__total1_0) 1)]]}
           combine))
    (testing "bodies that can match the same transaction stay unsplit"
      (is (nil? (pre/variants
                  q [txn crm (assoc-in rules [1 1] '[$txn ?t :txn/units _])]))))
    (testing "a single-body rule is inlined by split instead"
      (is (nil? (pre/variants q [txn crm [(first rules)]]))))))

(deftest bindings-of-the-rest-stay-outside
  (let [q (update spend :in conj '[?inc ...])
        {:keys [inner outer outer-args]} (pre/split q (conj args [5 6]))]
    (is (= '[$txn ?lo ?hi] (:in inner)))
    (is (= '[$crm ?lo ?hi [?inc ...]] (pop (:in outer))))
    (is (= [crm 1 2 [5 6]] outer-args))))

(deftest nil-arguments-keep-their-place
  (let [q (assoc spend :in '[$txn ?z $crm ?lo ?hi])
        {:keys [outer outer-args]} (pre/split q [txn nil crm 1 2])]
    (is (= '[?z $crm ?lo ?hi] (pop (:in outer))))
    (is (= [nil crm 1 2] outer-args))))

(deftest unsafe-shapes-are-left-alone
  (let [variant (fn [f] (pre/split (f spend) args))]
    (testing "partials that do not add exactly"
      (is (nil? (variant #(assoc % :find '[?pos (sum ?r) ?inc]
                                 :where (conj (:where %)
                                              '[$txn ?t :txn/rate ?r])))))
      (is (nil? (variant #(assoc % :find '[?pos (sum ?u) ?inc]
                                 :where (conj (:where %)
                                              '[$txn ?t :txn/units ?u])))))
      (is (nil? (variant #(assoc % :find '[?pos (avg ?amt) ?inc])))))
    (testing "deduplication that does not count each entity"
      (is (nil? (variant #(dissoc % :with))))
      (is (nil? (variant #(assoc % :with '[?t ?c])))))
    (testing "entities or aggregated values shared with the rest"
      (is (nil? (variant #(update % :where conj
                                  '[$crm ?c :crm/position ?t]))))
      (is (nil? (variant #(update % :where conj
                                  '[$crm ?c :crm/income ?amt])))))
    (testing "a multi-valued key could count an entity twice"
      (is (nil? (variant #(assoc % :where
                                 '[[$txn ?t :txn/amount ?amt]
                                   [$txn ?t :txn/tag ?pos]
                                   [$crm ?c :crm/position ?pos]
                                   [$crm ?c :crm/income ?inc]])))))
    (testing "other syntax"
      (is (nil? (variant #(assoc % :having '[[(> (count ?t) 0)]]))))
      (is (nil? (variant #(update % :where
                                  (fn [w] (vec (take 5 w)))))))
      (is (nil? (pre/split spend [txn crm 1]))))
    (testing "a join within one compute context delegates whole"
      (is (nil? (pre/split spend [txn (stub :bank {:crm/position [:one :long]
                                                   :crm/income [:one :long]})
                                  1 2]))))
    (testing "a join with native data splits, marked for the fallback only"
      (is (false? (:native-rest? (pre/split spend args))))
      (is (true? (:native-rest?
                   (pre/split (assoc spend :in '[$txn $ ?lo ?hi]
                                     :where (mapv #(if (= '$crm (first %))
                                                     (vec (cons '$ (rest %)))
                                                     %)
                                                  (:where spend)))
                              [txn :native-db 1 2]))))
      (is (true? (:native-rest?
                   (pre/split (assoc spend :in '[$txn $ ?lo ?hi]
                                     :where (mapv #(if (= '$crm (first %))
                                                     (vec (rest %))
                                                     %)
                                                  (:where spend)))
                              [txn :native-db 1 2])))))
    (testing "bindings that restrict the source's rows"
      (doseq [[binding argument] [['[?ts ...] [1 2]]
                                  ['[?ts ?pos] [1 2]]
                                  ['[[?ts]] [[1] [2]]]
                                  ['[[?pos ?ts]] [[1 1]]]]]
        (is (nil? (pre/split (update spend :in conj binding)
                             (conj args argument)))
            (pr-str binding))))
    (testing "a join key given as a scalar input"
      (is (nil? (pre/split (update spend :in conj '?pos) (conj args 1)))))
    (testing "a decimal context changes decimal addition"
      (is (nil? (binding [*math-context* java.math.MathContext/DECIMAL64]
                  (pre/split spend args)))))
    (is (some? (pre/split spend args)))))

(deftest entity-dropping-projections-of-one-source
  (let [q '{:find  [?n ?m]
            :in    [$txn ?lo]
            :where [[$txn ?t :txn/time ?ts] [(>= ?ts ?lo)]
                    [$txn ?t :txn/merchant ?n] [$txn ?t :txn/mcc ?m]]}]
    (is (pre/drops-entity? q))
    (testing "the entity in the result keeps rows distinct"
      (is (not (pre/drops-entity? (assoc q :find '[?t ?n]))))
      (is (not (pre/drops-entity? (assoc q :with '[?t])))))
    (testing "aggregates, other sources and native data decline"
      (is (not (pre/drops-entity? (assoc q :find '[?n (count ?m)]))))
      (is (not (pre/drops-entity?
                 (update q :where conj '[$crm ?c :crm/zip ?n]))))
      (is (not (pre/drops-entity?
                 (update q :where conj '[?p :place/key ?m])))))))

(deftest rule-bodies-of-a-relation-run-apart
  ;; Any two bodies may match the same row: the relation is their union.
  (let [rules '[[(home ?t ?c) [$txn ?t :txn/zip ?z] [$crm ?c :crm/zip ?z]]
                [(home ?t ?c) [$txn ?t :txn/user ?u]
                 [$crm ?c :crm/position ?u]]]
        q     '{:find  [?t ?inc]
                :in    [$txn $crm %]
                :where [(home ?t ?c) [$crm ?c :crm/income ?inc]]}
        unions (pre/rule-unions q [txn crm rules])]
    (is (= '[[[$txn ?t :txn/zip ?__body1_0_z] [$crm ?c :crm/zip ?__body1_0_z]
              [$crm ?c :crm/income ?inc]]
             [[$txn ?t :txn/user ?__body2_0_u]
              [$crm ?c :crm/position ?__body2_0_u]
              [$crm ?c :crm/income ?inc]]]
           (mapv (comp :where :query) unions)))
    (testing "variants that call no rule take no rules"
      (is (every? #(= '{:find [?t ?inc] :in [$txn $crm]}
                      (dissoc (:query %) :where))
                  unions))
      (is (every? #(= [txn crm] (:arguments %)) unions)))
    (testing "aggregates, :with, windows and single bodies decline"
      (is (nil? (pre/rule-unions (assoc q :find '[?inc (count ?t)])
                                 [txn crm rules])))
      (is (nil? (pre/rule-unions (assoc q :with '[?c]) [txn crm rules])))
      (is (nil? (pre/rule-unions (assoc q :limit 5) [txn crm rules])))
      (is (nil? (pre/rule-unions q [txn crm [(first rules)]]))))))

(deftest unread-argument-collections-stay-unread
  ;; The invocation validates the query before it consumes such arguments.
  (let [arguments (reify Iterable
                    (iterator [_] (throw (ex-info "consumed" {}))))
        relation  '{:find  [?t]
                    :in    [$txn %]
                    :where [(home ?t)]}]
    (is (nil? (pre/split spend arguments)))
    (is (nil? (pre/variants spend arguments)))
    (is (nil? (pre/rule-unions relation arguments)))))
