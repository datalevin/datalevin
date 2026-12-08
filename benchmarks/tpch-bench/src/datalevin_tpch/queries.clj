(ns datalevin-tpch.queries
  "TPC-H queries translated to Datalevin Datalog.

  Each `q-N` var holds the Datalog form for TPC-H query N. The SQL equivalents
  live under queries/{postgres,sqlite}/N.sql. Parameter values match the fixed
  qgen defaults used to generate the SQL, so results are directly comparable.

  ORDER BY is part of each query, using zero-based output column indexes so
  aggregate columns are sorted too. Sorting is included in query execution.

  Date literals are precomputed from the SQL date arithmetic, e.g. the default
  Q1 predicate `l_shipdate <= date '1998-12-01' - interval '90' day` becomes the
  bound `\"1998-09-02\"`. Dates are stored as ISO-8601 strings, which compare
  correctly lexicographically."
  (:require
   [clojure.walk :as walk]
   [datalevin-tpch.jcch :as jcch]))

;; Q1: Pricing Summary Report
(def q-1
  '[:find ?l-returnflag ?l-linestatus
    (sum ?l-quantity)
    (sum ?l-extendedprice)
    (sum ?disc-price)
    (sum ?charge)
    (avg ?l-quantity)
    (avg ?l-extendedprice)
    (avg ?l-discount)
    (count ?l)
    :order-by [0 :asc 1 :asc]
    :where
    [?l :lineitem/returnflag ?l-returnflag]
    [?l :lineitem/linestatus ?l-linestatus]
    [?l :lineitem/quantity ?l-quantity]
    [?l :lineitem/extendedprice ?l-extendedprice]
    [?l :lineitem/discount ?l-discount]
    [?l :lineitem/tax ?l-tax]
    [?l :lineitem/shipdate ?l-shipdate]
    [(<= ?l-shipdate "1998-09-02")]
    ;; Keep the discount factor inside the expression rather than appending
    ;; an intermediate binding to every qualifying lineitem tuple.
    [(* ?l-extendedprice (- 1 ?l-discount)) ?disc-price]
    [(* ?disc-price (+ 1 ?l-tax)) ?charge]])

;; Q6: Forecasting Revenue Change
(def q-6
  '[:find (sum ?revenue) .
    :with ?l
    :where
    [?l :lineitem/shipdate ?l-shipdate]
    [(>= ?l-shipdate "1994-01-01")]
    [(< ?l-shipdate "1995-01-01")]
    [?l :lineitem/discount ?l-discount]
    [(>= ?l-discount 0.05)]
    [(<= ?l-discount 0.07)]
    [?l :lineitem/quantity ?l-quantity]
    [(< ?l-quantity 24)]
    [?l :lineitem/extendedprice ?l-extendedprice]
    [(* ?l-extendedprice ?l-discount) ?revenue]])

;; Q2: Minimum Cost Supplier
;; Retain every minimum-cost tie by rejecting only strictly cheaper European
;; offers for the same part.
(def q-2
  '[:find ?s-acctbal ?s-name ?n-name ?p-partkey ?p-mfgr ?s-address ?s-phone
    ?s-comment
    :order-by [0 :desc 2 :asc 1 :asc 3 :asc]
    :limit 100
    :where
    [?p :part/partkey ?p-partkey]
    [?p :part/size 15]
    [?p :part/type ?p-type]
    [(like ?p-type "%BRASS")]
    [?p :part/mfgr ?p-mfgr]
    [?ps :partsupp/part ?p]
    [?ps :partsupp/supplycost ?ps-supplycost]
    [?ps :partsupp/supplier ?s]
    [?s :supplier/name ?s-name]
    [?s :supplier/address ?s-address]
    [?s :supplier/phone ?s-phone]
    [?s :supplier/acctbal ?s-acctbal]
    [?s :supplier/comment ?s-comment]
    [?s :supplier/nation ?n]
    [?n :nation/name ?n-name]
    [?n :nation/region ?r]
    [?r :region/name "EUROPE"]
    (not-join [?p ?ps-supplycost]
      [?ps2 :partsupp/part ?p]
      [?ps2 :partsupp/supplycost ?sc2]
      [(< ?sc2 ?ps-supplycost)]
      [?ps2 :partsupp/supplier ?s2]
      [?s2 :supplier/nation ?n2]
      [?n2 :nation/region ?r2]
      [?r2 :region/name "EUROPE"])])

;; Q3: Shipping Priority
(def q-3
  '[:find ?l-orderkey (sum ?revenue) ?o-orderdate ?o-shippriority
    :order-by [1 :desc 2 :asc]
    :limit 10
    :with ?l
    :where
    [?c :customer/mktsegment "BUILDING"]
    [?o :orders/customer ?c]
    [?o :orders/orderkey ?l-orderkey]
    [?o :orders/orderdate ?o-orderdate]
    [(< ?o-orderdate "1995-03-15")]
    [?o :orders/shippriority ?o-shippriority]
    [?l :lineitem/order ?o]
    [?l :lineitem/shipdate ?l-shipdate]
    [(> ?l-shipdate "1995-03-15")]
    [?l :lineitem/extendedprice ?ep]
    [?l :lineitem/discount ?disc]
    [(- 1 ?disc) ?x]
    [(* ?ep ?x) ?revenue]])

;; Q4: Order Priority Checking
(def q-4
  '[:find ?o-orderpriority (count-distinct ?o)
    :order-by [0 :asc]
    :where
    [?o :orders/orderdate ?od]
    [(>= ?od "1993-07-01")]
    [(< ?od "1993-10-01")]
    [?o :orders/orderpriority ?o-orderpriority]
    [?l :lineitem/order ?o]
    [?l :lineitem/commitdate ?cd]
    [?l :lineitem/receiptdate ?rd]
    [(< ?cd ?rd)]])

;; Q5: Local Supplier Volume
(def q-5
  '[:find ?n-name (sum ?revenue)
    :order-by [1 :desc]
    :with ?l
    :where
    [?o :orders/customer ?c]
    [?o :orders/orderdate ?od]
    [(>= ?od "1994-01-01")]
    [(< ?od "1995-01-01")]
    [?l :lineitem/order ?o]
    [?l :lineitem/supplier ?s]
    [?c :customer/nation ?n]
    [?s :supplier/nation ?n]
    [?n :nation/name ?n-name]
    [?n :nation/region ?r]
    [?r :region/name "ASIA"]
    [?l :lineitem/extendedprice ?ep]
    [?l :lineitem/discount ?disc]
    [(- 1 ?disc) ?x]
    [(* ?ep ?x) ?revenue]])

;; Q7: Volume Shipping
(def q-7
  '[:find ?supp-nation ?cust-nation ?l-year (sum ?volume)
    :order-by [0 :asc 1 :asc 2 :asc]
    :with ?l
    :where
    [?l :lineitem/supplier ?s]
    [?s :supplier/nation ?n1]
    [?n1 :nation/name ?supp-nation]
    [?l :lineitem/order ?o]
    [?l :lineitem/shipdate ?l-shipdate]
    [(>= ?l-shipdate "1995-01-01")]
    [(<= ?l-shipdate "1996-12-31")]
    [?o :orders/customer ?c]
    [?c :customer/nation ?n2]
    [?n2 :nation/name ?cust-nation]
    [(or (and (= ?supp-nation "FRANCE")
              (= ?cust-nation "GERMANY"))
         (and (= ?supp-nation "GERMANY")
              (= ?cust-nation "FRANCE")))]
    [(subs ?l-shipdate 0 4) ?ys]
    [(parse-long ?ys) ?l-year]
    [?l :lineitem/extendedprice ?ep]
    [?l :lineitem/discount ?disc]
    [(- 1 ?disc) ?x]
    [(* ?ep ?x) ?volume]])

;; Q8: National Market Share
;; Aggregate both contributions together, then divide in the find expression.
;; The zero contribution retains years without Brazilian volume.
(def q-8
  '[:find ?o-year (/ (sum ?bz) (sum ?volume))
    :order-by [0 :asc]
    :with ?l
    :where
    [?p :part/type "ECONOMY ANODIZED STEEL"]
    [?l :lineitem/part ?p]
    [?l :lineitem/supplier ?s]
    [?l :lineitem/order ?o]
    [?o :orders/customer ?c]
    [?o :orders/orderdate ?o-orderdate]
    [(>= ?o-orderdate "1995-01-01")]
    [(<= ?o-orderdate "1996-12-31")]
    [?c :customer/nation ?n1]
    [?n1 :nation/region ?r]
    [?r :region/name "AMERICA"]
    [?s :supplier/nation ?n2]
    [?n2 :nation/name ?nation]
    [?l :lineitem/extendedprice ?ep]
    [?l :lineitem/discount ?disc]
    [(- 1 ?disc) ?x]
    [(* ?ep ?x) ?volume]
    (or-join [?nation ?weight]
             (and [(= ?nation "BRAZIL")]
                  [(ground 1.0) ?weight])
             (and [(not= ?nation "BRAZIL")]
                  [(ground 0.0) ?weight]))
    [(* ?volume ?weight) ?bz]
    [(subs ?o-orderdate 0 4) ?ys]
    [(parse-long ?ys) ?o-year]])

;; Q9: Product Type Profit Measure
(def q-9
  '[:find ?nation ?o-year ?profit
    :order-by [0 :asc 1 :desc]
    :where
    [(q [:find ?nation ?ys (sum ?amount)
         :with ?l
         :where
         [?p :part/name ?p-name]
         [(like ?p-name "%green%")]
         [?l :lineitem/part ?p]
         [?l :lineitem/supplier ?s]
         [?s :supplier/nation ?n]
         [?n :nation/name ?nation]
         [?l :lineitem/order ?o]
         [?o :orders/orderdate ?o-orderdate]
         [?ps :partsupp/part ?p]
         [?ps :partsupp/supplier ?s]
         [?ps :partsupp/supplycost ?ps-supplycost]
         [?l :lineitem/quantity ?l-quantity]
         [?l :lineitem/extendedprice ?ep]
         [?l :lineitem/discount ?disc]
         [(subs ?o-orderdate 0 4) ?ys]
         [(- (* ?ep (- 1 ?disc)) (* ?ps-supplycost ?l-quantity)) ?amount]] $)
     [[?nation ?ys ?profit]]]
    ;; ISO dates have a fixed-width year. Convert it once per result group.
    [(parse-long ?ys) ?o-year]])

;; Q10: Returned Item Reporting
(def q-10
  '[:find ?c-custkey ?c-name (sum ?revenue) ?c-acctbal ?n-name ?c-address
    ?c-phone ?c-comment
    :order-by [2 :desc]
    :limit 20
    :with ?l
    :where
    [?c :customer/custkey ?c-custkey]
    [?c :customer/name ?c-name]
    [?c :customer/acctbal ?c-acctbal]
    [?c :customer/address ?c-address]
    [?c :customer/phone ?c-phone]
    [?c :customer/comment ?c-comment]
    [?c :customer/nation ?n]
    [?n :nation/name ?n-name]
    [?o :orders/customer ?c]
    [?o :orders/orderdate ?od]
    [(>= ?od "1993-10-01")]
    [(< ?od "1994-01-01")]
    [?l :lineitem/order ?o]
    [?l :lineitem/returnflag "R"]
    [?l :lineitem/extendedprice ?ep]
    [?l :lineitem/discount ?disc]
    [(- 1 ?disc) ?x]
    [(* ?ep ?x) ?revenue]])

;; Q11: Important Stock Identification
;; Reuse per-part values for the grand total instead of scanning stock twice.
(def q-11
  '[:find ?ps-partkey ?value
    :order-by [1 :desc]
    :where
    [(q [:find ?pk (sum ?v)
         :with ?ps
         :where
         [?ps :partsupp/supplier ?s]
         [?ps :partsupp/part ?p]
         [?p :part/partkey ?pk]
         [?ps :partsupp/availqty ?q]
         [?ps :partsupp/supplycost ?sc]
         [?s :supplier/nation ?n]
         [?n :nation/name "GERMANY"]
         [(* ?sc ?q) ?v]] $) ?part-values]
    [(apply + (map second ?part-values)) ?total]
    [(identity ?part-values) [[?ps-partkey ?value]]]
    [(* ?total 0.0001) ?threshold]
    [(> ?value ?threshold)]])

;; Q12: Shipping Modes and Order Priority
(def q-12
  '[:find ?l-shipmode (sum ?high) (sum ?low)
    :order-by [0 :asc]
    :with ?l
    :where
    [?l :lineitem/order ?o]
    [?l :lineitem/shipmode ?l-shipmode]
    [(or (= ?l-shipmode "MAIL") (= ?l-shipmode "SHIP"))]
    [?l :lineitem/commitdate ?cd]
    [?l :lineitem/receiptdate ?rd]
    [(< ?cd ?rd)]
    [?l :lineitem/shipdate ?sd]
    [(< ?sd ?cd)]
    [(>= ?rd "1994-01-01")]
    [(< ?rd "1995-01-01")]
    [?o :orders/orderpriority ?o-pri]
    [(or (= ?o-pri "1-URGENT") (= ?o-pri "2-HIGH")) ?hi]
    (or-join [?hi ?high ?low]
             (and [(= ?hi true)]
                  [(ground 1) ?high]
                  [(ground 0) ?low])
             (and [(= ?hi false)]
                  [(ground 0) ?high]
                  [(ground 1) ?low]))])

;; Q13: Customer Distribution
;; Count qualifying orders once and look up each customer's count. An absent
;; key supplies zero, including customers whose orders all fail the predicate.
(def q-13
  '[:find ?c-count (count ?c)
    :order-by [1 :desc 0 :desc]
    :where
    [(q [:find ?c (count ?o)
         :where
         [?o :orders/customer ?c]
         [?o :orders/comment ?oc]
         [(not-like ?oc "%special%requests%")]] $) ?order-counts]
    [(into {} ?order-counts) ?counts-by-customer]
    [?c :customer/custkey ?ck]
    [(get ?counts-by-customer ?c 0) ?c-count]])

;; Q14: Promotion Effect
;; Sum promotional and total revenue over the same joined lineitems. A zero
;; contribution preserves non-promotional rows; an empty input returns nil,
;; which the verifier represents as SQL's single NULL aggregate row.
(def q-14
  '[:find (/ (* 100.0 (sum ?contrib)) (sum ?v)) .
    :with ?l
    :where
    [?l :lineitem/shipdate ?sd]
    [(>= ?sd "1995-09-01")]
    [(< ?sd "1995-10-01")]
    [?l :lineitem/part ?p]
    [?p :part/type ?pt]
    [(like ?pt "PROMO%") ?promo?]
    [?l :lineitem/extendedprice ?ep]
    [?l :lineitem/discount ?d]
    [(- 1 ?d) ?x]
    [(* ?ep ?x) ?v]
    [(or (and ?promo?
              ?v) 0.0) ?contrib]])

;; Q15: Top Supplier
;; Compute supplier totals once and retain every supplier tied for the maximum.
(def q-15
  '[:find ?s-suppkey ?s-name ?s-address ?s-phone ?total
    :order-by [0 :asc]
    :where
    [(q [:find ?s (sum ?rev)
         :with ?l
         :where
         [?l :lineitem/shipdate ?sd]
         [(>= ?sd "1996-01-01")]
         [(< ?sd "1996-04-01")]
         [?l :lineitem/supplier ?s]
         [?l :lineitem/extendedprice ?ep]
         [?l :lineitem/discount ?d]
         [(- 1 ?d) ?x]
         [(* ?ep ?x) ?rev]] $) ?revenues]
    [(not-empty ?revenues)]
    [(apply max (map second ?revenues)) ?max]
    [(identity ?revenues) [[?s ?total]]]
    [(= ?total ?max)]
    [?s :supplier/suppkey ?s-suppkey]
    [?s :supplier/name ?s-name]
    [?s :supplier/address ?s-address]
    [?s :supplier/phone ?s-phone]])

;; Q16: Parts/Supplier Relationship
(def q-16
  '[:find ?p-brand ?p-type ?p-size (count-distinct ?s)
    :order-by [3 :desc 0 :asc 1 :asc 2 :asc]
    :where
    [?p :part/brand ?p-brand]
    [?p :part/type ?p-type]
    [?p :part/size ?p-size]
    [(not= ?p-brand "Brand#45")]
    [(not-like ?p-type "MEDIUM POLISHED%")]
    [(or (= ?p-size 49) (= ?p-size 14) (= ?p-size 23) (= ?p-size 45)
         (= ?p-size 19) (= ?p-size 3) (= ?p-size 36) (= ?p-size 9))]
    [?ps :partsupp/part ?p]
    [?ps :partsupp/supplier ?s]
    (not [?s :supplier/comment ?sc]
         [(like ?sc "%Customer%Complaints%")])])

;; Q17: Small-Quantity-Order Revenue
;; A part can contribute only when its minimum quantity is below its threshold.
(def q-17
  '[:find (sum ?ep7) .
    :with ?l
    :where
    [?p :part/brand "Brand#23"]
    [?p :part/container "MED BOX"]
    [?l :lineitem/part ?p]
    [?l :lineitem/quantity ?q]
    [(q [:find ?p2 (* 0.2 (avg ?q2)) (min ?q2)
         :with ?l2
         :having [(< (min ?q2) (* 0.2 (avg ?q2)))]
         :where
         [?p2 :part/brand "Brand#23"]
         [?p2 :part/container "MED BOX"]
         [?l2 :lineitem/part ?p2]
         [?l2 :lineitem/quantity ?q2]] $) [[?p ?thr _]]]
    [(< ?q ?thr)]
    [?l :lineitem/extendedprice ?ep]
    [(/ ?ep 7.0) ?ep7]])

;; Q18: Large Volume Customer
;; The grouped relation already contains each order's complete quantity sum.
;; Apply HAVING inside the subquery so only qualifying orders cross its binding
;; boundary, then project the sum without joining and aggregating lines again.
(def q-18
  '[:find ?c-name ?c-custkey ?ok ?o-orderdate ?o-totalprice ?qsum
    :order-by [4 :desc 3 :asc]
    :limit 100
    :where
    [(q [:find ?o (sum ?q)
         :with ?l
         :having [(> (sum ?q) 300)]
         :where
         [?l :lineitem/order ?o]
         [?l :lineitem/quantity ?q]] $) [[?o ?qsum]]]
    [?o :orders/orderkey ?ok]
    [?o :orders/customer ?c]
    [?o :orders/orderdate ?o-orderdate]
    [?o :orders/totalprice ?o-totalprice]
    [?c :customer/custkey ?c-custkey]
    [?c :customer/name ?c-name]])

;; Q19: Discounted Revenue
;; Explicit, mutually exclusive brand branches expose selective part predicates
;; to the native planner before lineitem expansion and revenue calculation.
(def q-19
  '[:find (sum ?revenue) .
    :with ?l
    :where
    (or-join [?l ?ep ?discount]
             (and [?p :part/brand "Brand#12"]
                  [?p :part/container ?cont]
                  [(or (= ?cont "SM CASE") (= ?cont "SM BOX")
                       (= ?cont "SM PACK") (= ?cont "SM PKG"))]
                  [?p :part/size ?size]
                  [(>= ?size 1)]
                  [(<= ?size 5)]
                  [?l :lineitem/part ?p]
                  [?l :lineitem/quantity ?qty]
                  [(>= ?qty 1)]
                  [(<= ?qty 11)]
                  [?l :lineitem/shipmode ?mode]
                  [(or (= ?mode "AIR") (= ?mode "AIR REG"))]
                  [?l :lineitem/shipinstruct "DELIVER IN PERSON"]
                  [?l :lineitem/extendedprice ?ep]
                  [?l :lineitem/discount ?discount])
             (and [?p :part/brand "Brand#23"]
                  [?p :part/container ?cont]
                  [(or (= ?cont "MED BAG") (= ?cont "MED BOX")
                       (= ?cont "MED PKG") (= ?cont "MED PACK"))]
                  [?p :part/size ?size]
                  [(>= ?size 1)]
                  [(<= ?size 10)]
                  [?l :lineitem/part ?p]
                  [?l :lineitem/quantity ?qty]
                  [(>= ?qty 10)]
                  [(<= ?qty 20)]
                  [?l :lineitem/shipmode ?mode]
                  [(or (= ?mode "AIR") (= ?mode "AIR REG"))]
                  [?l :lineitem/shipinstruct "DELIVER IN PERSON"]
                  [?l :lineitem/extendedprice ?ep]
                  [?l :lineitem/discount ?discount])
             (and [?p :part/brand "Brand#34"]
                  [?p :part/container ?cont]
                  [(or (= ?cont "LG CASE") (= ?cont "LG BOX")
                       (= ?cont "LG PACK") (= ?cont "LG PKG"))]
                  [?p :part/size ?size]
                  [(>= ?size 1)]
                  [(<= ?size 15)]
                  [?l :lineitem/part ?p]
                  [?l :lineitem/quantity ?qty]
                  [(>= ?qty 20)]
                  [(<= ?qty 30)]
                  [?l :lineitem/shipmode ?mode]
                  [(or (= ?mode "AIR") (= ?mode "AIR REG"))]
                  [?l :lineitem/shipinstruct "DELIVER IN PERSON"]
                  [?l :lineitem/extendedprice ?ep]
                  [?l :lineitem/discount ?discount]))
    [(- 1 ?discount) ?factor]
    [(* ?ep ?factor) ?revenue]])

;; Q20: Potential Part Promotion
;; Drive stock lookups with 1994 totals for eligible part/supplier pairs.
;; The grouped query establishes the part and nation filters. Missing groups
;; stay absent, retaining SQL's NULL-sum behavior for pairs without shipments.
(def q-20
  '[:find ?s-name ?s-address
    :order-by [0 :asc]
    :where
    [(q [:find ?p ?s (sum ?lq)
         :with ?l
         :where
         [?p :part/name ?pname2]
         [(like ?pname2 "forest%")]
         [?s :supplier/nation ?n2]
         [?n2 :nation/name "CANADA"]
         [?l :lineitem/part ?p]
         [?l :lineitem/supplier ?s]
         [?l :lineitem/shipdate ?sd]
         [(>= ?sd "1994-01-01")]
         [(< ?sd "1995-01-01")]
         [?l :lineitem/quantity ?lq]] $) [[?p ?s ?sumq]]]
    [?ps :partsupp/part ?p]
    [?ps :partsupp/supplier ?s]
    [?ps :partsupp/availqty ?avail]
    [(* 0.5 ?sumq) ?thr]
    [(> ?avail ?thr)]
    [?s :supplier/name ?s-name]
    [?s :supplier/address ?s-address]])

;; Q21: Suppliers Who Kept Orders Waiting
(def q-21
  '[:find ?s-name (count-distinct ?l1)
    :order-by [1 :desc 0 :asc]
    :limit 100
    :where
    [?s :supplier/name ?s-name]
    [?s :supplier/nation ?n]
    [?n :nation/name "SAUDI ARABIA"]
    [?l1 :lineitem/supplier ?s]
    [?l1 :lineitem/order ?o]
    [?l1 :lineitem/receiptdate ?r1]
    [?l1 :lineitem/commitdate ?c1]
    [(> ?r1 ?c1)]
    [?o :orders/orderstatus "F"]
    (not [?l3 :lineitem/order ?o]
         [?l3 :lineitem/supplier ?s3]
         [(not= ?s3 ?s)]
         [?l3 :lineitem/receiptdate ?r3]
         [?l3 :lineitem/commitdate ?c3]
         [(> ?r3 ?c3)])
    [?l2 :lineitem/order ?o]
    [?l2 :lineitem/supplier ?s2]
    [(not= ?s2 ?s)]])

;; Q22: Global Sales Opportunity
(def q-22
  '[:find ?cntrycode (count ?c) (sum ?c-acctbal)
    :order-by [0 :asc]
    :where
    [?c :customer/phone ?phone]
    [(subs ?phone 0 (min 2 (count ?phone))) ?cntrycode]
    [(or (= ?cntrycode "13") (= ?cntrycode "31") (= ?cntrycode "23")
         (= ?cntrycode "29") (= ?cntrycode "30") (= ?cntrycode "18")
         (= ?cntrycode "17"))]
    [?c :customer/acctbal ?c-acctbal]
    [(q [:find (avg ?b) .
         :with ?c2
         :where
         [?c2 :customer/acctbal ?b]
         [(> ?b 0.0)]
         [?c2 :customer/phone ?p2]
         [(subs ?p2 0 (min 2 (count ?p2))) ?cc2]
         [(or (= ?cc2 "13") (= ?cc2 "31") (= ?cc2 "23") (= ?cc2 "29")
              (= ?cc2 "30") (= ?cc2 "18") (= ?cc2 "17"))]] $) ?avgbal]
    [(> ?c-acctbal ?avgbal)]
    (not [?o :orders/customer ?c])])

;; ---------------------------------------------------------------------------
;; Registry

(defn query-ids
  "Sorted query numbers that have a Datalog translation."
  []
  (->> (keys (ns-publics 'datalevin-tpch.queries))
       (keep (fn [sym]
               (when-let [m (re-matches #"q-(\d+)" (name sym))]
                 (Long/parseLong (second m)))))
       sort
       vec))

(defn datalog
  "The Datalog form for query number `n`."
  [n]
  (let [sym (symbol "datalevin-tpch.queries" (str "q-" n))]
    (or (some-> (ns-resolve 'datalevin-tpch.queries sym) var-get)
        (throw (ex-info (str "No Datalog translation for query " n)
                        {:query n :available (query-ids)})))))

(defn- quantity-bounds [lower upper quantity]
  {(list '>= '?qty lower) (list '>= '?qty quantity)
   (list '<= '?qty upper) (list '<= '?qty (+ quantity 10))})

(defn- jcch-substitutions [n params]
  (case n
    1 {"1998-09-02" (jcch/shift-date "1998-12-01" "day"
                                     (- (parse-long (first params))))}
    2 (let [[size suffix region] params]
        {15 (parse-long size) "%BRASS" (str "%" suffix) "EUROPE" region})
    3 (let [[segment date] params] {"BUILDING" segment "1995-03-15" date})
    4 (let [[date] params]
        {"1993-07-01" date "1993-10-01" (jcch/shift-date date "month" 3)})
    5 (let [[region date] params]
        {"ASIA" region "1994-01-01" date
         "1995-01-01" (jcch/shift-date date "year" 1)})
    6 (let [[date discount quantity] params
            discount                 (bigdec discount)]
        {"1994-01-01" date "1995-01-01" (jcch/shift-date date "year" 1)
         0.05 (double (- discount 0.01M)) 0.07 (double (+ discount 0.01M))
         24 (parse-long quantity)})
    7 (zipmap ["FRANCE" "GERMANY" "1995-01-01" "1996-12-31"] params)
    8 (zipmap ["BRAZIL" "AMERICA" "ECONOMY ANODIZED STEEL" "1995-01-01"
               "1996-12-31"] params)
    9 {"%green%" (str "%" (first params) "%")}
    10 (zipmap ["1993-10-01" "1994-01-01"] params)
    11 (let [[nation fraction] params]
         {"GERMANY" nation 0.0001 (parse-double fraction)})
    12 (let [[first-mode second-mode date] params]
         {"MAIL" first-mode "SHIP" second-mode
          "1994-01-01" date "1995-01-01" (jcch/shift-date date "year" 1)})
    13 (let [[first-word second-word] params]
         {"%special%requests%" (str "%" first-word "%" second-word "%")})
    14 (let [[date] params]
         {"1995-09-01" date "1995-10-01" (jcch/shift-date date "month" 1)})
    15 (let [[date] params]
         {"1996-01-01" date "1996-04-01" (jcch/shift-date date "month" 3)})
    16 (let [[brand type-prefix & sizes] params
             predicate                   #(list '= '?p-size %)]
         (into {"Brand#45" brand "MEDIUM POLISHED%" (str type-prefix "%")}
               (zipmap (map predicate [49 14 23 45 19 3 36 9])
                       (map (comp predicate parse-long) sizes))))
    17 (zipmap ["Brand#23" "MED BOX"] params)
    19 (let [[small-brand medium-brand large-brand small-qty medium-qty
              large-qty] params]
         (merge {"Brand#12" small-brand "Brand#23" medium-brand
                 "Brand#34" large-brand}
                (quantity-bounds 1 11 (parse-long small-qty))
                (quantity-bounds 10 20 (parse-long medium-qty))
                (quantity-bounds 20 30 (parse-long large-qty))))
    20 (let [[prefix date nation] params]
         {"forest%" (str prefix "%") "CANADA" nation
          "1994-01-01" date "1995-01-01" (jcch/shift-date date "year" 1)})
    21 {"SAUDI ARABIA" (first params)}
    22 (zipmap ["13" "31" "23" "29" "30" "18" "17"] params)))

(defn- jcch-large-volume-query [[threshold ceiling]]
  ;; The quantity ceiling applies to eligibility. Returned totals include
  ;; every line in a qualifying order, as in the upstream SQL.
  (walk/postwalk-replace
    {::threshold (parse-long threshold) ::ceiling (parse-long ceiling)}
    '[:find ?c-name ?c-custkey ?ok ?o-orderdate ?o-totalprice ?qsum
      :order-by [4 :desc 3 :asc]
      :limit 100
      :where
      [(q [:find ?o (sum ?q) (sum ?eligible)
           :with ?l
           :having [(> (sum ?eligible) ::threshold)]
           :where
           [?l :lineitem/order ?o]
           [?l :lineitem/quantity ?q]
           [(or (and (<= ?q ::ceiling)
                     ?q) 0) ?eligible]] $) [[?o ?qsum _]]]
      [?o :orders/orderkey ?ok]
      [?o :orders/customer ?c]
      [?o :orders/orderdate ?o-orderdate]
      [?o :orders/totalprice ?o-totalprice]
      [?c :customer/custkey ?c-custkey]
      [?c :customer/name ?c-name]]))

(defn workload-queries
  "Materialize the Datalog translations with the selected qgen inputs."
  [{:keys [workload data-dir]}]
  (let [params (when (= workload :jcch) (jcch/parameters data-dir))]
    (into {}
          (map (fn [n]
                 (let [values (get params n)]
                   [n (cond
                        (nil? values) (datalog n)
                        (= n 18) (jcch-large-volume-query values)
                        :else (walk/postwalk-replace
                                (jcch-substitutions n values)
                                (datalog n)))])))
          (query-ids))))

(defn ordering
  "Output column index/direction pairs for query `n`, or nil if unordered."
  [n]
  (some->> (datalog n)
           (drop-while #(not= :order-by %))
           second
           (partition 2)))

(defn limit
  "The `:limit` for query `n`, or nil when the query returns every row."
  [n]
  (some->> (datalog n)
           (take-while #(not= :where %))
           (drop-while #(not= :limit %))
           second))
