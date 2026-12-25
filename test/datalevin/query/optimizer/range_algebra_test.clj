(ns datalevin.query.optimizer.range-algebra-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.range :as ranges]
   [datalevin.storage.scan :as scan]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]
   [java.nio ByteBuffer]))

(use-fixtures :each db-fixture)

(deftest rank-splits-preserve-the-ordered-range
  ;; #404. Force multiple chunks even on a single-core test runner.
  (with-open [^Closeable conn
              (d/create-conn nil {:n {:db/valueType :db.type/long}})]
    (let [values (vec (concat (repeat 20 0) [2 2 3 4 5 5 6 7 8 8]))]
      (d/transact! conn (mapv (fn [e v] {:db/id e :n v}) (iterate inc 1)
                              values))
      (let [kv  (d/datalog-kv conn)
            aid (get-in (i/schema (:store @conn)) [:n :db/aid])]
        (doseq [lo [0 1 2]
                [left lower?] [[:open <] [:closed <=]]
                [right upper?] [[:open <] [:closed <=]]
                workers [1 2 4]]
          (let [span     [[left lo] [right 8]]
                bounds   (scan/ave-key-range aid :db.type/long span)
                expected (keep-indexed
                           (fn [i v]
                             (when (and (lower? lo v)
                                        (upper? v 8))
                               (inc (long i))))
                           values)
                chunks   (#'scan/ave-range-chunks kv bounds (count expected)
                                                  workers)
                ids      (volatile! [])
                collect  #(vswap! ids conj (.getLong ^ByteBuffer (l/v %) 0))]
            (doseq [chunk chunks]
              (i/visit-list-key-range kv c/ave collect chunk :raw :id true))
            (is (= expected @ids) (pr-str [span workers]))))))))

(deftest membership-after-checked-offset
  (let [schema {:start {:db/valueType :db.type/long}
                :end   {:db/valueType :db.type/long}
                :state {:db/valueType :db.type/string}}
        filter '[(in ?state ["AZ" "NY"])]]
    (doseq [[offset limit] [['(+ ?start 3) Long/MAX_VALUE]
                            ['(- ?start 3) Long/MIN_VALUE]]]
      (with-open [^Closeable conn (d/create-conn nil schema)]
        (let [query (conj '[:find ?e :where
                            [?e :start ?start] [?e :end ?end]
                            [?e :state ?state]]
                          [(list '> '?end offset)] filter)
              row   {:db/id 1 :start 10 :end 20 :state "CA"}]
          (d/transact! conn [row])
          (let [plan (d/explain {:run? true :evidence? true} query @conn)]
            (is (empty? (:result plan)))
            (is (some #{filter} (:opt-clauses plan)))
            (is (some #(= :predicate-safety (:purpose %))
                      (get-in plan [:evidence :observations]))))
          ;; A plan from the preceding revision must not hide an overflow.
          (is (empty? (d/q query @conn)))
          (d/transact! conn [(assoc row :start limit)])
          (is (some #{filter} (:late-clauses (d/explain {} query @conn))))
          (is (thrown? ArithmeticException (d/q query @conn))))))))

(defn- member? [spans x]
  (boolean
    (some (fn [[[left lo] [right hi]]]
            (and ((if (= left :open) < <=) lo x)
                 ((if (= right :open) < <=) x hi)))
          spans)))

(deftest interval-intersections-preserve-membership
  (let [edges [:open :closed]
        spans (for [lo (range 3)
                    hi (range lo 3)
                    left edges
                    right edges]
                [[left lo] [right hi]])
        point #(vector [:closed %] [:closed %])
        sets  (into [[(point 2) (point 0) (point 1)]
                     [[[:open 0] [:closed 2]] [[:closed 0] [:open 1]]]]
                    (map vector) spans)]
    (doseq [a sets
            b sets]
      (let [result (ranges/intersect-ranges a b)]
        (is (every? (fn [x]
                      (= (and (member? a x)
                              (member? b x))
                         (member? result x)))
                    [-1 0 0.5 1 1.5 2 3])
            (pr-str [a b result]))))))

(deftest scans-with-multiple-restrictions
  (with-open [^Closeable conn
              (d/create-conn nil {:n {:db/valueType :db.type/long}})]
    (d/transact! conn (mapv #(hash-map :n %) (range 1 7)))
    (doseq [clauses ['[[(in ?n [1 3 4 6])] [(< 2 ?n 5)]]
                     '[[(< 2 ?n 5)] [(in ?n [1 3 4 6])]]]]
      (let [query (into '[:find ?n :where [?e :n ?n]] clauses)]
        (is (= #{[3] [4]} (d/q query @conn)
               ((d/prepare-q @conn query) [])))))))

(deftest point-set-intersections
  ;; #405. One interval can cover several points, including its endpoints.
  (doseq [[type encode] [[:db.type/long identity] [:db.type/string str]]]
    (with-open [^Closeable conn (d/create-conn nil {:n {:db/valueType type}})]
      (d/transact! conn (mapv #(hash-map :n (encode %)) (range 6)))
      (let [db     @conn
            base   '[:find ?v :where [?e :n ?v]]
            points [(list 'in '?v (mapv encode [1 3 4 5]))]
            pair   [(list 'in '?v (mapv encode [1 3]))]]
        (doseq [[left right values]
                [[points [(list '>= '?v (encode 3))] [3 4 5]]
                 [points [(list '<= '?v (encode 4))] [1 3 4]]
                 [points [(list 'in '?v (mapv encode [3 4 5]))] [3 4 5]]
                 [points [(list 'not-in '?v [(encode 3)])] [1 4 5]]
                 [pair [(list '>= '?v (encode 0))] [1 3]]]
                query [(conj base left right) (conj base right left)]]
          (is (= (set (map #(vector (encode %)) values))
                 (d/q query db)
                 ((d/prepare-q db query) []))
              (pr-str query)))))))

(deftest scan-predicates-preserve-arguments-and-empty-intervals
  (let [rows   [[1 :n 5] [2 :n 6] [1 :s "a"] [2 :s "b"]]
        schema {:n {:db/valueType :db.type/long}
                :s {:db/valueType :db.type/string}}
        cases  [[:n '(= ?v (identity ?v)) #{[1] [2]}]
                [:n '(= (inc 4) ?v) #{[1]}]
                [:n '(< ?v (inc ?v)) #{[1] [2]}]
                [:s '(like ?v "a%" nil true) #{[2]}]
                [:s '(like ?v "a" nil true) #{[2]}]
                [:s '(< "z" ?v "a") #{}]
                [:s '(> "a" ?v "a") #{}]
                [:s '(<= "b" ?v "b") #{[2]}]]]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn (mapv #(into [:db/add] %) rows))
      (doseq [[attr pred expected] cases]
        (let [q  [:find '?e :where ['?e attr '?v] [pred]]
              db @conn]
          (is (= expected (d/q q rows) (d/q q db)
                 ((d/prepare-q db q) [])
                 (:result (d/explain {:run? true} q db)))
              (pr-str pred)))))))

(deftest substring-disjunction-retains-giants-and-unicode
  (let [texts ["red" "白blue" "💡red💡" "" "RED" "neither"
               (str (.repeat "x" 900) "blue") "r_d"]
        rows  (mapv #(vector %1 :s %2) (range 1 9) texts)
        query '[:find ?e ?s :where [?e :s ?s] [(not= ?s "")]]
        arms  '[(or (like ?s "%red%") (like ?s "%blue%"))
                (or (like ?s "%red%") (like ?s "%r!_d%"))
                (or (like ?s "%red%") (like ?s "%白%"))]]
    (with-open [^Closeable conn
                (d/create-conn nil {:s {:db/valueType :db.type/string}}
                               {:cache-limit 0})]
      (d/transact! conn (mapv #(into [:db/add] %) rows))
      (doseq [arm arms]
        (let [form (conj query [arm])
              run  (d/prepare-q @conn form)]
          (is (= (d/q form rows) (d/q form @conn) (run []) (run []))))))))

(deftest prefix-membership-respects-the-set-comparator
  (let [choices (sorted-set-by String/CASE_INSENSITIVE_ORDER "a")
        query   {:find '[?e]
                 :where ['[?e :v ?v]
                         '[(subs ?v 0 (min 1 (count ?v))) ?p]
                         [(list 'in '?p choices)]]}
        rows    [[1 :v "Ada"] [2 :v "al"] [3 :v "Bo"]]]
    (with-open [^Closeable conn
                (d/create-conn nil {:v {:db/valueType :db.type/string}})]
      (d/transact! conn (mapv #(into [:db/add] %) rows))
      (is (= #{[1] [2]} (d/q query rows) (d/q query @conn)
             ((d/prepare-q @conn query) []))))))

(deftest independent-string-filters-reach-their-scans
  (let [schema {:kind {:db/valueType :db.type/string}
                :name {:db/valueType :db.type/string}
                :tag  {:db/valueType :db.type/string}}
        rows   [[1 :kind "film"] [1 :name "Alice"] [1 :tag "drama"]
                [2 :kind "film"] [2 :name "Bob"] [2 :tag "drama"]
                [3 :kind "film"] [3 :name "Amy"] [3 :tag "news"]]
        query  '[:find ?e :where
                 [?e :kind ?k] [(in ?k ["film" "series"])]
                 [?e :name ?n] [(like ?n "A%")]
                 [?e :tag ?t] [(in ?t ["drama" "comedy"])]]]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn (mapv #(into [:db/add] %) rows))
      (let [db   @conn
            info (d/explain {:run? true} query db)]
        (is (= #{[1]} (d/q query rows) (d/q query db)
               ((d/prepare-q db query) []) (:result info)))
        (is (empty? (:late-clauses info)))
        (doseq [filter ['[(not-in ?t ["news"])]
                        '[(and (not-like ?t "n%")
                               (or (like ?t "d%") (like ?t "c%")))]]]
          (let [q (conj (pop query) filter)
                p (d/explain {:run? true} q db)]
            (is (empty? (:late-clauses p)))
            (is (= #{[1]} (:result p) (d/q q rows)))))))))

(deftest partial-tests-still-need-their-guards
  (let [schema {:flag {:db/valueType :db.type/boolean}
                :text {:db/valueType :db.type/string}}
        prefix '[:find ?e :where [?e :flag ?f] [(= ?f true)]
                 [?e :text ?s] [?e :value ?v]]]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn [{:db/id 1 :flag false :text "a" :value 1}
                         {:db/id 2 :flag true :text "b" :value "b"}])
      (let [db @conn
            q  (conj prefix '[(like ?v "b%")])]
        (is (= #{[2]} (d/q q db) ((d/prepare-q db q) [])))
        (doseq [call ['[(like ?s "bad!x")]
                      '[(in ?s "bad")]
                      '[(or (like ?s "a%") (odd? ?s))]]]
          (is (some #{call} (:late-clauses (d/explain {} (conj prefix call)
                                                       db)))))
        (let [q (conj prefix '[(= (/ 1 (- ?e 2)) 1)]
                      '[(in ?s ["absent"])])]
          (is (thrown? ArithmeticException (d/q q db))))))))

(deftest lower-sentinel-covers-leading-nul-bytes
  (let [schema {:v {:db/valueType :db.type/string}
                :k {:db/valueType :db.type/keyword}
                :s {:db/valueType :db.type/symbol}}
        values (mapv #(.repeat "\u0000" (int %)) [1 2 3 496 497 498])]
    (with-open [^Closeable conn (d/create-conn nil schema)]
      (d/transact! conn (mapv #(hash-map :v % :k (keyword %) :s (symbol %))
                              values))
      (doseq [attr (keys schema)]
        (let [fact  (evidence/scan-evidence @conn '?e {:attr attr} 100)
              query [:find '?e :where ['?e attr '?v]]]
          (is (= (count values) (evidence/exact-count fact)
                 (count (d/q query @conn)))))))))

(deftest prefix-scans-cover-all-matching-keys
  (let [values ["" "\u0000" "\u0000\u0000" "a" "a\u0000" "a\u0000\u0000"
                "abc" "b\u0000\u0000" "😀" "😀\u0000" "\uE000\u0000"]
        rows   (mapv #(vector %1 :v %2) (iterate inc 1) values)]
    (doseq [props [{} {:db/valueType :db.type/string}]]
      (with-open [^Closeable conn (d/create-conn nil {:v props})]
        (d/transact! conn (mapv #(into [:db/add] %) rows))
        (let [db @conn]
          (is (= (count rows)
                 (evidence/exact-count
                   (evidence/scan-evidence db '?e {:attr :v} 100))))
          (doseq [clauses
                  ['[[(like ?v "a%")]]
                   '[[(like ?v "\u0000%")]]
                   '[[(like ?v "😀%")]]
                   '[[(like ?v "a%")] [(in ?v ["" "a" "abc"])]]
                   '[[(subs ?v 0 (min 2 (count ?v))) ?p]
                     [(in ?p ["😀" "\uE000\u0000"])]]
                   '[[(subs ?v 0 (min 3 (count ?v))) ?p]
                     [(in ?p ["a\u0000" "b\u0000\u0000"])]]]]
            (let [query (into '[:find ?e :where [?e :v ?v]] clauses)]
              (is (= (d/q query rows) (d/q query db)
                     (:result (d/explain {:run? true} query db)))
                  (pr-str [props clauses])))))))))
