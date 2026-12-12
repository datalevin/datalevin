(ns temporel-bench.queries
  (:require
   [clojure.walk :as walk]
   [datalevin.core :as d]
   [datalevin.rules :as rules]))

(defn- all-windows [run]
  ;; Older releases otherwise discard all but the final position.
  (fn []
    (binding [rules/*keep-temporal-intermediates* true]
      (run))))

(defn- rolling [op width]
  (let [terms (fn [idx raw term]
                (case op
                  squares [[idx :v raw] [(list '* raw raw) term]]
                  lookup  [[(list 'get-some '$ idx :v) ['_ term]]]
                  sums    [[idx :v term]]))
        start '[(rolling ?next ?sum) (rolling ?i ?s)]
        new   (terms '?next '?a '?new)
        old   (terms '?out '?b '?old)]
    (walk/postwalk-replace
      {'rolling op 'width width}
      ['[(rolling ?next ?sum) [(ground 0) ?next] [(ground 0) ?sum]]
       (into start (concat '[[(< ?i width)] [(inc ?i) ?next]]
                           new '[[(+ ?s ?new) ?sum]]))
       (into start (concat '[[(>= ?i width)] [(inc ?i) ?next]
                             [(- ?next width) ?out]]
                           new old
                           '[[(+ ?s ?new) ?total]
                             [(- ?total ?old) ?sum]]))])))

(defn win-sum
  ([db width] (win-sum db width :pattern))
  ([db width mode]
   (let [op      (case mode :pattern 'sums :lookup 'lookup)
         program (rolling op width)
         query   (walk/postwalk-replace
                   {'window op}
                   '[:find ?i ?sum :in $ % ?w
                     :where (window ?i ?sum) [(>= ?i ?w)]])]
     (all-windows #(d/q query db program width)))))

(defn- z-score [v sum squares width]
  (let [mean (/ sum (double width))
        var  (- (/ squares (double width)) (* mean mean))]
    (if (pos? var) (/ (- v mean) (Math/sqrt var)) 0.0)))

(defn win-zscore [db width]
  (let [program (into (rolling 'sums width) (rolling 'squares width))
        query   '[:find ?i ?z :with ?v :in $ % ?w ?score
                  :where [?i :v ?v] [(>= ?i ?w)]
                  (sums ?i ?s) (squares ?i ?sq)
                  [(?score ?v ?s ?sq ?w) ?z]]]
    (all-windows #(d/q query db program width z-score))))

(defn hadamard [db steps]
  (let [program (walk/postwalk-replace
                  {'limit steps}
                  '[[(product ?next ?i ?updated)
                     [(ground 0) ?next] [?i :initial ?updated]]
                    [(product ?next ?i ?updated)
                     (product ?t ?i ?v) [(< ?t limit)] [(inc ?t) ?next]
                     [?i :factor ?m] [(* ?v ?m) ?updated]]])]
    (fn []
      (d/q '[:find ?i ?v :in $ % ?last :where (product ?last ?i ?v)]
           db program steps))))

(defn k-means [db steps]
  (let [program
        (walk/postwalk-replace
          {'limit steps}
          '[[(center ?t ?k ?x ?y)
             [(ground 0) ?t]
             [(ground [[0 25.0 25.0] [1 75.0 75.0]]) [[?k ?x ?y]]]]
            [(distance ?t ?id ?k ?sq)
             (center ?t ?k ?a ?b)
             [?id :x ?x] [?id :y ?y]
             [(- ?x ?a) ?dx] [(- ?y ?b) ?dy]
             [(* ?dx ?dx) ?xx] [(* ?dy ?dy) ?yy] [(+ ?xx ?yy) ?sq]]
            [(means ?t ?k (avg ?x) (avg ?y) :with ?id)
             (distance ?t ?id 0 ?left) (distance ?t ?id 1 ?right)
             [(< ?right ?left) ?second] [(get {true 1 false 0} ?second) ?k]
             [?id :x ?x] [?id :y ?y]]
            [(center ?next ?k ?x ?y)
             (means ?t ?k ?x ?y) [(< ?t limit)] [(inc ?t) ?next]]])]
    (fn []
      (d/q '[:find ?k ?x ?y :in $ % ?last :where (center ?last ?k ?x ?y)]
           db program steps))))
