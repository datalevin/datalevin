(ns datalevin.test.rounds
  "Shared linear regression inputs for rule tests and benchmarks.")

(def regression
  '[[(model ?t ?p)
     [(ground 0) ?t]
     [(ground 0.01) ?p]]
    [(gradient ?t (avg ?g) :with ?id)
     (model ?t ?p)
     [?id :time ?x]
     [?id :mass ?y]
     [(* ?x ?p) ?prediction]
     [(- ?prediction ?y) ?error]
     [(* 2.0 ?error ?x) ?g]]
    [(model ?next ?updated)
     (model ?t ?p)
     (gradient ?t ?g)
     [(< ?t 100)]
     [(inc ?t) ?next]
     [(* 0.001 ?g) ?step]
     [(- ?p ?step) ?updated]]])

(def samples [[5 40] [7 120] [12 180] [16 210] [20 240]])
