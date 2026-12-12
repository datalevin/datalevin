(ns pokec-bench.rounds
  "Compare bounded PageRank rules with a client loop over the same graph."
  (:require
   [clojure.walk :as walk]
   [datalevin.core :as d]
   [datalevin.rules :as rules]))

(def ^:private pagerank
  '[[(size (count ?v))
     [?v :person/age _]]
    [(degree ?v (count ?dst))
     [?v :person/friend ?dst]]
    [(rank ?t ?v ?r)
     [?v :person/age _]
     (size ?n)
     [(ground 0) ?t]
     [(/ 1.0 ?n) ?r]]
    [(incoming ?t ?dst (sum ?part) :with ?src)
     (rank ?t ?src ?r)
     [?src :person/friend ?dst]
     (degree ?src ?d)
     [(/ ?r ?d) ?part]]
    [(incoming ?t ?dst (sum ?part) :with ?src)
     (rank ?t ?dst ?r)
     [(ground :zero) ?src]
     [(ground 0.0) ?part]]
    [(dangling ?t (sum ?part) :with ?src)
     (rank ?t ?src ?part)
     (not [?src :person/friend _])]
    [(dangling ?t (sum ?part) :with ?src)
     (rank ?t ?v ?r)
     [(ground :zero) ?src]
     [(ground 0.0) ?part]]
    [(rank ?next ?v ?updated)
     (incoming ?t ?v ?in)
     (dangling ?t ?mass)
     (size ?n)
     [(< ?t bound)]
     [(inc ?t) ?next]
     [(/ ?mass ?n) ?share]
     [(+ ?in ?share) ?total]
     [(* 0.85 ?total) ?weighted]
     [(/ 0.15 ?n) ?base]
     [(+ ?base ?weighted) ?updated]]])

(def ^:dynamic *client-peak* nil)

(defn- client-rank [source limit]
  (let [degree (into {} (d/q '[:find ?v (count ?w)
                             :where [?v :person/friend ?w]] source))
        nodes  (d/q '[:find [?v ...] :where [?v :person/age _]] source)
        n      (count nodes)]
    (loop [t     0
           ranks (zipmap nodes (repeat (/ 1.0 n)))]
      (when *client-peak*
        (vswap! *client-peak* max (+ (count ranks) (count degree) 1)))
      (if (= t limit)
        ranks
        (let [parts (for [[v r] ranks :when (degree v)] [v (/ r (degree v))])
              in    (into {} (d/q '[:find ?w (sum ?p) :with ?v
                                    :in $ [[?v ?p]]
                                    :where [?v :person/friend ?w]]
                                  source parts))
              mass  (reduce + (for [[v r] ranks :when (nil? (degree v))] r))
              score (fn [v]
                      (+ (/ 0.15 n) (* 0.85 (+ (in v 0.0) (/ mass n)))))]
          (recur (inc t)
                 (into {} (map (fn [v] [v (score v)])) (keys ranks))))))))

(defn modes [run client]
  {:full #(binding [rules/*keep-temporal-intermediates* true] (run))
   :live run
   :client client})

(defn rank-cases [source limit]
  (let [program (walk/postwalk-replace {'bound limit} pagerank)]
    (modes (fn []
             (into {} (d/q '[:find ?v ?r :in $ % ?n :where (rank ?n ?v ?r)]
                           source program limit)))
           #(client-rank source limit))))

(defn peak-rows [run]
  ;; The history and a recursive relation may share the same tuple array.
  (let [peak  (volatile! 0)
        watch (fn [_ history rels]
                (let [rows (java.util.IdentityHashMap.)]
                  (doseq [row history] (.put rows row true))
                  (doseq [rel (vals rels)
                          row (:tuples rel)]
                    (.put rows row true))
                  (vswap! peak max (.size rows))))]
    ;; Older releases can run the client loop but lack the round observer.
    (with-bindings {(requiring-resolve 'datalevin.rules.round/*observe-round*)
                    watch
                    #'*client-peak* peak}
      (run))
    (assert (pos? @peak))
    @peak))

(defn close-results? [x y]
  (if (map? x)
    (and (= (set (keys x)) (set (keys y)))
         (every? #(close-results? (x %) (y %)) (keys x)))
    (if (or (zero? x) (zero? y))
      (.equals ^Double x y)
      (< (abs (- x y)) 1.0e-12))))
