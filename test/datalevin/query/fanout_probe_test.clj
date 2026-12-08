(ns datalevin.query.fanout-probe-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.query.optimizer.fanout-probe :as probe]
   [datalevin.query.plan :as plan]))

(def ^:private schema
  {:parent/name {:db/valueType :db.type/string}
   :left/parent {:db/valueType :db.type/ref}
   :right/parent {:db/valueType :db.type/ref}})

(def ^:dynamic *database* nil)

(use-fixtures :once
  (fn [run]
    (let [datoms (concat [(d/datom 1 :parent/name "rare")
                          (d/datom 2 :parent/name "ordinary")
                          (d/datom 3 :parent/name "other")]
                         (for [[attr offset] [[:left/parent 100]
                                              [:right/parent 20100]]
                               n (range 20000)
                               :let [i (long n)]]
                           (d/datom (+ (long offset) i) attr
                                    (cond (< i 8000) 1 (< i 9000) 2 :else 3))))
          database
          (d/init-db datoms nil schema {:background-sampling? false})]
      (try (binding [*database*                  database
                     c/magic-cost-hash-join      60.0
                     c/magic-cost-link-retrieval 1.2]
             (run))
           (finally (d/close-db database))))))

(def ^:private nodes
  '{?p {:links [{:type :_ref :attr :left/parent :tgt ?l}
                {:type :_ref :attr :right/parent :tgt ?r}]}})

(defn- base-plans [pred other-key]
  {'[?p] {:steps [(plan/map->InitStep {:attr :parent/name :pred pred
                                       :sample-input-size 1000 :sample []})]}
   '[?l] {:steps [(plan/map->InitStep {:cols '[?l ?p #{:left/supplier ?s}]})]}
   '[?r] {:steps [(plan/map->InitStep
                    {:cols ['?r '?p #{:right/supplier other-key}]})]}})

(deftest price-both-expansions-from-distinct-qualifying-parent-keys
  (let [original (base-plans #(= "rare" %) '?s)
        guarded  (probe/guard-bases *database* nodes original)]
    (is (= {:left/parent 8000 :right/parent 8000}
           (get-in guarded ['[?p] :fanout-count-floors])))
    (is (identical? original (probe/guard-bases
                              (db/with-runtime-opts
                                *database* {:fanout-overlap-probe? false})
                              nodes original)))
    (let [pending (:db-after (d/with *database* [[:db/add 1 :parent/name "new"]]
                                     nil true))]
      (is (identical? original (probe/guard-bases pending nodes original))))
    (doseq [unaffected [(base-plans #(= "missing" %) '?s)
                        (base-plans #(= "ordinary" %) '?s)
                        (base-plans #(= "rare" %) '?another)]]
      (is (identical? unaffected (probe/guard-bases *database* nodes
                                                    unaffected))))))
