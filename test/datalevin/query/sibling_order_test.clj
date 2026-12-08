(ns datalevin.query.sibling-order-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.core :as d]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.siblings :as siblings]
   [datalevin.query.plan :as plan])
  (:import
   [java.util IdentityHashMap]
   [java.util.concurrent ConcurrentHashMap]))

(deftest point-filter-yield-depends-on-the-access-path
  (let [data   (for [i (range 100)
                     [attr value] [[:right/parent 1]
                                   [:right/score (if (< i 2) 1 0)]]]
                 (d/datom (+ 100 i) attr value))
        schema {:right/parent {:db/valueType :db.type/ref}
                :left/parent  {:db/valueType :db.type/ref}
                :right/score  {:db/valueType :db.type/long}}
        db     (d/init-db data nil schema {:background-sampling? false})]
    (try
      (let [prefix     (plan/map->Plan
                         {:cost 10 :size 2
                          :steps [(plan/map->InitStep
                                    '{:vars [?p] :cols [?p] :out [?p]
                                      :strata [#{?p}]})]})
            left       {:steps [(plan/map->InitStep
                                  '{:attr :left/parent
                                    :cols [?l #{?p :left/parent}]})]}
            right
            {:size 2
             :steps [(plan/map->InitStep
                       '{:attr :right/score :val 1 :vars [?r]
                         :sample [1 2]})
                     (plan/map->MergeScanStep
                       '{:attrs-v [[:right/parent {}]]
                         :cols [?r #{?p :right/parent}] :sample [1 2]})]}
            link       (fn [a target] {:type :_ref :attr a :tgt target})
            add-left   (join/e-plan db prefix 0 '?p (link :left/parent '?l)
                                    '[?p ?l] left 16 16)
            add-right  (join/e-plan db add-left 0 '?p (link :right/parent '?r)
                                    '[?p ?l ?r] right 160 160)
            incumbent  [prefix add-left add-right]
            ratios     (ConcurrentHashMap. {[:_ref :left/parent] 8.0
                                            [:_ref :right/parent] 10.0})
            reconsider (fn [target]
                         (siblings/prefer-filtered-sibling
                           db nil nil {'[?l] left '[?r] target}
                           ratios (IdentityHashMap.) incumbent))
            moved      (reconsider right)]
        (is (= [:right/parent :left/parent]
               (mapv #(get-in % [:steps 0 :attr]) (next moved))))
        ;; The two sampled rows both passed because score=1 selected them.
        ;; Only two of the 100 reverse postings carry that score.
        (is (= 1 (:size (second moved))))
        (is (nil? (reconsider (update-in right [:steps 0] dissoc :val))))
        (is (nil? (reconsider (update-in right [:steps 1 :cols] conj '?l)))))
      (finally (d/close-db db)))))
