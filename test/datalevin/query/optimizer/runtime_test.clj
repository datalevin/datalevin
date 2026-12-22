;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns datalevin.query.optimizer.runtime-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.aggregate :as aggregate]
   [datalevin.query.execute.column-join :as join]
   [datalevin.query.execute.group-reduction :as groups]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.grouped-reference :as grouped]
   [datalevin.query.optimizer.plan-build.deferred :as deferred]
   [datalevin.query.optimizer.runtime :as runtime]
   [datalevin.query.optimizer.terminal-probe :as terminal]
   [datalevin.query.optimizer.triangle :as triangle]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.plan :as plan]
   [datalevin.relation :as r]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.cpp ColumnLookupJoin]
   [datalevin.storage Store]
   [java.io Closeable]
   [java.util.concurrent.atomic AtomicBoolean]))

(use-fixtures :each db-fixture)

(deftest bounded-methods-decline-before-arithmetic-overflow
  (is (runtime/fits? Long/MAX_VALUE [1 (dec Long/MAX_VALUE)]))
  (is (not (runtime/fits? Long/MAX_VALUE [1 Long/MAX_VALUE])))
  (is (not (runtime/fits? 10 [-1 11])))
  (let [attrs [:a :b :c]
        props {:a {:db/cardinality :db.cardinality/many}}
        small (zipmap attrs (repeat 256))
        huge  (zipmap attrs (repeat Long/MAX_VALUE))
        pick  #(triangle/choose-access props %1 attrs true %2)]
    (is (= :hash (pick small nil)))
    (is (= :postings (pick small :postings)))
    (doseq [forced [nil :hash :postings]]
      (is (nil? (pick huge forced))))
    (is (not (triangle/fits? huge [[:a :forward] [:b :reverse]])))
    (is (not (triangle/hash-fits? huge [:a :a :a] true)))))

(deftest measured-input-limits
  (let [path {:path [:a :b :c] :limit 10}]
    (is (runtime/column-build? 30 10 path))
    (is (not (runtime/column-build? 29 10 path)))
    (is (not (runtime/column-build? 60 11 path)))
    (is (runtime/numeric-scan? [4 8]))
    (is (not (runtime/numeric-scan? [4 9])))
    (is (runtime/numeric-scan? [Long/MAX_VALUE Long/MAX_VALUE])))
  ;; Admission from raw rows cannot authorize a smaller distinct input.
  (is (runtime/reduce-groups? 10 4.0 12 3))
  (is (not (runtime/reduce-groups? 10 4.0 11 3))))

(defn- version [database]
  (let [lmdb (.-lmdb ^Store (:store database))
        rtx  (i/get-rtx lmdb)]
    (try
      (parallel/snapshot-id rtx)
      (finally (i/return-rtx lmdb rtx)))))

(deftest probing-cannot-restart-on-a-second-build
  (let [schema {:code {:db/valueType :db.type/long}}]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :code 10}])
      (let [before (version @conn)
            calls  (atom [])
            probe  (fn [revision finish]
                     (join/with-hash
                       @conn revision (db/-schema @conn)
                       {:path [:code] :limit 16}
                       (fn [^ColumnLookupJoin table mode]
                         (swap! calls conj [mode (.lookup table 1)])
                         (finish))))]
        (binding [join/*build-sources* #{:ave}]
          (is (nil? (probe before (constantly nil))))
          (is (= [[:ave 10]] @calls))
          (is (thrown? InterruptedException
                       (probe before #(throw (InterruptedException.)))))
          (is (= [[:ave 10] [:ave 10]] @calls)))
        (d/transact! conn [{:db/id 1 :code 20}])
        (reset! calls [])
        (is (nil? (probe before (constantly :stale))))
        (is (empty? @calls))
        (binding [join/*build-sources* #{}]
          (is (= :done (probe (version @conn) (constantly :done))))
          (is (= [[:tuples 20]] @calls)))))))

(deftest column-exchange-retargets-the-posting-guard
  (let [link (plan/map->LinkStep
               '{:cols [?e ?left ?right ?next] :index 1 :posting-guard-index 2
                 :posting-guard :guard :var ?next :attr :edge})
        move #(#'deferred/swap-step-columns % 1 2)
        step (move link)]
    (is (= '?left (get (:cols step) (:index step))))
    (is (= '?right (get (:cols step) (:posting-guard-index step))))
    (is (= link (move step)))
    (is (not (#'deferred/swappable-tail? [{:steps [link]}]
                                         '[?e ?right ?left])))))

(deftest cancellation-after-a-partial-chain-probe
  (with-open [^Closeable conn
              (d/create-conn nil {:parent {:db/valueType :db.type/ref}
                                  :code   {:db/valueType :db.type/long}}
                             {:wal? false})]
    (d/transact! conn [{:db/id 1 :parent 3} {:db/id 2 :parent 3}
                       {:db/id 3 :code 10}])
    (let [before (version @conn)
          calls  (atom [])
          probe  (fn [revision finish]
                   (join/with-hash
                     @conn revision (db/-schema @conn)
                     {:path [:parent :code] :limit 16}
                     (fn [^ColumnLookupJoin table mode]
                       (swap! calls conj [mode (.lookup table 1)])
                       (finish))))]
      (binding [join/*build-sources* #{:ave}
                parallel/*failure* (atom nil)]
        (is (thrown? InterruptedException
                     (probe before #(reset! parallel/*failure* :cancel))))
        (is (= [[:ave 10]] @calls)))
      (d/transact! conn [{:db/id 3 :code 20}])
      (is (nil? (probe before (constantly :stale))))
      (is (= :done (probe (version @conn) (constantly :done))))
      (is (= [[:ave 10] [:ave 20]] @calls)))))

(deftest virtual-producers-publish-only-after-completion
  (let [outer     (r/relation! '{?e 0} [(object-array [1])])
        reads     (atom 0)
        tuples    (proxy [java.util.AbstractList] []
                    (size [] 2048)
                    (get [i]
                      (when (and (= (swap! reads inc) 2)
                                 parallel/*failure*)
                        (reset! parallel/*failure* :cancel))
                      (object-array [1 i])))
        producer  {:rel {:attrs '{?e 0 ?w 1} :tuples tuples}
                   :constants '{?v 2} :distinct? false}
        variables '[?e ?w ?v]
        group     '{:outer-key-vars [?e] :group-vars [?e]
                    :with-vars [?w] :value-var ?v}
        reduce!   #(aggregate/keyed-sum-producers outer [producer] group)
        replay!   #(#'groups/materialize-virtual-producer producer variables)]
    (doseq [attempt [reduce! replay!]]
      (reset! reads 0)
      (binding [parallel/*failure* (atom nil)]
        (is (thrown? InterruptedException (attempt)))
        (is (= 1024 @reads))))
    (is (= 2048 (count (:tuples (replay!)))))
    (is (= [[1 4096]] (mapv vec (:tuples (:relation (reduce!))))))))

(deftest invalid-search-limits
  (doseq [limits [{:positions -1} {:trials 0.1} {:trial 0}]]
    (binding [allowance/*limits* limits]
      (is (thrown? clojure.lang.ExceptionInfo (allowance/account))))))

(deftest concurrent-reservations-and-nested-plans
  (binding [allowance/*limits* {:positions 32 :trials 1}]
    (binding [allowance/*account* (allowance/account true)]
      (let [workers (mapv (fn [kind]
                            (future
                              (binding [allowance/*account* (allowance/account)]
                                (allowance/admit! :positions kind 16))))
                          [:degrees :placement :terminal-walks :hash-probe])]
        (is (= 2 (count (filter deref workers))))
        (is (allowance/admit! :trials :value-trial 1))
        (is (not (allowance/admit! :trials :propagation 1)))
        (let [report (allowance/report)]
          (is (= {:trials 0 :positions 0} (:remaining report)))
          (is (= 3 (:declines report)))
          (is (= 32 (reduce + (keep :positions (vals (:charges report)))))))))))

(deftest terminal-probe-refusal-allows-a-cheaper-walk
  (let [schema {:code   {:db/valueType :db.type/long}
                :parent {:db/valueType :db.type/ref}}]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :code 10}])
      (let [db     @conn
            budget (terminal/query-budget [db])
            root   (plan/map->InitStep '{:attr :code :val 10 :cols [?a]})
            link   (fn [idx in var]
                     (plan/map->LinkStep
                       {:type :_ref :index idx :attr :parent :in in :var var}))
            prefix {:steps [(link 0 '[?a] '?b)] :cost 1 :size 1}
            winner {:steps [(link 1 '[?a ?b] '?c)] :cost 100}
            rival  {:steps [(plan/map->IdentityStep '{:in [?c ?b]})]
                    :cost 110}
            probe  #(terminal/rival-finish db [{:steps [%]} prefix winner]
                                           [winner rival])]
        (binding [allowance/*limits* {:positions 32}
                  terminal/*budget*  budget]
          (binding [allowance/*account* (allowance/account true)]
            (is (nil? (probe root)))
            (is (.get ^AtomicBoolean budget))
            (is (= 32 (get-in (allowance/report) [:remaining :positions])))
            ;; Materialized roots need 24 positions. The walk reads a
            ;; degree and finds no children, spending the one-shot probe.
            (is (nil? (probe (assoc root :result [(object-array [1])]))))
            (is (false? (.get ^AtomicBoolean budget)))
            (let [report (allowance/report)
                  walks  (get-in report [:decisions :terminal-walks])]
              (is (= 8 (get-in report [:remaining :positions])))
              (is (= {:positions 24 :declined 1}
                     (get-in report [:charges :terminal-walks])))
              (is (= 1 (:degree-read walks))))))))))

(deftest grouped-lookup-remains-available-after-a-refused-sample
  (let [plan  {:root-keys 10 :reference-rows 10000 :ref-attr :ref}
        reads (atom [])
        run   #(first (grouped/choose-access
                        plan 5000 (fn [] (swap! reads conj :bounds) nil)
                        (fn [_ n] (swap! reads conj n) [1.0 10.0 nil])))]
    (doseq [[budget expected calls] [[0 :lookup []]
                                     [2 :lookup [:bounds]]
                                     [130 :scan [:bounds 128]]]]
      (reset! reads [])
      (binding [allowance/*limits* {:positions budget}]
        (binding [allowance/*account* (allowance/account true)]
          (is (= expected (:access (run))))
          (is (= calls @reads))
          (is (zero? (long (get-in (allowance/report)
                                   [:remaining :positions])))))))))
