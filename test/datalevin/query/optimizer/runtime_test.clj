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
   [datalevin.query.execute.column-join :as join]
   [datalevin.query.optimizer.runtime :as runtime]
   [datalevin.query.optimizer.triangle :as triangle]
   [datalevin.query.parallel :as parallel]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [datalevin.cpp ColumnLookupJoin]
   [datalevin.storage Store]
   [java.io Closeable]))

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
