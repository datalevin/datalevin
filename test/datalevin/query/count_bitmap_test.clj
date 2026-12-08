(ns datalevin.query.count-bitmap-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute :as execute]
   [datalevin.query.optimizer.count-anchor :as anchor]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.count-bitmap :as bitmap]))

(deftest bitmap-count-checks-posting-entity-presence
  (let [schema {:post/owner   {:db/valueType :db.type/ref}
                :post/date    {:db/valueType :db.type/long}
                :owner/rank   {:db/valueType :db.type/long}
                :history/post {:db/valueType :db.type/ref}
                :history/id   {:db/valueType :db.type/long}}
        query  '[:find ?p ?u ?h
                 :where [?p :post/owner ?u] [?p :post/date ?date] [(> ?date 2)]
                 [?u :owner/rank ?rank] [(<= ?rank 9)]
                 [?h :history/post ?p] [?h :history/id _]]
        parsed (cache/parsed-q query)]
    (with-open [^java.lang.AutoCloseable conn
                (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn [{:db/id 1 :owner/rank 4}
                         {:db/id 2 :owner/rank 10}
                         {:db/id 10 :post/owner 1 :post/date 3}
                         {:db/id 11 :post/owner 1 :post/date 4}
                         {:db/id 12 :post/owner 2 :post/date 3}
                         {:db/id 13 :post/owner 3 :post/date 3}
                         {:db/id 14 :post/owner 1 :post/date 2}
                         {:db/id 20 :history/post 10 :history/id 20}
                         {:db/id 21 :history/post 10 :history/id 21}
                         {:db/id 22 :history/post 11 :history/id 22}
                         {:db/id 23 :history/post 12 :history/id 23}
                         {:db/id 24 :history/post 10}
                         {:db/id 25 :history/post 13 :history/id 25}
                         {:db/id 26 :history/post 14 :history/id 26}
                         {:db/id 27 :history/post 15 :history/id 27}])
      (let [database                  @conn
            nodes
            (get-in (execute/plan-context* parsed [database]) [:graph '$])
            nodes                     (scan/update-nodes database nodes)
            required                  '#{?p ?u}
            bases
            (anchor/base-scans database (select-keys nodes required)
                               required)
            {:keys [steps branches]}  (anchor/price-shape
                                       database nodes required bases {} {}
                                       {:anchor '[?p] :keys '{?u ?u}})
            {:keys [schema revision]} (i/schema-snapshot (:store database))
            choice
            {:steps steps :root-index (cols/find-index '?p (:cols (peek steps)))
             :dimension (first branches)
             :attr :history/post :rows (db/-count database
                                                  [nil :history/post nil])
             :postings (schema :history/post) :presence-attr :history/id
             :presence-rows (db/-count database [nil :history/id nil])
             :presence (schema :history/id) :workers 2
             :schema-revision revision}]
        (is (= 3 (bitmap/execute database choice plan/step-execute)
               (execute/count-plan* parsed [database])
               (count (d/q query database))))
        (testing "a stale schema revision declines the bitmap plan"
          (is (nil? (bitmap/execute database (update choice :schema-revision
                                                     inc)
                                    plan/step-execute))))
        (d/transact! conn [[:db/add 1 :owner/rank 11]])
        (is (zero? (bitmap/execute @conn choice plan/step-execute)))))))
