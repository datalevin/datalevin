(ns datalevin.query.reference-membership-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.query.plan.scan :as scan]
   [datalevin.relation :as r]))

(deftest reference-membership-filters-before-emitting-projected-rows
  (let [schema (array-map :row/left {:db/valueType :db.type/string}
                          :row/right {:db/valueType :db.type/string}
                          :row/order {:db/valueType :db.type/ref}
                          :order/status {:db/valueType :db.type/string})
        large  (apply str (repeat 1024 "é"))]
    (with-open [conn (d/create-conn nil schema {:background-sampling? false})]
      (d/transact! conn
        [{:db/id 100 :order/status "F"}
         {:db/id 101 :order/status "O"}
         {:db/id 1 :row/left "z" :row/right "a" :row/order 100}
         {:db/id 2 :row/left "z" :row/right "a" :row/order 101}
         {:db/id 3 :row/left "z" :row/order 100}
         {:db/id 4 :row/left "a" :row/right "z" :row/order 100}
         {:db/id 5 :row/left large :row/right "a" :row/order 100}
         {:db/id 6 :row/left "z" :row/right "a"}])
      (let [database       @conn
            {:keys [schema revision]}
            (i/schema-snapshot (:store database))
            aid            #(get-in schema [% :db/aid])
            access         {:key (b/indexable nil (aid :order/status) "F"
                                              :db.type/string c/g0)
                            :aids (int-array
                                    (map aid [:row/left :row/right :row/order]))
                            :index 0 :revision revision}
            rows           (r/vertical-tuples [6 5 4 3 2 1 1])
            make-predicate #(fn [^objects row]
                             (pos? (compare (aget row 1) (aget row 2))))]
        (binding [c/hash-join-min-input-size 1]
          (is (= [[1 "z" "a" 100] [1 "z" "a" 100] [5 large "a" 100]]
                 (mapv vec (scan/reference-membership database rows access
                                                      make-predicate))))
          (is (nil? (scan/reference-membership
                      database rows (update access :revision inc)
                      make-predicate))))))))
