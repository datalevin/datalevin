(ns datalevin.storage.embedding-commit-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.datom :as datom]
   [datalevin.db :as db]
   [datalevin.embedding :as emb]
   [datalevin.interface :as i]
   [datalevin.storage :as storage]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.lang AutoCloseable]
   [java.util AbstractCollection List]))

(use-fixtures :each db-fixture)

(defn- observed-datoms
  [^List rows traversals]
  (proxy [AbstractCollection clojure.lang.Seqable clojure.lang.IReduceInit] []
    (size [] (.size rows))
    (seq [] (seq rows))
    (iterator []
      (swap! traversals conj :iterator)
      (.iterator rows))
    (reduce [f init]
      (swap! traversals conj :reduce)
      (reduce f init rows))))

(deftest eager-embedding-discovery-shares-the-kv-reduction
  (let [calls    (atom [])
        metadata {:embedding/provider {:kind :test :id :commit-traversal}
                  :embedding/output {:dimensions 2}}
        provider (reify emb/IEmbeddingProvider
                   (embedding [_ items _]
                     (swap! calls conj (mapv :text items))
                     (mapv (fn [_] (float-array [1.0 0.0])) items))
                   (embedding-metadata [_] metadata)
                   (embedding-dimensions [_] 2)
                   (close-provider [_] nil))
        schema   {:text {:db/valueType :db.type/string :db/embedding true}
                  :ordinary {:db/valueType :db.type/string}}
        opts     {:embedding-providers {:default provider}
                  :embedding-opts {:dimensions 2 :embedding-metadata metadata}
                  :background-sampling? false :snapshot-scheduler? false}]
    (with-open [^AutoCloseable conn (d/create-conn nil schema opts)]
      (let [store    (:store @conn)
            index    (storage/embedding-index-by-domain store c/default-domain)
            traversals
            (atom [])
            ordinary (mapv #(datom/datom % :ordinary "ordinary") (range 1 65))]
        (testing "ordinary datoms need only the KV reduction"
          (db/commit-prepared-tx-data! @conn
                                       (observed-datoms ordinary traversals))
          (is (= [:reduce] @traversals))
          (is (empty? @calls)))
        (testing "cancellations never require replaying the original datoms"
          (reset! traversals [])
          (let [discarded (datom/datom 1 :text "discarded")
                rows      (into ordinary [discarded (datom/delete discarded)
                                          (datom/datom 1 :text "kept")])]
            (db/commit-prepared-tx-data! @conn
                                         (observed-datoms rows traversals))
            (is (= [:reduce] @traversals))
            (is (= [["kept"]] @calls))
            (is (= 1 (:size (i/vecs-info index))))))
        (testing "one datom object can represent multiple occurrences"
          (reset! traversals [])
          (reset! calls [])
          (let [addition (datom/datom 2 :text "readded")
                deletion (datom/delete addition)
                rows     [deletion addition deletion addition]]
            (db/commit-prepared-tx-data! @conn
                                         (observed-datoms rows traversals))
            (is (= [:reduce] @traversals))
            (is (= [["readded" "readded"]] @calls))
            (is (= 2 (:size (i/vecs-info index))))))))))
