(ns datalevin.storage.domains-test
  (:require
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.dump :as dump]
   [datalevin.storage.domains :refer [attr-index-domains]]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest attribute-domain-names-and-order
  (let [text {:db/fulltext true :db.fulltext/autoDomain true
              :db/embedding true :db.embedding/autoDomain true}
        doc  {:db/valueType :db.type/idoc}
        vecs {:db/valueType :db.type/vec
              :db.vec/domains ["other" "doc_vec" "other"]}]
    (is (= [c/default-domain "doc/text"]
           (attr-index-domains :doc/text text :fulltext)))
    (is (= [c/default-domain "doc_text"]
           (attr-index-domains :doc/text text :embedding)))
    (is (= ["a" "doc/text"]
           (attr-index-domains :doc/text
                               (assoc text :db.fulltext/domains ["a"])
                               :fulltext)))
    (is (= ["a" "doc_text"]
           (attr-index-domains :doc/text
                               (assoc text :db.embedding/domains ["a"])
                               :embedding)))
    (is (= ["other" "doc_vec"] (attr-index-domains :doc/vec vecs :vector)))
    (is (= ["doc/data"] (attr-index-domains :doc/data doc :idoc)))
    (is (= ["shared"] (attr-index-domains
                        :doc/data (assoc doc :db/domain "shared") :idoc)))
    (doseq [kind [:fulltext :embedding :vector :idoc]]
      (is (nil? (attr-index-domains :doc/other {} kind))))))

(deftest auto-domains-keep-their-first-explicit-position
  (let [props {:db/fulltext true
               :db.fulltext/autoDomain true
               :db.fulltext/domains ["a" "doc/text" "b" "doc/text"]
               :db/embedding true
               :db.embedding/autoDomain true
               :db.embedding/domains ["a" "doc_text" "b" "doc_text"]}]
    (is (= ["a" "doc/text" "b"]
           (attr-index-domains :doc/text props :fulltext)))
    (is (= ["a" "doc_text" "b"]
           (attr-index-domains :doc/text props :embedding)))))

(deftest mixed-dump-excludes-only-derived-domains
  (let [schema {:doc/text {:db/fulltext true :db.fulltext/autoDomain true
                           :db/embedding true :db.embedding/autoDomain true}
                :doc/vec  {:db/valueType :db.type/vec
                           :db.vec/domains ["other"]}
                :doc/data {:db/valueType :db.type/idoc :db/domain "shared"}}
        opts   {:vector-domains {"configured" {:dimensions 2}}}
        dbis   ["doc/text/terms" "__embedding__/doc_text/vec-refs"
                "doc_vec/vec-refs" "other/vec-refs" "configured/vec-refs"
                "shared/doc-index" "doc/data/doc-index" "app/terms"]]
    (is (= ["app/terms" "doc/data/doc-index"]
           (#'dump/user-kv-dbis dbis schema opts)))))

(deftest vector-attributes-keep-their-own-index-with-extra-domains
  (let [schema {:doc/vec {:db/valueType :db.type/vec
                          :db.vec/domains ["shared" "shared"]}}
        opts   {:vector-opts {:dimensions 2}}
        value  (float-array [1 0])]
    (with-open [^Closeable conn (d/create-conn nil schema opts)]
      (d/transact! conn [{:db/id 1 :doc/vec value}])
      (doseq [domain ["shared" "doc_vec"]]
        (is (= #{[1]}
               (d/q '[:find ?e
                      :in $ ?v ?opts
                      :where [(vec-neighbors $ ?v ?opts) [[?e _ _]]]]
                    @conn value {:domains [domain] :top 1})))))))
