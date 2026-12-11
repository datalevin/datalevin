(ns ldbc-snb-bench.bi.loader
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.csv :as csv]
   [ldbc-snb-bench.schema :as snb])
  (:import
   [java.util Date]))

(def domains
  {:place 1 :organization 2 :tagclass 3 :tag 4 :person 5 :forum 6
   :message 7 :knows 8 :member 9 :likes 10 :work 11 :study 12})

(def schema
  (assoc snb/schema
         :message/rootPost {:db/valueType :db.type/ref}
         :message/hasContent {:db/valueType :db.type/boolean}))

(def exports
  [["place" :place [:place/id :place/name :place/type
                    [:place/isPartOf :place]]]
   ["organization" :organization
    [:organization/id :organization/name :organization/type
     [:organization/isLocatedIn :place]]]
   ["tagclass" :tagclass [:tagclass/id :tagclass/name
                         [:tagclass/isSubclassOf :tagclass]]]
   ["tag" :tag [:tag/id :tag/name [:tag/hasType :tagclass]]]
   ["person" :person [:person/id :person/firstName :person/lastName
                      :person/gender :person/creationDate
                      [:person/isLocatedIn :place]]]
   ["interest" :person [[:person/hasInterest :tag]]]
   ["knows" :knows [[:knows/person1 :person] [:knows/person2 :person]
                    :knows/creationDate]]
   ["work" :work [[:workAt/person :person] [:workAt/organization :organization]
                  :workAt/workFrom]]
   ["study" :study [[:studyAt/person :person]
                    [:studyAt/organization :organization] :studyAt/classYear]]
   ["forum" :forum [:forum/id :forum/title :forum/creationDate
                    [:forum/hasModerator :person]]]
   ["member" :member [[:hasMember/forum :forum] [:hasMember/person :person]
                      :hasMember/joinDate]]
   ["forum-tag" :forum [[:forum/hasTag :tag]]]
   ["message" :message [:message/id :message/creationDate
                        [:message/hasCreator :person]
                        [:message/isContainedIn :forum]
                        [:message/rootPost :message]
                        [:message/replyOf :message]
                        [:message/isLocatedIn :place]
                        :message/language :message/length :message/hasContent]]
   ["message-tag" :message [[:message/hasTag :tag]]]
   ["likes" :likes [[:likes/person :person] [:likes/message :message]]]])

(defn eid [domain ^long id]
  (+ (* 16 id) (long (domains domain))))

(defn parse-value [attr domain ^String raw]
  (case (:db/valueType (schema attr))
    :db.type/ref (eid domain (Long/parseLong raw))
    :db.type/long (Long/parseLong raw)
    :db.type/instant (Date. (Long/parseLong raw))
    :db.type/boolean (Boolean/parseBoolean raw)
    :db.type/string raw
    (throw (ex-info "Missing BI attribute type" {:attribute attr}))))

(defn row-datoms [domain columns index row]
  (let [first-column (first columns)
        keyed?       (contains? #{:place :organization :tagclass :tag
                                 :person :forum :message} domain)
        id           (if keyed? (Long/parseLong (first row)) (inc index))
        entity       (eid domain id)
        values       (if (and keyed? (vector? first-column)) (rest row) row)]
    (when-not (= (count values) (count columns))
      (throw (ex-info "Unexpected BI row width" {:domain domain :row index})))
    (keep identity
          (map (fn [field raw]
                 (when-not (str/blank? raw)
                   (let [[attr target] (if (vector? field) field [field nil])]
                     (d/datom entity attr (parse-value attr target raw)))))
               columns values))))

(def resume-attributes
  {"message" :message/id
   "message-tag" :message/hasTag
   "likes" :likes/person})

(defn row-present? [db domain fields index row]
  (when-let [datom (first (row-datoms domain fields index row))]
    (boolean (seq (d/search-datoms db (:e datom) (:a datom) (:v datom))))))

(defn unread-rows [db domain fields rows offset]
  (if (pos? offset)
    (let [[last-loaded & remaining] (drop (dec offset) rows)
          [next-row]                remaining]
      (assert (and last-loaded
                   (row-present? db domain fields (dec offset) last-loaded)
                   (or (nil? next-row)
                       (not (row-present? db domain fields offset next-row))))
              "The input snapshot does not match the committed prefix")
      remaining)
    rows))

(defn load-table [db dir [name domain fields] offset]
  (let [file       (io/file dir (str name ".csv"))
        batch-size (quot (case name
                           "message" 2000
                           "message-tag" 1000
                           "likes" 1000
                           20000)
                         (count fields))
        interval   (max 1 (quot 100000 batch-size))]
    (println "Loading" name "from row" offset)
    (flush)
    (with-open [reader (io/reader file)]
      (let [rows    (unread-rows db domain fields
                                 (csv/read-csv reader :separator \|) offset)
            batches
            (->> rows
                 (map-indexed (fn [index row]
                                (row-datoms domain fields (+ offset index)
                                            row)))
                 (partition-all batch-size))]
        (reduce (fn [current [batch datoms]]
                  (let [loaded (d/fill-db current (mapcat identity datoms))]
                    (when (zero? (mod (inc batch) interval))
                      (println name (+ offset (* batch-size (inc batch)))
                               "rows loaded")
                      (flush))
                    loaded))
                db (map-indexed vector batches))))))

(defn -main [input output & [mode]]
  (let [ready  (io/file output "BI-READY")
        resume (some #(when (= mode (str "--resume-" %)) %)
                     (keys resume-attributes))
        from   (if resume
                 (drop-while #(not= resume (first %)) exports)
                 exports)]
    (assert (.exists (io/file input "ready")) "Incomplete BI snapshot")
    (assert (not (.exists ready)) "BI store is already complete")
    (assert (or (nil? mode) resume) "Unknown snapshot resume table")
    (assert (= (boolean resume) (.exists (io/file output)))
            "An existing store requires an explicit resume table")
    (binding [c/*init-db-size* 98304]
      (let [db (d/empty-db output schema {:background-sampling? false})]
        (try
          (when resume
            (doseq [[table] (rest from)]
              (assert (zero? (d/count-datoms db nil (resume-attributes table)
                                            nil))
                      "Resume requires all subsequent tables to be empty")))
          (reduce (fn [current [table :as spec]]
                    (let [offset (if (= table resume)
                                   (d/count-datoms current nil
                                                   (resume-attributes table)
                                                   nil)
                                   0)]
                      (load-table current input spec offset)))
                  db from)
          (finally (d/close-db db)))))
    (spit ready "2012-11-29\n")))

