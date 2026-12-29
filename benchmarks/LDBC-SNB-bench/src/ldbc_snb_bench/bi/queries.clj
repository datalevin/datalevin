(ns ldbc-snb-bench.bi.queries
  (:require
   [datalevin.core :as d]
   [datalevin.db :as db]
   [datalevin.query.explain :as explain]
   [datalevin.query.plan :as plan]
   [ldbc-snb-bench.bi.dialogue :as dialogue])
  (:import
   [datalevin.db DB]
   [java.time Instant LocalDate ZoneOffset]
   [java.time.format DateTimeFormatter]
   [java.util Date]))

(def ^:dynamic *metrics* nil)
(def ^:dynamic *deadline* 30000)

(defn as-date [^String s]
  (Date/from
    (if (= 10 (.length s))
      (.toInstant (.atStartOfDay (LocalDate/parse s) ZoneOffset/UTC))
      (Instant/parse s))))

(defn select [query db & inputs]
  (let [query (conj query :timeout *deadline*)]
    (if *metrics*
      (let [trace (volatile! {})
            start (System/nanoTime)
            rows  (binding [explain/*explain* trace
                            plan/*start-time* start
                            explain/*intermediate-counts?* true]
                    (apply d/q query db inputs))]
        (vswap! *metrics* conj
                (select-keys @trace [:planning-time :prepare-time
                                     :execution-time :actual-result-size
                                     :plan :late-clauses]))
        rows)
      (apply d/q query db inputs))))

(defn bi3 [db {:keys [country tagClass]}]
  (select '[:find ?id ?title ?created ?person-id (count-distinct ?m)
            :in $ ?country ?class
            :where
            [?c :place/name ?country]
            [?c :place/type "Country"]
            [?city :place/isPartOf ?c]
            [?person :person/isLocatedIn ?city]
            [?person :person/id ?person-id]
            [?forum :forum/hasModerator ?person]
            [?forum :forum/id ?id]
            [?forum :forum/title ?title]
            [?forum :forum/creationDate ?created]
            [?m :message/isContainedIn ?forum]
            [?m :message/hasTag ?tag]
            [?tag :tag/hasType ?tc]
            [?tc :tagclass/name ?class]
            :order-by [4 :desc 0 :asc]
            :limit 20]
          db country tagClass))

(defn bi5 [db {:keys [tag]}]
  (let [messages (select '[:find ?id ?m
                           :in $ ?name
                           :where
                           [?tag :tag/name ?name]
                           [?m :message/hasTag ?tag]
                           [?m :message/hasCreator ?person]
                           [?person :person/id ?id]]
                         db tag)
        mids     (mapv second messages)
        replies  (into {} (select '[:find ?m (count ?reply)
                                   :in $ [?m ...]
                                   :where [?reply :message/replyOf ?m]]
                                 db mids))
        likes    (into {} (select '[:find ?m (count ?like)
                                   :in $ [?m ...]
                                   :where [?like :likes/message ?m]]
                                 db mids))
        totals   (reduce (fn [acc [id m]]
                           (let [[r l n] (get acc id [0 0 0])]
                             (assoc acc id [(+ r (replies m 0))
                                            (+ l (likes m 0))
                                            (inc n)])))
                         {} messages)]
    (->> totals
         (map (fn [[id [r l n]]] [id r l n (+ n (* 2 r) (* 10 l))]))
         (sort-by (juxt (comp - #(nth % 4)) first))
         (take 100)
         vec)))

(defn bi7 [db {:keys [tag]}]
  (select '[:find ?name (count ?comment)
            :in $ ?topic
            :where
            [?tag :tag/name ?topic]
            [?parent :message/hasTag ?tag]
            [?comment :message/replyOf ?parent]
            [?comment :message/hasTag ?related]
            [?related :tag/name ?name]
            (not-join [?comment ?tag] [?comment :message/hasTag ?tag])
            :order-by [1 :desc 0 :asc]
            :limit 100]
          db tag))

(defn bi9 [db {:keys [startDate endDate]}]
  (let [counts (select '[:find ?person (count-distinct ?root) (count ?message)
                         :in $ ?start ?end
                         :where
                         [?root :message/creationDate ?root-date]
                         [(<= ?start ?root-date)]
                         [(<= ?root-date ?end)]
                         [?message :message/rootPost ?root]
                         [?message :message/creationDate ?date]
                         [(<= ?start ?date)]
                         [(<= ?date ?end)]
                         [?root :message/hasCreator ?person]]
                       db (as-date startDate) (as-date endDate))]
    (select '[:find ?id ?first ?last ?threads ?messages
              :in $ [[?person ?threads ?messages]]
              :where
              [?person :person/id ?id]
              [?person :person/firstName ?first]
              [?person :person/lastName ?last]
              :order-by [4 :desc 0 :asc]
              :limit 100]
            db counts)))

(def ^:private country-friendships
  '[:find ?a ?b
    :in $ ?country ?start ?end
    :where
    [?c :place/name ?country]
    [?c :place/type "Country"]
    [?ac :place/isPartOf ?c]
    [?bc :place/isPartOf ?c]
    [?a :person/isLocatedIn ?ac]
    [?b :person/isLocatedIn ?bc]
    [?e :knows/person1 ?a]
    [?e :knows/person2 ?b]
    [?e :knows/creationDate ?date]
    [(<= ?start ?date)]
    [(<= ?date ?end)]
    [(< ?a ?b)]])

(defn bi11 [db {:keys [country startDate endDate]}]
  ;; The loader stores both directions of each friendship.
  (let [edges (list 'q country-friendships '$ country
                    (as-date startDate) (as-date endDate))
        rows  (select (into '[:find (count ?a) :with ?b ?c :in $ :where]
                            [[edges '[[?a ?b]]] [edges '[[?b ?c]]]
                             [edges '[[?a ?c]]]])
                      db)]
    [(or (first rows) [0])]))

(defn- country-residents [db country]
  (select '[:find [?p ...]
            :in $ ?country
            :where
            [?c :place/name ?country]
            [?c :place/type "Country"]
            [?city :place/isPartOf ?c]
            [?p :person/isLocatedIn ?city]]
          db country))

(defn- country-activity [db country opposite pairs]
  (let [both (into #{} (mapcat (fn [[p1 p2]] [[p1 p2] [p2 p1]])) pairs)
        directed
        (fn [clauses]
          (into #{}
                (comp
                  (mapcat
                    (fn [person]
                      (let [other (if (= person '?p1) '?p2 '?p1)
                            where
                            (conj '[[?country :place/name ?name]
                                    [?country :place/type "Country"]
                                    [?city :place/isPartOf ?country]
                                    [?other-country :place/name ?other-name]
                                    [?other-country :place/type "Country"]
                                    [?other-city :place/isPartOf
                                     ?other-country]]
                                  [person :person/isLocatedIn '?city]
                                  [other :person/isLocatedIn '?other-city])
                            query (into (into '[:find ?p1 ?p2
                                                :in $ ?name ?other-name
                                                :where]
                                              where)
                                        clauses)]
                        (select query db country opposite))))
                  (filter both))
                ['?p1 '?p2]))]
    [(directed '[[?r :message/hasCreator ?p1]
                 [?r :message/replyOf ?m]
                 [?m :message/hasCreator ?p2]])
     (directed '[[?l :likes/person ?p1]
                 [?l :likes/message ?m]
                 [?m :message/hasCreator ?p2]])]))

(defn- score-dialogue [pairs replies likes]
  (->> pairs
       (map (fn [[p1 p2 id1 id2 city name]]
              (let [forward [p1 p2]
                    back    [p2 p1]
                    score   (+ (if (replies forward) 4 0)
                               (if (replies back) 1 0)
                               (if (likes forward) 10 0)
                               (if (likes back) 1 0))]
                [id1 id2 name score city])))
       (sort-by (juxt (comp - #(nth % 3)) first second))
       (reduce (fn [acc row]
                 (let [city (peek row)]
                   (if (contains? (:seen acc) city)
                     acc
                     (-> acc
                         (update :seen conj city)
                         (update :rows conj (pop row))))))
               {:seen #{} :rows []})
       :rows
       (take 100)
       vec))

(defn bi14
  "Rank cross-country friendships by directional reply and like activity."
  ([db params] (bi14 db params {}))
  ([db {:keys [country1 country2]} {:keys [scan on-plan]}]
   (let [pairs (select '[:find ?p1 ?p2 ?id1 ?id2 ?city ?name
                         :in $ ?country1 ?country2
                         :where
                         [?c1 :place/name ?country1]
                         [?c1 :place/type "Country"]
                         [?c2 :place/name ?country2]
                         [?c2 :place/type "Country"]
                         [?city :place/isPartOf ?c1]
                         [?city :place/name ?name]
                         [?city2 :place/isPartOf ?c2]
                         [?p1 :person/isLocatedIn ?city]
                         [?p2 :person/isLocatedIn ?city2]
                         [?e :knows/person1 ?p1]
                         [?e :knows/person2 ?p2]
                         [?p1 :person/id ?id1]
                         [?p2 :person/id ?id2]]
                       db country1 country2)]
     (if (seq pairs)
       (let [left (into #{} (map first) pairs)
             right (into #{} (map second) pairs)
             people (into left right)
             decision
             (cond
               scan {:scan scan}
               (and (instance? DB db)
                    (db/standalone-local-kv db))
               (dialogue/choose-plan db
                 (country-residents db country1)
                 (country-residents db country2)
                 people)
               :else {:scan :country})
             _ (when on-plan (on-plan decision))
             [replies likes]
             (case (:scan decision)
               :exact (dialogue/exact-pair-activity db pairs people)
               :country (if (<= (count left) (count right))
                          (country-activity db country1 country2 pairs)
                          (country-activity db country2 country1 pairs)))]
         (score-dialogue pairs replies likes))
       []))))

(defn bi18 [db {:keys [tag]}]
  ;; Only people with the requested interest participate on either side.
  (let [edges (select '[:find ?tag ?person ?id ?friend
                        :in $ ?name
                        :where
                        [?tag :tag/name ?name]
                        [?person :person/hasInterest ?tag]
                        [?person :person/id ?id]
                        [?e :knows/person1 ?person]
                        [?e :knows/person2 ?friend]]
                      db tag)]
    (select '[:find ?id1 ?id2 (count ?friend)
              :in $edges
              :where
              [$edges ?tag ?p1 ?id1 ?friend]
              [$edges ?tag ?p2 ?id2 ?friend]
              [(not= ?p1 ?p2)]
              (not-join [?p1 ?p2] [$edges _ ?p2 _ ?p1])
              :order-by [2 :desc 0 :asc 1 :asc]
              :limit 20]
            edges)))

(defn plus-days [^Date date days]
  (Date. (+ (.getTime date) (* 86400000 (long days)))))

(defn first-window-weight [^Date date ^Date midpoint]
  (if (.before date midpoint) 1 0))

(defn bi2 [db {:keys [date tagClass]}]
  (let [start (as-date date)
        mid   (plus-days start 100)
        end   (plus-days mid 100)
        tags  (select '[:find ?tag ?name
                        :in $ ?class
                        :where
                        [?tc :tagclass/name ?class]
                        [?tag :tag/hasType ?tc]
                        [?tag :tag/name ?name]]
                      db tagClass)
        counts
        (into {}
              (map (fn [[tag total first]] [tag [first (- total first)]]))
              (select '[:find ?tag (count ?m) (sum ?first)
                        :in $ ?class ?start ?mid ?end
                        :where
                        [?tc :tagclass/name ?class]
                        [?tag :tag/hasType ?tc]
                        [?m :message/hasTag ?tag]
                        [?m :message/creationDate ?date]
                        [(<= ?start ?date)]
                        [(< ?date ?end)]
                        [(ldbc-snb-bench.bi.queries/first-window-weight
                           ?date ?mid) ?first]]
                      db tagClass start mid end))]
    (->> tags
         (map (fn [[tag name]]
                (let [[x y] (get counts tag [0 0])]
                  [name x y (abs (- x y))])))
         (sort-by (juxt (comp - peek) first))
         (take 100)
         vec)))

(defn bi8 [db {:keys [tag startDate endDate]}]
  (let [interested
        (select '[:find ?person
                  :in $ ?topic
                  :where
                  [?t :tag/name ?topic]
                  [?person :person/hasInterest ?t]]
                db tag)
        posters
        (select '[:find ?person (count ?m)
                  :in $ ?topic ?start ?end
                  :where
                  [?t :tag/name ?topic]
                  [?m :message/hasTag ?t]
                  [?m :message/creationDate ?d]
                  [(< ?start ?d)]
                  [(< ?d ?end)]
                  [?m :message/hasCreator ?person]]
                db tag (as-date startDate) (as-date endDate))
        scores
        (merge-with + (into {} (map (fn [[p]] [p 100])) interested)
                    (into {} posters))
        friends
        (into {}
              (select '[:find ?p (sum ?score)
                        :with ?f
                        :in $ [?p ...] [[?f ?score]]
                        :where
                        [?e :knows/person1 ?p]
                        [?e :knows/person2 ?f]]
                      db (vec (keys scores)) (mapv vec scores)))
        ids
        (select '[:find ?p ?id
                  :in $ [?p ...]
                  :where [?p :person/id ?id]]
                db (vec (keys scores)))]
    (->> ids
         (map (fn [[p id]] [id (scores p) (friends p 0)]))
         (sort-by (fn [[id score friends]] [(- (+ score friends)) id]))
         (take 100)
         vec)))

(defn topic-day [db topic day limit]
  (let [start  (as-date day)
        counts (into {}
                     (select '[:find ?p (count ?m)
                               :in $ ?topic ?start ?end
                               :where
                               [?t :tag/name ?topic]
                               [?m :message/hasTag ?t]
                               [?m :message/creationDate ?d]
                               [(<= ?start ?d)]
                               [(< ?d ?end)]
                               [?m :message/hasCreator ?p]]
                             db topic start (plus-days start 1)))
        people (vec (keys counts))
        knows  (into {}
                     (select '[:find ?p (count-distinct ?f)
                               :in $ [?p ...] [?f ...]
                               :where
                               [?e :knows/person1 ?p]
                               [?e :knows/person2 ?f]]
                             db people people))]
    (into {} (filter (fn [[p]] (<= (knows p 0) limit))) counts)))

(defn bi16 [db {:keys [tagA dateA tagB dateB maxKnowsLimit]}]
  (let [limit  (parse-long maxKnowsLimit)
        a      (topic-day db tagA dateA limit)
        b      (topic-day db tagB dateB limit)
        people (vec (filter #(contains? b %) (keys a)))]
    (->> (select '[:find ?p ?id
                   :in $ [?p ...]
                   :where [?p :person/id ?id]]
                 db people)
         (map (fn [[p id]] [id (a p) (b p)]))
         (sort-by (fn [[id x y]] [(- (+ x y)) id]))
         (take 20)
         vec)))

(defn separated-by-hours? [^Date early ^Date late hours]
  (< (+ (.getTime early) (* 3600000 (long hours))) (.getTime late)))

(defn bi17 [db {:keys [tag delta]}]
  ;; Apply the time gap to the candidate messages before probing memberships.
  (let [candidates
        (select '[:find ?p1 ?p2 ?p3 ?f1 ?f2 ?target
                  :in $ ?topic ?delta
                  :where
                  [?t :tag/name ?topic]
                  [?start :message/hasTag ?t]
                  [?target :message/hasTag ?t]
                  [?comment :message/hasTag ?t]
                  [?comment :message/replyOf ?target]
                  [?start :message/creationDate ?early]
                  [?target :message/creationDate ?late]
                  [(ldbc-snb-bench.bi.queries/separated-by-hours?
                     ?early ?late ?delta)]
                  [?start :message/hasCreator ?p1]
                  [?comment :message/hasCreator ?p2]
                  [?target :message/hasCreator ?p3]
                  [?start :message/isContainedIn ?f1]
                  [?target :message/isContainedIn ?f2]
                  [(not= ?f1 ?f2)]
                  [(not= ?p2 ?p3)]]
                db tag (parse-long delta))]
    (select '[:find ?id (count-distinct ?target)
              :in $ [[?p1 ?p2 ?p3 ?f1 ?f2 ?target]]
              :where
              [?member2 :hasMember/forum ?f1]
              [?member2 :hasMember/person ?p2]
              [?member3 :hasMember/forum ?f1]
              [?member3 :hasMember/person ?p3]
              (not-join [?p1 ?f2]
                        [?member1 :hasMember/forum ?f2]
                        [?member1 :hasMember/person ?p1])
              [?p1 :person/id ?id]
              :order-by [1 :desc 0 :asc]
              :limit 10]
            db candidates)))

(def queries
  {"2a" bi2 "2b" bi2 "3" bi3 "5" bi5 "7" bi7 "8a" bi8 "8b" bi8 "9" bi9 "11" bi11
   "14a" bi14 "14b" bi14 "16a" bi16 "16b" bi16 "17" bi17 "18" bi18})

(def result-columns
  {"2a" ["tag.name" "countWindow1" "countWindow2" "diff"]
   "2b" ["tag.name" "countWindow1" "countWindow2" "diff"]
   "3" ["forum.id" "forum.title" "forum.creationDate"
        "person.id" "messageCount"]
   "5" ["person.id" "replyCount" "likeCount" "messageCount" "score"]
   "7" ["relatedTag.name" "count"]
   "8a" ["person.id" "score" "friendsScore"]
   "8b" ["person.id" "score" "friendsScore"]
   "9" ["person.id" "person.firstName" "person.lastName"
        "threadCount" "messageCount"]
   "11" ["count"]
   "14a" ["person1.id" "person2.id" "city1.name" "score"]
   "14b" ["person1.id" "person2.id" "city1.name" "score"]
   "16a" ["person.id" "messageCountA" "messageCountB"]
   "16b" ["person.id" "messageCountA" "messageCountB"]
   "17" ["person1.id" "messageCount"]
   "18" ["person1.id" "person2.id" "mutualFriendCount"]})

(defn normalize-value [value]
  (if (instance? Date value)
    (str (.format (-> (DateTimeFormatter/ofPattern "uuuu-MM-dd'T'HH:mm:ss.SSS")
                      (.withZone ZoneOffset/UTC))
                  (.toInstant ^Date value))
         "+00:00")
    value))
