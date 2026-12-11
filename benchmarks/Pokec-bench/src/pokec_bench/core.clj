(ns pokec-bench.core
  (:require
   [clojure.java.io :as io]
   [clojure.string :as str]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.timeout :as timeout]
   [jsonista.core :as json])
  (:import
   [java.nio.charset StandardCharsets]
   [java.security MessageDigest]
   [java.util HexFormat Locale]))

(def schema
  {:person/completion {:db/valueType :db.type/long}
   :person/gender {:db/valueType :db.type/string}
   :person/age {:db/valueType :db.type/long}
   :person/friend {:db/valueType :db.type/ref
                   :db/cardinality :db.cardinality/many}})

(defn- vertex-datoms [line]
  (let [[uid percent gender age] (str/split line #"\t" -1)
        eid (parse-long uid)]
    [(d/datom eid :person/completion (parse-long percent))
     (d/datom eid :person/age (if (empty? age) -1 (parse-long age)))
     (d/datom eid :person/gender gender)]))

(defn- edge-datom [line]
  (let [[start end] (str/split line #"\t" -1)]
    (d/datom (parse-long start) :person/friend (parse-long end))))

(defn- prepare-store [dataset store]
  (let [marker (io/file store "POKEC-READY")]
    (when-not (.isFile marker)
      (when (.exists (io/file store))
        (throw (ex-info "Use a fresh directory for the Pokec store"
                        {:store store})))
      (with-open [vertices (io/reader (io/file dataset "users.tsv"))
                  edges    (io/reader (io/file dataset "friends.tsv"))]
        (d/close-db
          (d/init-db (concat (mapcat vertex-datoms (line-seq vertices))
                             (map edge-datom (line-seq edges)))
                     store schema {:background-sampling? false})))
      (spit marker "ready\n"))))

(def frontier-query
  '[:find [?to ...] :in $ [?from ...]
    :where [?from :person/friend ?to]])

(def neighbors
  '(or-join [?id ?to]
     [?id :person/friend ?to]
     (and [?id :person/friend ?mid] [?mid :person/friend ?to])))

(def adult
  '[[?to :person/age ?age] [(<= 18 ?age)]])

(defn- expansion [depth adult?]
  (let [prefix '[:find ?to :in $ ?id :where]
        clauses (case depth
                  1 '[[?id :person/friend ?to]]
                  2 '[[?id :person/friend ?mid] [?mid :person/friend ?to]])]
    (into (into prefix clauses) (when adult? adult))))

(defn- neighbor-query [find filters]
  (into (into [:find] (concat find '[:in $ ?id :where]))
        (cons neighbors filters)))

(def queries
  (into
    {"single_vertex_read"
     '[:find ?percent ?gender ?age :in $ ?id :where
       [?id :person/completion ?percent] [?id :person/gender ?gender]
       [?id :person/age ?age]]
     "aggregation_group"
     '[:find ?age (count ?eid) :where [?eid :person/age ?age]]
     "aggregation_count"
     '[:find (count ?eid) (count ?age) :where [?eid :person/age ?age]]
     "aggregation_filter"
     '[:find ?age (count ?eid) :where [?eid :person/age ?age] [(<= 18 ?age)]]
     "aggregation_min_max"
     '[:find (min ?eid) (max ?eid) (avg ?eid) :where [?eid :person/age]]
     "neighbours_2_plain" (neighbor-query '[?to] nil)
     "neighbours_2_filter_only" (neighbor-query '[?to] adult)
     "neighbours_2_filter_data" (neighbor-query '[?to] adult)
     "neighbours_2_data_only"
     (neighbor-query '[?to ?age ?percent ?gender]
                     '[[?to :person/age ?age] [?to :person/completion ?percent]
                       [?to :person/gender ?gender]])
     "pattern_cycle"
     '[:find ?id ?to :in $ ?id :where
       [?id :person/friend ?to] [?to :person/friend ?id]]
     "pattern_short"
     '[:find ?to :in $ ?id :where [?id :person/friend ?to] :limit 1]
     "pattern_long"
     '[:find ?to :in $ ?id :where
       [?id :person/friend ?a] [?a :person/friend ?b]
       [?b :person/friend ?c] [?to :person/friend ?c] :limit 1]}
    (for [depth (range 1 3)
          kind ["plain" "filter"]]
      [(str "expansion_" depth "_" kind)
       (expansion depth (and (= kind "filter") (< depth 4)))])))

(def intermediate-hops
  {"expansion_3_plain" 2 "expansion_3_filter" 2
   "expansion_4_plain" 3 "expansion_4_filter" 3})

(defn- deep-expansion [db name id hops]
  (let [frontier (nth (iterate #(d/q frontier-query db %) [id]) hops)
        form '[:find ?to :in $ [?from ...]
               :where [?from :person/friend ?to]]
        form (if (= name "expansion_3_filter") (into form adult) form)]
    (d/q form db frontier)))

(defn- query-rows [db {:keys [name id]}]
  (binding [timeout/*deadline* (timeout/to-deadline 30000)]
    (vec (if-let [hops (intermediate-hops name)]
           (deep-expansion db name (long id) hops)
           (if id (d/q (queries name) db (long id))
               (d/q (queries name) db))))))

(defn- nullable-age [age]
  (when-not (= age -1) age))

(defn- nullable-gender [gender]
  (when-not (empty? gender) gender))

(defn- normalize [name row]
  (case name
    "single_vertex_read" (-> row
                            (update 1 nullable-gender)
                            (update 2 nullable-age))
    "neighbours_2_data_only" (-> row
                                (update 1 nullable-age)
                                (update 3 nullable-gender))
    "aggregation_group" (update row 0 nullable-age)
    "aggregation_min_max" (update row 2 #(String/format Locale/ROOT "%.8f"
                                                       (object-array
                                                         [(double %)])))
    row))

(defn- digest [name rows]
  (let [content (->> rows
                     (map #(json/write-value-as-string (normalize name %)))
                     sort
                     (str/join "\n"))
        sha (MessageDigest/getInstance "SHA-256")]
    (.formatHex (HexFormat/of)
                (.digest sha (.getBytes ^String content
                                        StandardCharsets/UTF_8)))))

(defn- matches? [{:keys [name count allowed] :as case} rows]
  (and (= count (clojure.core/count rows))
       (if allowed
         (every? (set allowed) (map first rows))
         (= (:digest case) (digest name rows)))))

(defn- elapsed [start]
  (- (System/nanoTime) (long start)))

(defn- trial [db case]
  (let [start  (System/nanoTime)
        result (try (query-rows db case) (catch Exception error error))
        nanos  (elapsed start)]
    (if (instance? Exception result)
      {:status (if (some #(= :query/timeout (:type (ex-data %)))
                         (take-while some? (iterate ex-cause result)))
                 "timeout" "error")
       :ns nanos :detail (ex-message result)}
      (let [match? (matches? case result)]
        {:status (if match? "ok" "mismatch")
         :ns nanos
         :detail (when-not match? (vec (take 3 result)))}))))

(defn -main [dataset store]
  (prepare-store dataset store)
  (let [manifest (json/read-value (slurp (io/file dataset "cases.json"))
                                  json/keyword-keys-object-mapper)
        failures (volatile! 0)]
    (with-open [conn (d/get-conn store nil {:background-sampling? false})]
      (binding [q/*cache?* false cache/*cache?* false]
        (doseq [[pass-id indices] (map-indexed vector (:order manifest))
                index indices
                :let [case (nth (:cases manifest) index)
                      result (trial (d/db conn) case)]]
          (when-not (= "ok" (:status result)) (vswap! failures inc))
          (println (json/write-value-as-string
                     (assoc result :pass pass-id :case index
                            :name (:name case))))
          (flush))))
    (shutdown-agents)
    (when (pos? @failures)
      (throw (ex-info "Pokec result validation failed"
                      {:failures @failures})))))
