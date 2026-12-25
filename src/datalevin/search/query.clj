(ns ^:no-doc datalevin.search.query
  "Parse full-text queries and collect scoring terms and phrase constraints."
  (:require
   [clojure.set :as set]
   [clojure.string :as str]
   [datalevin.util :refer [raise]])
  (:import
   [java.util HashMap]))

(defn- to-tokens
  [query-analyzer s]
  (into []
        (comp (map first) (remove str/blank?))
        (query-analyzer s)))

(defn- alternatives
  [terms]
  (case (count terms)
    0 nil
    1 (first terms)
    (into [:or] terms)))

(def ^:private operators #{:or :and :not})

(defn- parse-vector
  [parse [op & args]]
  (when-not (and (operators op)
                 (seq args))
    (raise "Invalid search query" {:op op}))
  (let [children (into [] (keep parse) args)]
    (when (seq children) (into [op] children))))

(defn parse-query*
  "Parse a phrase-normalized query using exact term matching."
  [query-analyzer query]
  (letfn [(parse [q]
            (cond
              (string? q)  (when-not (str/blank? q)
                             (alternatives (to-tokens query-analyzer q)))
              (vector? q)  (parse-vector parse q)
              (keyword? q) q
              :else        (raise "Invalid search query" {:query q})))]
    (parse query)))

(defn- collect-query-terms
  [acc expr positive?]
  (cond
    (string? expr)
    (let [[required tokens] acc]
      [(if positive? (conj required expr) required) (conj tokens expr)])

    (keyword? expr) acc

    :else
    (let [[op & args] expr]
      (case op
        :not (collect-query-terms acc (first args) (not positive?))
        ;; Scoring needs the union of positive terms. The bitmap evaluator
        ;; handles the distinction between conjunction and disjunction.
        (:and :or)
        (reduce #(collect-query-terms %1 %2 positive?) acc args)))))

(defn required-terms
  "Collect positive scoring terms and preserve token order and multiplicity
  for term frequencies, including negated terms and forbidden phrases."
  [{:keys [query phrases] :as context}]
  (let [[required tokens] (collect-query-terms [#{} []] query true)]
    (assoc context :req required :tokens (reduce into tokens (:fbd phrases)))))

(def default-fuzzy-options
  {:max-edits 1 :transpositions? true :max-expansions 50})

(defn fuzzy-options
  [value]
  (when (and value
             (not (false? value)))
    (when-not (or (true? value) (map? value))
      (raise ":fuzzy must be a boolean or an option map" {:fuzzy value}))
    (when (map? value)
      (let [allowed (set (keys default-fuzzy-options))
            unknown (into [] (sort-by pr-str (remove allowed (keys value))))]
        (when (seq unknown)
          (raise "Unknown fuzzy option keys: " unknown
                 ". Allowed keys: " (vec (keys default-fuzzy-options))
                 {:fuzzy value :unknown-keys unknown
                  :allowed-keys (vec (keys default-fuzzy-options))}))))
    (let [{:keys [max-edits transpositions? max-expansions] :as opts}
          (merge default-fuzzy-options (when (map? value) value))]
      (when-not (and (integer? max-edits)
                     (<= 0 max-edits 2))
        (raise ":max-edits must be an integer between 0 and 2" opts))
      (when-not (boolean? transpositions?)
        (raise ":transpositions? must be a boolean" opts))
      (when-not (and (pos-int? max-expansions)
                     (<= (long max-expansions)
                         100000))
        (raise ":max-expansions must be an integer between 1 and 100000" opts))
      (select-keys opts [:max-edits :transpositions? :max-expansions]))))

(defn expanded?
  [query fuzzy prefix]
  (or (boolean fuzzy)
      (boolean prefix)
      (cond
        (map? query) (or (contains? query :fuzzy) (contains? query :prefix))
        (vector? query) (boolean (some #(expanded? % nil nil) (rest query)))
        :else false)))

(defn- leaf-text
  [query kind]
  (let [value (get query kind)]
    (when-not (string? value)
      (raise "Invalid " kind " search leaf: expected a string value"
             {:query query :leaf kind :value value}))
    value))

(defn parse-groups
  "Parse a phrase-normalized expression. Explicit :term leaves and protected
  phrase tokens remain exact even when query-wide fuzzy defaults are enabled."
  [analyzer query fuzzy prefix]
  (let [defaults (fuzzy-options fuzzy)
        groups   (volatile! (array-map))]
    (when-not (or (nil? prefix) (boolean? prefix))
      (raise ":prefix must be a boolean" {:prefix prefix}))
    (when (and defaults
               prefix)
      (raise "Use explicit leaves to combine fuzzy and prefix matching"
             {:fuzzy fuzzy :prefix prefix}))
    (letfn [(term [mode token opts]
              (let [spec (merge {:mode mode :term token} opts)
                    key  (str "\u0000" (pr-str spec))]
                (vswap! groups assoc key spec)
                key))
            (text [mode value opts]
              (when-not (string? value)
                (raise "Search term must be a string" {:term value}))
              (when-not (str/blank? value)
                (alternatives (mapv #(term mode % opts)
                                    (to-tokens analyzer value)))))
            (parse [q]
              (cond
                (string? q) (text (cond defaults :fuzzy, prefix :prefix,
                                    :else :exact)
                                 q defaults)
                (keyword? q) q
                (map? q)
                (cond
                  (contains? q ::exact-token) (term :exact (::exact-token q)
                                                    nil)
                  (not= 1 (count (select-keys q [:term :fuzzy :prefix])))
                  (raise "Invalid search query" {:map q})
                  (contains? q :term) (text :exact (:term q) nil)
                  (contains? q :prefix) (text :prefix (leaf-text q :prefix) nil)
                  :else (text :fuzzy (leaf-text q :fuzzy)
                              (fuzzy-options
                                (merge defaults (dissoc q :fuzzy)))))
                (vector? q) (parse-vector parse q)
                :else (raise "Invalid search query" {:query q})))]
      (when-let [parsed (parse query)]
        {:query parsed :matching-groups @groups}))))

(defn- phrase-stats-empty
  [query]
  {:query query
   :all #{}
   :possible #{}
   :always #{}})

(defn- merge-phrase-stats
  [children always-op]
  (if-let [child (first children)]
    (loop [children (next children)
           all      (:all child)
           possible (:possible child)
           always   (:always child)]
      (if-let [child (first children)]
        (recur (next children)
               (set/union all (:all child))
               (set/union possible (:possible child))
               (always-op always (:always child)))
        {:all all
         :possible possible
         :always always}))
    {:all #{}
     :possible #{}
     :always #{}}))

(defn- phrase-tokens
  [query-analyzer ^HashMap cache ^String phrase]
  (or (.get cache phrase)
      (let [tokens (to-tokens query-analyzer phrase)]
        (.put cache phrase tokens)
        tokens)))

(defn- analyze-phrase-query
  [query-analyzer ^HashMap phrase-cache pos? query protected?]
  (cond
    (string? query)  (phrase-stats-empty query)
    (keyword? query) (phrase-stats-empty query)
    (map? query)
    (cond
      (:phrase query)
      (let [tokens (phrase-tokens query-analyzer phrase-cache (:phrase query))
            match  #{tokens}
            empty  #{}]
        {:query    (if pos?
                     (into [:and] (if protected?
                                    (map #(hash-map ::exact-token %) tokens)
                                    tokens))
                     :empty)
         :all      match
         :possible (if pos? match empty)
         :always   (if pos? match empty)})

      (:term query)
      (phrase-stats-empty (if protected? query (:term query)))

      (and protected?
           (or (contains? query :fuzzy) (contains? query :prefix)))
      (phrase-stats-empty query)

      :else
      (raise "Invalid search query" {:map query}))

    (vector? query)
    (let [[op & args] query]
      (if (and (seq args)
               (operators op))
        (let [child-pos? (if (= op :not) (not pos?) pos?)
              children   (mapv #(analyze-phrase-query query-analyzer
                                                      phrase-cache
                                                      child-pos?
                                                      % protected?)
                               args)
              rewritten  (vec (cons op (mapv :query children)))]
          (case op
            :not
            (let [stats       (merge-phrase-stats children set/union)
                  first-child (first children)]
              {:query    rewritten
               :all      (:all stats)
               :possible (:possible first-child)
               :always   (:always first-child)})

            :and
            (assoc (merge-phrase-stats children (if pos? set/union
                                                    set/intersection))
                   :query rewritten)

            :or
            (assoc (merge-phrase-stats children (if pos? set/intersection
                                                    set/union))
                   :query rewritten)))
        (raise "Invalid search query" {:op op})))

    :else
    (raise "Invalid search query" {:query query})))

(defn- handle-maps
  [position? phrases analyzer query protected?]
  (let [{:keys [query all possible always]}
        (analyze-phrase-query analyzer (HashMap.) true query protected?)]
    (if (seq all)
      (if (not position?)
        (raise "Phrase search requires :index-position? true" {})
        (let [fbd (set/difference all possible)]
          (when (seq always) (vswap! phrases assoc :req always))
          (when (seq fbd) (vswap! phrases assoc :fbd fbd))
          query))
      query)))

(defn parse-query
  "Normalize phrases before parsing exact or expanded query terms."
  [{:keys [fuzzy prefix] :as context} query-analyzer query position?]
  (let [phrases   (volatile! {})
        expand?   (expanded? query fuzzy prefix)
        prepared  (handle-maps position? phrases query-analyzer query expand?)]
    (if expand?
      (when-let [parsed (parse-groups query-analyzer prepared fuzzy prefix)]
        (merge context parsed {:phrases @phrases}))
      (when-let [q (parse-query* query-analyzer prepared)]
        (assoc context :query q :phrases @phrases)))))
