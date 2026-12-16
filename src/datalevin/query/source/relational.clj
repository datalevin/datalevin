(ns ^:no-doc datalevin.query.source.relational
  "Optional whole-conjunction delegation with ordinary owned cursor batches."
  (:refer-clojure :exclude [run!])
  (:require
   [datalevin.inline :as inl]
   [clojure.set :as set]
   [datalevin.parser :as parser]
   [datalevin.query.aggregate :as aggregate]
   [datalevin.query.execute :as execute]
   [datalevin.query.source :as source]
   [datalevin.query.source.batch :as batch]
   [datalevin.query.source.contract :as contract]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.diagnostics :as diagnostics]
   [datalevin.query.source.expression :as expression]
   [datalevin.query.source.extrema :as extrema]
   [datalevin.query.source.permissions :as permissions]
   [datalevin.query.source.region :as region]
   [datalevin.query.source.result-window :as window]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.session :as session]
   [datalevin.query.source.value :as value :refer [fail!]]
   [datalevin.spill :as spill])
  (:import
   [datalevin.parser Aggregate Constant FindColl FindRel FindScalar
    FindTuple Pattern Predicate Variable]
   [java.io Closeable]
   [java.util List]
   [java.util.concurrent TimeUnit]))

(defn- ensure! [ok] (when-not ok (fail! :query-source/invalid :planning)))
(defn- retain! [runtime token] (rt/own! runtime #(control/release! token)))

(defn projection [element]
  (cond
    (instance? Variable element) {:kind :variable :variable (:symbol element)}
    (and (instance? Aggregate element)
         (= 1 (count (:args element)))
         (instance? Variable (first (:args element)))
         (#{'count 'count-distinct 'sum 'min 'max}
           (get-in element [:fn :symbol])))
    {:kind :aggregate :operator (keyword (name (get-in element [:fn :symbol])))
     :variable (:symbol (first (:args element)))}))

(defn- local-having? [having elements]
  (or (empty? having)
      (let [aggregates (into #{} (filter #(= :aggregate (:kind %))) elements)]
        (every? (fn [predicate]
                  (and (expression/scalar-functions
                         (get-in predicate [:fn :symbol]))
                       (every? #(or (instance? Constant %)
                                    (contains? aggregates (projection %)))
                               (:args predicate))))
                having))))

(defn- whole-predicates
  "Flatten a completely represented scalar conjunction for SQL. Chained scalar
  comparisons normalize only here; the ordinary scoped compiler is unchanged."
  [root variables types]
  (let [base
        (inc
          (long (reduce max -1 (map (comp :id :clause) (:patterns root)))))
        binary  (into {} (map (juxt :id identity))
                      (region/predicate-clauses root variables))
        clauses (map-indexed
                  (fn [i {:keys [node]}]
                    (if-let [predicate (get binary (+ base (long i)))]
                      [predicate]
                      (let [args    (:args node)
                            operator
                            ({'< :< '<= :<= '> :> '>= :>=}
                              (get-in node [:fn :symbol]))
                            operand (fn [arg]
                                      (cond (instance? Variable arg)
                                            (when (and (variables (:symbol arg))
                                                       (contains?
                                                         types (:symbol arg)))
                                              (if (contains? (:bindings root)
                                                             (:symbol arg))
                                                [:const
                                                 (get-in
                                                   root
                                                   [:bindings (:symbol arg)])]
                                                [:var (:symbol arg)]))
                                            (instance? datalevin.parser.Constant
                                                       arg)
                                            [:const (:value arg)]))
                            terms   (when (and (instance? Predicate node)
                                               operator
                                               (<= 3 (count args) 32))
                                      (mapv operand args))]
                        (when (and (seq terms)
                                   (every? some? terms))
                          (mapv (fn [pair] {:kind :predicate :operator operator
                                            :semantics-version 1
                                            :args (vec pair)})
                                (partition 2 1 terms))))))
                  (:core-clauses root))]
    (when (every? some? clauses) (vec (mapcat identity clauses)))))

(defn- scalar-unions
  "Represent only bounded Boolean filters over already bound fact values.
  Branches cannot introduce facts, functions, negation, or private variables."
  [compiled sites variables types]
  (let [regions   (:regions compiled)
        by-parent (group-by :parent-region sites)
        root      (:root-region compiled)
        visited   (volatile! #{})
        remaining (volatile! 128)]
    (letfn [(union [site ^long depth visible]
              (when (and (<= depth 14)
                         (not (neg? (long (vreset! remaining
                                           (- (long @remaining)
                                              (inc
                                                (count (:branches site))))))))
                         (= :union (:kind site))
                         (<= 1 (count (:branches site))
                             32)
                         (set/subset? (:exports site) visible))
                (let [branches
                      (mapv (fn [id]
                              (let [region   (nth regions id)
                                    visible  (set/intersection
                                               visible (:input-vars region))
                                    predicates
                                    (when (empty? (:patterns region))
                                      (whole-predicates
                                        region visible types))
                                    children (when predicates
                                               (mapv
                                                 #(union % (+ 2 depth) visible)
                                                 (by-parent id)))]
                                (when (and predicates
                                           (every? some? children)
                                           (not
                                             (neg?
                                               (long
                                                 (vreset!
                                                   remaining
                                                   (-
                                                     (long @remaining)
                                                     (count
                                                       predicates)))))))
                                  {:kind :boolean :operator :and
                                   :clauses (into predicates children)})))
                            (:branches site))]
                  (when (every? some? branches)
                    (vswap! visited conj (:path site))
                    {:kind :boolean :operator :or :clauses branches}))))]
      (let [clauses (mapv #(union % 0 variables)
                          (filter #(= :union (:kind %)) (by-parent root)))]
        (when (and (seq clauses)
                   (every? some? clauses))
          {:clauses clauses :sites @visited})))))

(defn- filter-variables [clause]
  (if (= :boolean (:kind clause))
    (into #{} (mapcat filter-variables) (:clauses clause))
    (contract/variables clause)))

(defn absence-clause
  "The :absence clause for a negation site whose body is one fact on an
  entity the root region reads from the same source, or nil."
  [compiled sources root-entity? site]
  (let [child  (get-in compiled [:regions (first (:branches site))])
        [pattern :as patterns]
        (:patterns child)
        source (:source-symbol pattern)]
    (when (and (= 1 (count patterns))
               (empty? (:core-clauses child))
               (true? (:datalevin.query.source/absence-relational?
                        (sources source))))
      (let [{:keys [terms] :as clause} (:clause pattern)
            [entity attribute val]     terms]
        (when (and (= :const (first attribute))
                   (= :var (first entity))
                   (contains? (:exports site) (second entity))
                   (or (= :ignore (first val))
                       (and (= :var (first val))
                            (not (contains? (:exports site) (second val)))))
                   ;; The root must establish the FROM row on this same source.
                   (root-entity? source entity))
          (assoc clause :kind :absence :source-symbol source :terms
                 [entity attribute [:ignore]]))))))

(defn anti-clause
  "The :anti clause for a negation site whose body is facts alone, on
  sources that delegate anti-joins, sharing with the root only variables the
  root's facts bind; or nil. The provider tests that no body row matches the
  shared values, as NOT EXISTS would."
  [compiled sources root-vars site]
  (let [child    (get-in compiled [:regions (first (:branches site))])
        patterns (:patterns child)
        shared   (:exports site)
        body     (into #{} (mapcat #(contract/variables (:clause %))) patterns)
        anti-flag :datalevin.query.source/anti-join-relational?]
    (when (and (= 1 (count (:branches site)))
               (<= 1 (count patterns) 16)
               (empty? (:core-clauses child))
               (not-any? #(= (:region-id child) (:parent-region %))
                         (:sites compiled))
               (seq shared)
               (set/subset? shared root-vars)
               ;; A body variable spelled like a root one is shared.
               (set/subset? (set/intersection body root-vars) shared)
               (every? (fn [{:keys [source-symbol clause]}]
                         (and (true? (get (sources source-symbol) anti-flag))
                              (= :const (first (second (:terms clause))))))
                       patterns))
      {:kind :anti
       :clauses (mapv #(assoc (:clause %) :kind :pattern
                              :source-symbol (:source-symbol %))
                      patterns)})))

(defn- grounds-nil? [region variable]
  (let [[clause :as clauses] (:core-clauses region)
        ground               (:node clause)]
    (when (and (= 1 (count clauses))
               (instance? datalevin.parser.Function
                          ground)
               (= 'ground (get-in ground [:fn :symbol])))
      (let [[arg :as args]   (:args ground)
            binding          (:binding ground)
            [item :as items] (:bindings binding)]
        (and (= 1 (count args))
             (instance? Constant arg)
             (= [nil] (:value arg))
             (instance? datalevin.parser.BindTuple binding)
             (= 1 (count items))
             (= variable (get-in item [:variable :symbol])))))))

(defn- optional-negation [regions by-parent absent source entity attribute]
  (let [[site :as sites] (get by-parent (:region-id absent))]
    (when (and (= 1 (count sites))
               (= :negation (:kind site))
               (= #{(second entity)} (:exports site)))
      (let [body                 (get regions (first (:branches site)))
            [probe :as patterns] (:patterns body)]
        (when (and (= 1 (count patterns))
                   (empty? (:core-clauses body))
                   (empty? (get by-parent (:region-id body)))
                   (= source (:source-symbol probe))
                   (= [entity attribute [:ignore]]
                      (get-in probe [:clause :terms])))
          site)))))

(defn- optional-projection [regions by-parent sources root-vars root-entity?
                            site]
  (let [[left-id right-id] (:branches site)
        left               (nth regions left-id)
        right              (nth regions right-id)
        [present absent]   (if (seq (:patterns left)) [left right] [right left])
        [pattern :as facts]
        (:patterns present)]
    (when (and (= 1 (count facts))
               (empty? (:patterns absent))
               (empty? (:core-clauses present))
               (empty? (by-parent (:region-id present))))
      (let [[entity attribute val] (get-in pattern [:clause :terms])
            [etag e]               entity
            [vtag v]               val
            source                 (:source-symbol pattern)
            descriptor             (sources source)]
        (when (and (= :var etag)
                   (= :var vtag)
                   (not= e v)
                   (= :const (first attribute))
                   (not (contains? root-vars v))
                   (= #{e v} (:exports site))
                   (= #{e} (:required-inputs site)))
          (when (and (root-entity? source entity)
                     (true?
                       (:datalevin.query.source/nullable-projections-relational?
                         descriptor))
                     (= :one (get-in descriptor [:logical-schema :attributes
                                                 (second attribute)
                                                 :cardinality]))
                     (grounds-nil? absent v))
            (when-let [negative (optional-negation regions by-parent absent
                                                   source entity attribute)]
              {:clause (assoc (:clause pattern) :kind :optional :source-symbol
                              source)
               :sites #{(:path site) (:path negative)} :variable v})))))))

(defn- optional-projections
  "Recognize a complete bound fact-or-absence union. Keep every other scoped
  operator in core; a nullable column is never an independent row witness."
  [{:keys [sites regions root-region]} sources root-vars root-entity?]
  (let [candidates (filter #(and (= :union (:kind %))
                                 (= root-region (:parent-region %))
                                 (= 2 (count (:branches %)))) sites)]
    (when (seq candidates)
      (let [by-parent (group-by :parent-region sites)]
        (into [] (keep #(optional-projection regions by-parent sources root-vars
                                             root-entity? %)) candidates)))))

(def ^:private anti-values-flag
  :datalevin.query.source/anti-values-relational?)

(def ^:private values-flag
  :datalevin.query.source/values-relational?)

(defn- relational-request [entries compiled prepared parsed root input elements]
  (let [sources   (into {} (map (juxt :symbol :descriptor)) entries)
        native-extrema
        (:native-extrema prepared)
        sites     (:sites compiled)
        patterns  (mapv #(assoc (:clause %) :source-symbol (:source-symbol %))
                        (:patterns root))
        root-vars (into #{} (mapcat contract/variables) patterns)
        root-entity?
        (when (seq sites)
          (if (next sites)
            (let [entities (into #{}
                                 (map
                                   (fn
                                     [{:keys [source-symbol
                                              terms]}]
                                    [source-symbol (first terms)]))
                                 patterns)]
              (fn [source entity]
                (contains? entities [source entity])))
            (fn [source entity]
              (some #(and (= source (:source-symbol %))
                          (= entity (first (:terms %))))
                    patterns))))
        optional  (optional-projections compiled sources root-vars root-entity?)
        sites     (if (seq optional)
                    (let [consumed (into #{} (mapcat :sites) optional)]
                      (filterv #(not (contains? consumed (:path %))) sites))
                    sites)
        optionals (mapv :clause optional)
        nullable  (into #{} (map :variable) optional)
        ignore-nil
        (:ignore-nil-extrema prepared)
        unions    (filterv #(= :union (:kind %)) sites)
        negatives (filterv #(= :negation (:kind %)) sites)
        absences  (mapv #(or (absence-clause compiled sources root-entity? %)
                             (anti-clause compiled sources root-vars %))
                        negatives)
        ;; Shared values a negated body returned, which no row may match.
        anti-values
        (when-let [{:keys [variables tuples]}
                   (:datalevin.query.source/anti-values input)]
          (when (and (set/subset? (set variables) root-vars)
                     (every? #(true? (get (:descriptor %) anti-values-flag))
                             entries))
            [{:kind :anti-values :variables variables :tuples tuples}]))
        ;; Key values outside which no row joins the rest of the query.
        values
        (when-let [{:keys [variables tuples]}
                   (:datalevin.query.source/semijoin-values input)]
          (when (and (set/subset? (set variables) root-vars)
                     (every? #(true? (get (:descriptor %) values-flag))
                             entries))
            [{:kind :values :variables variables :tuples tuples}]))
        pure-unions?
        (and (seq unions)
             (every? #(= 1 (count (:exports %))) unions)
             (= (count unions) (count (:source-prefilters root)))
             (every?
               #(contains?
                 (:datalevin.query.source/predicate-prefilters
                   (:descriptor %)) :like-any) entries))
        facts     (into patterns optionals)
        variables (into root-vars nullable)
        types
        (reduce (fn [out {:keys [source-symbol terms] :as clause}]
                  (reduce (fn [out [term column]]
                            (if (= :var (first term))
                              (update out (second term)
                                      #(if
                                        (or (nil? %) (= % (:type column)))
                                       (:type column) ::mixed)) out))
                          out (map vector terms
                                   (contract/pattern-columns
                                     (sources source-symbol) clause))))
                {} facts)
        booleans  (when
                    (and
                      (seq unions)
                      (not pure-unions?)
                      (every?
                        #(true?
                           (:datalevin.query.source/boolean-filters-relational?
                             (:descriptor %)))
                        entries))
                    (scalar-unions compiled sites variables types))
        flat?
        (or (and (= 1 (count (:regions compiled)))
                 (empty? sites))
            (and (every? #(= (:region-id root) (:parent-region %))
                         negatives)
                 (every? some? absences)
                 (if booleans
                   (every? #(or (= :negation (:kind %))
                                ((:sites booleans) (:path %))) sites)
                   (and (every? #(= (:region-id root) (:parent-region %))
                                sites)
                        (= (count sites)
                           (+ (count unions) (count negatives)))
                        (or (empty? unions) pure-unions?)))))]
    (when (and flat?
               (every? #(or (not (nullable (:variable %)))
                            (= :variable (:kind %))
                            (and (#{:min :max} (:operator %))
                                 (contains? ignore-nil (:variable %))))
                       elements)
               (every? #(or (instance? Pattern %) (instance? Predicate %)
                            (and (or pure-unions? booleans (seq optional))
                                 (instance? datalevin.parser.Or %))
                            (and (seq absences)
                                 (instance? datalevin.parser.Not %)))
                       (:qwhere parsed))
               (every? variables (concat (map :variable elements)
                                         (map :symbol (:qwith parsed))))
               (not-any? #{::mixed} (vals types))
               ;; A reduction streams a delegated cursor, even over one
               ;; entity, which fact access would otherwise read as well.
               ;; A branch has no fact access to fall back on.
               (or (:reduce? input) (:branch? input) (seq absences)
                   (seq optionals)
                   (some #(= :aggregate (:kind %)) elements)
                   (let [{:keys [source-symbol terms]} (first patterns)]
                     (or (some #(or (not= source-symbol (:source-symbol %))
                                    (not= (first terms) (first (:terms %))))
                               (rest patterns))
                         ;; A projection without the entity can repeat
                         ;; rows: the provider's DISTINCT returns fewer.
                         ;; The driver asks for it before fact access.
                         (let [[kind entity] (first terms)]
                           (and (:distinct? input)
                                (= :var kind)
                                (not-any? #{entity}
                                          (concat
                                            (map :variable elements)
                                            (map :symbol
                                                 (:qwith parsed))))))))
                   (window/specification parsed)))
      ;; Every scalar operator must be represented. A function, ternary
      ;; predicate, scoped body, or unknown operator keeps the core path.
      (when-let [predicates (whole-predicates root variables types)]
        ;; SQL NULL comparisons need separate semantics from local predicates.
        (when-not (and (seq nullable)
                       (some #(some nullable (filter-variables %))
                             (concat predicates (:clauses booleans)
                                     (when pure-unions?
                                       (:source-prefilters root)))))
          (let [predicates (mapv (fn [i predicate] (assoc predicate :id i))
                                (range
                                  (inc
                                    (long (reduce max -1 (map :id patterns))))
                                  Long/MAX_VALUE)
                                (into (into (into (into (into (into
                                                                predicates
                                                                absences)
                                                              anti-values)
                                                        values)
                                                  optionals)
                                            (:clauses booleans))
                                      (when pure-unions?
                                        (:source-prefilters root))))]
            (merge (:request (first (:groups prepared)))
                   (when (seq native-extrema)
                     {:datalevin.query.source/native-extrema native-extrema})
                   (when (seq ignore-nil)
                     {:datalevin.query.source/ignore-nil-extrema ignore-nil})
                   {:mode :relational :semantics-version 1
                    :sources (mapv #(select-keys % [:symbol :descriptor])
                                   entries)
                    :clauses (into patterns predicates)
                    ;; A private anti-join variable may have the name of
                    ;; an input that no outer fact binds.
                    :bindings (select-keys (:bindings input) variables)
                    :find elements :with (mapv :symbol (:qwith parsed))
                    :columns (mapv (fn [i {:keys [kind operator variable]}]
                                     {:variable (symbol
                                                  (str "?relational_result_" i))
                                      :type (if (= kind :variable)
                                              (types variable)
                                                (if (#{:count :count-distinct}
                                                      operator) :long :data))
                                      :nullable? (boolean
                                                   (or (#{:min :max} operator)
                                                       (and (= kind :variable)
                                                            (nullable
                                                              variable))))})
                                   (range) elements)})))))))

(defn independent-input?
  "A single empty binding supplies one independent provider invocation."
  [input]
  (and (empty? (:columns input))
       (= 1 (count (get-in input [:relation :tuples])))))

(defn- request [{:keys [entries compiled prepared]} input]
  (let [parsed (:parsed compiled)
        root   (first (:regions compiled))]
    (when (and (= 1 (count (:groups prepared)))
               ;; Prepared groups contain only external aliases.
               (= (count entries)
                  (count (get-in prepared [:groups 0 :entries])))
               (seq (:patterns root))
               (empty? (:rules compiled))
               (nil? *math-context*)
               (= 1 (.size ^List (get-in input [:relation :tuples])))
               (every? #(contains? (:bindings input) (:variable %))
                       (:columns input)))
      (let [witnesses (window/witnesses parsed)
            elements  (when-not (and (:qreturn-map parsed)
                                     (seq (:qorder parsed)))
                        (mapv projection
                              (parser/find-elements (:qfind parsed))))]
        (when (and elements
                   (every? some? elements)
                   (or (empty? witnesses)
                       (and (instance? FindRel (:qfind parsed))
                            (nil? (:qreturn-map parsed))))
                   (local-having? (:qhaving parsed) elements)
                   (or
                     (empty? (:native-extrema prepared))
                     (and
                       (empty? (:qorder parsed))
                       (nil? (:qlimit parsed))
                       (nil? (:qoffset parsed))
                       (every?
                         #(true?
                            (:datalevin.query.source/native-extrema-relational?
                              (:descriptor %)))
                         entries)))
                   (or (empty? (:ignore-nil-extrema prepared))
                       (set/subset? (:ignore-nil-extrema prepared)
                                    (into #{}
                                          (keep
                                            #(when (#{:min :max} (:operator %))
                                              (:variable %))) elements))))
          ;; Ask for DISTINCT over the complete tuple, including in exact
          ;; windows. Visible columns stay first so order positions still fit.
          (relational-request entries compiled prepared
                              (cond-> parsed witnesses (assoc :qwith nil))
                              root input
                              (cond-> elements
                                witnesses
                                (into (map projection) witnesses))))))))

(defn- named-entries
  "Drop native entries the query never names, such as a database passed in
  but unused, so that they do not keep an external query from delegating."
  [{:keys [entries compiled] :as compilation}]
  (let [patterns (mapcat :patterns (:regions compiled))
        where    (get-in compiled [:parsed :qorig-where])
        named    (into (set (map :source-symbol patterns))
                       (filter symbol?)
                       (flatten (seq where)))]
    (if (or (not-any? :native entries)
            (some (comp nil? :source-symbol) patterns))
      compilation
      (assoc compilation :entries
             (filterv #(or (not (:native %)) (named (:symbol %))) entries)))))

(defn plan!
  "Try a pure, owned relational plan before ordinary acquisition. Declining
  incurs no reads and leaves the existing fact-access compiler untouched."
  [runtime compilation input]
  (let [compilation (named-entries compilation)
        provider    (get-in compilation [:entries 0 :source])]
    (when (or (inl/implements-protocol? source/IRelationalQuerySource provider)
              (inl/implements-protocol? source/IRelationalWindowSource provider))
      (when-let [request (request compilation
                                  (cond-> input
                                    (:delegate-distinct? runtime)
                                    (assoc :distinct? true)))]
        (let [request-token
              (rt/charge-copy! runtime (dissoc request :control))
              _        (retain! runtime request-token)
              parsed   (:parsed input)
              ;; An exact window must apply HAVING before offset and limit.
              window   (when-not (seq (:qhaving parsed))
                         (window/specification
                           (get-in compilation [:compiled :parsed])))
              _
              (when window (retain! runtime (rt/charge-copy! runtime window)))
              bounded  (when
                         (and window
                              (inl/implements-protocol?
                                source/IRelationalWindowSource provider))
                         (rt/invoke runtime :planning
                           #(source/-plan-relational-window
                             provider (assoc request :mode :relational-window
                                             :window window))))
              request  (if bounded (assoc request :mode :relational-window
                                          :window window) request)
              response (or bounded
                           (when (inl/implements-protocol?
                                   source/IRelationalQuerySource provider)
                             (rt/invoke runtime :planning
                                        #(source/-plan-relational
                                          provider request))))]
          (when-not response (control/release! request-token))
          (when response
          (ensure! (and (value/plain-map? response)
                        (= #{:plan :columns} (set (keys response)))
                        (value/plain-map? (:plan response))
                        (vector? (:columns response))
                        (= (:columns request) (:columns response))))
          (let [borrowed (control/reserve! (:control runtime)
                                           {:retained-bytes (value/value-charge
                                                              response)})
                response (try
                           (retain! runtime (rt/charge-copy! runtime response))
                           (value/owned-copy response #(control/check-active!
                                                        (:control runtime)))
                           (finally (control/release! borrowed)))
                ;; A complete delegated plan has no remaining cardinality
                ;; choices. Keep snapshot/schema validation, but tell providers
                ;; not to collect optional statistics for unused alternatives.
                prepared (update (:prepared compilation) :groups
                                 (fn [groups]
                                   (mapv
                                     #(update
                                        %
                                        :request assoc
                                        :datalevin.query.source/estimates?
                                        false)
                                     groups)))
                groups   (session/acquire! runtime prepared)
                group    (first groups)
                _
                (when (seq (get-in compilation [:prepared :native-extrema]))
                  (extrema/prepare! runtime compilation groups))]
            (ensure! (inl/implements-protocol? source/IRelationalQuerySession
                                 (:session group)))
            (when (:diagnostics runtime)
              (diagnostics/sources! runtime
                (mapv (fn [description]
                        (let [descriptor (:descriptor
                                           (first
                                             (filter #(= (:symbol %)
                                                         (:source description))
                                                     (:entries compilation))))]
                          (assoc description :definition-id
                                 (:definition-id descriptor)
                                             :definition-fingerprint
                                 (:definition-fingerprint descriptor)
                                             :scope-id
                                 (get-in descriptor [:scope :id]))))
                      (session/explain! runtime groups)))
              (diagnostics/region! runtime
                {:program-id 0 :region-id 0 :policy :relational-v1
                 :selection :provider
                 :steps [{:source-symbol (get-in compilation
                                                 [:entries 0 :symbol])
                          :alternative-id "relational"
                          :covers (set (map :id (:clauses request)))
                          :access {:kind :relational}
                          :columns (:columns request)}]
                 :operators [] :result-window (when bounded window)}))
            {:group group :response response :request request
             :parsed (cond-> parsed bounded (assoc :qoffset 0))})))))))

(defn- result-query [parsed columns]
  (let [elements  (mapv #(parser/->Variable (:variable %)) columns)
        positions (reduce (fn [m [i v]] (if (contains? m v) m (assoc m v i)))
                          {} (map-indexed vector
                                          (parser/find-vars (:qfind parsed))))
        find      (:qfind parsed)
        find      (if (or (instance? FindRel find) (instance? FindTuple find))
                    (assoc find :elements elements)
                    (assoc find :element (first elements)))]
    (assoc parsed :qfind find :qwith nil :qhaving nil
                  :qorder (when (:qorder parsed)
                            (mapv #(if (symbol? %) (positions %) %)
                                  (:qorder parsed))))))

(defn- shape-result!
  "Process collected rows and charge and detach each public result. Staging
  reservations belong to the caller that collected the rows; shaped!, when
  given, receives the count of rows whose charges were just reserved, so
  the caller can release their staging. Internal rows are retained but
  charge no result quota; with hold!, their reservations go to it rather
  than to the invocation."
  ([runtime query vars collected internal?]
   (shape-result! runtime query vars collected internal? nil nil))
  ([runtime query vars collected internal? hold! shaped!]
   (let [check!  #(control/check-active! (:control runtime))
         raw     ((execute/result-processor query {:check! check!})
                   query {:result-set                 collected
                          :terminal-collected-symbols vars})
         owner   (if internal? runtime (:result-owner runtime runtime))
         keep!   (or hold! #(retain! owner %))
         pending (volatile! 0)
         ;; Rows are charged in chunks. An internal row retains only its
         ;; owned copy; a result row whose copy is the row itself is
         ;; retained once.
         charge! (rt/chunked-charger
                   owner
                   (fn [token]
                     (keep! token)
                     (when shaped! (shaped! @pending))
                     (vreset! pending 0)))
         own!    (fn [row]
                   (check!)
                   (vreset! pending (inc (long @pending)))
                   (if internal?
                     (do (charge! row)
                         (value/owned-copy row check!))
                     (charge! row true)))
         find    (:qfind query)]
     (check!)
     (let [result
           (cond
             (instance? FindScalar find)
             (when (seq collected) (first (own! [raw])))
             (instance? FindTuple find) (when (some? raw) (own! raw))
             (instance? FindColl find) (mapv #(first (own! [%])) raw)
             (set? raw) (into (spill/new-spillable-set
                                nil {:spill-threshold Long/MAX_VALUE})
                              (map own!) raw)
             :else (mapv own! raw))]
       (charge!)
       result))))

(defn finish!
  "Shape already collected relational rows. Aggregated rows use synthetic find
  variables; non-aggregate fragments retain the original find/with projection.
  Internal rows, which feed another result, charge no result quota; hold!
  receives their reservations, and shaped! the counts of rows charged, as
  in shape-result!. The result processor's workspace is held only while it
  runs: per row, a projected row and its set entry, or the state of an
  aggregated group."
  ([runtime parsed columns collected aggregated?]
   (finish! runtime parsed columns collected aggregated? false))
  ([runtime parsed columns collected aggregated? internal?]
   (finish! runtime parsed columns collected aggregated? internal? nil))
  ([runtime parsed columns collected aggregated? internal? hold!]
   (finish! runtime parsed columns collected aggregated? internal? hold!
            nil))
  ([runtime parsed columns collected aggregated? internal? hold! shaped!]
   (let [width   (max (count columns)
                      (count (parser/find-vars (:qfind parsed))))
         scratch (control/reserve!
                   (:control runtime)
                   {:retained-bytes
                    (value/add-charge
                      (+ 8192 (* 512 width))
                      (value/multiply-charge
                        (count collected)
                        (if aggregated?
                          (+ 4096 (* 128 width))
                          (+ 256 (* 32 width)))))})]
     (try
       (let [query (if aggregated? (result-query parsed columns) parsed)
             vars  (if aggregated? (mapv :variable columns)
                       (into (vec (parser/find-vars (:qfind parsed)))
                             (map :symbol)
                             (:qwith parsed)))]
         (shape-result! runtime query vars collected internal? hold!
                        shaped!))
       (finally (control/release! scratch))))))

(defn- consume!
  "Consume an exact relational cursor, enforce batch/result quotas, and use
  the shared result processor for public shapes, maps, and result windows.
  With a reduction, hand each row to it instead and retain no row."
  [runtime {:keys [group response request parsed retain-row? abandon?
                   row-releases]} internal? reduction]
  (let [ctl         (:control runtime)
        check!      #(control/check-active! ctl)
        columns     (:columns response)
        witnesses   (when-not internal? (window/witnesses parsed))
        query       (if witnesses parsed (result-query parsed columns))
        vars        (mapv :variable (if witnesses (:find request) columns))
        keep-group? (when-let [having (seq (:qhaving parsed))]
                      (aggregate/compile-having
                        having (parser/find-elements (:qfind parsed))
                        {:check! check! :prepare-call
                           (partial expression/prepare-call runtime)}))
        descriptor  (get-in request [:sources 0 :descriptor])
        open        (merge (:context group)
                           {:source-symbol (get-in request [:sources 0 :symbol])
                            :region-id 0
                            :scope-id (get-in descriptor [:scope :id])
                            :alternative-id "relational"
                            :definition-fingerprint (:definition-fingerprint
                                                      descriptor)
                            :plan (:plan response) :columns columns})
        alternative {:id "relational" :scope-id (:scope-id open)
                     :properties {:replay :identical :ordering []
                                  :blocking-state :none}}
        trace       (diagnostics/cursor! runtime open false)
        permission  (permissions/reserve-open! (:consumption group) alternative
                                               open)
        close-permission
        (rt/own! runtime #(.close ^Closeable permission))
        primary     (volatile! nil)
        close-cursor
        (volatile! nil)]
    (try
      (let [cursor (rt/invoke runtime :open #(source/-open-relational-cursor
                                              (:session group) open))]
        (ensure! (inl/implements-protocol? source/IQuerySourceCursor cursor))
        (vreset! close-cursor (rt/own! runtime #(source/-close-cursor! cursor)))
        (let [bounded   (window/collector! runtime query)
              collected (when-not bounded (spill/new-spillable-set
                                            nil
                                            {:spill-threshold Long/MAX_VALUE}))
              seen      (volatile! 0)
              abandoned (volatile! false)
              keep!
              (fn [token]
                (let [release (retain! runtime token)]
                  (when row-releases (vswap! row-releases conj release))))
              fetch     {:control ctl
                         :max-rows (get-in request [:limits :batch-rows])
                         :max-bytes (get-in request [:limits :batch-bytes])}]
          (keep! (control/reserve! ctl {:retained-bytes 4096}))
          (loop []
            (let [batch (batch/accept! runtime columns false fetch
                          (rt/invoke runtime :fetch #(source/-next-batch!
                                                      cursor fetch)) identity)]
              (try
                (if (and internal?
                         (nil? bounded)
                         (nil? keep-group?)
                         (not= :relational-window (:mode request)))
                  (let [rows    (:rows batch)
                        scratch (control/reserve!
                                  ctl
                                  {:retained-bytes (+ 64 (* 16 (count rows)))})]
                    (try
                      (let [kept (if retain-row?
                                   (filterv #(do (check!) (retain-row? %)) rows)
                                   rows)]
                        (when (seq kept)
                          (keep! (rt/charge-copy! runtime kept))
                          (keep! (control/reserve!
                                   ctl {:retained-bytes (* 128 (count kept))}))
                          (doseq [row kept]
                            (.cons ^clojure.lang.IPersistentCollection collected
                                   (value/owned-copy row check!)))))
                      (finally (control/release! scratch))))
                  (doseq [row (:rows batch)
                          :while (not (and reduction
                                           (reduced? @(:acc reduction))))]
                    (check!)
                    (when (= :relational-window (:mode request))
                      (let [n (inc (long @seen))]
                        (vreset! seen n)
                        (when (> n (long (get-in request [:window :limit])))
                          (fail! :query-source/invalid :fetch))))
                    (when (and (or (nil? retain-row?) (retain-row? row))
                               (or (nil? keep-group?) (keep-group? row)))
                      (cond
                        reduction ((:step reduction)
                                   (value/owned-copy row check!))
                        bounded ((:add! bounded) row)
                        :else
                        (do (retain! runtime (rt/charge-copy! runtime row))
                            (retain! runtime (control/reserve!
                                               ctl {:retained-bytes 128}))
                            (.cons ^clojure.lang.IPersistentCollection collected
                                   (value/owned-copy row check!)))))))
                (diagnostics/batch! runtime trace (:row-count batch)
                                    (:byte-count batch))
                ;; An empty batch charging no bytes carries no reservation.
                (finally (some-> (:reservation batch) control/release!)))
              (cond
                (and abandon?
                     (not (:exhausted? batch))
                     (abandon? (count collected))) (vreset! abandoned true)
                ;; A reduced reduction stops fetching; close abandons the rest.
                (and reduction (reduced? @(:acc reduction))) nil
                (not (:exhausted? batch)) (recur))))
          (when (:diagnostics runtime)
            (diagnostics/metrics! runtime trace
                                  (rt/invoke runtime :metrics
                                             #(source/-cursor-metrics cursor))))
          (let [collected (if bounded ((:rows bounded)) collected)]
            (when (and internal?
                       (= :relational-window (:mode request))
                       (not= @seen (count collected)))
              ;; Exact final windows have already applied find distinctness.
              ;; Duplicate keys cannot certify that a source domain exhausted.
              (fail! :query-source/invalid :fetch))
            (cond
              reduction (unreduced @(:acc reduction))
              internal? (when-not @abandoned collected)
              :else     (shape-result! runtime query vars collected
                                        false)))))
      (catch Throwable e (vreset! primary e) (throw e))
      (finally
        (try
          (when-let [close @close-cursor] (close))
          (catch Throwable e (if-let [error @primary]
                               (.addSuppressed ^Throwable error e) (throw e)))
          (finally (close-permission)))))))

(defn run!
  "Finish a delegated query through ordinary public result shaping."
  [runtime delegation]
  (consume! runtime delegation false nil))

(defn rows!
  "Borrow validated internal rows until their workspace closes. Intermediate
  key rows consume retained storage, without charging public result quotas.
  An optional :abandon? on an unwindowed speculative read discards its entire
  result and returns nil. Cursor close still runs on the original session."
  [runtime delegation]
  (consume! runtime delegation true nil))

(defn streamable-find?
  "Whether distinct find and :with tuples are distinct result rows: a
  relation or collection without :with outside aggregates, ordering,
  window, HAVING or return maps."
  [parsed]
  (let [find (:qfind parsed)]
    (boolean
      (and (or (instance? FindRel find) (instance? FindColl find))
           (nil? (:qreturn-map parsed))
           (empty? (:qhaving parsed))
           (empty? (:qorder parsed))
           (nil? (:qlimit parsed))
           (contains? #{nil 0} (:qoffset parsed))
           (or (empty? (:qwith parsed))
               (some parser/aggregate? (parser/find-elements find)))))))

(defn stream?
  "Whether a delegated cursor's rows are already the final result rows: the
  provider establishes distinct find and :with tuples and computes groups."
  [{:keys [request parsed]}]
  (and (= :relational (:mode request))
       (streamable-find? parsed)))

(defn reduce!
  "Reduce the rows of a delegated cursor, as stream? admits, batch by batch.
  Only the batch in flight is charged; rows are owned copies handed to rf,
  a collection's as single values. Honors reduced."
  [runtime delegation rf init]
  (let [acc  (volatile! init)
        coll (instance? FindColl (get-in delegation [:parsed :qfind]))]
    (consume! runtime delegation false
              {:acc  acc
               :step (fn [row]
                       (vswap! acc rf (if coll (first row) row)))})))

(defn- scoped-plan!
  [runtime group request parsed negotiate]
  (let [token     (rt/charge-copy! runtime (dissoc request :control))
        retained? (volatile! false)]
    (try
      (when-let [response (rt/invoke runtime :planning negotiate)]
        (let [borrowed (rt/charge-metadata! runtime response :planning)]
          (try
            (ensure! (and (value/plain-map? response)
                          (= #{:plan :columns} (set (keys response)))
                          (value/plain-map? (:plan response))
                          (vector? (:columns response))
                          (= (:columns request) (:columns response))))
            (retain! runtime (rt/charge-copy! runtime response))
            (retain! runtime token)
            (vreset! retained? true)
            {:group group :request request :parsed parsed
             :response (value/owned-copy response #(control/check-active!
                                                    (:control runtime)))}
            (finally (control/release! borrowed)))))
      (finally (when-not @retained? (control/release! token))))))

(defn window-plan!
  "Plan an engine-owned window in an acquired group."
  [runtime group request parsed]
  (let [provider (get-in group [:entries 0 :source])]
    (when (and (inl/implements-protocol? source/IRelationalWindowSource provider)
               (inl/implements-protocol? source/IRelationalQuerySession
                                         (:session group)))
      (scoped-plan! runtime group request parsed
                    #(source/-plan-relational-window provider request)))))

(defn local-plan!
  "Negotiate an exact site-local relation without opening a session or cursor."
  [runtime group provider request parsed]
  (when (inl/implements-protocol? source/IRelationalQuerySource provider)
    (scoped-plan! runtime group request parsed
                  #(source/-plan-relational provider request))))

(defn branch-plan!
  "Negotiate a union branch as one whole relational query, without opening
  a session, for its caller to run on the sessions it acquires: nil unless
  the branch delegates whole without native extrema."
  [runtime compilation input]
  (let [compilation (named-entries compilation)
        provider    (get-in compilation [:entries 0 :source])
        group       (get-in compilation [:prepared :groups 0])]
    (when (and group
               (empty? (get-in compilation [:prepared :native-extrema])))
      (when-let [request (request compilation (assoc input :branch? true))]
        (local-plan! runtime group provider request
                     (get-in compilation [:compiled :parsed]))))))

(defn- valid-stage? [stage request]
  (and (value/plain-map? stage)
       (case (:kind stage)
         :joined (= #{:kind} (set (keys stage)))
         :lookup (and (= #{:kind :source-symbol} (set (keys stage)))
                      (some #(= (:source-symbol stage) (:symbol %))
                            (:sources request)))
         :filtered-join (and (= #{:kind :clause-ids} (set (keys stage)))
                             (vector? (:clause-ids stage))
                             (<= 1 (count (:clause-ids stage)) 48)
                             (every? (set (map :id (:clauses request)))
                                     (:clause-ids stage)))
         false)))

(defn estimator
  "Build an optional estimator for one placement decision. Only time spent on
  estimates consumes the planning allowance, including calls made after the
  driver has run. Source reads share the invocation's normal request limit."
  [runtime planning]
  (let [requests (volatile! (long (:estimate-max-requests planning)))
        nanos    (volatile! (.toNanos TimeUnit/MILLISECONDS
                                      (long (:estimate-budget-ms planning))))
        ctl      (:control runtime)]
    (fn estimate
      ([] {:estimate-max-requests @requests
           :estimate-budget-ms (max 0 (quot (long @nanos) 1000000))})
      ([group plan] (estimate group plan false))
      ([group {:keys [request response]} sample?]
       (let [session    (:session group)
             descriptor (get-in request [:sources 0 :descriptor])
             needed     (if sample? 3 1)
             budget     (quot (long @nanos) 1000000)]
         (when (and response
                    (>= (long @requests) needed)
                    (pos? budget)
                    (if sample?
                      (inl/implements-protocol? source/IRelationalFanoutSession
                                                session)
                      (inl/implements-protocol? source/IRelationalEstimateSession
                                                session)))
           (let [start (System/nanoTime)]
             (vreset! requests (- (long @requests) needed))
             (try
               ;; Skip an optional probe if its scratch space does not fit.
               ;; Once the provider runs, its failures belong to the query.
               (when-let [scratch (try (control/reserve!
                                         ctl {:retained-bytes 1048576})
                                       (catch clojure.lang.ExceptionInfo e
                                         (control/check-active! ctl)
                                         (when-not (= :query-source/limit
                                                      (:error (ex-data e)))
                                           (throw e))))]
                 (try
                   (let [open (merge (:context group)
                                {:source-symbol (get-in request
                                                        [:sources 0 :symbol])
                                 :region-id 0
                                 :scope-id (get-in descriptor [:scope :id])
                                 :definition-fingerprint
                                   (:definition-fingerprint descriptor)
                                 :columns (:columns response)
                                 :plan (:plan response)})
                         hint (rt/invoke runtime :planning
                                #(if sample? (source/-sample-relational
                                               session
                                               (assoc open :budget-ms budget))
                                   (source/-estimate-relational session
                                     (cond-> open
                                       (inl/implements-protocol?
                                         source/IRelationalFanoutSession
                                         session)
                                       (assoc :receiver-work? true)))))
                         finite?
                         #(and (number? %) (Double/isFinite (double %))
                               (not (neg? (compare % 0))))]
                     (control/check-active! ctl)
                     (when hint
                       (if sample?
                         (ensure! (and (vector? hint)
                                       (<= 1 (count hint) 65)
                                       (every? (fn [row]
                                                 (and (vector? row)
                                                      (= 4 (count row))
                                                      (integer? (first row))
                                                      (every? finite?
                                                              (take 3 row))
                                                      (valid-stage?
                                                        (peek row) request)
                                                      (=
                                                        (zero?
                                                          (compare (first row)
                                                                   0))
                                                        (= :joined
                                                           (:kind
                                                             (peek row))))))
                                               hint)
                                       (= (set (range (count hint)))
                                          (set (map first hint)))))
                         (ensure! (and (value/plain-map? hint)
                                       (every? #(contains? hint %)
                                               [:rows :row-bytes :request-ns
                                                :fetch-rows])
                                       (reduce-kv (fn [_ k v]
                                                    (if
                                                      (and
                                                        (#{:rows :row-bytes
                                                           :request-ns
                                                           :fetch-rows
                                                           :source-cost
                                                           :startup-cost
                                                           :join-rows} k)
                                                        (finite? v))
                                                      true (reduced false)))
                                                  true hint)
                                       (= (contains? hint :source-cost)
                                          (contains? hint :join-rows))
                                       (not
                                         (pos?
                                           (compare (get hint :startup-cost 0)
                                                    (get hint :source-cost 0))))
                                       (pos? (compare (:fetch-rows hint) 0))
                                       (pos? (compare (:request-ns hint) 0)))))
                       (value/owned-copy hint)))
                   (finally (control/release! scratch))))
               (finally (vreset! nanos (- (long @nanos)
                                          (- (System/nanoTime) start))))))))))))
