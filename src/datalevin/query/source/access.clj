;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.access
  "Structural EAV access plans for the shared access abstraction. This bridge
  consumes captured, validated envelopes; it does not negotiate or acquire a
  source, call a provider, sample rows, or install a query execution path."
  (:require
   [datalevin.inline :as inl]
   [clojure.set :as set]
   [datalevin.parser]
   [datalevin.query.access :as access]
   [datalevin.query.access.dependency :as dependency]
   [datalevin.query.plan :as plan]
   [datalevin.query.shape :as shape]
   [datalevin.query.source.contract :as contract :refer [by-variable columns!]]
   [datalevin.query.source.envelope :as envelope]
   [datalevin.query.source.join-cost :as join-cost]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.permissions :as permissions]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :as value
    :refer [ensure! fail! nonnegative-long? unsupported!]]))

(def ^:private kind-rank
  {:entity-lookup 0 :join 0 :value-lookup 1 :attribute-enumeration 2})
(def ^:private search-bound 4096)

(defn- alternative-id? [x] (or (keyword? x) (and (string? x)
                                                 (seq x))))

(def ^:private supplies? dependency/supplies?)

(defn- text-compare
  "Compare Unicode code points, including supplementary characters. Java's
  UTF-16 string ordering is different for some valid identifiers."
  [^String a ^String b check!]
  (loop [i 0
         j 0
         n 0]
    (when (zero? (bit-and n 255)) (check!))
    (cond
      (= i (.length a)) (if (= j (.length b)) 0 -1)
      (= j (.length b)) 1
      :else             (let [x (.codePointAt a i)
                              y (.codePointAt b j)]
                          (if (= x y)
                            (recur (+ i (Character/charCount x))
                                   (+ j (Character/charCount y)) (inc n))
                            (compare x y))))))

(defn- key-tag
  ^long [x]
  (cond (nil? x)    0 (integer? x) 1 (symbol? x) 2 (keyword? x) 3
        (string? x) 4 (vector? x)  5
        :else       (fail! :query-source/invalid :planning)))

(defn compare-keys
  "Compare admitted structural identifiers in canonical Unicode/numeric order."
  ^long [a b check!]
  (let [tag   (key-tag a)
        other (key-tag b)]
    (if (not= tag other) (compare tag other)
        (case tag
          0 0
          1 (compare a b)
          2 (text-compare (str a) (str b) check!)
          3 (let [n (compare-keys (namespace a) (namespace b) check!)]
              (if (zero? n) (text-compare (name a) (name b) check!) n))
          4 (text-compare a b check!)
          5 (loop [i 0]
              (check!)
              (cond (= i (count a)) (if (= i (count b)) 0 -1)
                    (= i (count b)) 1
                    :else (let [c (compare-keys (nth a i) (nth b i) check!)]
                            (if (zero? c) (recur (inc i)) c))))))))

(defn- canonical-key
  [options]
  [(:source-symbol options) (:region-id options)
   (get-in options [:access :anchor-clause])
   (vec (sort (:covers options))) (get-in options [:access :kind])
   (mapv :variable (:requires options)) (:alternative-id options)])

(defn- request-metadata
  [request]
  (select-keys request
               [:source-symbol :region-id :scope-id :clauses :bindings
                :available-inputs :required-vars :demand :max-alternatives
                :datalevin.query.source/region-sources]))

(defn- index-request-clauses!
  "Validate the structural request and return its clauses by ID."
  [request check!]
  (let [{:keys [source-symbol region-id scope-id clauses bindings
                available-inputs required-vars max-alternatives demand]}
        request]
    (ensure! (and (shape/source? source-symbol)
                  (nonnegative-long? region-id)
                  (string? scope-id)
                  (seq scope-id)
                  (integer? max-alternatives)
                  (<= 1 max-alternatives Long/MAX_VALUE)
                  (= {:quality :exact :ordering [] :offset 0 :limit nil}
                     demand))
             :planning)
    (ensure! (and (vector? clauses)
                  (value/plain-map? bindings)
                  (set? required-vars)
                  (every? shape/free-var? (keys bindings))
                  (every? shape/free-var? required-vars))
             :planning)
    (columns! available-inputs check!)
    (reduce (fn [by-id {:keys [id kind terms] :as clause}]
              (check!)
              (ensure! (and (value/plain-map? clause)
                            (nonnegative-long? id)
                            (not (contains? by-id id))
                            (#{:pattern :predicate} kind))
                       :planning)
              (when (= :pattern kind)
                (ensure! (and (= 3 (count terms))
                              (= :const (first (second terms)))
                              (keyword? (second (second terms))))
                         :planning))
              (assoc by-id id clause))
            {} clauses)))

(defn- covered-patterns! [by-id covers prefilters anchor]
  (ensure! (and (set? covers)
                (set? prefilters)
                (contains? covers anchor)
                (= :pattern (:kind (get by-id anchor))))
           :planning)
  (doseq [id prefilters]
    (ensure! (and (not (contains? covers id))
                  (= :predicate (:kind (get by-id id))))
             :planning))
  (reduce (fn [patterns id]
            (case (:kind (get by-id id))
              :pattern (conj patterns id)
              :predicate patterns
              (fail! :query-source/invalid :planning)))
          #{} covers))

(defn- validate-candidate!
  [{:keys [request by-id available bound-vars check!]} alternative]
  (let [{:keys [id covers prefilters requires columns
                properties scope-id completion]}
        alternative

        {:keys [bindings required-vars]} request
        access                           (:access alternative)
        anchor                           (:anchor-clause access)]
    (ensure!
      (and (alternative-id? id)
           (some? (:plan alternative))
           (= (:scope-id request) scope-id)
           (= :all-bindings completion)
           (value/plain-map? access)
           (every? #(or (#{:kind :anchor-clause} %) (qualified-keyword? %))
                   (keys access))
           (contains? kind-rank (:kind access)))
      :planning)
    (ensure! (and (#{:identical :unstable} (:replay properties))
                  (= [] (:ordering properties))
                  (= :none (:blocking-state properties)))
             :planning)
    (let [anchor-clause    (get by-id anchor)
          covered-patterns (covered-patterns! by-id covers prefilters anchor)
          required         (by-variable (columns! requires check!))
          output           (by-variable (columns! columns check!))
          provided         (into (into bound-vars (keys required))
                                 (keys output))
          covered-vars     (into #{}
                                 (mapcat #(contract/variables (get by-id %)))
                                 covers)]
      (doseq [[variable column] required]
        (check!)
        (ensure! (supplies? (get available variable) column) :planning))
      (ensure! (set/subset? (set/intersection required-vars covered-vars)
                            provided)
               :planning)
      (doseq [id    (concat covers prefilters)
              :let  [clause (by-id id)]
              :when (= :predicate (:kind clause))]
        (ensure! (set/subset? (contract/variables clause) provided) :planning))
      (let [position (case (:kind access)
                       :entity-lookup 0
                       :value-lookup  2
                       nil)]
        (when position
          (let [[tag x] (nth (:terms anchor-clause) position)]
            (ensure!
              (or (= :const tag)
                  (and (= :var tag)
                       (or (contains? bindings x)
                           (contains? required x))))
              :planning))))
      covered-patterns)))

(defn- build-candidate!
  [runtime {:keys [request by-id check!]} alternative consumption implementation
   covered-patterns]
  (let [{:keys [source-symbol region-id]}             request
        {:keys [id requires columns access scope-id]} alternative
        ;; These are structural identifiers/columns only. Do not retain provider
        ;; annotations, labels, handles, estimates, or request values in a key.
        options
        {:source-symbol  source-symbol
         :region-id      region-id
         :alternative-id id
         :access         (select-keys access [:kind :anchor-clause])
         :covers         covered-patterns
         :requires       (mapv
                           #(select-keys % [:variable :type :nullable?])
                           requires)
         :columns        (mapv
                           #(select-keys % [:variable :type :nullable?])
                           columns)
         :scope-id       scope-id
         :work-keys      (into #{}
                               (map
                                 (fn [id]
                                   [(or (:source-symbol (by-id id))
                                        source-symbol)
                                    region-id id]))
                               covered-patterns)}
        token
        (rt/charge-metadata!
          runtime options :planning
          (+ 2048 (* 64 (+ (count requires) (count covered-patterns)))))]
    (try
      (let [options       (value/diagnostic-copy options check!)
            options
            (assoc options :canonical-key (canonical-key options)
                   :permission (permissions/planning-permission
                                 consumption alternative)
                   :consumption consumption
                   :capture {:request request :alternative alternative})
            required-vars (into #{} (map :variable) (:requires options))
            output-vars   (mapv :variable (:columns options))
            outputs       (set output-vars)
            expr
            (access/->AccessExpr
              :query-source
              (:work-keys options)
              required-vars
              (set/difference outputs required-vars)
              (set/intersection outputs required-vars)
              output-vars (:source-symbol options))
            path
            (access/->AccessPath
              :query-source implementation (:kind access) [] #{:complete}
              options (access/access-policy :none :execution))
            plan
            (assoc (access/->AccessPlan expr path (access/source-bounds)
                                        (access/access-work) nil)
                   :advisory-estimate (:estimate alternative)
                   ::reservation token)]
        (rt/retain! runtime token)
        plan)
      (catch Throwable e (control/release! token) (throw e)))))

(defn- indexed-candidate!
  [runtime index alternative consumption implementation]
  (let [metadata (rt/charge-metadata! runtime (dissoc alternative :plan)
                                      :planning 2048)]
    (try
      (build-candidate! runtime index alternative consumption implementation
                        (validate-candidate! index alternative))
      (finally (control/release! metadata)))))

(defn- request-index! [runtime request]
  (let [ctl    (:control runtime)
        check! #(control/check-active! ctl)
        by-id  (index-request-clauses! request check!)]
    {:request request :check! check! :by-id by-id
     :available (by-variable (:available-inputs request))
     :bound-vars (set (keys (:bindings request)))}))

(defn candidate!
  "Build one access plan from a captured request and alternative."
  [runtime request alternative consumption implementation]
  (ensure! (inl/implements-protocol? access/IAccessMethod implementation)
           :planning)
  (indexed-candidate! runtime (request-index! runtime request)
                      alternative consumption implementation))

(defn release-discarded!
  "Release the bridge reservation after whole-query selection has discarded
  a captured candidate. Envelope ownership is released separately."
  [plan]
  (control/release! (::reservation plan)))

(defn- candidate-batch! [implementation build alternatives]
  (ensure! (inl/implements-protocol? access/IAccessMethod implementation)
           :planning)
  (reduce (fn [plans alternative]
            (try
              (conj plans (build alternative))
              (catch Throwable e
                (run! release-discarded! plans)
                (throw e))))
          [] alternatives))

(defn indexed-candidates!
  "Validate raw alternatives against an indexed request."
  [runtime index alternatives consumption implementation]
  (candidate-batch! implementation
                    #(indexed-candidate! runtime index % consumption
                                         implementation)
                    alternatives))

(defn captured-candidates!
  "Build plans from the response already admitted against this request index."
  [runtime index response consumption implementation]
  (let [alternatives (envelope/indexed-alternatives runtime index response)
        by-id        (:by-id index)]
    (candidate-batch!
      implementation
      (fn [{:keys [covers] :as alternative}]
        ;; The anchor is always a covered pattern. Only multi-clause covers
        ;; can contain a predicate that should be omitted from the work keys.
        (let [covers   (with-meta covers nil)
              patterns (if (= 1 (count covers)) covers
                         (reduce (fn [ids id]
                                   (if (= :predicate (:kind (by-id id)))
                                     (disj ids id) ids))
                                 covers covers))]
          (build-candidate! runtime index alternative consumption implementation
                            patterns)))
      alternatives)))

(defn candidates!
  "Validate a raw request once when building its alternatives."
  [runtime request alternatives consumption implementation]
  (if (seq alternatives)
    (indexed-candidates! runtime (request-index! runtime request) alternatives
                         consumption implementation)
    []))

(defn- options [plan] (get-in plan [:path :options]))

(defn- work-keys [plan] (:covers (:expr plan)))

(defn- first-work-key
  [plan]
  (reduce
    (fn [best key]
      (if (neg? (compare-keys key best (constantly nil))) key best))
    (:work-keys (options plan))))

(defn- fresh-rows
  "Return a usable advisory row count, including zero. Staleness never proves
  emptiness."
  [plan ^long now ^long max-age]
  (let [estimate                                   (:advisory-estimate plan)
        {:keys [kind observed-at-ms valid-for-ms]} (:provenance estimate)]
    (when (and (#{:low :medium :high} (:confidence estimate))
               (#{:exact :statistics :heuristic} kind)
               (integer? observed-at-ms)
               (<= 0 observed-at-ms now))
      (let [age  (- now (long observed-at-ms))
            rows (get estimate (if (seq (:requires (options plan)))
                                 :rows-per-binding :rows))]
        (when (and (number? rows)
                   (not (neg? (compare rows 0)))
                   (<= age max-age)
                   (or (nil? valid-for-ms) (< age (long valid-for-ms))))
          rows)))))

(defn- cardinality-key [plan now max-age]
  (if-some [rows (fresh-rows plan now max-age)] [0 rows] [1 0]))

(defn- elapsed-cost
  [plan tuples limits now max-age]
  (when (some? (fresh-rows plan now max-age))
    (let [o     (options plan)
          batch (min (long (:binding-rows limits))
                     (long (get-in o [:capture :alternative :constraints
                                      :max-binding-rows]
                                   (:binding-rows limits))))]
      (join-cost/access-time (:advisory-estimate plan) tuples batch
                             (seq (:requires o))))))

(defn repeatable-estimate
  "Borrow fresh advisory quantities for a repeatable, stable branch access.
  This does not grant an open or infer completeness from a row estimate."
  [runtime plan planning]
  (let [o (options plan)
        alternative
        (get-in o [:capture :alternative])
        p (permissions/planning-permission (:consumption o) alternative)]
    (when (and (= :many (:opens p))
               (= :identical (get-in alternative [:properties :replay])))
      (when-some [rows (fresh-rows plan (System/currentTimeMillis)
                                   (get planning :estimate-max-age-ms 300000))]
        (let [limit (long (:binding-rows (control/limits (:control runtime))))]
          {:rows rows :estimate (:advisory-estimate plan)
           :dependent? (boolean (seq (:requires o)))
           :batch (min limit
                       (long (get-in alternative
                                     [:constraints :max-binding-rows]
                                     limit)))})))))

(defn price-schedule
  "Price a previously validated schedule without provider callbacks or rows."
  [runtime schedule planning]
  (let [now     (System/currentTimeMillis)
        max-age (get planning :estimate-max-age-ms 300000)
        choices
        (mapv
          (fn [{:keys [kind value] :as choice}]
            (let [o (if (= :access kind) (options value) value)]
              (assoc choice :requires (:requires o) :columns (:columns o))))
          (:operators schedule))]
    (join-cost/price
      choices (:input-columns schedule)
      #(fresh-rows % now max-age)
      (when (not= :cardinality (:cost-model planning))
        {:access-cost
         #(elapsed-cost %1 %2 (control/limits (:control runtime)) now max-age)
         :local-row-ns    (get planning :local-row-ns 1000)
         :local-column-ns (get planning :local-column-ns 250)}))))

(defrecord ^:private CoreOperator [owner region-id id requires columns after
                                   step])

(defn core-operator!
  "Capture the typed interface of a shared step or tuple-layout factory. Only
  its explicit input/output variables enter the dependency graph; hidden
  native, rule or union body bindings stay private. after contains local work
  IDs that must finish before this step (for example a residual's boundary).
  This function neither samples nor executes the supplied step."
  [runtime region-id id requires columns after step]
  (let [ctl    (:control runtime)
        check! #(control/check-active! ctl)
        token  (rt/charge-metadata!
                 runtime [region-id id requires columns after] :planning)]
    (try
      (ensure! (and (nonnegative-long? region-id)
                    (nonnegative-long? id)
                    (set? after)
                    (or (inl/implements-protocol? plan/IStep step)
                        (inl/implements-protocol? plan/IStepFactory step)))
               :planning)
      (columns! requires check!)
      (columns! columns check!)
      (ensure! (and (= (set (map :variable requires)) (:in step))
                    (= (mapv :variable columns) (:cols step)))
               :planning)
      (let [clean    #(mapv
                        (fn [column]
                          (select-keys column [:variable :type :nullable?]))
                        %)
            captured (value/diagnostic-copy
                       [(clean requires) (clean columns) after] check!)
            operator
            (->CoreOperator
              {:control ctl :query-id (:query-id runtime)} region-id id
              (nth captured 0) (nth captured 1) (nth captured 2) step)]
        (rt/retain! runtime token)
        operator)
      (catch Throwable e (control/release! token) (throw e)))))

(defn- core-operator?
  [runtime region-id operator]
  (and (instance? CoreOperator operator)
       (= region-id (:region-id operator))
       (identical? (:control runtime) (get-in operator [:owner :control]))
       (= (:query-id runtime) (get-in operator [:owner :query-id]))))

(defn available-inputs!
  "Derive potential request exports from captured local pattern schemas and
  existing shared operators. These are possible supplies, never actual seeds.
  The dependency scheduler must still prove their ordering. Only variables
  visible in this region can enter a provider request."
  [runtime region input-columns operators]
  (let [ctl       (:control runtime)
        check!    #(control/check-active! ctl)
        owner     (:owner region)
        token     (rt/charge-metadata! runtime input-columns :planning)
        workspace (volatile! nil)]
    (try
      (ensure! (and (identical? ctl (:control owner))
                    (= (:query-id runtime) (:query-id owner))
                    (not @(:closed? owner))
                    (vector? operators)
                    (every? #(core-operator? runtime (:region-id region) %)
                            operators))
               :planning)
      (columns! input-columns check!)
      (ensure! (set/subset? (set (map :variable input-columns))
                            (:input-vars region))
               :planning)
      (vreset! workspace
               (control/reserve!
                 ctl
                 {:retained-bytes
                  (value/add-charge
                    1024
                    (value/multiply-charge
                      512
                      (reduce
                        (fn [^long n item] (+ n (count (:columns item))))
                        (+ (count input-columns) (count operators))
                        (concat (:patterns region) operators))))}))
      ;; Mapped facts are optimistic potential producers in this necessary
      ;; preflight. They do not become execution seeds. Even with all of those
      ;; variables, an unseeded local dependency cannot be repaired by a
      ;; provider
      ;; response, so reject it before acquiring any provider session. This is
      ;; only a variable-availability proof: private outputs need not share a
      ;; type or be exported. The typed scheduler checks actual interfaces.
      (loop [known   (into (set (map :variable input-columns))
                           (mapcat #(map :variable (:columns %)))
                           (:patterns region))
             pending operators]
        (check!)
        (when (seq pending)
          (if-let [operator (some
                              (fn [operator]
                                (check!)
                                (when (every?
                                        #(contains? known (:variable %))
                                        (:requires operator))
                                  operator))
                              pending)]
            (recur (into known (map :variable (:columns operator)))
                   (filterv #(not= (:id operator) (:id %)) pending))
            (unsupported!))))
      (let [possible     (concat input-columns
                                 (mapcat :columns
                                         (:patterns region))
                                 (mapcat :columns operators))
            known
            (reduce
              (fn [known column]
                (check!)
                (if (contains? (:available-vars region) (:variable column))
                  (or (dependency/extend-columns
                        known
                        [(select-keys column [:variable :type :nullable?])])
                      (unsupported!))
                  known))
              {} possible)
            columns
            (->> (vals known)
                 (sort #(compare-keys (:variable %1) (:variable %2) check!))
                 vec)
            output-token (rt/charge-copy! runtime columns)]
        (try
          (let [output (value/diagnostic-copy columns check!)]
            (rt/retain! runtime output-token)
            output)
          (catch Throwable e (control/release! output-token) (throw e))))
      (finally
        (control/release! token)
        (when-let [token @workspace] (control/release! token))))))

(defn- key-seeded-choices
  "Recover an unpriced flat-union comparison with one small constant lookup.
  Use only captured caller keys; the scheduler still validates all work,
  dependencies, types and permissions before selecting an executable plan."
  [choices region-id planning count-key]
  (if-not (and (zero? (long region-id))
               (:seed-unpriced-unions? planning))
    choices
    (let [union-keys
          (into #{}
                (mapcat #(map :variable
                              (get-in % [:value :step :conditional-union
                                         :columns])))
                (filter #(get-in % [:value :union-estimate]) choices))
          seed
          (when (seq union-keys)
            (first
              (filter
                (fn [choice]
                  (and (= :access (:kind choice))
                       (not (:unavailable? choice))
                       (empty? (:requires choice))
                       (= :value-lookup
                          (get-in choice [:value :path :options :capture
                                          :alternative :access :kind]))
                       (some #(contains? union-keys (:variable %))
                             (:columns choice))
                       (let [[unknown rows] (count-key (:value choice))]
                         (and (zero? (long unknown))
                              (<= 0 rows 8)))))
                choices)))]
      (if seed
        (into [seed] (remove #(identical? seed %) choices))
        choices))))

(defn- schedule-region! [runtime region-id input-columns requests plans
                         operators planning indexes]
   (let [started      (System/nanoTime)
         now          (System/currentTimeMillis)
         count-key    #(cardinality-key
                         % now (get planning :estimate-max-age-ms 300000))
         ctl          (:control runtime)
         check!       #(control/check-active! ctl)
         charges      (volatile! [])
         output-token (volatile! nil)
         own-work!
         (fn [bytes]
           (let [token (control/reserve! ctl {:retained-bytes bytes})]
             (vswap! charges conj token)))]
     (try
       (ensure!
         (and (nonnegative-long? region-id)
              (vector? requests)
              (vector? plans)
              (vector? operators)
              (every? #(core-operator? runtime region-id %) operators)
              (= (count operators) (count (set (map :id operators)))))
         :planning)
       (vswap! charges conj
               (rt/charge-metadata! runtime input-columns :planning))
       (columns! input-columns check!)
       (own-work! (+ 2048
                     (* 1024 (count plans))
                     (* 512 (count requests))
                     (* 1024 (count operators))))
       (let [required
             (reduce
               (fn [work request]
                 (vswap! charges conj
                         (rt/charge-copy! runtime (request-metadata request)))
                 (let [source
                       (:source-symbol request)
                       by-id (if indexes
                               (let [index (get indexes source)]
                                 (ensure! (identical? request (:request index))
                                          :planning)
                                 (:by-id index))
                               (index-request-clauses! request check!))]
                   (ensure! (= region-id (:region-id request)) :planning)
                   (reduce-kv (fn [work id clause]
                                (if (= :pattern (:kind clause))
                                  (conj work [source region-id id])
                                  work))
                              work by-id)))
               #{} requests)
             request-map   (into {}
                                 (map (juxt :source-symbol identity))
                                 requests)
             _             (ensure! (= (count requests) (count request-map))
                                    :planning)
             live-vars
             (if (contains? planning :required-vars)
               (:required-vars planning)
               (into #{} (mapcat :required-vars) requests))

             _
             (doseq [plan plans]
               (check!)
               (let [o       (options plan)
                     request (get request-map (:source-symbol o))]
                 (ensure! (and request
                               (= region-id (:region-id o))
                               (set/subset? (work-keys plan) required))
                          :planning)
                 (let [captured (get-in o [:capture :request])]
                   (if (:datalevin.query.source/region-sources captured)
                     (do
                       (ensure!
                         (and (= :join (get-in o [:access :kind]))
                              (identical? (:source-descriptor request)
                                          (:source-descriptor captured))
                              (= (select-keys
                                   request
                                   [:control :query-id :region-id :scope-id])
                                 (select-keys
                                   captured [:control :query-id :region-id
                                             :scope-id])))
                         :planning)
                       (doseq [{:keys [symbol descriptor]}
                               (:datalevin.query.source/region-sources
                                captured)]
                         (ensure!
                           (identical? descriptor
                                       (:source-descriptor
                                        (request-map symbol)))
                           :planning))
                       (doseq [clause (:clauses captured)
                               :when  (= :pattern (:kind clause))]
                         (let [alias    (:source-symbol clause)
                               original (dissoc clause :source-symbol)]
                           (ensure!
                             (if indexes
                               (= original (get-in indexes [alias :by-id
                                                            (:id clause)]))
                               (some #(= % original)
                                     (:clauses (request-map alias))))
                             :planning))))
                     (ensure! (identical? request captured) :planning)))))

             _
             (doseq [[source-symbol candidates]
                     (group-by #(get-in % [:expr :source]) plans)]
               (ensure!
                 (<= (count candidates)
                     (long (:max-alternatives (request-map source-symbol))))
                 :planning)
               (ensure!
                 (= (count candidates)
                    (count
                      (set (map #(get-in % [:path :options :alternative-id])
                                candidates))))
                 :planning))

             candidates
             (->> plans
                  (map
                    (fn [plan]
                      (let [o (options plan)]
                        (assoc-in plan [:path :options :permission]
                                  (permissions/planning-permission
                                    (:consumption o)
                                    (get-in o [:capture :alternative]))))))
                  (map
                    (fn [plan]
                      {:plan           plan :count-key (count-key plan)
                       :first-work-key (first-work-key plan)
                       :kind           (kind-rank
                                         (get-in plan [:path :options
                                                       :access :kind]))
                       :width          (count (work-keys plan))
                       :canonical-key  (:canonical-key (options plan))}))
                  (sort
                    (fn [a b]
                      (check!)
                      (let [cardinality (long (compare (:count-key a)
                                                       (:count-key b)))
                            work        (if (zero? cardinality)
                                          (compare-keys (:first-work-key a)
                                                        (:first-work-key b)
                                                        check!)
                                          cardinality)]
                        (if (zero? work)
                          (let [kind  (compare (:kind a) (:kind b))
                                width (compare (:width b) (:width a))]
                            (cond
                              (not (zero? kind))  kind
                              (not (zero? width)) width
                              :else
                              (compare-keys (:canonical-key a)
                                            (:canonical-key b) check!)))
                          work))))
                  (mapv :plan))
             driver-symbol (:independent-driver planning)
             driver
             (when driver-symbol
               (some
                 (fn [candidate]
                   (let [o (options candidate)]
                     (when (and (= driver-symbol (:source-symbol o))
                                (= required (work-keys candidate))
                                (empty? (:requires o))
                                (seq (get-in o [:capture :alternative
                                                :prefilters]))
                                (not (get-in o [:permission :spent?])))
                       candidate)))
                 candidates))
             local-work    (into #{}
                                 (map #(vector :core region-id (:id %)))
                                 operators)
             required      (set/union required local-work)

             _             (doseq [operator operators]
                             (ensure! (set/subset? (:after operator) required)
                                      :planning))

             seeded        (set (map :variable input-columns))
             ;; An input-free access with a fresh count within one lookup
             ;; batch is a cheaper seed than a native enumeration: native
             ;; reads then wait for its keys instead of running first. A
             ;; native read with a known value and no more rows still runs
             ;; first.
             native-rows
             (reduce (fn [n operator]
                       (if-let [rows (:binding-rows (:step operator))]
                         (min (double n) (double rows))
                         n))
                     Double/POSITIVE_INFINITY
                     operators)
             small-seed?
             (some (fn [plan]
                     (let [[unknown rows] (count-key plan)]
                       (and (empty? (:requires (options plan)))
                            (zero? (long unknown))
                            (<= (double rows) 256.0)
                            (< (double rows) (double native-rows)))))
                   candidates)
             independent?
             (fn [operator]
               (let [keys    (:binding-inputs (:step operator))
                     outputs (set (map :variable (:columns operator)))]
                 (or (empty? keys)
                     (seq (set/intersection keys seeded))
                     ;; With several input rows bound, a read that shares
                     ;; none of their variables would multiply them: it
                     ;; waits for keys instead.
                     (and (nil? driver)
                          (not (< 1 (long (get-in planning
                                                  [:seed-rows region-id]
                                                  1))))
                          (not small-seed?)
                          (or (:binding-bound? (:step operator))
                              ;; A native producer can enable a dependent
                              ;; provider access.
                              (and (not (:binding-enumerate? (:step operator)))
                                   (some
                                     (fn [plan]
                                       (some
                                         #(contains? outputs (:variable %))
                                         (:requires (options plan))))
                                     candidates)))))))
             ;; Native reads normally wait for provider keys. A read that
             ;; joins bound native variables to an independent provider
             ;; access, which otherwise shares none of them, runs first
             ;; instead: deferring it would make that access a cross product.
             ;; Promoted reads follow the reads that bind their inputs.
             loose-columns
             (into []
                   (comp (filter #(empty? (:requires (options %))))
                         (map #(set (map :variable (:columns (options %))))))
                   candidates)
             [early-ids promoted]
             (loop [ids      (into #{} (comp (filter independent?) (map :id))
                                   operators)
                    promoted []]
               (check!)
               (let [bound (into seeded
                                 (comp (filter #(contains? ids (:id %)))
                                       (mapcat #(map :variable (:columns %))))
                                 operators)
                     loose (filterv #(empty? (set/intersection bound %))
                                    loose-columns)
                     more  (if (or (empty? bound) (empty? loose))
                             []
                             (filterv
                               (fn [operator]
                                 (let [keys (set (:binding-inputs
                                                   (:step operator)))]
                                   (and (not (contains? ids (:id operator)))
                                        (seq (set/intersection keys bound))
                                        (some #(seq (set/intersection keys %))
                                              loose))))
                               (sort-by :id operators)))]
                 (if (empty? more)
                   [ids promoted]
                   (recur (into ids (map :id) more) (into promoted more)))))
             promoted-ids  (set (map :id promoted))
             early?        #(contains? early-ids (:id %))
             ;; Optional native keys only affect preference. Propagate the
             ;; preference through native producers, so a reference read can
             ;; bind a later payload read. The typed scheduler still proves
             ;; every actual dependency and never treats these keys as seeds.
             preferred
             (into seeded
                   (mapcat #(map :variable (:columns %)))
                   (filter early? operators))
             ranks
             (loop [known   (into preferred
                                  (mapcat
                                    #(when (empty? (:requires (options %)))
                                       (map :variable
                                            (:columns (options %)))))
                                  candidates)
                    pending (vec (remove early? operators))
                    rank    1
                    result  {}]
               (check!)
               (let [ready     (filterv
                                 #(do (check!)
                                      (seq (set/intersection
                                             known
                                             (:binding-inputs (:step %)))))
                                 pending)
                     ready-ids (into #{} (map :id) ready)]
                 (if (empty? ready)
                   result
                   (recur (into known
                                (mapcat
                                  #(map :variable (:columns %)))
                                ready)
                          (filterv
                            #(do (check!) (not (contains? ready-ids (:id %))))
                            pending)
                          (inc rank)
                          (into result
                                (map #(vector (:id %) rank))
                                ready)))))
             deferred?     #(contains? ranks (:id %))
             ;; A lookup with an unknown count whose keys all come from
             ;; native reads that run first ranks by those reads' smallest
             ;; known size, as one row per key. Without it, any counted
             ;; scan would run first, however few keys the reads leave.
             early-rows    (reduce (fn [n operator]
                                     (if-let [rows (and (early? operator)
                                                        (:binding-rows
                                                          (:step operator)))]
                                       (min (double n) (double rows))
                                       n))
                                   Double/POSITIVE_INFINITY
                                   operators)
             ranked        (if (Double/isInfinite early-rows)
                             candidates
                             (sort-by
                               (fn [plan]
                                 (let [[unknown rows] (count-key plan)
                                       requires (:requires (options plan))]
                                   (cond
                                     (zero? (long unknown)) [0 (double rows)]
                                     (and (seq requires)
                                          (every? #(contains?
                                                     preferred (:variable %))
                                                  requires))
                                     [0 early-rows]
                                     :else [1 0.0])))
                               candidates))
             core-choice   (fn [operator]
                             {:kind      :core
                              :value     operator
                              :covers    #{[:core region-id (:id operator)]}
                              :requires  (:requires operator)
                              :columns   (:columns operator)
                              :after     (:after operator)
                              :resources #{}})
             ;; Native reads keyed by input values run most selective
             ;; first: fewest rows per value. The others keep their order.
             keyed?        #(and (:binding-fanout (:step %))
                                 (seq (set/intersection
                                        (set (:binding-inputs (:step %)))
                                        seeded)))
             by-id         (vec (sort-by :id operators))
             slots         (filterv #(keyed? (by-id %))
                                    (range (count by-id)))
             ordered-core  (reduce (fn [v [slot operator]]
                                     (assoc v slot operator))
                                   by-id
                                   (map vector slots
                                        (sort-by
                                          (juxt #(:binding-fanout (:step %))
                                                :id)
                                          (map by-id slots))))
             alternatives  #(or (:scope-alternatives %) (:union-alternatives %))
             conditional   (filterv alternatives ordered-core)
             ordinary      (remove alternatives ordered-core)
             ;; With many input rows, native reads leading to a key that a
             ;; provider access requires run right after the lookups that,
             ;; keyed by the inputs alone, bind their own keys. Otherwise a
             ;; lookup by a weaker key, runnable sooner, runs first, once per
             ;; row.
             [providers enabling]
             (if-not (< 1 (long (get-in planning [:seed-rows region-id] 1)))
               [[] []]
               (let [natives   (filterv deferred? ordinary)
                     outputs   #(set (map :variable (:columns %)))
                     keys-of   #(set (:binding-inputs (:step %)))
                     required  (into #{}
                                     (comp (mapcat #(:requires (options %)))
                                           (map :variable))
                                     candidates)
                     leading   (loop [want required
                                      ids  #{}]
                                 (let [more (remove
                                              #(or (ids (:id %))
                                                   (empty?
                                                     (set/intersection
                                                       want (outputs %))))
                                              natives)]
                                   (if (empty? more)
                                     ids
                                     (recur (into want (mapcat keys-of) more)
                                            (into ids (map :id) more)))))
                     wanted    (into #{}
                                     (comp (filter #(leading (:id %)))
                                           (mapcat keys-of))
                                     natives)
                     providers (filterv
                                 #(let [o (options %)]
                                    (and (seq (:requires o))
                                         (every? (comp seeded :variable)
                                                 (:requires o))
                                         (some (comp wanted :variable)
                                               (:columns o))))
                                 ranked)]
                 [providers
                  ;; In the order their keys become known.
                  (loop [known   (into seeded
                                       (comp (mapcat #(:columns (options %)))
                                             (map :variable))
                                       providers)
                         pending (filterv #(leading (:id %)) natives)
                         out     []]
                    (let [ready (filterv #(seq (set/intersection
                                                 known (keys-of %)))
                                         pending)
                          ids   (set (map :id ready))]
                      (if (empty? ready)
                        out
                        (recur (into known (mapcat outputs) ready)
                               (filterv #(not (ids (:id %))) pending)
                               (into out ready)))))]))
             [providers enabling]
             (if (and (seq providers) (seq enabling))
               [providers enabling]
               [[] []])
             enabled?      (set (map :id enabling))
             access-choice
             (fn [plan]
               (let [o (options plan)
                     p (:permission o)]
                 {:kind         :access
                  :value        plan
                  :covers       (work-keys plan)
                  :filtered?
                  (boolean
                    (seq (get-in o [:capture :alternative :prefilters])))
                  :requires     (:requires o)
                  :columns      (:columns o)
                  :after        #{}
                  :resources    (if (= :once (:opens p))
                                  #{(:resource p)}
                                  #{})
                  :unavailable? (and
                                  (= :once (:opens p))
                                  (:spent? p))}))
             choices
             (into
               (into (mapv core-choice
                           (remove #(or (deferred? %)
                                        (contains? promoted-ids (:id %)))
                                   ordinary))
                     (comp (filter #(not (alternatives %)))
                           (map core-choice))
                     promoted)
               (concat
                 (mapcat
                   #(map core-choice
                         (sort-by (comp - count :requires)
                                  (filter
                                    (comp seq :requires)
                                    (alternatives %))))
                   conditional)
                 (if (seq enabling)
                   (concat (map access-choice providers)
                           (map core-choice enabling)
                           (map access-choice
                                (remove (set providers) ranked)))
                   (map access-choice ranked))
                 (mapcat
                   #(map core-choice
                         (remove (comp seq :requires) (alternatives %)))
                   conditional)
                 (map
                   core-choice
                   (sort-by #(get ranks (:id %))
                            (filter #(and (deferred? %)
                                          (not (enabled? (:id %))))
                                    ordinary)))))
             choices
             (if driver
               (let [[before after]
                     (split-with #(not (identical? driver (:value %))) choices)]
                 (into [(first after)] (concat before (rest after))))
               (key-seeded-choices choices region-id planning count-key))
             result
             (join-cost/select
               {:inputs        input-columns
                :required-work required
                :required-vars live-vars
                :choices       choices
                :intermediate-row-limit
                (quot (long (:retained-bytes (control/limits ctl)))
                      (+ 96 (* 16 (max 1 (count live-vars)))))
                :check!        check!
                :reserve!      own-work!
                :max-states    search-bound
                ;; On request, plain reads and accesses join what is bound
                ;; before multiplying it. Unions and scoped alternatives may
                ;; be opaque qualifications, which keep their place.
                :prefer-joins
                (when (:prefer-joins? planning)
                  #(or (= :access (:kind %))
                       (and (= :core (:kind %))
                            (not (alternatives (:value %)))
                            (not (:union-estimate (:value %))))))}
               (fn [plan]
                 (let [[unknown rows]
                       (count-key plan)]
                   (when (zero? (long unknown))
                     rows)))
               (when (not= :cardinality (:cost-model planning))
                 {:access-cost
                  #(elapsed-cost
                     %1 %2 (control/limits ctl) now
                     (get planning :estimate-max-age-ms 300000))
                  :local-row-ns    (get planning :local-row-ns 1000)
                  :local-column-ns (get planning :local-column-ns 250)}))]
         (when-not (= :complete (:status result))
           (unsupported!))
         ;; Native/core steps remain private and keep their shared
         ;; implementation.
         ;; Only selected external AccessPlans enter the provider explanation.
         (let [selected   (:choices result)
               plan-count (count (filter #(= :access (:kind %)) selected))]
           (vreset! output-token
                    (control/reserve!
                      ctl {:retained-bytes
                           (+ 1024
                              (* 512 plan-count)
                              (* 1024 (count operators)))}))
           (let [result
                 {:region-id        region-id
                  :policy
                  (if (some #(> (count (work-keys %)) 1) candidates)
                    :eav-fusion-v1
                    :eav-structural-v1)
                  :selection
                  (cond
                    (:cost-changed? result)
                    :join-cost
                    (some #(zero? (long (first (count-key %)))) candidates)
                    :cardinality
                    :else
                    :structural)
                  :join-cost
                  (:join-cost result)
                  :cost-search      (:cost-search result)
                  :estimated-access-ns
                  (get-in result [:join-cost :access-ns])
                  :fallback-reasons []
                  :plans
                  (into []
                        (comp (filter #(= :access (:kind %))) (map :value))
                        selected)
                  :operators
                  (mapv #(select-keys % [:kind :value]) selected)
                  :planning-time-ms
                  (/ (double (- (System/nanoTime) started)) 1000000.0)}]
             (let [token @output-token]
               (rt/retain! runtime token))
             (vreset! output-token nil)
             result)))
       (finally
         (when-let [token @output-token] (control/release! token))
         (doseq [token @charges] (control/release! token))))))

(defn schedule!
  "Validate complete region-local coverage and schedule typed AccessPlans.
  Inputs are actual seeds from the enclosing engine operator. Optional captured
  core operators contribute typed outputs only after their dependencies run.
  Never infer an export from another region or inspect outer rows. Regions with
  fused candidates use :eav-fusion-v1. Fresh provider cardinalities rank
  accesses
  before structural tie breaks: first work item, lookup priority, wider
  coverage,
  then canonical identity. Counts never prove completeness or emptiness.
  Single-pattern regions retain :eav-structural-v1. Feasibility
  search shares the invocation ledger and the existing 4096-state bound.
  Caller-owned candidate/request reservations must live through execution."
  ([runtime region-id input-columns requests plans]
   (schedule! runtime region-id input-columns requests plans []))
  ([runtime region-id input-columns requests plans operators]
   (schedule! runtime region-id input-columns requests plans operators {}))
  ([runtime region-id input-columns requests plans operators planning]
   (schedule-region! runtime region-id input-columns requests plans operators
                     planning nil)))

(defn schedule-work!
  "Reuse captured request indexes for every schedule of this region."
  [runtime {:keys [region requests candidates request-indexes]} inputs operators
   planning]
  (assoc (schedule-region! runtime (:region-id region) inputs requests
                           candidates operators
                           (assoc planning :required-vars
                                  (:required-vars region)) request-indexes)
         :input-columns inputs))

(defn validate-query!
  "Audit all selected regions together before execution. Region-local planning
  cannot grant a one-shot resource another open in a different region. This
  guard admits no implicit spool, replay, or duplicate region/work occurrence."
  [runtime schedules]
  (let [ctl (:control runtime)]
    (control/check-active! ctl)
    (ensure! (vector? schedules) :planning)
    (let [n (reduce
              (fn [n schedule]
                (reduce
                  (fn [n plan]
                    (value/add-charge n (count (work-keys plan))))
                  n (:plans schedule))) 0 schedules)
          token
          (control/reserve!
            ctl {:retained-bytes
                 (value/add-charge (+ 1024 (* 256 (count schedules)))
                                   (value/multiply-charge 512 n))})]
      (try
        (ensure! (= (count schedules) (count (set (map :region-id schedules))))
                 :planning)
        (loop [remaining (seq schedules)
               used      #{}
               work      #{}]
          (when-let [schedule (first remaining)]
            (control/check-active! ctl)
            (ensure! (#{:eav-structural-v1 :eav-fusion-v1} (:policy schedule))
                     :planning)
            (let [[used work]
                  (reduce
                    (fn [[used work] plan]
                      (control/check-active! ctl)
                      (let [o    (options plan)
                            permission
                            (permissions/planning-permission
                              (:consumption o)
                              (get-in o [:capture :alternative]))
                            keys (work-keys plan)]
                        (ensure!
                          (and (= (:region-id schedule) (:region-id o))
                               (seq keys)
                               (empty? (set/intersection work keys)))
                          :planning)
                        (when (and (= :once (:opens permission))
                                   (or (:spent? permission)
                                       (contains? used (:resource permission))))
                          (unsupported!))
                        [(cond-> used
                           (= :once (:opens permission))
                           (conj (:resource permission)))
                         (into work keys)])) [used work] (:plans schedule))]
              (recur (next remaining) used work))))
        nil
        (finally (control/release! token))))))

(defn explain!
  "Copy the structural decision without opaque handles, bindings, annotations,
  session resource keys, or provider labels. Estimates remain advisory."
  [runtime schedule]
  (let [plans (:plans schedule)
        ctl   (:control runtime)
        token (control/reserve!
                ctl {:retained-bytes (+ 1024 (* 1024 (count plans)))})]
    (try
      (let [steps
            (mapv
              (fn [plan]
                (control/check-active! ctl)
                (let [o           (options plan)
                      alternative (get-in o [:capture :alternative])
                      estimate    (:advisory-estimate plan)
                      numeric
                      (if (seq (:requires o))
                        [:startup-ns :per-binding-ns :rows-per-binding
                         :row-bytes :requests-per-open :requests-per-binding
                         :transfer-bytes-per-binding :peak-retained-bytes]
                        [:startup-ns :run-ns :rows :row-bytes
                         :requests-per-open :transfer-bytes
                         :peak-retained-bytes])]
                  (rt/diagnostic-copy!
                    runtime
                    (cond-> {:source (:source-symbol o)
                             :region-id (:region-id o)
                             :alternative-id (:alternative-id o)
                             :covers (:covers o)
                             :access (:access o)
                             :prefilters (:prefilters alternative)
                             :requires (mapv :variable (:requires o))
                             :columns (mapv :variable (:columns o))
                             :replay (get-in alternative [:properties :replay])
                             :blocking-state
                             (get-in alternative [:properties :blocking-state])
                             :batch-limits
                             (select-keys (control/limits ctl)
                                          [:batch-rows :batch-bytes])
                             :constraints
                             (select-keys (:constraints alternative)
                                          [:max-binding-rows :max-binding-bytes
                                           :max-request-binding-rows])
                             :estimate
                             (assoc (select-keys estimate
                                                 (conj numeric :confidence))
                                    :provenance
                                    (select-keys (:provenance estimate)
                                                 [:kind :id :observed-at-ms
                                                  :valid-for-ms]))}
                      (= :join (get-in o [:access :kind]))
                      (assoc :covered-sources
                             (vec (sort (set (map first (:work-keys o))))))
                      (contains? (:properties alternative) :consumption-group)
                      (assoc :consumption-group
                             (get-in alternative [:properties
                                                  :consumption-group]))
                      (seq (:requires o))
                      (assoc :binding-limits
                             {:rows
                              (min (long (:binding-rows (control/limits ctl)))
                                   (long (get-in alternative
                                                 [:constraints
                                                  :max-binding-rows])))
                              :bytes
                              (min (long (:binding-bytes (control/limits ctl)))
                                   (long (get-in alternative
                                                 [:constraints
                                                  :max-binding-bytes])))})))))
              plans)
            result
            (assoc (select-keys schedule
                                [:region-id :policy :selection
                                 :estimated-access-ns :fallback-reasons
                                 :planning-time-ms :estimation :join-cost
                                 :cost-search :union-selection
                                 :grouped-selection])
                   :steps steps)]
        (rt/retain! runtime token)
        result)
      (catch Throwable e (control/release! token) (throw e)))))
