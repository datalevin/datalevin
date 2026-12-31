(ns ^:no-doc datalevin.query.source.semijoin
  "Place independent dimension restrictions at a common fact source."
  (:require
   [datalevin.inline :as inl]
   [clojure.set :as set]
   [datalevin.parser :as parser]
   [datalevin.query.source :as source]
   [datalevin.query.source.contract :as contract]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.diagnostics :as diagnostics]
   [datalevin.query.source.region :as region]
   [datalevin.query.source.relational :as relational]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.session :as session]))

(defn- component [entries by-source predicates]
  (let [patterns
        (into [] (mapcat #(by-source (:symbol %))) entries)
        vars    (contract/clause-variables patterns)
        filters (filterv #(set/subset? (contract/variables %) vars) predicates)]
    {:entries entries :patterns patterns :vars vars :filters filters}))

(defn- terminal-vars [parsed]
  (reduce (fn [vars element]
            (if-let [p (relational/projection element)]
              (conj vars (:variable p))
              (reduced nil)))
          (into #{} (map :symbol) (:qwith parsed))
          (parser/find-elements (:qfind parsed))))

(defn- star-shape [fact others by-source predicates types terminal patterns]
  (loop [remaining (seq others)
         seen      #{}
         leaves    []
         keys      []]
    (if-let [entry (first remaining)]
      (let [leaf  (component [entry] by-source predicates)
            vars  (:vars leaf)
            facts (:patterns leaf)]
        ;; Overlapping dimensions are correlated, including two leaves
        ;; joined on the same fact key. Neither can restrict the fact alone.
        (when (and (seq facts)
                   (not-any? seen vars))
          (let [shared (set/intersection (:vars fact) vars)
                key    (first shared)]
            (when (and (= 1 (count shared))
                       (= :long (types key))
                       (or (seq (:filters leaf))
                           (some #(= :const (first (last (:terms %)))) facts))
                       (contract/connected-patterns? facts))
              (recur (next remaining) (into seen vars) (conj leaves leaf)
                     (conj keys key))))))
      (when (or (empty? predicates)
                (= (set predicates) (into #{} (mapcat :filters)
                                          (cons fact leaves))))
        {:fact fact :leaves leaves :keys keys :types types
         :terminal terminal
         :next-id (inc
                    (long (reduce max -1
                                  (map :id (concat patterns predicates)))))}))))

(defn- shape [entries groups root terminal]
  ;; Groups partition captured external aliases. A fact group needs two to
  ;; four other entries, one per dimension, before any clause work is useful.
  (let [n          (count entries)
        candidates (if (= n (count groups))
                     ;; One alias per site gives every candidate the same leaf
                     ;; count.
                     (when (<= 2 (dec n) 4) groups)
                     (filter #(<= 2 (- n (count (:entries %))) 4) groups))]
    (when (seq candidates)
      (let [patterns     (contract/scoped-patterns (:patterns root))
            by-source    (group-by :source-symbol patterns)
            core-clauses (:core-clauses root)
            predicates   (if (seq core-clauses)
                           (region/predicate-clauses
                             root (contract/clause-variables patterns))
                           [])
            types        (contract/consistent-types
                           (contract/descriptors entries) patterns)]
        ;; In a single region without sites every clause must lower to a fact
        ;; pattern or one of the represented predicates.
        (when (and (= (count predicates) (count core-clauses))
                   types
                   (every? #(contains? types %) terminal))
          (some (fn [group]
                  (let [members (:entries group)
                        fact    (component members by-source predicates)]
                    (when (and (seq (:patterns fact))
                               (contract/connected-patterns? (:patterns fact)))
                      (let [others (remove (set members) entries)]
                        (star-shape fact others by-source predicates types
                                    terminal patterns)))))
                candidates))))))

(defn- local-plan! [runtime groups shape part]
  (let [entries (:entries part)
        leader  (first entries)
        group   (groups (:symbol leader))
        vars
        (vec (sort (set/intersection (:vars part) (into (:terminal shape)
                                                        (:keys shape)))))
        parsed  (parser/map->Query
                  {:qfind (parser/find-rel vars)
                   :qwith []})
        find    (mapv relational/variable-projection vars)
        columns (relational/projected-columns (:types shape) find)
        request (assoc (relational/base-request group entries)
                       :find find :columns columns
                       :clauses (into (:patterns part) (:filters part)))]
    (relational/local-plan! runtime group (:source leader) request parsed)))

(defn- filtered-plan! [runtime {:keys [group parsed request]} filters]
  (relational/local-plan! runtime group (get-in group [:entries 0 :source])
    (update request :clauses into filters) parsed))

(defn- negotiate! [runtime groups {:keys [fact leaves keys next-id] :as shape}
                   clause-count]
  ;; Each part negotiates through its first alias, including a multi-alias fact.
  (when (every? #(inl/implements-protocol? source/IRelationalQuerySource
                             (get-in % [:entries 0 :source]))
                (cons fact leaves))
    (rt/retain-plan! runtime clause-count)
    (let [by-alias   (session/groups-by-alias groups)
          plan       #(local-plan! runtime by-alias shape %)
          leaf-plans (reduce (fn [plans leaf]
                               (if-let [p (plan leaf)] (conj plans p)
                                 (reduced nil)))
                             [] leaves)]
      (when leaf-plans
        (when-let [plain (plan fact)]
          (let [filters (mapv #(relational/membership %1 %2 [0])
                              (iterate inc next-id) keys)]
            (when (filtered-plan! runtime plain filters)
              [leaf-plans plain])))))))

(defn- rows! [runtime groups plan]
  (let [alias (get-in plan [:request :sources 0 :symbol])
        vars  (mapv :variable (get-in plan [:request :columns]))
        rows  (relational/rows! runtime (assoc plan :group (groups alias)))]
    (relational/tuple-relation! runtime vars rows)))

(defn- domain [runtime rel key ^long cap]
  (let [i (int ((:attrs rel) key))]
    (reduce (fn [ks ^objects row]
              (control/check-active! (:control runtime))
              (let [ks (conj ks (aget row i))]
                (if (> (count ks) cap) (reduced nil) ks))) #{} (:tuples rel))))

(defn- dimension-filters!
  "Skip a dimension's restriction when its distinct keys exceed the cap."
  [runtime {:keys [keys next-id]} dims ^long cap]
  (into []
        (keep (fn [[rel key id]]
                (rt/retain-rows!
                  runtime (min (inc cap) (count (:tuples rel))) 1)
                (when-let [ks (domain runtime rel key cap)]
                  (relational/membership id key (vec (sort ks))))))
        (map vector dims keys (iterate inc next-id))))

(defn- execute!
  [runtime acquired shape leaves plain cap join!]
  (let [dims    (mapv #(rows! runtime acquired %) leaves)
        filters (dimension-filters! runtime shape dims cap)
        target  (when (seq filters) (filtered-plan! runtime plain filters))
        fact    (rows! runtime acquired (or target plain))
        applied (if target (mapv #(get-in % [:args 0 1]) filters) [])]
    [(reduce join! fact dims) applied]))

(defn try-plan!
  "Negotiate leaf projections and the fact access before any reads. Actual
  independent key sets become optional predicates on the pinned fact source.
  Complete joins still restore every projected dimension value and witness."
  [runtime {:keys [entries compiled prepared]} input execute? join! finish!]
  (let [groups (:groups prepared)
        parsed (:parsed compiled)]
    (when (and (<= 2 (count groups) 5)
               (<= 3 (count entries) 8)
               (relational/independent-input? input)
               (nil? *math-context*)
               (empty? (:native-extrema prepared))
               (empty? (:ignore-nil-extrema prepared))
               (relational/flat-join-query? compiled))
      (when-let [cap (relational/integer-domain-limit entries)]
        (when-let [shape (some->> (terminal-vars parsed)
                           (shape entries groups (first (:regions compiled))))]
          (when-let [[leaves plain] (negotiate! runtime groups shape
                                                (count (:qwhere parsed)))]
            (let [sessions (session/acquire! runtime prepared)
                  [joined applied]
                  (when execute?
                    (execute! runtime (session/groups-by-alias sessions)
                              shape leaves plain cap join!))
                  result   (when execute? (finish! parsed joined))]
              (when (:diagnostics runtime)
                (diagnostics/session-sources! runtime sessions)
                (diagnostics/region! runtime
                  {:program-id (diagnostics/program! runtime) :region-id 0
                   :policy :semijoin-reduction
                   :selection :planner :placement {:eligible-keys (:keys shape)
                                                   :applied-keys applied}
                   :steps
                   (mapv #(diagnostics/provider-step (:request %1) %2)
                         (conj leaves plain)
                         (concat (repeat (count leaves) "dimension-keys")
                                 [(if (and execute?
                                           (empty? applied))
                                    "unrestricted-fact" "fact-key-sets")]))
                   :operators []}))
              {:result result})))))))
