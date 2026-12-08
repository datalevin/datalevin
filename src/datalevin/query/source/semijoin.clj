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
   [datalevin.query.source.session :as session]
   [datalevin.relation :as relation])
  (:import
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- variables [patterns]
  (into #{} (mapcat contract/variables) patterns))

(defn- charge! [runtime n]
  (let [token (control/reserve! (:control runtime) {:retained-bytes n})]
    (rt/own! runtime #(control/release! token))))

(defn- connected? [patterns]
  (loop [known     (variables (take 1 patterns))
         remaining (next patterns)]
    (if (empty? remaining) true
      (let [{linked true rest false}
            (group-by #(boolean (some known (contract/variables %))) remaining)]
        (and (seq linked)
             (recur (into known (variables linked)) rest))))))

(defn- component [entries by-source predicates]
  (let [patterns
        (into [] (mapcat #(by-source (:symbol %))) entries)
        vars    (variables patterns)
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
                       (= #{:long} (types key))
                       (or (seq (:filters leaf))
                           (some #(= :const (first (last (:terms %)))) facts))
                       (connected? facts))
              (recur (next remaining) (into seen vars) (conj leaves leaf)
                     (conj keys key))))))
      (when (or (empty? predicates)
                (= (set predicates) (into #{} (mapcat :filters)
                                          (cons fact leaves))))
        {:fact fact :leaves leaves :keys keys :types (update-vals types first)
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
      (let [patterns     (mapv #(assoc (:clause %) :source-symbol
                                       (:source-symbol %)) (:patterns root))
            by-source    (group-by :source-symbol patterns)
            core-clauses (:core-clauses root)
            predicates   (if (seq core-clauses)
                           (region/predicate-clauses root (variables patterns))
                           [])
            types        (contract/variable-types entries patterns)]
        ;; In a single region without sites every clause must lower to a fact
        ;; pattern or one of the represented predicates.
        (when (and (= (count predicates) (count core-clauses))
                   (every? #(= 1 (count %)) (vals types))
                   (every? #(contains? types %) terminal))
          (some (fn [group]
                  (let [members (:entries group)
                        fact    (component members by-source predicates)]
                    (when (and (seq (:patterns fact))
                               (connected? (:patterns fact)))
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
                  {:qfind (parser/->FindRel (mapv parser/->Variable vars))
                   :qwith []})
        request (merge (:request group)
                  {:mode :relational :semantics-version 1 :bindings {} :with []
                   :find (mapv #(hash-map :kind :variable :variable %) vars)
                   :columns (mapv #(hash-map :variable % :type
                                             ((:types shape) %) :nullable?
                                             false) vars)
                   :sources (mapv #(select-keys % [:symbol :descriptor])
                                  entries)
                   :clauses (into (:patterns part) (:filters part))})]
    (relational/local-plan! runtime group (:source leader) request parsed)))

(defn- membership [id variable keys]
  {:id id :kind :predicate :operator :in :semantics-version 1
   :args [[:var variable] [:const keys]]})

(defn- filtered-plan! [runtime {:keys [group parsed request]} filters]
  (relational/local-plan! runtime group (get-in group [:entries 0 :source])
    (update request :clauses into filters) parsed))

(defn- negotiate! [runtime groups {:keys [fact leaves keys next-id] :as shape}
                   clause-count]
  ;; Each part negotiates through its first alias, including a multi-alias fact.
  (when (every? #(inl/implements-protocol? source/IRelationalQuerySource
                             (get-in % [:entries 0 :source]))
                (cons fact leaves))
    (charge! runtime (+ 8192 (* 2048 (long clause-count))))
    (let [by-alias   (session/groups-by-alias groups)
          plan       #(local-plan! runtime by-alias shape %)
          leaf-plans (reduce (fn [plans leaf]
                               (if-let [p (plan leaf)] (conj plans p)
                                 (reduced nil)))
                             [] leaves)]
      (when leaf-plans
        (when-let [plain (plan fact)]
          (when (filtered-plan! runtime plain (mapv #(membership %1 %2 [0])
                                                    (iterate inc next-id) keys))
            [leaf-plans plain]))))))

(defn- rows! [runtime groups plan]
  (let [alias  (get-in plan [:request :sources 0 :symbol])
        vars   (mapv :variable (get-in plan [:request :columns]))
        rows   (relational/rows! runtime (assoc plan :group (groups alias)))
        _
        (charge! runtime (+ 256 (* (count rows) (+ 48 (* 8 (count vars))))))
        tuples (FastList. (count rows))]
    (doseq [row rows]
      (control/check-active! (:control runtime))
      (.add tuples (object-array row)))
    (relation/relation! (zipmap vars (range)) tuples)))

(defn- domain [runtime rel key ^long cap]
  (let [i (int ((:attrs rel) key))]
    (reduce (fn [ks ^objects row]
              (control/check-active! (:control runtime))
              (let [ks (conj ks (aget row i))]
                (if (> (count ks) cap) (reduced nil) ks))) #{} (:tuples rel))))

(defn- domain-limit [entries]
  (reduce (fn [cap entry]
            (let [n (get-in entry
                            [:descriptor
                             :datalevin.query.source/integer-domain-limit])]
              (if (pos-int? n) (min (long cap) (long n)) (reduced nil))))
          8192 entries))

(defn- flat-query? [{:keys [parsed regions sites rules]}]
  (and (= 1 (count regions))
       (empty? rules)
       (empty? sites)
       (empty? (:qhaving parsed))
       (<= (count (:qwhere parsed)) 48)))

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
               (flat-query? compiled))
      (when-let [cap (domain-limit entries)]
        (when-let [shape (some->> (terminal-vars parsed)
                           (shape entries groups (first (:regions compiled))))]
          (when-let [[leaves plain] (negotiate! runtime groups shape
                                                (count (:qwhere parsed)))]
            (let [cap      (long cap)
                  sessions (session/acquire! runtime prepared)
                  acquired (session/groups-by-alias sessions)
                  applied  (volatile! nil)
                  result
                  (when execute?
                    (let [dims
                          (mapv #(rows! runtime acquired %) leaves)
                          filters (into
                                    []
                                    (keep
                                      (fn [[rel key id]]
                                        (charge!
                                          runtime
                                          (+
                                            128
                                            (*
                                              64
                                              (min
                                                (inc cap)
                                                (count (:tuples rel))))))
                                        (when-let [ks
                                                   (domain
                                                     runtime
                                                     rel
                                                     key
                                                     cap)]
                                          (membership
                                            id
                                            key
                                            (vec
                                              (sort ks))))))
                                    (map
                                      vector
                                      dims
                                      (:keys shape)
                                      (iterate
                                        inc
                                        (:next-id shape))))
                          target  (or (when (seq filters)
                                        (filtered-plan!
                                          runtime plain filters)) plain)
                          _
                          (vreset! applied
                                   (if (identical? target plain) []
                                     (mapv #(second (first (:args %)))
                                           filters)))
                          fact    (rows! runtime acquired target)]
                      (finish! parsed (reduce join! fact dims))))]
              (when (:diagnostics runtime)
                (diagnostics/sources! runtime
                                      (session/explain! runtime sessions))
                (diagnostics/region! runtime
                  {:program-id (diagnostics/program! runtime) :region-id 0
                   :policy :semijoin-reduction
                   :selection :planner :placement {:eligible-keys (:keys shape)
                                                   :applied-keys @applied}
                   :steps
                   (mapv (fn [p id]
                           {:source-symbol (get-in p [:request :sources 0
                                                      :symbol])
                            :alternative-id id
                            :covers (set
                                      (map :id (get-in p [:request :clauses])))
                            :access {:kind :relational}
                            :columns (get-in p [:request :columns])})
                         (conj leaves plain)
                         (concat (repeat (count leaves) "dimension-keys")
                                 [(if (and execute?
                                           (empty? @applied))
                                    "unrestricted-fact" "fact-key-sets")]))
                   :operators []}))
              {:result result})))))))
