(ns ^:no-doc datalevin.query.source.region
  "Region annotations on the existing parsed query/rule graph. This pass
  consumes engine-owned parsed clauses and captured descriptors, never expands
  a rule through its set boundary, and performs no provider or native reads."
  (:require
   [clojure.set :as set]
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape]
   [datalevin.query.source.common :refer [head-vars retain-all!]]
   [datalevin.query.source.contract :as contract]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.expression :as expression]
   [datalevin.query.source.grouped :as grouped]
   [datalevin.query.source.lowering :as lowering]
   [datalevin.query.source.native-rules :refer [source-symbol]]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :as value :refer [ensure! fail! unsupported!]])
  (:import
   [datalevin.parser And Constant DefaultSrc Function Not Or Pattern
    Predicate Rule RuleExpr Variable]))

(defn- vars [node check! reserve!]
  ;; Scope analysis inspects syntax, not nested constant data.
  (let [result (volatile! #{})]
    (letfn [(visit [x depth]
              (check!)
              (when (> (long depth) 128) (fail! :query-source/limit :planning))
              (cond
                (instance? Constant x) nil
                (instance? Variable x)
                (do (reserve! 256) (vswap! result conj
                                           (with-meta (:symbol x) nil)))
                (instance? Or x) (visit (:rule-vars x) (inc (long depth)))
                (instance? Not x) (visit (:vars x) (inc (long depth)))
                (dp/-traversable? x)
                (do (reserve! 256) (doseq [v (vals x)]
                                     (visit v (inc (long depth)))))
                (sequential? x) (doseq [v x] (visit v (inc (long depth))))))]
      (visit node 0)
      @result)))

(defn- term [x]
  (cond (instance? Variable x) [:var (with-meta (:symbol x) nil)]
        (instance? Constant x) [:const (:value x)]
        (instance? datalevin.parser.Placeholder x) [:ignore]
        :else (fail! :query-source/unsupported :clauses)))

(defn- constant-projection?
  "A `[(ground c) ?x]` with a non-nil constant binds one value, so a body
  holding it matches as it would without it, when no other clause and no
  input mentions ?x."
  [node others inputs]
  (and (instance? Function node)
       (= 'ground (get-in node [:fn :symbol]))
       (let [[arg :as args] (:args node)
             binding        (:binding node)]
         (and (= 1 (count args))
              (instance? Constant arg)
              (some? (:value arg))
              (or (instance? datalevin.parser.BindIgnore binding)
                  (and (instance? datalevin.parser.BindScalar binding)
                       (let [v (get-in binding [:variable :symbol])]
                         (and (instance? Variable (:variable binding))
                              (not (contains? inputs v))
                              (not-any? #(contains? (vars % (fn []) (fn [_]))
                                                    v)
                                        others)))))))))

(defn- without-constant-projections [clauses inputs]
  (let [clauses (vec clauses)]
    (into []
          (keep-indexed
            (fn [^long i node]
              (when-not (constant-projection?
                          node
                          (into (subvec clauses 0 i) (subvec clauses (inc i)))
                          inputs)
                node)))
          clauses)))

(defn- ordered-positions? [positions width ^long required]
  ;; Required rule arguments occupy positions 0 through required - 1.
  (and (vector? positions)
       (<= required (count positions) width)
       (loop [i        0
              previous -1]
         (if (= i (count positions))
           true
           (let [p (nth positions i)]
             (and (integer? p)
                  (< previous p width)
                  (or (>= i required) (= i p))
                  (recur (inc i) (long p))))))))

(defn- head-segment-matches? [head offset variables]
  (loop [i 0]
    (or (= i (count variables))
        (and (= (nth head (+ (long offset) i)) (:symbol (nth variables i)))
             (recur (inc i))))))

(defn- check-rule-header! [entries rules key header]
  (ensure! (and (vector? key)
                (= 2 (count key))
                (:native (entries (first key))))
           :planning)
  (ensure! (and (map? header)
                (every? #{:head-vars :required-count :input-positions
                          :observable-positions} (keys header)))
           :planning)
  (let [rule                    (rules (second key))
        {:keys [head-vars required-count input-positions observable-positions]}
        header
        {:keys [required free]} (:vars (first (:branches rule)))
        n                       (count required)]
    (ensure! (and rule
                  (vector? head-vars)
                  (= (count head-vars)
                     (+ n (count free)))
                  (integer? required-count)
                  (= n required-count)
                  (head-segment-matches? head-vars 0 required)
                  (head-segment-matches? head-vars n free))
             :planning)
    (let [width (count head-vars)]
      (ensure! (ordered-positions? input-positions width n) :planning)
      (when (some? observable-positions)
        (ensure! (ordered-positions? observable-positions width 0)
                 :planning)))))

(defn- like-union-prefilters
  "Derive advisory LIKE disjunctions without replacing their scoped operators.
  Every branch must be one flat LIKE on the same variable with a literal
  pattern."
  [region regions sites check!]
  (let [base (value/add-charge (inc (long (count (:core-clauses region))))
                               (reduce max -1 (map (comp :id :clause)
                                                   (:patterns region))))]
    (into []
      (keep-indexed
        (fn [i site]
          (check!)
          (when (and (= :union (:kind site))
                     (= (:region-id region)
                        (:parent-region site))
                     (<= 1 (count (:branches site)) 32))
            (let [children (mapv #(nth regions %) (:branches site))
                  nodes    (mapv #(get-in % [:core-clauses 0 :node]) children)
                  args     (mapv :args nodes)]
              (when
                (and (every? #(and (empty? (:patterns %))
                                   (= 1 (count (:core-clauses %)))) children)
                     (every? #(and (instance? Predicate %)
                                   (= 'like (get-in % [:fn :symbol]))) nodes)
                     (every? #(and (= 2 (count %))
                                   (instance? Variable (first %))
                                    (instance? Constant (second %))
                                   (string? (:value (second %)))) args)
                     (apply = (map #(get-in % [0 :symbol]) args))
                     (contains? (:exports site) (get-in args [0 0 :symbol])))
                (let [id (value/add-charge (long i) base)]
                  (when-not (value/at-most? id Long/MAX_VALUE)
                    (fail! :query-source/limit :planning))
                  {:id id :kind :predicate :operator :like-any
                   :semantics-version 1
                   :args [[:var (get-in args [0 0 :symbol])]
                          [:const (mapv #(get-in % [1 :value]) args)]]})))))
        sites))))

(defn- external?
  [{:keys [check! reserve-node! entries-by-source
           rules-by-name compiler-context] :as ctx}
   node inherited seen depth]
  (check!)
  (when (> (long depth) 128)
    (fail! :query-source/limit :planning))
  (reserve-node! 256)
  (let [source (source-symbol node inherited)]
    (cond
      (instance? Pattern node)
      (do (ensure! (entries-by-source source) :planning)
        (boolean (:descriptor (entries-by-source source))))
      (instance? RuleExpr node)
      (let [name (get-in node [:name :symbol])
            key  [source name]]
        (ensure! (rules-by-name name) :planning)
        ;; Explicit body references already belong to the
        ;; caller's validated native graph. Their definitions
        ;; supply headers here; bodies compile separately.
        (when-not
          (or (contains? (:rule-relations compiler-context)
                         key) (contains? @seen key))
          (vswap! seen conj key)
          (some #(external? ctx % source seen (inc (long depth)))
                (mapcat :clauses
                        (:branches (rules-by-name name))))))
      (or (instance? Or node) (instance? And node)
          (instance? Not node))
      (some #(external? ctx % source seen (inc (long depth)))
            (:clauses node))
      :else false)))

(defn- native-core?
  [{:keys [check! reserve-node! rules-by-name] :as ctx}
   node inherited stack depth]
  ;; Positive acyclic native calls can use the same bounded
  ;; scoped operators as mapped calls. Recursive/negative
  ;; native programs retain their existing core rule node for
  ;; the native evaluator's separate controlled-emission gate.
  (check!)
  (when (> (long depth) 128)
    (fail! :query-source/limit :planning))
  (reserve-node! 256)
  (let [source (source-symbol node inherited)]
    (cond
      (instance? Not node) true
      (instance? RuleExpr node)
      (let [name (get-in node [:name :symbol])
            key  [source name]
            rule (rules-by-name name)]
        (ensure! rule :planning)
        (or (contains? stack key)
            (some #(native-core? ctx % source (conj stack key)
                                 (inc (long depth)))
                  (mapcat :clauses (:branches rule)))))
      (or (instance? Or node) (instance? And node))
      (some #(native-core? ctx % source stack (inc (long depth)))
            (:clauses node))
      :else false)))

(defn- region!
  [{:keys [check! reserve-node! regions]}
   path input-vars live bindings literals inherited]
  (check!)
  (reserve-node!
    (+ 2048 (* 128 (+ (count input-vars) (count live)
                      (count bindings)))))
  (let [id (count @regions)]
    (swap! regions conj
             {:region-id id :path path :input-vars input-vars
              :required-vars live
              :bindings (select-keys bindings input-vars)
              :literal-vars (set/intersection literals input-vars)
              :default-source inherited
              :available-vars input-vars :patterns [] :core-clauses []
              :empty? false})
      id))

(defn- add-core!
  [{:keys [reserve-node! regions]}
   id node path]
  (reserve-node! 512)
  (swap! regions update-in [id :core-clauses] conj
         {:path path :node node
          :literal-terms (::literal-terms (meta node))}))

(defn- site!
  [{:keys [reserve-node! sites]}
   site]
  (reserve-node! 2048)
  (swap! sites conj site))

(defn- bind-pattern-literals [node bindings literals]
  ;; Preserve the original values for scalar operators and rule heads.
  (let [literal? (fn [x]
                   (and (instance? Variable x)
                        (contains? literals (:symbol x))))
        terms    (into {} (keep-indexed
                            (fn [i x]
                              (when (literal? x) [(:symbol x) i])))
                       (:pattern node))]
    (-> node
        (update :pattern
                #(mapv (fn [x]
                         (if (literal? x)
                           (dp/->Constant (get bindings (:symbol x)))
                           x)) %))
        (vary-meta assoc ::literal-terms terms))))

(defn- append-pattern!
  [{:keys [regions reserve-node!]} id source path branch]
  (reserve-node! 1024)
  (swap! regions update-in [id :available-vars]
         into (contract/variables (:clause branch)))
  (swap! regions update-in [id :patterns] conj
         (assoc branch :source-symbol source :origin path)))

(defn- attribute-site!
  [{:keys [check! node-vars next-occurrence!] :as ctx}
   id node path source inherited outside bindings literals lowered]
  (let [child-ids
        (mapv (fn [i branch]
                (check!)
                (let [restored (set (keys (:restore branch)))
                      live     (set/difference (node-vars node) restored)
                      child    (region! ctx (conj path :attribute i)
                                        outside live bindings literals
                                        inherited)]
                  (append-pattern! ctx child source path
                                   (assoc-in branch [:clause :id]
                                             (next-occurrence!)))
                  child))
              (range) (:branches lowered))
        attr (:attribute-variable lowered)]
    (site! ctx {:kind :attribute :path path :node node :parent-region id
                :mode (:mode lowered) :attribute-variable attr
                :exports (node-vars node)
                :required-inputs (if (= :dispatch (:mode lowered)) #{attr} #{})
                :branches child-ids})))

(defn- pattern!
  [{:keys [runtime entries-by-source next-occurrence! children regions] :as ctx}
   id node path inherited outside bindings literals]
  (let [node   (bind-pattern-literals node bindings literals)
        source (source-symbol node inherited)
        entry  (entries-by-source source)]
    (ensure! entry :planning)
    (if-let [descriptor (:descriptor entry)]
      (let [terms   (mapv term (:pattern node))
            clause  {:id (next-occurrence!) :kind :pattern :terms terms}
            lowered (lowering/lower-captured! runtime descriptor clause
                                              bindings outside)]
        (vswap! children conj (:close lowered))
        (cond
          (:empty-proof lowered)
          (do
            (swap! regions assoc-in [id :empty?] true)
            (site! ctx {:kind :empty :path path :parent-region id
                        :proof (:empty-proof lowered)}))

          (= :fixed (:mode lowered))
          (append-pattern! ctx id source path (first (:branches lowered)))

          :else
          (attribute-site! ctx id node path source inherited outside
                           bindings literals lowered)))
      (add-core! ctx id node path))))

(declare body!)

(defn- rule-arguments [branch args outside bindings literals]
  (let [head     (head-vars branch)
        _        (ensure! (= (count head) (count args)) :planning)
        mapping  (zipmap head args)
        bound-by (fn [known]
                   (into #{}
                         (keep (fn [[v [tag x]]]
                                 (when (or (= :const tag)
                                           (and (= :var tag)
                                                (contains? known x)))
                                   v)))
                         mapping))
        constants
        (into {}
              (keep (fn [[v [tag x]]]
                      (cond
                        (= :const tag) [v x]
                        (and (= :var tag)
                             (contains? bindings x)) [v (get bindings x)])))
              mapping)]
    {:head-vars       head
     :arguments       mapping
     :required-inputs (into #{} (map :symbol) (get-in branch [:vars :required]))
     :input-vars      (bound-by outside)
     :constants       constants
     :literal-vars    (bound-by literals)}))

(defn- rule-site!
  [{:keys [rules-by-name compiler-context node-vars regions] :as ctx}
   id node location inherited source outside bindings literals stack depth]
  (let [name (get-in node [:name :symbol])
        rule (rules-by-name name)
        key  [source name]]
    (ensure! rule :planning)
    (if (or (contains? (:rule-relations compiler-context) key)
            (and (not (external? ctx node inherited (volatile! #{}) 0))
                 (native-core? ctx node inherited #{} 0)))
      (add-core! ctx id node location)
      (do
        (when (contains? stack key) (unsupported!))
        (let [args (mapv term (:args node))
              branches
              (mapv
                (fn [j branch]
                  (let [{:keys [head-vars input-vars constants literal-vars]
                         :as   spec}
                        (rule-arguments branch args outside bindings literals)
                        child
                        (body! ctx (:clauses branch)
                               (conj location :rule-branch j)
                               source input-vars (set head-vars)
                               constants literal-vars (conj stack key)
                               (inc (long depth)))]
                    (assoc (dissoc spec :constants :literal-vars)
                           :region-id child)))
                (range) (:branches rule))]
          (site! ctx {:kind :rule :path location :node node :rule rule
                      :parent-region id :exports (node-vars node)
                      :branches branches})
          (when (every? #(:empty? (nth @regions (:region-id %))) branches)
            (swap! regions assoc-in [id :empty?] true)))))))

(defn- sibling-vars [input-vars variables i]
  (reduce-kv (fn [s j vs] (if (= i j) s (set/union s vs)))
             input-vars variables))

(defn- union-site!
  [{:keys [node-vars regions] :as ctx}
   id node location source outside bindings literals stack depth]
  (let [exports  (node-vars node)
        required (into #{} (map :symbol) (get-in node [:rule-vars :required]))
        inputs   (set/intersection outside exports)
        branches
        (mapv (fn [j branch]
                (body! ctx
                       (if (instance? And branch) (:clauses branch) [branch])
                       (conj location :branch j)
                       source inputs exports (select-keys bindings inputs)
                       (set/intersection literals inputs) stack
                       (inc (long depth))))
              (range) (:clauses node))]
    (site! ctx {:kind :union :path location :node node :parent-region id
                :exports exports :required-inputs required :branches branches})
    (when (every? #(:empty? (nth @regions %)) branches)
      (swap! regions assoc-in [id :empty?] true))))

(defn- negation-site!
  [{:keys [node-vars] :as ctx}
   id node location source inherited positive bindings literals stack depth]
  (let [form      (dp/source node)
        form      (if (instance? DefaultSrc (:source node)) form (rest form))
        explicit? (= "not-join" (some-> (first form) name))
        inputs    (if explicit?
                    (node-vars node)
                    (set/intersection positive (node-vars node)))]
    (when (empty? inputs) (unsupported!))
    (if (external? ctx node inherited (volatile! #{}) 0)
      ;; Only fact bodies and bounded scalar qualifications share the
      ;; parent's sessions. Other operators need separate admission.
      (let [kept (without-constant-projections (:clauses node) inputs)]
        (when-not (every? #(or (instance? Pattern %)
                               (and (or (instance? Predicate %)
                                        (instance? Function %))
                                    (expression/flat-scalar? %)))
                          kept)
          (fail! :query-source/unsupported :clauses))
        (let [child (body! ctx kept (conj location :negative)
                           source inputs inputs (select-keys bindings inputs)
                           (set/intersection literals inputs) stack
                           (inc (long depth)))]
          (site! ctx {:kind :negation :path location :node node
                      :parent-region id :exports inputs :required-inputs inputs
                      :branches [child]})))
      (add-core! ctx id
                 (vary-meta node assoc
                            ::negation-inputs inputs
                            ::negation-literals
                            (set/intersection literals inputs))
                 location))))

(defn- grouped-site!
  [{:keys [node-vars runtime parsed entries-by-source] :as ctx}
   id node location source depth]
  (let [{:keys [query clauses] :as spec}
        (grouped/capture! runtime node
                          (:qtimeout parsed)
                          entries-by-source)
        live  (node-vars
                [(:qfind query) (:qwith query)])
        child (body! ctx clauses (conj location :grouped)
                     source #{} live {} #{} #{}
                     (inc (long depth)))]
    (site! ctx (assoc (dissoc spec :clauses)
                      :kind :grouped-query :path location
                      :parent-region id :branches [child]))))

(defn- body!
  [{:keys [check! reserve-node! regions node-vars] :as ctx}
   clauses path inherited input-vars live bindings literals stack depth]
  (check!)
  (when (> (long depth) 128)
    (fail! :query-source/limit :planning))
  (reserve-node! (+ 1024 (* 256 (count clauses))))
  (let [id        (region! ctx path input-vars live bindings literals inherited)
        variables (mapv node-vars clauses)
        producers (mapv (fn [node vs]
                          (cond
                            (or (instance? Pattern node)
                                (instance? RuleExpr node)
                                (instance? Or node)) vs
                            (instance? Function node)
                            (node-vars (:binding node))
                            :else #{}))
                        clauses variables)]
    (swap! regions update-in [id :available-vars]
           #(reduce set/union % variables))
    (doseq [[i node] (map-indexed vector clauses)]
      (check!)
      (reserve-node! 1024)
      (let [location (conj path i)
            source   (source-symbol node inherited)
            outside  (sibling-vars input-vars variables i)]
        (cond
          (instance? Pattern node)
          (pattern! ctx id node location inherited outside bindings literals)
          (and (empty? path)
               (grouped/call? node))
          (grouped-site! ctx id node location source depth)
          ;; The parser only emits And under Or.
          (instance? And node) (fail! :query-source/unsupported :clauses)
          (instance? Or node)
          (union-site! ctx id node location source outside bindings literals
                       stack depth)
          (instance? RuleExpr node)
          (rule-site! ctx id node location inherited source outside
                      bindings literals stack depth)
          (instance? Not node)
          (negation-site! ctx id node location source inherited
                          (sibling-vars input-vars producers i)
                          bindings literals stack depth)
          :else (add-core! ctx id node location))))
    id))

(defn- resolve-region-liveness [regions sites check!]
  (let [parents (into {}
                      (for [{:keys [parent-region branches]} sites
                            branch branches]
                        [(if (map? branch) (:region-id branch) branch)
                         parent-region]))]
    ;; Region IDs are allocated before visiting children.
    (reduce (fn [resolved r]
              (check!)
              (let [parent (get parents (:region-id r))
                    live?  (and (not (:empty? r))
                                (or (nil? parent)
                                    (:live? (nth resolved parent))))]
                (conj resolved (assoc r :parent-region parent :live? live?))))
            [] regions)))

(defn- attach-prefilters!
  [resolved sites owner check! reserve-node!]
  (let [by-parent (group-by :parent-region sites)]
    (mapv (fn [region]
            (let [filters (like-union-prefilters
                            region resolved (get by-parent (:region-id region))
                            check!)]
              (when (seq filters)
                (reserve-node! (+ 256 (* 512 (count filters)))))
              (cond-> (assoc region :owner owner)
                (seq filters) (assoc :source-prefilters filters))))
          resolved)))

(defn- release-annotations! [children tokens]
  (doseq [f (reverse children)] (f))
  (doseq [token tokens] (control/release! token)))

(defn- finish-regions!
  [{:keys [node-vars reserve-node! regions sites runtime compiler-context
           check! tokens children parsed ctl] :as ctx}
   entries rules bindings input-vars]
  (let [live     (node-vars [(:qfind parsed) (:qwith parsed)])
        root     (body! ctx (:qwhere parsed) []
                        (or (:default-source compiler-context) '$)
                        input-vars live bindings
                        (or (:literal-vars compiler-context) #{}) #{} 0)
        _        (reserve-node! (+ 2048 (* 512 (count @regions))))
        resolved (resolve-region-liveness @regions @sites check!)
        closed?  (atom false)
        owner    {:control ctl :query-id (:query-id runtime) :closed? closed?
                  :descriptors (into {} (map (juxt :symbol :descriptor))
                                     entries)}
        result   (attach-prefilters! resolved @sites owner check! reserve-node!)
        held     @tokens
        closes   @children
        close    (rt/own! runtime #(do (reset! closed? true)
                                      (release-annotations! closes held)))]
    {:parsed parsed :root-region root :regions result :sites @sites
     :rules rules :rule-relations (:rule-relations compiler-context)
     :close close}))

(defn- validate-compiler-context!
  [compiler-context entries-by-source rules-by-name bindings check!]
  (when compiler-context
    (ensure! (value/plain-map? compiler-context) :planning)
    (let [{:keys [default-source rule-relations literal-vars]}
          compiler-context
          entry (entries-by-source default-source)]
      (ensure! (and (every? #{:default-source :rule-relations
                              :literal-vars} (keys compiler-context))
                    (shape/source? default-source)
                    (or (nil? entry) (:native entry))
                    (value/plain-map? rule-relations))
               :planning)
      (when (some? literal-vars)
        (ensure! (and (set? literal-vars)
                      (every? #(contains? bindings %) literal-vars))
                 :planning))
      (doseq [[key header] rule-relations]
        (check!)
        (check-rule-header! entries-by-source rules-by-name key
                            header)))))

(defn annotate!
  "Attach stable regions/occurrence IDs and explicit rule/union/attribute
  edges to an engine-owned parsed query. entries contain already validated v2
  descriptors or existing native/collection sources. rules are parser Rule
  records. bindings contains only captured scalar constants, never outer rows.

  The returned parsed query/rules remain private engine nodes. Provider request
  construction uses request!, not serialization of these annotations. Typed
  upstream exports are supplied by the shared planner when forming requests."
  ([runtime parsed entries rules bindings input-vars]
   (annotate! runtime parsed entries rules bindings input-vars nil))
  ([runtime parsed entries rules bindings input-vars compiler-context]
   (let [ctl              (:control runtime)
         check!           #(control/check-active! ctl)
         tokens           (volatile! [])
         children         (volatile! [])
         own!             #(do (vswap! tokens conj %) %)
         regions          (atom [])
         sites            (atom [])
         occurrence       (volatile! 0)
         next-occurrence! (fn [] (check!)
                            (let [id @occurrence]
                              (when (= Long/MAX_VALUE id)
                                (fail! :query-source/limit :planning))
                              (vswap! occurrence (fn [n] (inc (long n)))) id))
         reserve-node!    #(own! (control/reserve! ctl {:retained-bytes %}))]
     (try
       (ensure! (and (instance? datalevin.parser.Query parsed)
                     (vector? entries)
                     (vector? rules)
                     (every? #(instance? Rule %) rules)
                     (value/plain-map? bindings)
                     (set? input-vars))
                :planning)
       (ensure! (and (every? shape/free-var? input-vars)
                     (reduce-kv (fn [_ v _] (if (contains? input-vars v) true
                                              (reduced false)))
                                true bindings))
                :planning)
       (own! (rt/charge-copy! runtime [bindings input-vars]))
       (reserve-node! (+ 4096 (* 1024 (count entries)) (* 1024 (count rules))))
       (let [entries-by-source (reduce (fn [by-source entry]
                                         (assoc by-source (:symbol entry)
                                                entry)) {} entries)
             rules-by-name     (reduce (fn [by-name rule]
                                         (assoc by-name
                                                (get-in rule [:name :symbol])
                                                rule))
                                       {} rules)
             bindings          (value/owned-copy bindings check!)
             node-vars         #(vars % check! reserve-node!)]
         (ensure! (and (= (count entries-by-source) (count entries))
                       (= (count rules-by-name) (count rules)))
                  :planning)
         (validate-compiler-context! compiler-context entries-by-source
                                     rules-by-name bindings check!)
         (doseq [entry entries]
           (own! (rt/charge-metadata! runtime (:symbol entry) :inputs))
           (ensure! (shape/source? (:symbol entry)) :planning))
         (finish-regions!
           {:runtime runtime :parsed parsed :compiler-context compiler-context
            :entries-by-source entries-by-source :rules-by-name rules-by-name
            :ctl ctl :check! check! :reserve-node! reserve-node!
            :regions regions :sites sites :node-vars node-vars
            :next-occurrence! next-occurrence! :tokens tokens
            :children children}
           entries rules bindings input-vars))
       (catch Throwable e
         (release-annotations! @children @tokens)
         (throw e))))))

(defn predicate-clauses
  "Export only binary scalar predicates within this conjunction and visible
  fact variables. Captured scalar bindings may become constants; potential
  producers and values from another scope never become predicate constants."
  [region variables]
  (let [bindings
        (:bindings region)
        base (value/add-charge
               1 (reduce max -1 (map (comp :id :clause) (:patterns region))))]
    (into []
      (keep-indexed
        (fn [i {:keys [node]}]
          (let [operator ({'= := 'not= :not= '< :< '<= :<= '> :> '>= :>=
                           'like :like 'not-like :not-like 'in :in
                           'not-in :not-in} (get-in node [:fn :symbol]))
                args     (:args node)]
            (when (and (instance? Predicate node)
                       operator
                       (= 2 (count args))
                       (every? #(or (instance? Variable %)
                                    (instance? Constant %)) args))
              (let [args (mapv #(if (and (instance? Variable %)
                                         (contains? bindings (:symbol %)))
                                 [:const (get bindings (:symbol %))] (term %))
                               args)
                    used (into #{} (keep #(when (= :var (first %)) (second %)))
                               args)]
                (when (and (seq used)
                           (set/subset? used variables))
                  (let [id (value/add-charge (long i) base)]
                    (when-not (value/at-most? id Long/MAX_VALUE)
                      (fail! :query-source/limit :planning))
                    {:id id :kind :predicate :operator operator
                     :semantics-version 1 :args args})))))))
      (:core-clauses region))))

(defn- source-request!
  [runtime region entry context available-inputs maximum
   {:keys [clauses variables predicates needed inputs tokens]}]
  (let [ctl        (:control runtime)
        check!     #(control/check-active! ctl)
        alias      (:symbol entry)
        descriptor (:descriptor entry)
        patterns   (clauses alias)
        visible    (variables alias)]
    (ensure! (and descriptor
                  (seq patterns)
                  (identical? descriptor
                              (get-in region [:owner :descriptors alias])))
             :planning)
    (ensure! (and (identical? ctl (:control context))
                  (= (:query-id runtime) (:query-id context))
                  (every? #(contains? context %) [:spi-version :features
                                                  :query-id :authorization
                                                  :consistency :control
                                                  :limits])
                  (= (control/limits ctl) (:limits context))
                  (= 2 (:spi-version context)))
             :planning)
    (let [exported
          (into patterns
                (keep (fn [[p used]] (when (set/subset? used visible)
                                       p))) predicates)
          clauses (into exported
                        (when
                          (contains?
                            (:datalevin.query.source/predicate-prefilters
                              descriptor) :like-any)
                          (filter #(set/subset? (contract/variables %) visible)
                                  (:source-prefilters region))))
          output  {:source-symbol alias :region-id (:region-id region)
                   :scope-id (get-in descriptor [:scope :id])
                   :clauses clauses :bindings
                     (select-keys (:bindings region) (set/union visible inputs))
                   :available-inputs available-inputs
                   :required-vars (if needed (set/intersection visible needed)
                                    visible)
                   :max-alternatives maximum
                   :demand {:quality :exact :ordering [] :offset 0 :limit nil}}
          token   (rt/charge-copy! runtime output)]
      (vswap! tokens conj token)
      (merge (select-keys context [:spi-version :features :query-id
                                   :authorization :consistency :control
                                   :limits])
             (value/owned-copy output check!)
             {:source-descriptor descriptor}))))

(defn- available-input-vars! [runtime region available-inputs check!]
  (let [token (rt/charge-metadata! runtime available-inputs :planning)]
    (try
      (ensure! (vector? available-inputs) :planning)
      (when (seq available-inputs) (contract/binding-columns!
                                     available-inputs check!))
      (let [inputs (into #{} (map :variable) available-inputs)]
        (ensure! (set/subset? inputs (:available-vars region)) :planning)
        inputs)
      (finally (control/release! token)))))

(defn- request-exports [region variables check!]
  (when (empty? (:path region))
    ;; A variable used by two aliases must cross the provider boundary. A
    ;; repeated variable within a single source can stay inside its fragment.
    (let [shared (when (< 1 (count variables))
                   (keep (fn [[v n]] (when (< 1 (long n)) v))
                         (frequencies (mapcat identity (vals variables)))))]
      (into (set/union (:required-vars region) (:input-vars region)
                       (vars (mapv :node (:core-clauses region)) check!
                             (constantly nil)))
            shared))))

(defn requests!
  "Build all flat requests for a live region using one analysis of its source
  and shared variables."
  [runtime region entries context-for available-inputs maximum]
  (let [ctl      (:control runtime)
        check!   #(control/check-active! ctl)
        owner    (:owner region)
        patterns (:patterns region)]
    (ensure! (and (identical? ctl (:control owner))
                  (= (:query-id runtime) (:query-id owner))
                  (not @(:closed? owner))
                  (:live? region)
                  (integer? maximum)
                  (<= 1 maximum Long/MAX_VALUE))
             :planning)
    (if (empty? patterns)
      []
      (let [scratch (control/reserve!
                      ctl {:retained-bytes (+ 1024 (* 512 (count patterns)))})
            tokens  (volatile! [])]
        (try
          (let [clauses (reduce (fn [groups {:keys [source-symbol clause]}]
                                  (update groups source-symbol (fnil conj [])
                                          clause))
                                {} patterns)
                sources (filterv #(and (:descriptor %)
                                       (contains? clauses (:symbol %)))
                                 entries)]
            (if (empty? sources)
              []
              (let [inputs    (available-input-vars! runtime region
                                                     available-inputs check!)
                    variables (update-vals clauses
                                           #(into
                                             #{} (mapcat contract/variables) %))
                    predicates
                    (when (seq (:core-clauses region))
                      (let [visible (if (= 1 (count sources))
                                      (variables
                                        (:symbol (first sources)))
                                      (into #{} cat
                                            (vals variables)))]
                        (mapv (juxt identity contract/variables)
                              (predicate-clauses region visible))))
                    index     {:clauses clauses :variables variables
                               :predicates predicates :inputs inputs
                               :needed (request-exports region variables check!)
                               :tokens tokens}
                    requests  (mapv #(source-request! runtime region %
                                                      (context-for %)
                                                      available-inputs maximum
                                                      index)
                                    sources)]
                (retain-all! runtime @tokens)
                requests)))
          (catch Throwable e (run! control/release! @tokens) (throw e))
          (finally (control/release! scratch)))))))

(defn request!
  "Build one source's flat planning envelope from its region annotation."
  [runtime region entry context available-inputs maximum]
  (or (first (requests! runtime region [entry] (constantly context)
                        available-inputs maximum))
      (fail! :query-source/invalid :planning)))
