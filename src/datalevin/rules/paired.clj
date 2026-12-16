(ns ^:no-doc datalevin.rules.paired
  "Combine compatible stages in a bounded recursive component."
  (:require
   [clojure.walk :as walk]
   [datalevin.db :as db]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.rules.clause :as clause]
   [datalevin.rules.fusion :as fusion])
  (:import
   [datalevin.db DB]
   [java.util List]))

(defn- shared-facts?
  "Re-reading the facts by entity must recover the exact original values."
  [facts entity]
  (let [database qu/*implicit-source*]
    (and (seq facts)
         (instance? DB database)
         (not (db/pending-tx-cache? database))
         (every? (fn [[e a]]
                   (when-let [spec (get (db/-schema database) a)]
                     (and (= entity e)
                          (not= :db.cardinality/many (:db/cardinality spec))
                          (not (:db/noindex spec)))))
                 facts))))

(defn- assignments?
  "All operands must be available and each binding must be fresh."
  [vars forms]
  (and (every? shape/binding-var? vars)
       (apply distinct? vars)
       (loop [bound (set vars)
              todo  forms]
         (if-let [[expr out] (first todo)]
           (when (and (not (bound out))
                      (every? bound (shape/collect-fn-arg-vars (rest expr))))
             (recur (conj bound out) (next todo)))
           true))))

(defn- parts
  [body]
  (let [facts (filterv shape/variable-eav-pattern? body)
        calls (filterv seq? body)
        exprs (filterv fusion/scalar? body)]
    (when (= (count body) (+ (count calls) (count facts) (count exprs)))
      [facts calls exprs])))

(defn- combine
  "The producer projects round, entity, selector and a computed value.
  Bind both selected input rows first. Share only the round and entity
  facts across copies, giving all private variables fresh names."
  [[head & body] [output & consumer]]
  (let [[rule t id tag result] head
        [facts sources exprs]  (parts body)
        [again calls tail]     (parts consumer)
        [source st key & args] (first sources)
        [[_ _ _ x left] [_ _ _ y right]] calls
        fields (map #(nth % 2) facts)]
    (when (and (= 5 (count head))
               (= 1 (count sources))
               (= [st key] [t tag])
               (= 2 (count calls))
               (every? #(and (= 5 (count %))
                             (= [rule t id] (take 3 %)))
                       calls)
               (instance? Long x)
               (instance? Long y)
               (not= x y)
               (= facts again)
               (shared-facts? facts id)
               (= result (second (peek exprs)))
               (every? #(#{'+ '- '*} (ffirst %)) exprs)
               (assignments? (concat [t id tag] fields args) exprs)
               (assignments? (concat [t id left right] fields) tail))
      (let [private (concat args (map second (butlast exprs)))
            copy    (fn [k out]
                      (let [names (zipmap private
                                          (repeatedly #(gensym "?local")))]
                        (walk/postwalk-replace
                          (assoc names tag k result out)
                          (into [(first sources)] exprs))))
            a       (copy x left)
            b       (copy y right)]
        {:source source
         :keys   #{x y}
         :body   (into [output]
                       (concat facts [(first a) (first b)]
                               (rest a) (rest b) tail))}))))

(defn- stable?
  [{:keys [initial later]}]
  (and (= 1 (count initial))
       (= initial later)
       (zero? (clause/required-count initial))))

(defn- reduction-input
  "Require a unique entity witness and arithmetic bindings without
  filters. A failed predicate in either rule could drop the other result."
  [{:keys [initial paired] :as stage}]
  (when (and (not paired)
             (stable? stage))
    (let [{:keys [ops inputs]} (clause/aggregate-plan initial)
          [t value id :as projection] (first inputs)
          [facts calls forms] (parts (rest (first initial)))
          [source round & args :as call] (first calls)
          vars (into (into [id] (map last) facts) (rest call))
          used (set (rest (ffirst forms)))]
      (when (and (= 2 (count ops))
                 (nil? (first ops))
                 (#{'avg 'sum} (second ops))
                 (= 3 (count projection))
                 (= 1 (count calls))
                 (= t round)
                 (seq args)
                 (seq facts)
                 (every? #(= id (first %)) facts)
                 (<= 3 (count forms) 16)
                 ;; Resolve the same star and model before arithmetic.
                 (some used (rest call))
                 (some used (cons id (map last facts)))
                 (= value (second (peek forms)))
                 (every? #(#{'+ '- '*} (ffirst %)) forms)
                 (assignments? vars forms))
        {:source source :vars vars :facts facts :forms forms
         :op (second ops) :projection projection :arity (count call)}))))

(defn- append-bindings
  "Reuse a common arithmetic prefix. Compare literals with Java equality
  to distinguish numeric types and the two signs of zero. Keep separate
  final bindings so both aggregates have distinct input positions."
  [left right]
  (loop [names (zipmap (:vars right) (:vars left))
         lhs   (:forms left)
         rhs   (:forms right)
         out   []]
    (if-let [[expr v] (first rhs)]
      (let [args (mapv #(get names % %) expr)
            [other result] (first lhs)]
        (if (and (next rhs)
                 (= (count args) (count other))
                 (every? true? (map #(.equals ^Object %1 %2) args other)))
          (recur (assoc names v result) (next lhs) (next rhs) out)
          (let [fresh (gensym "?term")]
            (recur (assoc names v fresh) nil (next rhs)
                   (conj out [(apply list args) fresh])))))
      out)))

(defn combine-reductions
  "Combine adjacent reductions into an ordinary two-aggregate rule head.
  The caller checks the model cardinality in each round."
  [rules same left right]
  (when-let [a (reduction-input left)]
    (when-let [b (reduction-input right)]
      (let [source (:source a)
            facts  (:facts a)
            [t value id] (:projection a)]
        (when (and (= source (:source b))
                   (= #{source} (same (:name left)) (same (:name right)))
                   (= (:arity a) (:arity b) (count (ffirst (rules source))))
                   (= (map second facts) (map second (:facts b)))
                   (shared-facts? facts id))
          (let [tail   (append-bindings a b)
                branch (first (:initial left))
                head   (concat (first branch) [(gensym "?result")])
                body   (into (assoc branch 0 head) tail)
                ops    [nil (:op a) (:op b)]
                inputs [t value (second (peek tail)) id]]
            {:source source
             :ops    ops
             :forms  (with-meta [body]
                       {::clause/aggregate {:ops ops :inputs [inputs]}})}))))))

(defn plan
  "Only eliminate an unobserved same-round producer. Keep its original
  stage available when a selector is missing or an extra row appears."
  [stages requested same aliases]
  (reduce-kv
    (fn [out ^long i {consumer :name branches :initial :as stage}]
      (if (and (clause/aggregate-plan branches)
               (stable? stage)
               (pos? i))
        (let [j        (dec i)
              producer (stages j)
              id       (:name producer)]
          (if-let [{:keys [source keys body]}
                   (when (and (not= id requested)
                              (not (contains? aliases id))
                              (not (clause/aggregate-plan (:initial producer)))
                              (stable? producer)
                              (= #{id} (same consumer))
                              (= 1 (count (filter #(contains? % id)
                                                  (vals same)))))
                     (combine (first (:initial producer)) (first branches)))]
            (if (= #{source} (same id))
              (-> out
                  (assoc-in [j :skip-pair] [source keys])
                  (assoc-in [i :paired]
                            [id (with-meta [body] (assoc (meta branches)
                                                         ::ordered true))]))
              out)
            out))
        out))
    stages stages))

(defn available?
  "Require exactly one row per selector in this round. Otherwise evaluating
  both lookups first could hide errors or drop bindings in the producer."
  [rels [source selectors]]
  (let [^List rows (:tuples (rels source))]
    (when (= 2 (count rows))
      (let [^objects a (.get rows 0)
            ^objects b (.get rows 1)]
        (and (= (aget a 0) (aget b 0))
             (instance? Long (aget a 1))
             (instance? Long (aget b 1))
             (= selectors (set [(aget a 1) (aget b 1)])))))))
