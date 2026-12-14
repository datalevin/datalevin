(ns ^:no-doc datalevin.rules.paired
  "Inline two keyed reads of a scalar rule into its only aggregate consumer."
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

(defn plan
  "Only eliminate an unobserved same-round producer. Keep its original
  stage available when a selector is missing or an extra row appears."
  [stages requested same aliases]
  (reduce-kv
    (fn [out i {consumer :name branches :initial :as stage}]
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
