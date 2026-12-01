;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.histogram
  "Static-data cardinality baseline for single-valued relational attributes."
  (:require [datalevin.constants :as c]
            [datalevin.datom :as datom]
            [datalevin.db :as db]
            [datalevin.interface :as i]
            [datalevin.validate :as validate])
  (:import [datalevin.storage Store]
           [java.lang.ref WeakReference]))

(defn- buckets [ordered total target]
  ;; Keep equal values together. A bucket stores its actual mass when a tie
  ;; spans a quantile boundary.
  (loop [entries (seq ordered) rank 0 boundary 1 bucket nil result []]
    (if-let [[v n] (first entries)]
      (let [end (+ rank n)
            b {:lo (if bucket (:lo bucket) v) :hi v
               :rows (+ (get bucket :rows 0) n) :ndv (inc (get bucket :ndv 0))}]
        (if (>= (* end target) (* boundary total))
          (recur (next entries) end (inc (quot (* end target) total)) nil (conj result b))
          (recur (next entries) end boundary b result)))
      (cond-> result bucket (conj bucket)))))

(defn summarize
  "Full-population MCVs and disjoint equi-depth residual buckets from value counts."
  [freq target]
  (when-not (pos-int? target) (throw (ex-info "Expected positive statistics target" {:target target})))
  (let [n (reduce + 0 (vals freq))
        ndv (count freq)
        least (reduce min Long/MAX_VALUE (vals freq))
        ;; Keep complete small domains. In a larger domain, spending MCV slots
        ;; on equiprobable values offers no additional information.
        mcv (into {} (take target)
                  (sort-by (juxt (comp - val) key)
                           (if (<= ndv target) freq
                               (filter #(> (val %) least) freq))))
        rest-n (- n (reduce + 0 (vals mcv)))]
    {:n n :ndv ndv :mcv mcv :residual rest-n
     :buckets (buckets (sort-by key (apply dissoc freq (keys mcv))) rest-n target)}))

(defn- owner [database]
  (let [store (:store database)]
    (when-not (instance? Store store)
      (throw (ex-info "Histogram collection requires a local store" {})))
    (i/kv-info (.-lmdb ^Store store))))

(defn- column-frequencies [database attr]
  ;; Stream the AVE slice. Materializing millions of datoms through the DB
  ;; read cache would retain entire fact columns during synopsis collection.
  (validate/validate-indexed-attr (db/-schema database) attr)
  (if (db/pending-tx-cache? database)
    (frequencies (map :v (db/-datoms database :ave attr)))
    (let [counts (volatile! (transient {}))]
      (i/size-filter (:store database) :ave
                     (fn [d]
                       (let [v (:v d)]
                         (vreset! counts (assoc! @counts v (inc (long (get @counts v 0))))))
                       true)
                     (datom/datom c/e0 attr c/v0) (datom/datom c/emax attr c/vmax))
      (persistent! @counts))))

(defn analyze
  "Collect a fresh catalog on a quiescent database. Each relation declares
  a non-null, single-valued anchor, its columns, and optional FK destinations."
  [database relations target]
  (let [schema (db/-schema database)
        _ (doseq [[rel {:keys [anchor columns references]}] relations]
            (when-not (and anchor (every? (set (cons anchor columns)) (keys references)))
              (throw (ex-info "Expected an anchor and declared reference columns" {:relation rel}))))
        cols (for [[rel {:keys [anchor columns references]}] relations
                   a (distinct (cons anchor columns))]
               (do
                 (when-not (and (contains? schema a)
                                (or (nil? (get references a)) (= :db.type/ref (:db/valueType (schema a))))
                                (not= :db.cardinality/many (:db/cardinality (schema a)))
                                (#{:db.type/long :db.type/double :db.type/string :db.type/ref
                                   :db.type/boolean :db.type/instant} (:db/valueType (schema a))))
                   (throw (ex-info "Unsupported histogram column" {:attribute a})))
                 [a (assoc (summarize (column-frequencies database a) target)
                           :relation rel :references (get references a))]))
        entries (vec cols)
        stats (into {} entries)
        sizes (into {} (for [[rel {:keys [anchor]}] relations] [rel (:n (stats anchor))]))]
    (when-not (= (count stats) (count entries))
      (throw (ex-info "Column belongs to multiple relations" {})))
    (doseq [[a {:keys [relation references n]}] entries]
      (when (or (> n (sizes relation)) (and references (not (contains? sizes references))))
        (throw (ex-info "Invalid relation or foreign-key declaration" {:attribute a}))))
    (with-meta {:columns stats :rows sizes :target target}
      {::owner (WeakReference. (owner database)) ::schema schema})))

(defn with-estimator
  "Construct a DB view for a paired trial. Both join arms share terminal-probe
  policy. A fresh catalog or policy gets its own optimizer cache identity."
  [database catalog base joins]
  (when-not (and (some? (::owner (meta catalog)))
                 (identical? (owner database) (.get ^WeakReference (::owner (meta catalog))))
                 (= (db/-schema database) (::schema (meta catalog)))
                 (#{:histogram :exact} base) (#{:synopsis :one-hop} joins))
    (throw (ex-info "Invalid catalog or estimator arm" {:base base :joins joins})))
  (db/with-runtime-opts database
    (assoc (db/runtime-opts database) :terminal-join-probe? false
           ::policy {:catalog catalog :base base :joins joins})))

(defn policy [database] (db/runtime-opt database ::policy))

(defn column [catalog attr]
  (or (get-in catalog [:columns attr])
      (throw (ex-info "Column missing from ANALYZE catalog" {:attribute attr}))))

(defn equality [{:keys [mcv residual ndv]} v]
  (get mcv v (/ (double residual) (max 1 (- ndv (count mcv))))))

(defn- string-position [^String lo ^String hi ^String v]
  ;; Remove the common prefix and map the next eight UTF-16 units to a
  ;; monotone scalar. Zero terminates a string, below every encoded character.
  (let [prefix (loop [i 0]
                 (if (and (< i (.length lo)) (< i (.length hi))
                          (= (.charAt lo i) (.charAt hi i)))
                   (recur (inc i)) i))
        scalar (fn [^String s]
                 (reduce (fn [acc i]
                           (+ (* 65537.0 acc)
                              (if (< i (.length s)) (inc (int (.charAt s i))) 0)))
                         0.0 (range prefix (+ prefix 8))))
        a (scalar lo) b (scalar hi)]
    (if (< a b) (/ (- (scalar v) a) (- b a)) 0.5)))

(defn- position [lo hi v]
  (cond
    (number? lo) (/ (double (-' v lo)) (double (-' hi lo)))
    (inst? lo) (position (inst-ms lo) (inst-ms hi) (inst-ms v))
    (string? lo) (string-position lo hi v)
    :else 0.5))

(defn- cdf [{:keys [n buckets mcv]} v inclusive?]
  (cond
    (identical? v c/v0) 0
    (identical? v c/vmax) n
    :else
    (+ (reduce-kv (fn [s k cnt]
                    (let [c (compare k v)]
                      (if (or (neg? c) (and inclusive? (zero? c))) (+ s cnt) s)))
                  0 mcv)
       (reduce (fn [s {:keys [lo hi rows ndv]}]
                 (let [l (compare v lo) h (compare v hi) eq (/ (double rows) ndv)]
                   (+ s (cond (neg? l) 0 (pos? h) rows
                              (zero? l) (if inclusive? eq 0)
                              (zero? h) (if inclusive? rows (- rows eq))
                              :else (+ (* (position lo hi v) (- rows eq))
                                       (if inclusive? eq 0))))))
               0 buckets))))

(defn restriction [col {:keys [val range]}]
  (cond (some? val) (equality col val)
        (= :empty-range range) 0
        range (min (:n col)
                   (reduce + 0 (for [[[lc lo] [hc hi]] range]
                                 (if (and (= lo hi) (= :closed lc hc))
                                   (equality col lo)
                                   (max 0 (- (cdf col hi (= hc :closed))
                                             (cdf col lo (= lc :open))))))))
        :else (:n col)))

(defn clause-count [catalog e {:keys [attr] :as clause}]
  (let [col (column catalog attr) n (restriction col clause)]
    ;; An estimate of zero must never prove emptiness to the execution engine.
    (max 1 (long (Math/ceil (if (int? e)
                              (/ (double n) (max 1 (get-in catalog [:rows (:relation col)])))
                              (double n)))))))

(defn star-size [catalog e node]
  (let [clauses (concat (:bound node) (:free node))
        rels (set (map #(:relation (column catalog (:attr %))) clauses))]
    (when-not (= 1 (count rels))
      (throw (ex-info "Entity spans multiple declared relations" {:entity e :relations rels})))
    (let [n (if (int? e) 1 (max 1 (get-in catalog [:rows (first rels)])))]
      (max 1 (long (Math/ceil
                     (reduce (fn [s {:keys [count pred]}]
                               (* s (min 1.0 (/ (double count) n)) (if pred (/ 1.0 3) 1)))
                             (double n) clauses)))))))

(defn equijoin
  "Unfiltered matching pair count. Match common MCVs exactly and bound the
  residual using both directions of the containment assumption (eqjoinsel)."
  [a b]
  (let [ma (:mcv a) mb (:mcv b)
        shared (filter #(contains? mb %) (keys ma))
        matches (reduce + 0.0 (map #(* (double (ma %)) (mb %)) shared))
        residual (fn [x y]
                   (let [k (count shared)
                         unmatched (- (:n x) (:residual x) (reduce + 0 (map (:mcv x) shared)))
                         other-y (- (:n y) (reduce + 0 (map (:mcv y) shared)))]
                     (+ (/ (* (double unmatched) (:residual y)) (max 1 (- (:ndv y) (count (:mcv y)))))
                        (/ (* (double (:residual x)) other-y) (max 1 (- (:ndv y) k))))))]
    (if (and (seq ma) (seq mb))
      (+ matches (min (residual a b) (residual b a)))
      (/ (* (double (:n a)) (:n b)) (max 1 (:ndv a) (:ndv b))))))

(defn join-sizes [catalog link-e {:keys [type attr attrs tgt]} prev-size target-plan]
  (let [right (column catalog (or attr (attrs tgt)))
        fk-rows (when (#{:ref :_ref} type)
                  (or (get-in catalog [:rows (:references right)])
                      (throw (ex-info "Reference needs a declared target relation" {:attribute attr}))))
        degree (case type
                 :ref 1.0
                 :_ref (/ (double (:n right)) (max 1 fk-rows))
                 :val-eq (let [left (column catalog (attrs link-e))]
                           (/ (equijoin left right) (max 1 (:n left)))))
        raw (* (double prev-size) degree)
        population (if (= :ref type) fk-rows (:n right))
        selectivity (if target-plan (min 1.0 (/ (double (:size target-plan)) (max 1 population))) 1.0)]
    [(when-not (= type :ref) (max 1 (long (Math/ceil raw))))
     (max 1 (long (Math/ceil (* raw selectivity))))]))
