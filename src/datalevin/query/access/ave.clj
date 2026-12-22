;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.access.ave
  "AVE access paths for ordered and unordered bounded queries."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.parser :as dp]
   [datalevin.query.access :as access]
   [datalevin.query.optimizer.range :as ranges]
   [datalevin.query.plan.index-ir :as index])
  (:import
   [datalevin.datom Datom]
   [datalevin.parser Constant FindRel Pattern Predicate Variable]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private ^:const ^long default-batch-size 1024)

(declare discover-plans)

(deftype AVECursor [db attr reverse? ordered? start-value ^long batch-size
                    max-candidates state closed?]

  access/IAccessCursor
  (-next-batch [_]
    (if @closed?
      (access/->AccessBatch (FastList.) nil true)
      (let [{:keys [frontier emitted]}
            @state

            cursor       frontier
            continuation (:continuation cursor)
            cursor-v     (:key continuation)
            cursor-n     (long (or (:ties continuation) 0))
            seek-value   (if (some? cursor-v) cursor-v start-value)
            remaining    (when (some? max-candidates)
                           (max 0 (- (long max-candidates)
                                     (long emitted))))
            page-size    (long
                           (if (some? remaining)
                             (min batch-size (long remaining))
                             batch-size))
            requested    (+ page-size cursor-n 1)
            ^java.util.List found
            (if (zero? page-size)
              (FastList.)
              (if reverse?
                (db/-rseek-datoms db :ave attr seek-value
                                  nil requested)
                (db/-seek-datoms db :ave attr seek-value
                                 nil requested)))
            size         (.size found)
            start
            (long
              (loop [i 0]
                (if (and (some? cursor-v)
                         (< i size)
                         (< i cursor-n)
                         (= cursor-v
                            (.-v ^Datom (.get found i))))
                  (recur (unchecked-inc-int i))
                  i)))
            end          (long (min size (+ start page-size)))
            boundary     (when (< start end)
                           (.-v ^Datom (.get found (dec end))))
            boundary-count
            (long
              (if (some? boundary)
                (loop [i (dec end)
                       n 0]
                  (if (and (<= start i)
                           (= boundary (.-v ^Datom (.get found i))))
                    (recur (dec i) (unchecked-inc n))
                    n))
                0))
            consumed-ties
            (if (= boundary cursor-v)
              (+ cursor-n boundary-count)
              boundary-count)
            more?        (< end size)
            exhausted?   (and (pos? page-size)
                              (not more?)
                              (< size requested))
            boundary-complete?
            (and ordered?
                 (some? boundary)
                 (or exhausted?
                     (and more?
                          (not= boundary
                                (.-v ^Datom (.get found end))))))
            tuples       (FastList. (int (- end start)))
            frontier     (when (some? boundary)
                           (access/->AccessFrontier
                             {:key boundary :ties consumed-ties}
                             (when boundary-complete? boundary)))]
        (loop [i start]
          (when (< i end)
            (let [^Datom datom (.get found i)]
              (.add tuples
                    (object-array [(.-e datom) (.-v datom)]))
              (recur (unchecked-inc-int i)))))
        (vreset! state {:frontier frontier
                        :emitted  (+ (long emitted) (.size tuples))})
        (when exhausted? (vreset! closed? true))
        (access/->AccessBatch tuples frontier exhausted?))))

  (-close-cursor [_]
    (vreset! closed? true)))

(defrecord AVEAccessMethod []
  access/IAccessMethod
  (-access-plans [_ planning-context]
    (discover-plans planning-context))

  (-open-access [_ path _demand _bounds work source]
    (let [{:keys [db start-value batch-size]} (:options path)
          {:keys [attribute direction]} (get-in path [:physical-ir :input])
          db             (or source db)
          requested-size (long (or (:sample-size work)
                                   (:batch-size work)
                                   batch-size
                                   default-batch-size))]
      (AVECursor. db attribute (identical? direction :desc)
                  (contains? (:capabilities path) :exact-frontier) start-value
                  (max 1 requested-size)
                  (:max-candidates work)
                  (volatile! {:frontier (:resume work)
                              :emitted  (long (or (:emitted work) 0))})
                  (volatile! false))))

  (-frontier-satisfies? [_ path demand frontier cutoff]
    (when-some [certificate (:certificate frontier)]
      (when (access/adaptive-top-k? path demand)
        (let [direction (get-in path [:physical-ir :input :direction])
              c         (compare certificate (:primary-value cutoff))]
          (if (identical? direction :desc)
            (not (pos? c))
            (not (neg? c))))))))

(def access-method (->AVEAccessMethod))

(defn- scan-path [db attr direction order-term]
  (assoc
    (access/->AccessPath
      :ave access-method
      (if order-term :ordered-scan :unordered-scan)
      (when order-term [[order-term direction]])
      (if order-term
        #{:complete :ordered :resumable :monotone :tie-complete :exact-frontier}
        #{:complete :resumable})
      {:db db :start-value nil :batch-size default-batch-size}
      (access/access-policy :resumable :planning))
    :quality :exact
    :physical-ir (index/cursor attr direction)))

(defn ordered-template
  "Certify the order of unseen keys against the current schema. Prepared
  readers can retain the template for that schema without retaining a DB."
  [schema attr direction order-term]
  (let [props (get schema attr)]
    (when (and (not (:db/noindex props))
               (ranges/exact-inequality-range? (:db/valueType props)))
      (scan-path nil attr direction order-term))))

(defn bind-start
  "Check the actual endpoint on each invocation of a prepared template."
  [template schema attr start]
  (when (or (nil? start)
            (ranges/exact-inequality-bound? (get-in schema [attr :db/valueType])
                                            start))
    (assoc-in template [:options :start-value] start)))

(defn ordered-path
  ([db attr direction start-value]
   (ordered-path db attr direction start-value attr))
  ([db attr direction start-value order-term]
   (let [schema (when db (db/-schema db))]
     (some-> (ordered-template schema attr direction order-term)
             (bind-start schema attr start-value)
             (assoc-in [:options :db] db)))))

(defn- finite-limit?
  [limit]
  (and (some? limit)
       (not= -1 limit)))

(defn- ordered-projection?
  [find-elements order input-values]
  ;; Pull may be deferred until after selection only when ordering reads
  ;; ordinary projected values. Its pattern must also be available without
  ;; evaluating the residual where clauses.
  (and (every?
         #(or (instance? Variable %)
              (and (dp/pull? %)
                   (let [pattern (:pattern %)]
                     (or (instance? Constant pattern)
                         (contains? input-values (:symbol pattern))))))
         find-elements)
       (every?
         (fn [order-var]
           (instance? Variable
                      (first (filter #(= order-var
                                         (first (dp/-find-vars %)))
                                     find-elements))))
         (take-nth 2 order))))

(defn- first-order-key
  [order]
  (when-let [order-var (first order)]
    (when (symbol? order-var)
      [order-var (if (keyword? (second order)) (second order) :asc)])))

(defn free-pattern
  "A default-source scan produces two distinct, previously unbound columns.
  Repeated variables and input bindings require additional equality checks."
  [bound clause]
  (when-let [[e a v] (dp/variable-attribute-pattern clause)]
    (let [entity (:symbol ^Variable e)
          value  (:symbol ^Variable v)]
      (when (and entity
                 value
                 (not= entity value)
                 (not (contains? bound entity))
                 (not (contains? bound value)))
        {:entity entity :attr (:value ^Constant a) :value value}))))

(defn- scan-pattern [schema bound clause]
  (when-let [{:keys [attr] :as pattern} (free-pattern bound clause)]
    (let [props      (get schema attr)
          value-type (:db/valueType props)]
      ;; Resuming by value/tie equality requires a scalar or tuple.
      (when (and (not (:db/noindex props))
                 (or (c/tuple-value-types value-type)
                     (= :db.type/tuple value-type)))
        pattern))))

(defn- scan-expression [parsed-q i clause {:keys [entity value]}]
  (access/map->AccessExpr
    {:method            :ave
     :covers            #{clause}
     :covered-originals #{(nth (:qorig-where parsed-q) i)}
     :requires          #{}
     :produces          #{entity value}
     :join-vars         #{entity}
     :cols              [entity value]
     :source            '$}))

(defn- term-value
  [values term]
  (cond
    (instance? Constant term) (:value ^Constant term)
    (instance? Variable term) (get values (:symbol ^Variable term) ::none)
    :else                     ::none))

(defn- ordered-range-start
  [parsed-q values order-var direction]
  (some
    (fn [clause]
      (when (instance? Predicate clause)
        (let [op   (access/static-call-name values clause)
              args (:args ^Predicate clause)
              lhs  (first args)
              rhs  (second args)
              lvar (when (instance? Variable lhs) (:symbol ^Variable lhs))
              rvar (when (instance? Variable rhs) (:symbol ^Variable rhs))]
          (cond
            (and (identical? direction :desc)
                 (= lvar order-var)
                 (#{'< '<=} op))
            (let [v (term-value values rhs)] (when-not (= ::none v) v))

            (and (identical? direction :desc)
                 (= rvar order-var)
                 (#{'> '>=} op))
            (let [v (term-value values lhs)] (when-not (= ::none v) v))

            (and (identical? direction :asc)
                 (= lvar order-var)
                 (#{'> '>=} op))
            (let [v (term-value values rhs)] (when-not (= ::none v) v))

            (and (identical? direction :asc)
                 (= rvar order-var)
                 (#{'< '<=} op))
            (let [v (term-value values lhs)] (when-not (= ::none v) v))

            :else nil))))
    (:qwhere parsed-q)))

(defn- scan-request [parsed-q values demand]
  (let [find-elements (dp/find-elements (:qfind parsed-q))
        order         (:qorder parsed-q)
        offset        (:qoffset parsed-q)
        limit         (:qlimit parsed-q)]
    (if (seq order)
      (when (ordered-projection? find-elements order values)
        (when-let [[key direction] (first-order-key order)]
          (when-some [start (ordered-range-start parsed-q values key direction)]
            {:order-var key :direction direction :start start
             :demand (or demand (access/top-k-demand order offset limit))})))
      ;; Unordered limits support only patterns and filters.
      (when (and (every? #(instance? Variable %) find-elements)
                 (every? #(or (instance? Pattern %) (instance? Predicate %))
                         (:qwhere parsed-q)))
        {:direction :asc
         :demand (or demand (access/limit-demand offset limit :exact nil))}))))

(defn- scan-plan
  [source parsed-q {:keys [order-var direction start demand]} i clause pattern]
  (let [attr (:attr pattern)]
    (when-let [path (if order-var
                      (when (= order-var (:value pattern))
                        (ordered-path source attr direction start order-var))
                      (scan-path source attr :asc nil))]
      (let [range-rows
            (long (if (identical? direction :desc)
                    (db/-index-range-size source attr nil start)
                    (db/-index-range-size source attr start nil)))]
        (when (or order-var (pos? range-rows))
          (let [required (long (:required-count demand))
                ;; A plain range or limit needs only a window-sized sample.
                ;; Keep the larger sample for ordered joins and filters.
                small?   (or (nil? order-var)
                             (and (= 2 (count (:qwhere parsed-q)))
                                  (some #(instance? Predicate %)
                                        (:qwhere parsed-q))))
                batch    (if small?
                           (min required default-batch-size)
                           default-batch-size)
                rows     (min range-rows (if order-var
                                           (max required batch)
                                           batch))]
            (access/->AccessPlan
              (scan-expression parsed-q i clause pattern)
              path (access/source-bounds)
              (access/->AccessWork (when small? batch) batch nil nil 0)
              (assoc (access/->AccessEstimate
                       1.0 1.0 rows (+ 1.0 (double rows)) :low)
                     :range-rows range-rows))))))))

(defn- discover-scans [{:keys [parsed-q inputs demand] :as context}]
  (let [values (access/planning-input-values context)
        source (access/resolve-source values '$)]
    (when (and (db/db? source)
               (= 1 (count (filter db/-searchable? inputs)))
               (not (db/pending-tx-cache? source)))
      (when-let [request (scan-request parsed-q values demand)]
        (let [schema (db/-schema source)
              bound  (into #{} (map :symbol)
                           (dp/collect-vars-distinct (:qin parsed-q)))
              plans  (keep-indexed
                       (fn [i clause]
                         (when-let [pattern (scan-pattern schema bound clause)]
                           (scan-plan source parsed-q request i clause
                                      pattern))))]
          ;; Stop before counting a second producer for the same order key.
          (into [] (if (:order-var request) (comp plans (take 1)) plans)
                (:qwhere parsed-q)))))))

(defn discover-plans
  [{:keys [parsed-q] :as planning-context}]
  (let [limit (:qlimit parsed-q)]
    (if (and (instance? FindRel (:qfind parsed-q))
             (finite-limit? limit)
             (pos? (long limit))
             (nil? (:qwith parsed-q))
             (empty? (:qhaving parsed-q))
             (nil? (:qreturn-map parsed-q)))
      (or (discover-scans planning-context) [])
      [])))
