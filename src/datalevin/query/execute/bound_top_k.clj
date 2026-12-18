;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.bound-top-k
  "Limit scalar enrichment of a bound relation by its leading order key."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.direct :as direct]
   [datalevin.parser :as dp]
   [datalevin.query.execute.result :as result]
   [datalevin.query.optimizer.estimates :as estimates]
   [datalevin.query.resolve :as resolve]
   [datalevin.relation :as r]
   [datalevin.storage :as storage]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.db DB]
   [datalevin.parser BindColl BindScalar BindTuple SrcVar Variable]
   [datalevin.utl TupleSort]
   [java.util Collection List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *enabled?* true)

(defn- shape
  [{:keys [qin qorder qlimit qoffset qfind qwhere] :as parsed} n]
  (let [limit  (long (or qlimit -1))
        offset (long (or qoffset 0))]
    (when (and (seq qorder)
               (<= 0 offset)
               (< 0 limit (- (long n) offset))
               (= 2 (count qin))
               (result/adaptive-limit-query? parsed))
      (let [[source input] qin
            item       (:binding input)
            bindings   (:bindings item)
            bound      (set (map (comp :symbol :variable) bindings))
            find-vars  (vec (dp/find-vars qfind))
            [key direction] qorder
            leading    (if (integer? key) (get find-vars key) key)
            patterns   (mapv dp/variable-attribute-pattern qwhere)
            entity     (-> patterns first first :symbol)
            attrs      (mapv (comp :value second) patterns)
            outputs    (set (map (comp :symbol peek) patterns))]
        (when (and (instance? BindScalar source)
                   (instance? SrcVar (:variable source))
                   (= '$ (:symbol (:variable source)))
                   (instance? BindColl input)
                   (instance? BindTuple item)
                   (every? #(and (instance? BindScalar %)
                                 (instance? Variable (:variable %))) bindings)
                   (= (count bindings) (count bound))
                   (contains? bound leading)
                   (contains? bound entity)
                   (every? #(= entity (-> % first :symbol)) patterns)
                   (= (count patterns) (count outputs))
                   (apply distinct? attrs)
                   (not-any? bound outputs)
                   (every? #(or (contains? bound %) (contains? outputs %))
                           find-vars))
          {:input input :entity entity :leading leading :direction direction
           :attrs attrs :outputs (mapv (comp :symbol peek) patterns)
           :offset offset :limit limit :required (+ offset limit)
           :bound bound})))))

(defn- price [shape n]
  (let [{:keys [attrs required]} shape
        cell        (double c/magic-cost-hash-join-output-cell)
        lookup-row  (+ (double c/magic-cost-merge-scan-v)
                       (* cell (count attrs)))
        ;; Copy the relation and order one primitive key per candidate.
        ordering    (estimates/materialized-output-cost n 1)
        conventional (* (double n) lookup-row)
        budget       (long (/ (- conventional ordering) lookup-row))]
    (when (<= (long required) budget)
      (assoc shape :budget budget :candidates n :ordering-cost ordering
             :conventional-cost conventional))))

(defn- native-order-keys?
  [^List tuples ^long entity-idx ^long order-idx ^long width]
  (loop [i 0]
    (if (< i (.size tuples))
      (let [^objects row (.get tuples (int i))
            eid          (aget row entity-idx)
            key          (aget row order-idx)]
        (when (zero? (bit-and i 4095)) (timeout/assert-time-left))
        (and (= width (alength row))
             (int? eid)
             (<= 0 (long eid) c/emax)
             (int? key)
             (recur (inc i))))
      true)))

(defn- prefix-span
  [^List rows ^long column descending? ^long n]
  (let [size   (.size rows)
        step   (if descending? -1 1)
        cutoff (if descending? (- size n) (dec n))
        key    (long (aget ^objects (.get rows (int cutoff)) column))
        edge   (loop [i cutoff]
                 (let [j (+ i step)]
                   (when (zero? (bit-and i 4095)) (timeout/assert-time-left))
                   (if (and (<= 0 j (dec size))
                            (== key (long (aget ^objects (.get rows (int j))
                                               column))))
                     (recur j)
                     i)))]
    (if descending? [edge size] [0 (inc (long edge))])))

(defn- enrichment-reader [db schema attrs shape]
  (let [fields  (sort-by #(get-in schema [(first %) :db/aid])
                         (map vector (:attrs shape) (:outputs shape)))
        columns (into attrs
                      (map-indexed
                        (fn [^long i [_ output]] [output (+ (count attrs) i)]))
                      fields)
        owner   (long (attrs (:entity shape)))
        attrs-v (mapv (fn [[a]] [a {:skip? false}]) fields)
        read    (storage/prepare-eav-scan-v-list schema attrs-v)]
    (fn [tuples]
      (r/relation! columns
                   (db/-eav-scan-v-list db tuples owner attrs-v read)))))

(defn- execute-prefixes
  [parsed db schema relation shape finish!]
  (let [{:keys [entity leading direction offset limit]} shape
        required    (long (:required shape))
        budget      (long (:budget shape))
        attrs       (:attrs relation)
        column      (long (attrs leading))
        ^List input (:tuples relation)
        summary     (select-keys shape [:leading :direction :required
                                        :candidates :budget :ordering-cost
                                        :conventional-cost])]
    (if (native-order-keys? input (long (attrs entity)) column
                           (count attrs))
      (let [ordered  (doto (FastList. input)
                       (TupleSort/sortByLong (int column)))
            residual (assoc parsed :qlimit required :qoffset nil)
            enrich   (enrichment-reader db schema attrs shape)]
        (timeout/assert-time-left)
        (loop [n required spent 0 batches 0]
          (let [[lo hi] (prefix-span ordered column (= :desc direction) n)
                size    (- (long hi) (long lo))
                total   (+ spent size)]
            (if (<= total budget)
              (let [prefix (enrich (.subList ordered (int lo) (int hi)))
                    rows   (finish! residual db prefix)
                    batches (inc batches)
                    found  (count rows)]
                (if (<= required found)
                  (assoc summary :result (result/result-window rows limit
                                                              offset)
                         :looked-up total :prefix-size size :batches batches)
                  ;; The residual can drop rows or collapse duplicates. A
                  ;; wider complete prefix is safe while its work fits.
                  (let [next-n (min (- budget total) (* 2 size))]
                    (if (< size next-n)
                      (recur next-n total batches)
                      (assoc summary :reason :lookup-budget
                             :looked-up total :batches batches)))))
              (assoc summary :reason :lookup-budget
                     :looked-up spent :batches batches)))))
      (assoc summary :reason :unsupported-keys))))

(defn attempt
  "Cost prefix enrichment and run it in one native read snapshot."
  [parsed inputs run? finish! planned!]
  (when (and *enabled?* (= 2 (count inputs)))
    (let [[db rows] inputs]
      (when (and (instance? DB db) (instance? Collection rows))
        (let [n (.size ^Collection rows)]
          (when-let [shape (some-> (shape parsed n) (price n))]
            (when-let [kv (when-not (db/pending-tx-cache? db)
                            (db/standalone-local-kv db))]
              (let [rtx (i/get-rtx kv)]
                (try
                  (let [schema (:schema (i/schema-snapshot (:store db)))]
                    (when (every? (fn [attr]
                                    (let [props (schema attr)]
                                      (and (some? (:db/aid props))
                                           (not= :db.cardinality/many
                                                 (:db/cardinality props)))))
                                  (:attrs shape))
                      (let [source (if (instance? List rows)
                                     rows (FastList. ^Collection rows))
                            relation (resolve/in->rel (:input shape) source)]
                        (when (and (= (:bound shape)
                                      (set (keys (:attrs relation))))
                                   (= n (estimates/relation-size relation)))
                          (when-let [memo (direct/choose
                                            parsed :bound-top-k
                                            (assoc shape :ordering
                                                   (:qorder parsed)))]
                            (when planned! (planned! memo))
                            (if run?
                              (binding [storage/*parallel-list-scan?* false]
                                (execute-prefixes
                                  parsed db schema relation
                                  (merge shape (direct/layout memo)) finish!))
                              (select-keys shape [:leading :direction :required
                                                  :candidates :budget])))))))
                  (finally (i/return-rtx kv rtx)))))))))))
