;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.sampling
  "Sampling helpers"
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.lmdb :as lmdb]
   [datalevin.parser :as dp]
   [datalevin.query.access :as qaccess]
   [datalevin.query.plan :as qplan]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.estimates
    :refer [estimate-link-cost estimate-round materialized-output-cost
            relation-size]]
   [datalevin.storage :as storage]
   [datalevin.storage.scan :as scans]
   [datalevin.util :as u])
  (:import
   [java.nio ByteBuffer]
   [datalevin.parser Function Variable Predicate]))

(def ^:private ^:const entity-sample-limit 256)

(defn estimated-entity-count
  "Estimate EAV keys with at most 256 rank probes, independent of ID density.
  Sampling datoms weights wide entities more heavily, so each sampled datom
  contributes the inverse of its entity's value count. No rows are decoded."
  ^long [lmdb]
  (let [total (long (i/entries lmdb c/eav))
        n     (min total entity-sample-limit)]
    (if (zero? n)
      0
      (let [entities (volatile! [])]
        (i/visit-list-sample
          lmdb c/eav (u/reservoir-sampling total n)
          (fn [entry]
            (vswap! entities conj (.getLong ^ByteBuffer (lmdb/k entry) 0)))
          [:all] :id :raw true)
        (long
          (Math/ceil
            (* (/ (double total) n)
               (double
                 (reduce
                   (fn [^double sum width]
                     (+ sum (/ 1.0 (max 1 (long width)))))
                   0.0 (storage/entity-widths lmdb @entities))))))))))

(defn admit-aggregate-population?
  "Reserve one anchor size. A grouped scan also estimates the entity
  count from one EAV population and at most 256 ranks and widths."
  [database attr scalar?]
  (evidence/admit-positions?
    database :aggregate-population {:attribute attr :scalar? scalar?}
    (if scalar? 1 (+ 2 (* 2 entity-sample-limit)))))

(defn initial-positions
  "Reserve the inputs to init-sample. Open starts may need a posting length.
  A whole scalar attribute draws entities then reads each entity's value."
  ^long [database {:keys [attr val range know-e?]} ^long limit]
  (cond
    know-e? 1
    (some? val) limit
    (and (seq range)
         (scans/measure-spans? range))
    (let [open (count (filter #(= :open (ffirst %)) range))]
      (+ limit (count range) (min limit open)))
    (or range (db/multival? database attr)) limit
    :else (inc (* 2 limit))))

(defn -sample [step db source] (qplan/step-sample step db source))

(defn sample-relation-projection-count
  [find-vars {:keys [attrs tuples] :as relation}]
  (let [projected (filterv #(contains? attrs %) find-vars)]
    (cond
      (zero? (relation-size relation)) 0
      (empty? projected)              1
      :else
      (count
        (into #{}
              (map (fn [^objects tuple]
                     (mapv #(aget tuple (long (attrs %))) projected)))
              tuples)))))

(defn sampled-access-output
  [parsed-q relations]
  (let [find-vars (dp/find-vars (:qfind parsed-q))]
    (reduce
      (fn [n relation]
        (estimate-round
          (* (double n)
             (double
               (sample-relation-projection-count find-vars relation)))))
      1 relations)))

(defn sample-context-size
  [relations]
  (reduce
    (fn [n relation]
      (estimate-round
        (* (double n) (double (relation-size relation)))))
    1 relations))

(defn access-sample-relation
  [context access-var]
  (some #(when (contains? (:attrs %) access-var) %)
        (:rels context)))

(defn sample-safe-residual?
  [clause]
  ;; Query-input functions can be effectful and have no estimator contract.
  ;; Account for their evaluation cost, but leave their selectivity unknown
  ;; until adaptive execution observes it.
  (not (and (or (instance? Predicate clause)
                (instance? Function clause))
            (instance? Variable (:fn clause)))))

(defn sample-stage-output-cap
  ^long [^double remaining-budget ^long output-width]
  (if-not (pos? remaining-budget)
    0
    (let [per-output (+ (double c/magic-cost-hash-join-output-tuple)
                        (* (double c/magic-cost-hash-join-output-cell)
                           (double output-width)))]
      (long
        (min (double Long/MAX_VALUE)
             (Math/floor (/ remaining-budget per-output)))))))

(defn estimated-access-sample-stage-cost
  ^double [^long input-size ^long output-size ^long output-width]
  (+ (double (estimate-link-cost input-size output-size))
     (materialized-output-cost output-size output-width)))

(defn estimated-late-input-size
  ^long
  [{:keys [plan rels result-set]} ^long plan-size]
  (cond
    (= result-set #{}) 0
    (seq plan)          plan-size
    :else               (long (sample-context-size rels))))

(defn sampled-access-cardinality
  "Estimate complete result cardinality from real planning samples. Heuristic
   access estimates are deliberately excluded: only an observed residual yield
   may increase the conventional plan's late-clause cardinality."
  [access-plans]
  (reduce
    (fn [best {:keys [correlated? estimate]}]
      (let [sample-rows   (long (or (:sample-rows estimate) 0))
            sample-output (long (or (:sample-output estimate) 0))
            output-rows   (qaccess/estimate-output-rows estimate)
            yield         (:yield estimate)]
        (if (and (not correlated?)
                 (= :sampled (:confidence estimate))
                 (pos? sample-rows)
                 (pos? sample-output)
                 (number? yield)
                 (pos? output-rows))
          (let [rows      (estimate-round (* (double output-rows)
                                             (double yield)))
                candidate {:rows          rows
                           :sample-rows   sample-rows
                           :sample-output sample-output
                           :range-rows    (qaccess/estimate-range-rows estimate)
                           :yield         (double yield)
                           :confidence    :sampled}]
            (if (> rows (long (or (:rows best) 0))) candidate best))
          best)))
    nil access-plans))
