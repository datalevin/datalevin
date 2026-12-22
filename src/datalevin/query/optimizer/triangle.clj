;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.triangle
  "Select indexed vertex domains and budget temporary neighbor sets."
  (:require
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.admission :as admission]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.runtime :as runtime]
   [datalevin.query.shape :as shape]))

(def ^:const min-driver-rows 256)

(defn- row-limit ^long [^long bytes]
  (quot (quot (.maxMemory (Runtime/getRuntime)) 8) bytes))

(defn hash-fits?
  "A reversed closing edge needs a second index when also read forward."
  [sizes [ab bc ac] cycle?]
  (let [counts (vals sizes)
        both?  (and cycle?
                    (or (= ac ab) (= ac bc)))]
    (runtime/fits? (row-limit 192)
                   (if both? (cons (sizes ac) counts) counts))))

(defn- within-factor?
  "Test n <= factor * base for positive populations without overflow."
  [^long n ^long factor ^long base]
  (< (quot (dec n) factor) base))

(defn index-sizes
  "Admit the complete set of distinct edge counts on the index reader.
  Repeated edges share the same observation. A refusal keeps binary joins."
  [database attrs]
  (when (admission/positions? database :cyclic-index
                              {:attributes (vec attrs)} (count attrs))
    (let [store (:store database)]
      (into {} (map (fn [attr]
                      (allowance/record! :cyclic-index :scan-count)
                      [attr (i/a-size store attr)]))
            attrs))))

(defn choose-access
  "Limit search to balanced reference joins. Prefer a single scan for
  a many-valued driver. A forced method still has to fit in memory."
  [props sizes [ab bc ac :as attrs] cycle? forced]
  (let [n       (long (sizes ab))
        largest (long (apply max (vals sizes)))
        many?   #(= :db.cardinality/many (:db/cardinality (props %)))]
    (when (and (<= min-driver-rows n)
               (within-factor? n 4 (long (apply min (vals sizes))))
               (some many? attrs))
      (cond
        (and (or (= forced :hash)
                 (and (nil? forced)
                      (many? ab)))
             (within-factor? largest 8 n)
             (hash-fits? sizes attrs cycle?))
        :hash

        (and (not= forced :hash)
             (runtime/fits? (row-limit 16) [(sizes bc) (sizes ac)]))
        :postings))))

(defn selector
  "Only consume a standalone constant or an unprojected numeric leaf.
  Duplicated proofs of a vertex collapse under the full assignment basis."
  [database clauses vars]
  (let [[pattern pred] clauses
        [e attr v]     (shape/pattern-form pattern)]
    (when (and (<= (count clauses) 2)
               (= '$ (shape/clause-source pattern '$))
               (shape/entity-var-eav-pattern? (shape/pattern-form pattern))
               (vars e))
      (let [props (get (db/-schema database) attr)]
        (when (and props
                   (not (:db/noindex props))
                   (if pred
                     (and (shape/binding-var? v)
                          (not (vars v))
                          (= :db.type/long (:db/valueType props))
                          (shape/scalar-comparison-predicate? pred)
                          (= #{v} (shape/collect-vars pred))
                          (every? #(or (= v %) (int? %)) (rest (first pred))))
                     (and (some? v)
                          (not (coll? v))
                          (not (symbol? v))
                          (not= :db.type/ref (:db/valueType props)))))
          [e attr])))))

(defn domain-fits? [database attr ^long rows]
  (when (admission/positions? database :cyclic-domain
                              {:attribute attr :driver-rows rows} 1)
    (allowance/record! :cyclic-domain :scan-count)
    (let [size (long (db/-count database [nil attr nil]))
          fits (<= 0 size (min rows (row-limit 128)))]
      (allowance/record! :cyclic-domain (if fits :admitted :too-large))
      fits)))

(defn domain
  "Use a vertex domain where it can skip whole adjacency lists. On a
  single-relation cycle the outer vertex of a hash traversal is arbitrary."
  [database {:keys [attrs access summary residual columns symbols] :as choice}
   output]
  (let [vars (set symbols)]
    (when (and output
               (= vars (set (:symbols output))))
      (when-let [[vertex attr] (selector database residual vars)]
        (let [cols    (zipmap symbols columns)
              pos     (cols vertex)
              rotate? (and (= :hash access)
                           (= :cycle (:orientation summary))
                           (apply = attrs))]
          (when (and (or rotate?
                         (and (= :hash access)
                              (= 0 pos))
                         (and (= :postings access)
                              (= 1 pos)))
                     (domain-fits? database attr (first (:input-rows summary))))
            (let [order  (:symbols output)
                  offset (if rotate? (long pos) 0)]
              (-> choice
                  (dissoc :residual)
                  (assoc :selector residual :symbols order
                         :columns (mapv #(mod (- (long (cols %)) offset) 3)
                                        order))
                  (update :summary dissoc :residual-clauses)
                  (update :summary assoc :domain-variable vertex
                          :operator (:operator output)
                          :domain-clauses (vec residual))))))))))

(defn fits?
  "Check the combined heap budget for distinct adjacency indexes."
  [sizes paths]
  (runtime/fits? (row-limit 256) (map (comp sizes first) (distinct paths))))
