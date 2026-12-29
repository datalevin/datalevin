;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan.terminal
  "Plan and execute terminal EAV and reverse-posting joins."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.inline :as inl]
   [datalevin.join :as j]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.composition :as composition]
   [datalevin.query.optimizer.memo.choice :as mc]
   [datalevin.relation :as r]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.utl QueryKey$KeyAccumulator QueryKey$KeyMap]
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- distinct-entity-input
  [^List source ^long index]
  (let [seen   (QueryKey$KeyAccumulator.)
        tuples (FastList.)]
    (dotimes [i (.size source)]
      (let [entity (aget ^objects (.get source i) index)]
        (when (.add seen entity)
          (.add tuples (inl/array entity)))))
    tuples))

(defn- composition-target
  [db source {:keys [attr index merge-options target-attrs scan-mode]}]
  (let [entities (when (= scan-mode :distinct-bound-eav)
                   (distinct-entity-input source index))
        tuples   (if entities
                   (db/-eav-scan-v-list db entities 0 [[attr merge-options]])
                   (db/-init-tuples-list
                     db attr [[[:closed c/v0] [:closed c/vmax]]]
                     (:pred merge-options) true))]
    {:relation      (r/relation! target-attrs (or tuples (FastList.)))
     :target-tuples (count tuples)
     :distinct-keys (when entities (count entities))}))

(defn independent-scan-predicate?
  "Whether a scan predicate can be evaluated in an independent count branch."
  [{:keys [pred range-pred? constant-pred?]}]
  (or (nil? pred) range-pred? constant-pred?))

(defn posting-count-plan
  "Find a final unconstrained posting expansion followed by checks that only
  depend on the matched entity. Its bag cardinality does not need joined rows."
  [db steps step-type]
  (when (and (< 2 (count steps))
             (db/local-db? db))
    (let [merge-step (peek steps)
          link       (peek (pop steps))
          attrs-v    (:attrs-v merge-step)
          schema     (db/-schema db)
          link-props (get schema (:attr link))]
      (when (and (identical? :link (step-type link))
                 (#{:_ref :val-eq} (:type link))
                 (nil? (:fidx link))
                 (symbol? (:var link))
                 (#{:db.type/ref :db.type/long} (:db/valueType link-props))
                 (not (:db/noindex link-props))
                 (identical? :merge (step-type merge-step))
                 (nil? (:result merge-step))
                 (= (:index merge-step) (dec (count (:cols link))))
                 (seq attrs-v)
                 (every? (fn [[_ opts]]
                           (and (nil? (:fidx opts))
                                (independent-scan-predicate? opts)))
                         attrs-v))
        (let [attrs (mapv first attrs-v)]
          {:prefix  (subvec steps 0 (- (count steps) 2))
           :index   (:index link)
           :attr    (:attr link)
           ;; A scalar attribute contributes zero or one row regardless of
           ;; projection. Keep the original scan for multivalued attributes.
           :attrs-v (if (and (apply distinct? attrs)
                             (every? #(not= :db.cardinality/many
                                            (:db/cardinality (get schema %)))
                                     attrs))
                      (mapv (fn [[a opts]] [a (assoc opts :skip? true)])
                            attrs-v)
                      attrs-v)})))))

(defn posting-batch-keys
  [^long index ^List rows]
  (let [counts (QueryKey$KeyMap. (.size rows))
        keys   (FastList.)]
    (dotimes [i (.size rows)]
      (let [key (aget ^objects (.get rows i) index)]
        (if-some [n (.get counts key)]
          (.put counts key (inc (long n)))
          (do (.put counts key 1)
              (.add keys (inl/array key))))))
    [keys counts]))

(defn count-posting-keys
  "Weight each qualifying posting by the number of input rows with its key."
  ^long [db {:keys [attr attrs-v]} ^long total [keys ^QueryKey$KeyMap counts]]
  (let [matches          (db/-val-eq-scan-e-list db keys 0 attr)
        ^List qualifying (db/-eav-scan-v-list db matches 1 attrs-v)
        n                (long (if qualifying (.size qualifying) 0))]
    (timeout/assert-time-left)
    (loop [i     0
           total total]
      (if (< i n)
        (let [key (aget ^objects (.get qualifying i) 0)]
          (recur (inc i) (Math/addExact total (long (.get counts key)))))
        total))))

(defn count-posting-batch
  ^long [db {:keys [index] :as branch} ^long total ^List rows]
  (timeout/assert-time-left)
  (count-posting-keys db branch total (posting-batch-keys index rows)))

(defn eav-composition
  [db steps ^List source terminal-symbols step-type]
  (when-let [{:keys [input-attrs estimated-pairs scan-mode target-count]
              :as   shape}
             (when-let [plan (composition/plan db steps source
                                               terminal-symbols step-type)]
               (mc/prefer :terminal-eav plan nil))]
    (let [{:keys [relation target-tuples distinct-keys]}
          (composition-target db source shape)
          composed (j/dense-binary-composition
                     (r/relation! input-attrs source)
                     relation terminal-symbols)]
      (allowance/record! :terminal-composition (if composed :dense :merge))
      (when composed
        (let [stats (::j/dense-composition (meta composed))]
          {:relation                  composed
           :operator                  :dense-eav-composition
           :bitmap                    (:bitmap stats)
           :target-scan               scan-mode
           :source-tuples             (.size source)
           :target-attribute-tuples   target-count
           :target-tuples             target-tuples
           :distinct-join-keys        distinct-keys
           :estimated-candidate-pairs estimated-pairs
           :candidate-pairs           (:candidate-pairs stats)
           :anchor-count              (:anchor-count stats)
           :domain-size               (:domain-size stats)
           :memory-upper-bound        (:memory-upper-bound stats)})))))
