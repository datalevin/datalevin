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
   [datalevin.join :as j]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.plan.columns :as cols]
   [datalevin.relation :as r]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [datalevin.utl QueryKey$KeyAccumulator QueryKey$KeyMap]
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private ^:const terminal-composition-min-candidates 65536)
(def ^:private ^:const terminal-composition-min-fanout 4.0)
(def ^:private ^:const terminal-composition-full-scan-ratio 4.0)

(defn- tuple-list-size
  ^long [tuples]
  (if (instance? List tuples)
    (.size ^List tuples)
    0))

(defn- terminal-composition-estimated-pairs
  [db input-step merge-step ^List source attr]
  (let [sample-input    (or (:sample input-step) (:result input-step))
        sample-output   (or (:sample merge-step) (:result merge-step))
        observed-input  (tuple-list-size sample-input)
        observed-output (tuple-list-size sample-output)
        input-size      (long (if (pos? observed-input)
                                observed-input
                                (or (:sample-size input-step) 0)))
        output-size     (long (if (pos? observed-output)
                                observed-output
                                (or (:sample-size merge-step) 0)))
        source-size     (.size source)
        sampled-fanout  (when (and (pos? input-size)
                                   (pos? output-size))
                           (/ (double output-size) (double input-size)))
        ;; Cached plans retain bounded sample cardinalities. If none are
        ;; available, the analyzed AVE value-frequency ratio is a cheap
        ;; admission estimate; the dense operator still performs exact
        ;; costing after materializing the target side.
        fanout          (or sampled-fanout
                            (when (allowance/admit-prior!)
                              (double (db/-default-ratio db attr)))
                            1.0)]
    (when (pos? source-size)
      (let [fanout   (double fanout)
            estimate (* (double source-size) fanout)]
        (when (and (>= fanout terminal-composition-min-fanout)
                   (>= estimate
                       (double terminal-composition-min-candidates)))
          (long (Math/ceil (min estimate (double Long/MAX_VALUE)))))))))

(defn- terminal-composition-shape
  [db steps ^List source terminal-symbols step-type]
  (when (and (= 2 (count steps))
             (= 2 (count terminal-symbols))
             (= 2 (count (distinct terminal-symbols))))
    (let [input-step (first steps)
          merge-step (peek steps)
          attrs-v    (:attrs-v merge-step)]
      (when (and (identical? :merge (step-type merge-step))
                 (nil? (:result merge-step))
                 (= 1 (count attrs-v))
                 (= 1 (count (:vars merge-step))))
        (let [[attr opts]  (first attrs-v)
              input-attrs  (cols/cols->attrs (:cols input-step))
              index        (long (:index merge-step))
              join-var     (some-> (:cols input-step) (nth index)
                                   (#(if (set? %)
                                       (some (fn [x]
                                               (when (symbol? x) x)) %)
                                       %)))
              value-var    (first (:vars merge-step))
              target-attrs {join-var 0, value-var 1}
              source-only  (filterv #(and (contains? input-attrs %)
                                          (not (contains? target-attrs %)))
                                    terminal-symbols)
              target-only  (filterv #(and (contains? target-attrs %)
                                          (not (contains? input-attrs %)))
                                    terminal-symbols)]
          (when (and join-var
                     (keyword? attr)
                     (not (:skip? opts))
                     (nil? (:fidx opts))
                     (= 1 (count source-only))
                     (= 1 (count target-only))
                     ;; A target value already present in the input is a
                     ;; tuple-dependent equality, even if an unusual plan did
                     ;; not retain an explicit fidx.
                     (not (contains? input-attrs value-var)))
            (when-let [estimated-pairs
                       (terminal-composition-estimated-pairs
                         db input-step merge-step source attr)]
              {:attr            attr
               :estimated-pairs estimated-pairs
               :index           index
               :input-attrs     input-attrs
               :join-var        join-var
               :merge-options   opts
               :target-attrs    target-attrs
               :value-var       value-var})))))))

(defn- distinct-entity-input
  [^List source ^long index]
  (let [seen   (QueryKey$KeyAccumulator.)
        tuples (FastList.)]
    (dotimes [i (.size source)]
      (let [entity (aget ^objects (.get source i) index)]
        (when (.add seen entity)
          (.add tuples (object-array [entity])))))
    tuples))

(defn- composition-target
  [db ^List source {:keys [attr index join-var merge-options target-attrs]}]
  (let [source-size  (.size source)
        target-count (long (db/-count db [nil attr nil]))
        full-scan?   (<= (double target-count)
                         (* terminal-composition-full-scan-ratio
                            (double source-size)))
        [scan-mode distinct-keys tuples]
        (if full-scan?
          [:full-ave nil
           (db/-init-tuples-list
             db attr [[[:closed c/v0] [:closed c/vmax]]]
             (:pred merge-options) true)]
          (let [^List entities (distinct-entity-input source index)]
            [:distinct-bound-eav (.size entities)
             (db/-eav-scan-v-list
               db entities 0 [[attr merge-options]])]))]
    {:relation      (r/relation! target-attrs (or tuples (FastList.)))
     :scan-mode     scan-mode
     :target-count  target-count
     :target-tuples (tuple-list-size tuples)
     :distinct-keys distinct-keys
     :join-var      join-var}))

(defn independent-scan-predicate?
  "Whether a scan predicate can be evaluated in an independent count branch."
  [{:keys [pred range-pred? constant-pred?]}]
  (or (nil? pred) range-pred? constant-pred?))

(defn posting-count-plan
  "Find a final unconstrained posting expansion followed by checks that only
  depend on the matched entity. Its bag cardinality does not need joined rows."
  [db steps step-type]
  (when (and (< 2 (count steps))
             (instance? DB db)
             (instance? Store (.-store ^DB db)))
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
              (.add keys (object-array [key]))))))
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
  (when-let [{:keys [input-attrs estimated-pairs]
              :as   shape} (terminal-composition-shape
                             db steps source terminal-symbols step-type)]
    (let [{:keys [relation scan-mode target-count target-tuples distinct-keys]}
          (composition-target db source shape)
          composed (j/dense-binary-composition
                     (r/relation! input-attrs source)
                     relation terminal-symbols)]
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
