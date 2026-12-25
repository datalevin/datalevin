;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.tuple-pipeline
  "Slot liveness, producer fusion and scheduling for tuple programs."
  (:require
   [datalevin.constants :as c]
   [datalevin.query.optimizer.memo.cost :as cost]
   [datalevin.query.optimizer.parallel :as workers]))

(def ^:dynamic *enabled?* true)

(defn- stage-work
  "Price the physical stages left after fusion. A filter pays one probe
  per input. A merge can fetch several fields in one pass."
  ^double [step]
  (if-let [fields (seq (:attrs-v step))]
    (+ (double c/magic-cost-merge-scan-v)
       (* (dec (count fields)) (double c/magic-cost-link-retrieval)))
    (double c/magic-cost-link-probe)))

(defn schedule
  "Only a non-expanding chain can use the initial population throughout.
  Fill the first batch serially, then charge the bottleneck stage and
  one tuple transfer per boundary. Retain streaming on unknown fanout."
  [steps rows logical-count]
  (cond
    (or (<= (long logical-count) 2) (= 1 (count steps))) :serial
    (not (pos? (long (or rows 0)))) :pipeline
    (< (long workers/*max-workers*) 2) :serial
    :else
    (let [n        (double rows)
          work     (into [(double c/magic-cost-init-scan-e)]
                         (map stage-work) (next steps))
          total    (double (reduce + work))
          workers  (min (long workers/*max-workers*)
                        (.availableProcessors (Runtime/getRuntime)))
          slowest  (max (double (reduce max work)) (/ total workers))
          fill     (min n (double c/query-pipe-batch-size))
          transfer (* n (dec (count steps))
                      (double c/magic-cost-link-retrieval))
          pipeline (+ (* fill total) (* (- n fill) slowest) transfer)]
      (:kind (cost/choose :tuple-schedule
                          {:kind :serial :cost (* n total)}
                          {:kind :pipeline :cost pipeline})))))

(defn- reads [inst]
  (case (:op inst)
    :tuple-filter (filter int? (:args inst))
    :eav-lookup (cons (:entity inst) (keep (comp :fidx second) (:fields inst)))
    :ave-lookup (filter int? [(:value inst) (:entity inst)
                              (get-in inst [:guard :value])])
    :hash-join (if (:fixed-input? inst)
                 (range (:input-width inst))
                 (map first (:keys inst)))
    ;; Witness steps may use probe fields beyond their membership key.
    :semi-join (range (:input-width inst))
    :project-distinct (:outputs inst)
    nil))

(defn- narrowable?
  "The storage reader emits fields in attribute-ID order. Only prune
  when that order matches the instruction and no field can multiply rows."
  [schema fields]
  (let [props (mapv (comp schema first) fields)]
    (and (every? #(and (:db/aid %)
                       (not= :db.cardinality/many (:db/cardinality %)))
                 props)
         (or (= 1 (count fields))
             (apply < (map :db/aid props))))))

(defn- advance
  ^long [^long at {:keys [op fields entity value? mode outputs
                           build-width keys]}]
  (case op
    :ave-scan (if value? 2 1)
    :project-distinct (count outputs)
    :eav-point (if (= :value mode) 2 1)
    :ave-lookup (if (= :append entity) (inc at) at)
    :eav-lookup (+ at (count (remove (comp :skip? second) fields)))
    :hash-join (+ at (- (long build-width) (count keys)))
    at))

(defn- unused
  "Within a projection boundary, slots are appended and never reassigned."
  [schema ops ^long width]
  (let [live (into #{} (mapcat reads) ops)]
    (loop [at      width
           pending (seq ops)
           dead    #{}]
      (if-let [{:keys [op fields value? attribute] :as inst} (first pending)]
        (let [end (advance at inst)]
          (recur end (next pending)
                 (case op
                   :ave-scan
                   (if (and value?
                            (not (live 1))
                            (narrowable? schema [[attribute]]))
                     (conj dead 1)
                     dead)
                   :eav-lookup
                   (if (and (not-every? live (range at end))
                            (narrowable? schema fields))
                     (into dead (remove live) (range at end))
                     dead)
                   dead)))
        dead))))

(defn- rewrite-fields [fields ^long at dead slot]
  (loop [i     at
         todo  (seq fields)
         out   []]
    (if-let [[attr opts] (first todo)]
      (let [skip? (:skip? opts)
            opts  (cond-> opts
                    (and (not skip?) (dead i)) (assoc :skip? true)
                    (:fidx opts) (update :fidx slot))]
        (recur (if skip? i (inc i)) (next todo) (conj out [attr opts])))
      out)))

(defn- compact [ops ^long width dead]
  (let [slot (fn [i]
               (if (int? i)
                 (let [i (long i)]
                   (- i (count (filter #(< (long %) i) dead))))
                 i))]
    (loop [at      width
           pending (seq ops)
           out     []]
      (if-let [{:keys [op guard] :as inst} (first pending)]
        (let [next-at (advance at inst)
              inst
              (case op
                :ave-scan (if (dead 1) (assoc inst :value? false) inst)
                :ave-lookup
                (cond-> (-> inst (update :value slot) (update :entity slot))
                  guard (update-in [:guard :value] slot))
                :eav-lookup
                (-> inst (update :entity slot)
                    (update :fields rewrite-fields at dead slot))
                :hash-join
                (if (some dead (range at))
                  (assoc inst
                         :retained (into [] (remove dead) (range at))
                         :keys (mapv (fn [[l r]] [(slot l) r]) (:keys inst)))
                  inst)
                :tuple-filter (update inst :args #(mapv slot %))
                :project-distinct (update inst :outputs #(mapv slot %))
                inst)]
          (recur next-at (next pending) (conj out inst)))
        out))))

(defn narrow
  "Suppress dead payloads while preserving each required lookup. A stored
  result replays its original layout. Keep that entire prefix intact."
  [schema instructions steps width sink]
  (let [terminal? (= :project-distinct (:op sink))
        ops       (cond-> instructions terminal? (conj sink))]
    (loop [start 0
           i     0
           width width
           out   ops]
      (if (< i (count ops))
        (let [inst (ops i)]
          (if (= :project-distinct (:op inst))
            (let [span (subvec ops start (inc i))
                  dead (when-not (some :result (subvec steps start i))
                         (unused schema span width))]
              (recur (inc i) (inc i) (count (:outputs inst))
                     (if (seq dead)
                       (reduce-kv #(assoc %1 (+ start (long %2)) %3)
                                  out (compact span width dead))
                       out)))
            (recur start (inc i) width out)))
        (when-not (identical? out ops)
          (if terminal? [(pop out) (peek out)] [out sink]))))))

(defn push-filter?
  "Only the value of a lone, unrestricted field is visible to its
  storage predicate. Cached rows bypass the reader entirely."
  [ops width ^long i params]
  (let [{:keys [op fields]} (ops i)
        opts                (second (first fields))
        test                (get ops (inc i))]
    (and (= :eav-lookup op)
         (= :tuple-filter (:op test))
         (= 1 (count fields))
         (not (:result params))
         (not (:skip? opts))
         (not (:pred opts))
         (nil? (:fidx opts))
         (let [value (reduce advance (or width 0) (subvec ops 0 i))]
           (or (= [value :bound] (:args test))
               (= [:bound value] (:args test)))))))

(defn fusion-end
  "Run adjacent pure filters and at most one global projection in the
  producer. Stop at the next access, layout change or opaque operation."
  ^long [ops ^long start]
  (let [end (inc start)]
    (if (#{:ave-scan :eav-point :eav-lookup :ave-lookup :hash-join :semi-join}
          (:op (ops start)))
      (loop [i end]
        (case (:op (get ops i))
          :tuple-filter (recur (inc i))
          :project-distinct (inc i)
          i))
      end)))
