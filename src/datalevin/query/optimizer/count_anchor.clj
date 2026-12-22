;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.count-anchor
  "Price exact counts over an anchor and independent single-key branches."
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.optimizer.count :as count-optimizer]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.terminal :as terminal]
   [datalevin.query.shape :as shape]
   [datalevin.util :as u])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]))

(def ^:private ^:const scan-row-limit 1000000)

(defn scalar-node-vars
  "Return the variables of an independently executable scalar entity scan."
  [schema entity {:keys [free bound links]}]
  (let [clauses (concat free bound)
        vars    (into [entity] (keep :var) free)]
    (when (and (shape/binding-var? entity)
               (seq clauses)
               (apply distinct? (map :attr clauses))
               (apply distinct? vars)
               (every? #(#{:ref :_ref :val-eq} (:type %)) links)
               (every?
                 (fn [{:keys [attr pred]}]
                   (let [props (schema attr)]
                     (and (nil? pred)
                          (#{:db.type/ref :db.type/long} (:db/valueType props))
                          (not= :db.cardinality/many (:db/cardinality props)))))
                 clauses))
      (set vars))))

(defn- anchor-shapes
  [schema nodes]
  (let [vars (reduce-kv
               (fn [m e node] (assoc m e (scalar-node-vars schema e node)))
               {} nodes)]
    (when (every? some? (vals vars))
      (let [shared (into #{}
                         (keep (fn [[v n]] (when (< 1 (long n)) v)))
                         (frequencies (mapcat val vars)))
            anchors
            (concat
              (map vector (keys nodes))
              (for [[e node]                nodes,
                    {:keys [type tgt attr]} (:links node)
                    :when
                    (and (= :ref type)
                         (contains? nodes tgt)
                         (= :db.type/ref (:db/valueType (schema attr)))
                         (= #{tgt} (set/intersection (vars e) (vars tgt))))]
                [e tgt]))]
        (into []
              (keep
                (fn [anchor]
                  (let [anchor-vars (into #{} (mapcat vars) anchor)
                        leaves      (apply dissoc vars anchor)
                        keys        (update-vals
                                      leaves #(set/intersection shared %))]
                    (when (and (<= 2 (count leaves))
                               (set/subset? shared anchor-vars)
                               ;; A scalar check on an entity key produces
                               ;; at most one row. Keep it in the anchor.
                               (every?
                                 (fn [[entity shared]]
                                   (and (= 1 (count shared))
                                        (not (contains? shared entity))))
                                 keys))
                      {:anchor anchor :keys (update-vals keys first)}))))
              anchors)))))

(defn- merge-work
  ^double [step ^long rows]
  ;; Scalar checks share a single EAV pass. Price reading each attribute and
  ;; the values actually emitted by the scan.
  (* rows (+ (* (count (:attrs-v step)) (double c/magic-cost-merge-scan-v))
             (* (count (remove (comp :skip? second) (:attrs-v step)))
                (double c/magic-cost-hash-join-output-cell)))))

(defn- base-work
  ^double [[init merge-step]]
  (let [rows (long (:mcount init))]
    (+ (* rows (double c/magic-cost-init-scan-e))
       (merge-work merge-step rows))))

(defn key-access
  "Compile the checks left after a scan or a probe supplies the join key."
  [database schema nodes entity key]
  (let [clauses                  (:free (nodes entity))
        pos                      (u/index-of #(= key (:var %)) clauses)
        {:keys [attr range val]} (when (some? pos) (nth clauses pos))]
    (when (and attr
               (nil? range)
               (nil? val)
               (not (:db/noindex (schema attr)))
               (evidence/admit-positions? database :count-key attr 1))
      (let [rows (long (db/-count database [nil attr nil]))]
        (when (<= 1 rows scan-row-limit)
          ;; Compile the same entity checks with the join attribute as the
          ;; initial scan. Both key access paths already prove that clause.
          (let [path           [:free pos]
                node           (assoc-in (assoc (nodes entity)
                                                :mpath path :mcount rows)
                                         (conj path :count) rows)
                [_ merge-step] (:steps (scan/base-plan
                                         database {entity node}
                                         entity true false #{key}))
                checks         (mapv (fn [[a opts]]
                                       [a (assoc opts :skip? true)])
                                     (:attrs-v merge-step))
                fields         (count checks)
                predicates     (count (filter (comp :pred second) checks))
                check-cost     (+ (* fields (double c/magic-cost-merge-scan-v))
                                  predicates)
                group-cost     (double c/magic-cost-link-probe)
                domain         (evidence/distinct-values
                                 database attr :count-anchor)]
            {:attr          attr :attrs-v checks :rows rows
             :domain        (max 1 (long (or domain rows)))
             :key-scan-cost (* rows
                               (+ (double c/magic-cost-init-scan-e)
                                  check-cost group-cost))
             :posting-cost  (+ (double c/magic-cost-link-retrieval)
                               (double c/magic-cost-hash-join-output-tuple)
                               check-cost group-cost)}))))))

(defn- price-branch
  [steps index anchor-index key-access anchor-size]
  (let [init          (first steps)
        rows          (long (:mcount init))
        emitted?      (some (comp not :skip? second) (:attrs-v (second steps)))
        filter-cost
        (+ (base-work steps)
           (* rows (+ (double c/magic-cost-link-probe)
                      (if emitted?
                        (double c/magic-cost-hash-join-output-tuple)
                        0.0))))
        {:keys [attr domain posting-cost key-scan-cost] key-rows :rows}
        key-access
        ;; With a different initial attribute, two finite bounds become
        ;; separate comparisons for every posting instead of AVE bounds.
        range-cost
        (if (and key-access
                 (not= attr (:attr init))
                 (some (fn [[[_ lo] [_ hi]]]
                         (and (int? lo)
                              (int? hi)
                              (not= lo hi)))
                       (:range init)))
          (double c/magic-cost-pred)
          0.0)
        key-scan-cost (when key-access
                        (+ (double key-scan-cost)
                           (* (long key-rows) range-cost)))
        posting-cost  (when key-access (+ (double posting-cost) range-cost))
        key-scan?     (and key-access
                           (< (double key-scan-cost) filter-cost))
        scan-cost     (if key-scan? (double key-scan-cost) filter-cost)
        scan-access   (if key-scan? :key-scan :scan)
        distinct-keys (when domain (min (double anchor-size) (double domain)))
        probes        (when domain
                        (* (double distinct-keys)
                           (/ (double key-rows) (double domain))))
        probe-cost    (when domain
                        (+ (* (double distinct-keys)
                              (double c/magic-cost-link-probe))
                           (* (double probes) (double posting-cost))))
        probe?        (and probe-cost
                           (< (double distinct-keys) (* 0.8 (double domain)))
                           (< (double probe-cost) scan-cost))]
    (merge
      (select-keys key-access [:attr :attrs-v])
      {:steps          steps
       :index          index
       :anchor-index   anchor-index
       :posting-cost   posting-cost
       :access         (if probe? :probe scan-access)
       :scan-access    scan-access
       :scan-cost      scan-cost
       :estimated-rows (cond
                         probe?    (double probes)
                         key-scan? (double key-rows)
                         :else     (double rows))
       :cost           (if probe? (double probe-cost) scan-cost)})))

(defn- make-anchor
  [database nodes required bases [entity parent]]
  (let [{:keys [steps size]} (bases entity)]
    (when steps
      (if parent
        (let [last-step (peek steps)
              target    (:steps (scan/base-plan
                                  database nodes parent false false required))
              index     (cols/find-index parent (:cols last-step))]
          (when (and target
                     index)
            (let [merge-step (scan/merge-scan-step
                               database last-step index [entity parent] target)]
              {:steps (conj steps merge-step)
               :size  size
               :cost  (+ (base-work steps)
                         (merge-work merge-step (long size)))})))
        {:steps steps :size size :cost (base-work steps)}))))

(defn price-shape
  "Price an anchor and the independent leaves whose keys it supplies."
  [database nodes required bases estimates key-accesses {:keys [anchor keys]}]
  (when-let [{:keys [steps size cost]}
             (make-anchor database nodes required bases anchor)]
    (let [out         (:out (peek steps))
          size        (min (long size)
                           (long (or (:size (estimates out)) size)))
          anchor-vars (cols/cols->attrs (:cols (peek steps)))
          branches
          (mapv
            (fn [[e key]]
              (let [steps (:steps (bases e))
                    index (cols/find-index key (:cols (peek steps)))]
                (when (and index
                           (contains? anchor-vars key))
                  (price-branch
                    steps index (anchor-vars key) (key-accesses [e key])
                    size))))
            keys)]
      (when (every? some? branches)
        (let [build-costs (cons cost (map :cost branches))
              work        (double (reduce + build-costs))
              longest     (double (reduce max build-costs))
              probe-cost  (reduce
                            max
                            0.0 (map :cost
                                     (filter #(= :probe (:access %)) branches)))
              elapsed     (max longest (+ (double cost) (double probe-cost)))
              lookups     (* (double size)
                             (count branches)
                             (double c/magic-cost-link-probe))]
          ;; Discount overlapping builds, while charging part of the other
          ;; workers' work for contention. Probes have to wait for the anchor.
          {:anchor       anchor
           :steps        steps
           :branches     branches
           :work         work
           :size         size
           :largest-scan (reduce max 0.0 (map :estimated-rows branches))
           :cost         (+ elapsed (* 0.5 (- work elapsed)) lookups)})))))

(defn original-count
  "Return the estimated work and input size of the current terminal count."
  [database steps estimates]
  (or (count-optimizer/choose-plan database steps estimates plan/step-type)
      (when-let [prefix (if (= :hash-join (plan/step-type (peek steps)))
                          (pop steps)
                          (:prefix (terminal/posting-count-plan
                                     database steps plan/step-type)))]
        (when-let [size (:size (estimates (:out (peek prefix))))]
          {:size size :cost (:cost (estimates (:out (peek steps))))}))))

(defn- cheaper?
  [{:keys [work cost size largest-scan branches]} original]
  (let [original-cost (double (:cost original))
        scan-cost     (double cost)]
    (and (or (<= (* 2.0 (double size)) (double (:size original)))
             (and (< 1 (count (:branches original)))
                  (<= (double size) (double (:size original)))
                  (some #(#{:probe :key-scan} (:access %)) branches)))
         (< (double work) (* 1.5 original-cost))
         (< scan-cost (* 0.8 original-cost))
         ;; Sparse anchors can benefit from indexed probes even when their
         ;; prefix fans out. Require a larger saving before building full
         ;; branch summaries for a small anchor.
         (or (<= (double largest-scan) (* 8.0 (double size)))
             (< (* 3.0 scan-cost) original-cost)))))

(defn base-scans
  "Compile scalar scans retaining the required join keys."
  [database nodes required]
  (into {}
        (map
          (fn [[e node]]
            [e
             {:steps (:steps (scan/base-plan
                               database nodes e true false required))
              :size  (:mcount node)}]))
        nodes))

(defn choose-plan
  "Consider an anchor that binds every variable shared by the remaining leaves."
  [database graph steps estimates]
  (when (and (instance? DB database)
             (instance? Store (.-store ^DB database))
             (not (scan/writing? database))
             (not (db/pending-tx-cache? database))
             (every?
               #(#{:init :merge :link :hash-join :identity} (plan/step-type %))
               steps))
    (let [entities (:out (peek steps))
          nodes    (select-keys graph entities)
          schema   (db/-schema database)]
      (when (and (= (count entities) (count nodes))
                 (<= 3 (count nodes) 8))
        (when-let [shapes (seq (anchor-shapes schema nodes))]
          (let [steps    (filterv #(not= :identity (plan/step-type %)) steps)
                original (original-count database steps estimates)]
            (when (:cost original)
              (let [nodes (scan/update-nodes database nodes)]
                (when (scan/within-scan-limit? database nodes scan-row-limit)
                  (let [required (into #{}
                                       (mapcat
                                         (fn [{:keys [anchor keys]}]
                                           (concat anchor (vals keys))))
                                       shapes)
                        bases    (base-scans database nodes required)
                        accesses
                        (into
                          {}
                          (keep
                            (fn [[e key :as entry]]
                              (when-let [access (key-access
                                                  database schema nodes e key)]
                                [entry access])))
                          (into #{} (mapcat :keys) shapes))]
                    (->> shapes
                         (keep #(price-shape database nodes required bases
                                             estimates accesses %))
                         (filter #(cheaper? % original))
                         (sort-by :cost)
                         first)))))))))))
