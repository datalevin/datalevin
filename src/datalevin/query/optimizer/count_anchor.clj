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
   [datalevin.query.optimizer.count :as counts]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.shape :as shape]
   [datalevin.util :as u]))

(def ^:const scan-row-limit 1000000)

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

(defn shapes
  "An anchor supplies every shared key. Each leaf uses exactly one."
  [schema nodes vars shared]
  (let [anchors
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
          anchors)))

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
  ([database schema nodes entity key]
   (key-access {:database database :schema schema :nodes nodes} entity key))
  ([{:keys [database schema nodes counters] :as component} entity key]
   (let [clauses                  (:free (nodes entity))
         pos                      (u/index-of #(= key (:var %)) clauses)
         {:keys [attr range val]} (when (some? pos) (nth clauses pos))]
     (when (and attr
                (nil? range)
                (nil? val)
                (not (:db/noindex (schema attr))))
       (when-some [n (counts/attr-rows component :count-key attr)]
         (when (<= 1 (long n) scan-row-limit)
           ;; Compile the same entity checks with the join attribute as the
           ;; initial scan. Both key access paths already prove that clause.
           (let [rows           (long n)
                 path           [:free pos]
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
                 domain         (evidence/price-domain
                                  database attr :count-anchor counters)]
             {:attr          attr :attrs-v checks :rows rows
              :domain        (max 1 (long (or domain rows)))
              :key-scan-cost (* rows
                                (+ (double c/magic-cost-init-scan-e)
                                   check-cost group-cost))
              :posting-cost  (+ (double c/magic-cost-link-retrieval)
                                (double c/magic-cost-hash-join-output-tuple)
                                check-cost group-cost)})))))))

(defn- branch-methods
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
        branch
        (merge (select-keys key-access [:attr :attrs-v])
               {:steps steps :index index :anchor-index anchor-index
                :posting-cost posting-cost
                :scan-access scan-access :scan-cost scan-cost})]
    ;; A probe can still fall back to the cheaper scan after the keys
    ;; arrive. Both scans can start immediately and have different bounds.
    (cond-> [(assoc branch :access :scan :cost filter-cost
                    :estimated-rows (double rows))]
      key-access
      (conj (assoc branch :access :key-scan :cost key-scan-cost
                   :estimated-rows (double key-rows)))
      (and probe-cost
           (< (double distinct-keys) (* 0.8 (double domain))))
      (conj (assoc branch :access :probe :cost probe-cost
                   :estimated-rows probes)))))

(defn- make-anchor
  [database nodes required bases [entity & parents]]
  (let [{:keys [steps size]} (bases entity)]
    (when steps
      (reduce
        (fn [{:keys [steps cost]} parent]
          (let [last-step (peek steps)
                target    (:steps (scan/base-plan
                                    database nodes parent false false required))
                index     (cols/find-index parent (:cols last-step))]
            (if (and target
                     index)
              (let [out  (conj (:out last-step) parent)
                    step (scan/merge-scan-step
                           database last-step index out target)]
                {:steps (conj steps step)
                 :size  size
                 :cost  (+ (double cost) (merge-work step (long size)))})
              (reduced nil))))
        {:steps steps :size size :cost (base-work steps)}
        parents))))

(defn- driven-anchors
  "A selective leaf can supply the first entity of a reference chain.
  Consume that leaf once, then count the remaining independent branches."
  [schema nodes bases {:keys [anchor keys]}]
  (when (and (= 2 (count anchor))
             (< 2 (count keys)))
    (let [root (first anchor)]
      (for [[leaf key] keys
            :when (and (= key root)
                       (< (long (:size (bases leaf)))
                          (long (:size (bases root))))
                       (some #(and (= :ref (:type %))
                                   (= root (:tgt %))
                                   (= :db.type/ref
                                      (:db/valueType (schema (:attr %)))))
                             (:links (nodes leaf))))]
        {:anchor (into [leaf] anchor) :keys (dissoc keys leaf)}))))

(defn- dominates?
  "For a fixed anchor and leaf prefix, later work adds to total work
  and takes the maximum of completion times. A cheaper prefix cannot
  replace one that satisfies a stricter admission condition."
  [left right]
  (and (<= (double (:work left)) (double (:work right)))
       (<= (double (:elapsed left)) (double (:elapsed right)))
       (or (not (:needs-key? left)) (:needs-key? right))
       (or (not (:sparse? left)) (:sparse? right))))

(defn- extend-schedule
  [anchor-cost row-limit state {:keys [access cost estimated-rows] :as branch}]
  (let [finish (if (= access :probe)
                 (+ (double anchor-cost) (double cost))
                 (double cost))]
    {:branches   (conj (:branches state) branch)
     :work       (+ (double (:work state)) (double cost))
     :elapsed    (max (double (:elapsed state)) finish)
     :needs-key? (and (:needs-key? state)
                      (= :scan access))
     :sparse?    (or (:sparse? state)
                     (> (double estimated-rows) (double row-limit)))}))

(defn- schedules
  "Keep overlapping scans and dependent probes until the work limit and
  critical path are both known. A bridge applies its limits to the pair."
  [anchor-cost size methods original]
  (let [branches   (:branches original)
        needs-key? (and original
                        (> (* 2.0 (double size)) (double (:size original))))
        row-limit  (if original (* 8.0 (double size)) Double/MAX_VALUE)
        initial    {:work anchor-cost :elapsed anchor-cost :branches []
                    :needs-key? needs-key?}]
    ;; A mixed suffix pays for a dense scan and dependent indexed probes.
    ;; Consider overlapping independent scans for up to twice the prefix
    ;; size. Keep the tighter switching margin for all-dense suffixes.
    (when (or (not needs-key?)
              (and (< 1 (count branches))
                   (or (<= (double size) (double (:size original)))
                       (and (<= (* 0.8 (double size)) (double (:size original)))
                            (every? #(= :dense (:access %)) branches))
                       (and (<= (* 0.5 (double size)) (double (:size original)))
                            (some #(= :dense (:access %)) branches)
                            (some #(= :indexed (:access %)) branches)))))
      (reduce
        (fn [frontier choices]
          (reduce (partial memo/retain dominates?) []
                  (for [state  frontier
                        branch choices]
                    (extend-schedule anchor-cost row-limit state branch))))
        [initial] methods))))

(defn- eligible?
  [{:keys [work cost needs-key? sparse?]} original]
  (or (nil? original)
      (and (not needs-key?)
           (< (double work) (* 1.5 (double (:cost original))))
           (or (not sparse?)
               (< (* 3.0 (double cost)) (double (:cost original)))))))

(defn price-shape
  "Offer independent branch schedules for a fixed anchor. The anchor
  scan and key observations are shared across all schedules."
  [database nodes required bases estimates key-accesses
   {:keys [anchor keys]} original]
  (when-let [{:keys [steps size cost]}
             (make-anchor database nodes required bases anchor)]
    (let [out         (:out (peek steps))
          size        (min (long size)
                           (long (or (:size (estimates out)) size)))
          anchor-vars (cols/cols->attrs (:cols (peek steps)))
          methods
          (mapv
            (fn [[e key]]
              (let [steps (:steps (bases e))
                    index (cols/find-index key (:cols (peek steps)))]
                (when (and index
                           (contains? anchor-vars key))
                  (branch-methods steps index (anchor-vars key)
                                  (key-accesses [e key]) size))))
            keys)
          lookups     (* size (count keys) (double c/magic-cost-link-probe))]
      (when (every? seq methods)
        (keep
          (fn [{:keys [work elapsed] :as state}]
            (let [price (+ (double elapsed)
                           (* 0.5 (- (double work) (double elapsed)))
                           lookups)
                  plan  (assoc state :anchor anchor :steps steps :size size
                               :cost price)]
              (when (eligible? plan original)
                (dissoc plan :needs-key? :sparse?))))
          (schedules cost size methods original))))))

(defn scan-pair
  "A bitmap uses a root scan and one dimension scan, without probes."
  [database nodes required bases estimates shape]
  (first (price-shape database nodes required bases estimates {} shape nil)))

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

(defn plans
  "Share scan plans and key evidence across all legal anchors."
  [{:keys [database nodes schema] :as component} estimates original shapes]
  (when (seq shapes)
    (let [required (into #{} (mapcat (fn [{:keys [anchor keys]}]
                                      (concat anchor (vals keys))))
                         shapes)
          bases    (base-scans database nodes required)
          accesses (into {}
                         (keep (fn [[e key :as entry]]
                                 (when-let [access (key-access component e key)]
                                   [entry access])))
                         (into #{} (mapcat :keys) shapes))]
      (mapcat
        (fn [{:keys [anchor keys] :as shape}]
          (let [entities (into anchor (clojure.core/keys keys))]
            (map #(assoc % :entities entities)
                 (price-shape database nodes required bases estimates
                              accesses shape original))))
        (concat shapes
                (mapcat #(driven-anchors schema nodes bases %) shapes))))))
