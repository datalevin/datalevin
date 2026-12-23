;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.count
  "Choose access paths for independent terminal joins of an exact count."
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.memo.cost :as cost]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.terminal :as terminal]
   [datalevin.query.predicate :as qpred]
   [datalevin.storage :as storage])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private ^:const max-scan-rows 1000000)
(def ^:private ^:const posting-sample-size 64)

(defn- hash-branch
  [step step-type]
  (let [target       (:tgt-steps step)
        input-attrs  (cols/cols->attrs (:in-cols step))
        target-attrs (cols/cols->attrs (:cols (peek target)))
        shared       (set/intersection (set (keys input-attrs))
                                       (set (keys target-attrs)))]
    (when (and (= 1 (count shared))
               (<= 1 (long (or (:tgt-size step) 0)) max-scan-rows)
               (<= 1 (long (or (:mcount (first target)) 0)) max-scan-rows)
               (every?
                 (fn [s]
                   (case (step-type s)
                     :init     (nil? (:pred s))
                     :merge    (every?
                                 (comp terminal/independent-scan-predicate?
                                       second)
                                 (:attrs-v s))
                     :identity true
                     false))
                 target))
      (let [key (first shared)]
        {:access       :hash
         :index        (input-attrs key)
         :key          key
         :target-rows  (:mcount (first target))
         :input-attrs  input-attrs
         :target-steps target}))))

(defn- long-range-filter
  [range]
  (let [[[[lower lo :as lower-bound] [upper hi :as upper-bound]]]
        range

        unbounded-low?  (= lower-bound [:closed c/v0])
        unbounded-high? (= upper-bound [:closed c/vmax])]
    (when (and (= 1 (count range))
               (or unbounded-low? (and (#{:closed :open} lower)
                                       (int? lo)))
               (or unbounded-high? (and (#{:closed :open} upper)
                                        (int? hi))))
      (let [lo         (if unbounded-low? Long/MIN_VALUE (long lo))
            hi         (if unbounded-high? Long/MAX_VALUE (long hi))
            open-low?  (= :open lower)
            open-high? (= :open upper)]
        (qpred/shareable-predicate
          (fn [^long v]
            (and (if open-low? (< lo v) (<= lo v))
                 (if open-high? (< v hi) (<= v hi)))))))))

(defn- scalar-attr?
  [schema attr]
  (when-let [props (schema attr)]
    (not= :db.cardinality/many (:db/cardinality props))))

(defn- hash-posting-plan
  "Read the target's scalar checks from EAV after probing its shared AVE key."
  [database {:keys [key target-steps target-rows] :as branch} size step-type]
  (let [[init merge-step] target-steps
        init-attr         (:attr init)
        attrs-v           (:attrs-v merge-step)
        schema            (db/-schema database)]
    (when (and c/hash-join-batched-probes?
               (pos? (long c/query-pipe-batch-size))
               (= 2 (count target-steps))
               (= :init (step-type init))
               (= :merge (step-type merge-step))
               (= 0 (:index merge-step))
               (not (:know-e? init))
               (nil? (:val init))
               (nil? (:result init))
               (nil? (:result merge-step))
               (#{:db.type/long :db.type/ref}
                 (:db/valueType (schema init-attr)))
               (apply distinct? init-attr (map first attrs-v))
               (every? #(scalar-attr? schema %)
                       (cons init-attr (map first attrs-v)))
               (every? (comp nil? :fidx second) attrs-v))
      (let [target-cols  (:cols merge-step)
            target-index (cols/find-index key target-cols)]
        (when-let [[attr] (some
                            (fn [[a opts :as check]]
                              (when (and (not (:skip? opts))
                                         (nil? (:pred opts))
                                         (= target-index
                                            (cols/find-index a target-cols)))
                                check))
                            attrs-v)]
          (let [props (schema attr)]
            (when (and (#{:db.type/long :db.type/ref} (:db/valueType props))
                       (not (:db/noindex props)))
              (when-let [pred (long-range-filter (:range init))]
                (let [checks
                      (into [[init-attr {:skip? true :pred pred}]]
                            (comp (remove #(= attr (first %)))
                               (map (fn [[a opts]]
                                      [a (assoc opts :skip? true)])))
                            attrs-v)
                      check-cost (* (count checks)
                                    (double c/magic-cost-merge-scan-v))
                      tuple-cost (+ (double c/magic-cost-hash-join-output-tuple)
                                    (double
                                      c/magic-cost-hash-join-output-cell))]
                  (assoc branch :access :hash-postings :attr attr :attrs-v
                         checks
                         :input-size size
                         :posting-cost (+ (double c/magic-cost-link-retrieval)
                                          tuple-cost check-cost)
                         :scan-cost
                         (* (long target-rows)
                            (+ (double c/magic-cost-init-scan-e)
                               (* (count attrs-v)
                                  (double c/magic-cost-merge-scan-v))
                               tuple-cost))))))))))))

(defn- posting-branch
  [database steps step-type]
  (when-let [{:keys [prefix index] :as branch}
             (terminal/posting-count-plan database steps step-type)]
    (let [input  (:cols (peek prefix))
          output (:cols (peek steps))
          link   (peek (pop steps))]
      (when (and (< (long index) (count input))
                 (not (contains? (cols/cols->attrs input) (:var link)))
                 (= (mapv cols/column-var input)
                    (mapv cols/column-var (take (count input) output))))
        branch))))

(defn- indexed-cost
  ^double [{:keys [posting-cost]} ^double probes ^double degree]
  (* probes
     (+ (double c/magic-cost-link-probe) (* degree (double posting-cost)))))

(defn- choose-posting-access
  [{:keys [target-rows scan-cost] :as branch} ^double probes ^double degree]
  (let [indexed (indexed-cost branch probes degree)]
    (if (and (<= (long target-rows) max-scan-rows)
             (< (double scan-cost) indexed))
      (assoc branch :access :dense :cost scan-cost)
      (assoc branch :access :indexed :cost indexed))))

(defn- read-rows [{:keys [database rows]} attr]
  (let [n (long (db/-count database [nil attr nil]))]
    (when rows (vswap! rows assoc attr n))
    n))

(defn attr-rows
  "Check each use separately. Only a new whole-attribute read spends
  a position. Suffixes reserve their batch before any individual read."
  [{:keys [database rows] :as component} quantity attr]
  (when (evidence/admit-sample? database quantity attr)
    (if-some [n (when rows (get @rows attr))]
      (do (allowance/record! quantity :reused) n)
      (when (allowance/admit! :positions quantity 1)
        (read-rows component attr)))))

(defn- populations
  "A shorter prefix changes the number of probes, but each target still
  has the same rows and distinct keys. Admit only the missing observations
  together, including branches skipped over an unpriced prefix."
  [{:keys [database counters] :as component} known branches]
  (let [attrs (into [] (comp (keep :attr) (remove known) (distinct)) branches)]
    (when (or (empty? attrs)
              (evidence/admit-positions?
                database :count-targets attrs (count attrs)))
      (reduce
        (fn [facts attr]
          (let [rows (long (read-rows component attr))
                keys (evidence/price-domain database attr :posting-count
                                            counters)
                n    (max 1 (long (or keys rows)))]
            (assoc facts attr [rows (/ (double rows) n)])))
        known attrs))))

(defn- posting-cost
  [facts {:keys [attr attrs-v] :as branch} ^long input-size]
  (let [[rows degree]  (facts attr)
        rows         (long rows)
        degree       (double degree)
        check-cost   (* (double c/magic-cost-merge-scan-v) (count attrs-v))
        ;; Indexed expansion buffers posting IDs before appending each pair.
        ;; The range scan emits each pair directly.
        posting-cost (+ (double c/magic-cost-link-retrieval)
                        (double c/magic-cost-hash-join-output-tuple)
                        (double c/magic-cost-hash-join-output-cell)
                        check-cost)]
    (choose-posting-access
      (assoc branch :target-rows rows :input-size input-size :degree degree
             :posting-cost posting-cost
             :scan-cost (* rows
                           (+ (double c/magic-cost-init-scan-e) check-cost)))
      (double input-size) degree)))

(defn- read-degree
  [^DB database attr ^List keys]
  (let [n      (.size keys)
        sample (if (<= n posting-sample-size)
                 keys
                 (let [sample (FastList. (int posting-sample-size))]
                   (dotimes [i posting-sample-size]
                     (.add sample
                           (.get keys
                                 (int (quot (* i n) posting-sample-size)))))
                   sample))]
    (when-let [summary (storage/long-key-fanout-summary
                         (.-store database) attr sample 0)]
      (/ (double (:sum summary)) (long (:n summary))))))

(defn- sample-degree [database attr ^List keys]
  (let [n (min (.size keys) posting-sample-size)]
    (when (and (pos? n)
               (evidence/admit-positions? database :count-postings attr n))
      (read-degree database attr keys))))

(defn hash-postings-cheaper?
  "Price the first batch's actual distinct keys and sample their posting
  lengths."
  [database {:keys [attr input-size scan-cost] :as branch} ^List keys
   batch-size]
  (when-let [degree (sample-degree database attr keys)]
    (let [batches (if (< (long batch-size) (long c/query-pipe-batch-size))
                    1.0
                    (max 1.0 (/ (double input-size) (long batch-size))))]
      (< (indexed-cost branch (* batches (.size keys)) (double degree))
         (double scan-cost)))))

(defn refine-anchor-access
  "Price one branch over the complete set of anchor keys."
  [database {:keys [attr scan-access scan-cost] :as branch} ^List keys]
  (let [degree (when (pos? (.size keys)) (sample-degree database attr keys))]
    (if (and degree
             (<= (* (.size keys) (double degree)) max-scan-rows)
             (< (indexed-cost branch (.size keys) (double degree))
                (double scan-cost)))
      :probe
      scan-access)))

(defn- probe-work
  ^double [{:keys [rows domain] :as access} ^List keys degree]
  (indexed-cost access (.size keys)
                (if degree (double degree) (/ (double rows) (long domain)))))

(defn bridge-direction
  "Both directions count the same pairs. Reserve both samples together
  or compare both using their original populations and live key counts."
  ^long [database [left right] [^List xs ^List ys]]
  (let [a       (:attr left)
        b       (:attr right)
        nx      (min (.size xs) posting-sample-size)
        ny      (min (.size ys) posting-sample-size)
        [dx dy] (when (and (pos? nx)
                           (pos? ny)
                           (evidence/admit-sample? database :count-postings a)
                           (evidence/admit-sample? database :count-postings b)
                           (allowance/admit! :positions :count-postings
                                             (+ nx ny)))
                  (when-let [x (read-degree database a xs)]
                    (when-let [y (read-degree database b ys)]
                      [x y])))]
    (if (<= (probe-work left xs dx) (probe-work right ys dy)) 0 1)))

(defn refine-access
  "Reprice a posting branch using the first batch's surviving, distinct keys.
  Each later batch pays for its own probes, even when it repeats a key."
  [database {:keys [access attr degree target-rows input-size scan-cost]
             :as   branch}
   ^List keys batch-size live-size]
  (let [batch-size (long batch-size)
        complete?  (< batch-size (long c/query-pipe-batch-size))]
    (if (and (pos? (.size keys))
             (<= (long target-rows) max-scan-rows)
             (or complete? (= :indexed access) (< (long live-size) batch-size)))
      (let [batches  (if complete?
                       1.0
                       (max 1.0 (/ (double input-size) batch-size)))
            probes   (* batches (.size keys))
            degree   (double (or (sample-degree database attr keys) degree))
            choice   (choose-posting-access branch probes degree)
            original (if (= :dense access)
                       (double scan-cost)
                       (indexed-cost branch probes degree))]
        ;; A full first batch can occupy a skewed slice of the key space.
        ;; Require clear evidence before replacing a scan with repeated probes.
        (if (or complete? (= :dense (:access choice))
                (< (* 2.0 (double (:cost choice))) original))
          choice
          branch))
      branch)))

(defn- priced-plan [facts {:keys [size cost]} prefix branches]
  (let [factored? (< 1 (count branches))
        branches
        (mapv
          (fn [{:keys [access target-rows] :as branch}]
            (if (= :hash access)
              (assoc branch :cost
                     (+ (* (double size) (double c/magic-cost-link-probe))
                        ;; A streamed hash join overlaps the prefix. A
                        ;; factored one must build a full frequency table.
                        (if factored?
                          (* (long target-rows) (double c/magic-cost-hash-join))
                          0.0)))
              (posting-cost facts branch (long size))))
          branches)]
    {:prefix prefix :branches branches :size size
     :cost (+ (double cost) (double (reduce + (map :cost branches))))}))

(defn- offer
  "An ordinary indexed lookup or hash sink already counts in the stream.
  Only a dense scan, independent product or eligible hash probe replaces it."
  [database steps step-type {:keys [branches cost size] :as choice}]
  (let [last-step (peek steps)
        branch    (first branches)
        plan      (cond
                    (or (< 1 (count branches))
                        (= :dense (:access branch))) choice

                    ;; Reverse-reference targets already have SIP.
                    (and (= :hash (:access branch))
                         (= :val-eq (get-in last-step [:link :type]))
                         (nil? (:sip-domain-id last-step)))
                    (when-let [probe (hash-posting-plan
                                       database branch size step-type)]
                      (assoc choice :branches [probe])))]
    (if plan
      {:kind :suffix :plan plan :cost cost}
      {:kind :steps :plan {:steps steps :size size} :cost cost})))

(defn- extendable?
  "Every later key must still exist before the proposed expansion."
  [earlier branches]
  (let [width (count (:cols (peek earlier)))]
    (every? #(< (long (:index %)) width) branches)))

(defn component-alternatives
  "Enumerate exact suffix counts from shortest to longest. Losing an
  estimate can skip a prefix. Losing a required population stops extension
  because every longer suffix would still need it."
  [{:keys [database] :as component} steps estimates step-type]
  (when (and (seq estimates)
             (< 1 (count steps))
             (instance? DB database)
             (instance? Store (.-store ^DB database))
             (not (db/pending-tx-cache? database)))
    (let [last-step (peek steps)
          hash?     (= :hash-join (step-type last-step))
          terminal  (if hash?
                      (when-let [branch (hash-branch last-step step-type)]
                        (assoc branch :prefix (pop steps)))
                      (posting-branch database steps step-type))
          initial   (get estimates (:out (peek (:prefix terminal))))]
      (when (and terminal initial)
        (loop [prefix   (:prefix terminal)
               branches [(dissoc terminal :prefix)]
               facts    {}
               offers   []]
          (let [estimate  (get estimates (:out (peek prefix)))
                ;; Require enough avoided prefix rows to pay for building
                ;; a hash target before counting a factored batch.
                eligible? (and estimate
                               (or (empty? offers)
                                   (not hash?)
                                   (<= (long (:target-rows terminal))
                                       (- (long (:size initial))
                                          (long (:size estimate))))))
                facts     (if eligible?
                            (populations component facts branches)
                            facts)]
            (if facts
              (let [offers
                    (if eligible?
                      (let [plan (priced-plan facts estimate prefix branches)]
                        (conj offers (offer database steps step-type plan)))
                      offers)
                    {earlier :prefix :as branch}
                    (posting-branch database prefix step-type)]
                (if (and branch
                         (extendable? earlier branches))
                  (recur earlier
                         (into [(dissoc branch :prefix)] branches)
                         facts offers)
                  offers))
              offers)))))))

(defn alternatives
  "Enumerate suffixes without any other component consumers."
  [database steps estimates step-type]
  (component-alternatives {:database database} steps estimates step-type))

(defn choose-plan
  "Step-only callers already implement the ordinary streaming sink."
  [database steps estimates step-type]
  (let [offers (alternatives database steps estimates step-type)
        best   (cost/winner offers)]
    (when (= :suffix (:kind best))
      (:plan best))))
