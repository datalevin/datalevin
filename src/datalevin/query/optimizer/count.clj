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
   [datalevin.query.optimizer.evidence :as evidence]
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

(defn- posting-cost
  [database {:keys [attr attrs-v] :as branch} ^long input-size]
  (let [rows         (long (db/-count database [nil attr nil]))
        keys         (evidence/distinct-values database attr :posting-count)
        domain       (max 1 (long (or keys rows)))
        degree       (/ (double rows) domain)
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

(defn- sample-degree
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
    (when (and (pos? n)
               (evidence/admit-positions? database :count-postings attr
                                          (min n posting-sample-size)))
      (when-let [summary (storage/long-key-fanout-summary
                           (.-store database) attr sample 0)]
        (/ (double (:sum summary)) (long (:n summary)))))))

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

(defn probe-work
  "Estimate posting work for a complete distinct-key domain."
  ^double [database {:keys [attr rows domain] :as access} ^List keys]
  (let [degree (or (sample-degree database attr keys)
                   (/ (double rows) (long domain)))]
    (indexed-cost access (.size keys) (double degree))))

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

(defn- priced-plan
  [database estimates prefix branches]
  (when-let [{:keys [size cost]} (estimates (:out (peek prefix)))]
    (let [attrs (mapv :attr (remove #(= :hash (:access %)) branches))]
      (when (or (empty? attrs)
                (evidence/admit-positions?
                  database :count-targets attrs (count attrs)))
        (let [factored? (< 1 (count branches))
              branches
              (mapv
                (fn [{:keys [access target-rows] :as branch}]
                  (if (= :hash access)
                    (assoc branch :cost
                           (+ (* (double size) (double c/magic-cost-link-probe))
                              ;; The streamed hash join can read its target
                              ;; while the prefix runs. Factoring builds a
                              ;; full frequency table before it counts a batch.
                              (if factored?
                                (* (long target-rows)
                                   (double c/magic-cost-hash-join))
                                0.0)))
                    (posting-cost database branch (long size))))
                branches)]
          {:prefix prefix :branches branches :size size
           :cost   (+ (double cost)
                      (double (reduce + (map :cost branches))))})))))

(defn choose-plan
  "Keep the cheapest exact count over a suffix of independently bound joins.
  A branch may be moved past an earlier expansion only if its key predates it."
  [database steps estimates step-type]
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
                      (posting-branch database steps step-type))]
      (when terminal
        (let [prefix       (:prefix terminal)
              first-branch (dissoc terminal :prefix)]
          (when-let [initial (priced-plan
                               database estimates prefix [first-branch])]
            (loop [t        prefix
                   branches [first-branch]
                   best     initial]
              (let [{earlier :prefix :as branch}
                    (posting-branch database t step-type)
                    width (count (:cols (peek earlier)))]
                (if (and branch
                         (every? #(< (long (:index %)) width) branches))
                  (let [branches  (into [(dissoc branch :prefix)] branches)
                        candidate (priced-plan
                                    database estimates earlier branches)]
                    (recur earlier
                           branches
                           (if (and candidate
                                    ;; Counting a hash branch builds its full
                                    ;; target.
                                    ;; Require enough avoided prefix work to pay
                                    ;; for it.
                                    (or (not hash?)
                                        (<= (long (:target-rows first-branch))
                                            (- (long (:size initial))
                                               (long (:size candidate)))))
                                    (< (double (:cost candidate))
                                       (double (:cost best))))
                             candidate best)))
                  (if (or (< 1 (count (:branches best)))
                          (= :dense (:access (first (:branches best)))))
                    best
                    ;; Reverse-reference targets already have SIP. Comparing
                    ;; only with a full scan can overvalue repeated probes
                    ;; there.
                    (when
                      (and hash?
                           (= :val-eq (get-in last-step [:link :type]))
                           (nil? (:sip-domain-id last-step)))
                      (when-let [probe (hash-posting-plan
                                         database first-branch (:size initial)
                                         step-type)]
                        (assoc initial :branches [probe])))))))))))))
