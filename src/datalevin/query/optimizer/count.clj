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
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:private ^:const max-scan-rows 1000000)
(def ^:private ^:const posting-sample-size 64)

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

(defn- hash-init-rows
  "Bound the actual initialization. A range count includes open endpoints.
  A cached scan price cannot bound a new reader."
  [{:keys [database] :as component}
   {:keys [attr know-e? vars val range result] :as init}]
  (cond
    result (when (instance? List result) (.size ^List result))
    (nil? attr) nil
    (and know-e?
         (= 1 (count vars))) 1
    (and (not know-e?)
         (nil? val)
         (nil? range))
    (attr-rows component :count-hash-target attr)
    :else
    (let [e (when know-e? (first vars))
          n (if (or know-e? (some? val) (= range :empty-range))
              1
              (long (count range)))]
      (when (and (or (not know-e?) (int? e))
                 (pos? n)
                 (evidence/admit-positions? database :count-hash-target attr n))
        (evidence/index-count database e init (inc max-scan-rows))))))

(defn- hash-build-rows
  "An emitted many-valued field can multiply every incoming row. Bound
  each occurrence separately, even when its population is shared.
  Skipped fields only test existence."
  [{:keys [database] :as component} init merges]
  (let [schema (db/-schema database)]
    (when-some [size (hash-init-rows component init)]
      (when (<= 1 (long size) max-scan-rows)
        (reduce
          (fn [rows [attr {:keys [skip?]}]]
            (cond
              (or skip? (scalar-attr? schema attr)) rows
              (or (nil? (schema attr))
                  (:db/noindex (schema attr))) (reduced nil)
              :else
              (let [n (attr-rows component :count-hash-values attr)]
                (if (and n
                         (<= 1 (long n) (quot max-scan-rows (long rows))))
                  (* (long rows) (long n))
                  (reduced nil)))))
          size (mapcat :attrs-v merges))))))

(defn- hash-branch
  [component step step-type]
  (let [target       (filterv #(not= :identity (step-type %)) (:tgt-steps step))
        init         (first target)
        merges       (next target)
        input-attrs  (cols/cols->attrs (:in-cols step))
        target-attrs (cols/cols->attrs (:cols (peek target)))
        shared       (set/intersection (set (keys input-attrs))
                                       (set (keys target-attrs)))]
    (when (and (= 1 (count shared))
               init
               (= :init (step-type init))
               (nil? (:pred init))
               (every? (fn [s]
                         (and (= :merge (step-type s))
                              (nil? (:result s))
                              (every? (comp terminal/independent-scan-predicate?
                                            second)
                                      (:attrs-v s))))
                       merges))
      (when-some [rows (hash-build-rows component init merges)]
        (let [key (first shared)]
          {:access       :hash
           :index        (input-attrs key)
           :key          key
           :target-rows  rows
           :input-attrs  input-attrs
           :target-steps target})))))

(defn- admit-targets? [database attrs retained]
  (when (evidence/admit-sample? database :count-targets attrs)
    (let [missing (count (remove retained attrs))]
      (or (zero? missing)
          (allowance/admit! :positions :count-targets missing)))))

(defn- populations
  "A shorter prefix changes the number of probes, but each target still
  has the same rows and distinct keys. Admit only the missing observations
  together, including branches skipped over an unpriced prefix."
  [{:keys [database counters rows] :as component} known branches]
  (let [attrs    (into [] (comp (keep :attr) (remove known) (distinct))
                       branches)
        retained (if rows @rows {})]
    (when (or (empty? attrs)
              (admit-targets? database attrs retained))
      (reduce
        (fn [facts attr]
          (let [rows (long (if-some [n (retained attr)]
                             (do (allowance/record! :count-targets :reused) n)
                             (read-rows component attr)))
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

(defn- posting-sample
  ^List [^List keys]
  (let [n (.size keys)]
    (if (<= n posting-sample-size)
      keys
      (let [sample (FastList. (int posting-sample-size))]
        (dotimes [i posting-sample-size]
          (.add sample (.get keys (int (quot (* i n) posting-sample-size)))))
        sample))))

(defn bind-posting-samples
  "Bind raw posting lengths to one execution, including both bridge sides.
  Each consumer selects and prices its own live keys."
  [database {:keys [branches sides directions] :as plan}]
  (if-let [revision (when (or sides (next branches))
                      (evidence/revision database))]
    (let [leaves (if sides (mapcat :branches sides) branches)
          attrs  (keep #(when (#{:indexed :dense :probe} (:access %))
                          (:attr %))
                       leaves)
          shared (into {}
                       (keep (fn [[attr n]]
                               (when (< 1 (long n))
                                 [attr {:degrees  (LongLongHashMap.)
                                        :revision revision
                                        :store    (:store database)}])))
                       (frequencies (concat attrs (map :attr directions))))
          bind   (fn [{:keys [attr] :as branch}]
                   (if-let [sample (shared attr)]
                     (assoc branch ::sample sample)
                     branch))
          attach (fn [side] (update side :branches #(mapv bind %)))]
      (cond
        (empty? shared) plan
        sides           (assoc plan :sides (mapv attach sides)
                               :directions (mapv bind directions))
        :else           (attach plan)))
    plan))

(defn- bound-degrees
  [database branch]
  (when-let [{:keys [degrees revision store]} (::sample branch)]
    (when (and (identical? store (:store database))
               (= revision (evidence/revision database)))
      degrees)))

(defn- missing-postings
  ^List [^LongLongHashMap degrees ^List sample ^LongHashSet pending]
  (if-not degrees
    sample
    (let [missing (FastList.)]
      (loop [i 0]
        (if (< i (.size sample))
          (let [row (.get sample i)
                k   (aget ^objects row 0)]
            ;; Match the native cursor's key contract without coercion.
            (when (instance? Long k)
              (when (and (not (.containsKey degrees (long k)))
                         (or (nil? pending) (.add pending (long k))))
                (.add missing row))
              (recur (inc i))))
          missing)))))

(defn- fill-postings
  [^DB database attr ^LongLongHashMap degrees ^List missing]
  (let [n (.size missing)]
    (or (zero? n)
        (let [values (long-array n)]
          (when (storage/long-key-fanout-summary-into
                  (.-store database) attr missing 0 values)
            (dotimes [i n]
              (.put degrees (long (aget ^objects (.get missing i) 0))
                    (aget values i)))
            true)))))

(defn- read-degree
  [^DB database attr ^LongLongHashMap degrees ^List sample ^List missing]
  (if degrees
    (when (fill-postings database attr degrees missing)
      (let [n (.size sample)]
        (when (< (.size missing) n)
          (allowance/record! :count-postings :reused))
        (loop [i 0 sum 0.0]
          (if (< i n)
            (let [k (long (aget ^objects (.get sample i) 0))]
              (recur (inc i) (+ sum (.get degrees k))))
            (/ sum n)))))
    (when-let [summary (storage/long-key-fanout-summary
                         (.-store database) attr sample 0)]
      (/ (double (:sum summary)) (long (:n summary))))))

(defn- reserve-postings? [^long n]
  (or (zero? n) (allowance/admit! :positions :count-postings n)))

(defn- sample-degree
  [database {:keys [attr] :as branch} ^List keys]
  (when (and (pos? (.size keys))
             (evidence/admit-sample? database :count-postings attr))
    (if-let [degrees (bound-degrees database branch)]
      ;; Parallel anchor jobs reserve and publish missing positions together.
      (let [sample (posting-sample keys)]
        (locking degrees
          (when-let [missing (missing-postings degrees sample nil)]
            (when (reserve-postings? (.size missing))
              (read-degree database attr degrees sample missing)))))
      (when (reserve-postings? (min (.size keys) posting-sample-size))
        (read-degree database attr nil (posting-sample keys) nil)))))

(defn hash-postings-cheaper?
  "Price the first batch's actual distinct keys and sample their posting
  lengths."
  [database {:keys [input-size scan-cost] :as branch} ^List keys
   batch-size]
  (when-let [degree (sample-degree database branch keys)]
    (let [batches (if (< (long batch-size) (long c/query-pipe-batch-size))
                    1.0
                    (max 1.0 (/ (double input-size) (long batch-size))))]
      (< (indexed-cost branch (* batches (.size keys)) (double degree))
         (double scan-cost)))))

(defn refine-anchor-access
  "Price one branch over the complete set of anchor keys."
  [database {:keys [scan-access scan-cost] :as branch} ^List keys]
  (let [degree (when (pos? (.size keys)) (sample-degree database branch keys))]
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

(defn- with-bridge-locks [a dx b dy f]
  ;; Acquire shared maps in attribute order even for reversed directions.
  (cond
    (and dx
         dy
         (not (identical? dx dy)))
    (let [[outer inner] (if (neg? (compare a b)) [dx dy] [dy dx])]
      (locking outer (locking inner (f))))

    (or dx dy) (locking (or dx dy) (f))
    :else      (f)))

(defn- read-bridge-degrees [database a dx x b dy y]
  ;; The first read fills overlapping keys for the second sample.
  (let [pending (when (= a b) (LongHashSet.))
        mx      (missing-postings dx x pending)
        my      (missing-postings dy y pending)]
    (when (and mx
               my
               (reserve-postings? (+ (.size mx) (.size my))))
      (when-let [px (read-degree database a dx x mx)]
        (when-let [py (read-degree database b dy y my)]
          [px py])))))

(defn- bridge-degrees
  [database [left right] [^List xs ^List ys]]
  (let [a     (:attr left)
        b     (:attr right)
        same? (= a b)]
    (when (and (pos? (.size xs))
               (pos? (.size ys))
               (evidence/admit-sample? database :count-postings a)
               (or same? (evidence/admit-sample? database :count-postings b)))
      (let [x      (posting-sample xs)
            y      (posting-sample ys)
            left   (bound-degrees database left)
            right  (bound-degrees database right)
            shared (when same? (or left right (LongLongHashMap.)))
            dx     (or shared left)
            dy     (or shared right)]
        (with-bridge-locks a dx b dy
          #(read-bridge-degrees database a dx x b dy y))))))

(defn bridge-direction
  "Reserve both remaining samples together or use both original populations."
  ^long [database [left right :as paths] [xs ys :as domains]]
  (let [[dx dy] (bridge-degrees database paths domains)]
    (if (<= (probe-work left xs dx) (probe-work right ys dy)) 0 1)))

(defn refine-access
  "Reprice a posting branch using the first batch's surviving, distinct keys.
  Each later batch pays for its own probes, even when it repeats a key."
  [database {:keys [access degree target-rows input-size scan-cost]
             :as   request}
   ^List keys batch-size live-size]
  (let [branch     (dissoc request ::sample)
        batch-size (long batch-size)
        complete?  (< batch-size (long c/query-pipe-batch-size))]
    (if (and (pos? (.size keys))
             (<= (long target-rows) max-scan-rows)
             (or complete? (= :indexed access) (< (long live-size) batch-size)))
      (let [batches  (if complete?
                       1.0
                       (max 1.0 (/ (double input-size) batch-size)))
            probes   (* batches (.size keys))
            degree   (double (or (sample-degree database request keys) degree))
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

(defn- hash-probe? [step]
  ;; Reverse-reference targets already have SIP.
  (and (= :val-eq (get-in step [:link :type]))
       (nil? (:sip-domain-id step))))

(defn- offer
  "An ordinary indexed lookup or hash sink already counts in the stream.
  Only a dense scan, independent product or eligible hash probe replaces it."
  [database steps step-type {:keys [branches cost size] :as choice}]
  (let [last-step (peek steps)
        branch    (first branches)
        plan      (cond
                    (or (< 1 (count branches))
                        (= :dense (:access branch))) choice

                    (and (= :hash (:access branch))
                         (hash-probe? last-step))
                    (when-let [probe (hash-posting-plan
                                       database branch size step-type)]
                      (assoc choice :branches [probe])))]
    (if plan
      {:kind :suffix :cost cost
       :plan (cond-> plan
               (= :hash-join (step-type last-step))
               (assoc :hash-steps steps
                      :hash-revision (evidence/revision database)
                      :hash-store (:store database)))}
      {:kind :steps :plan {:steps steps :size size} :cost cost})))

(defn current-hash-target?
  "A target bound only covers the reader that supplied it."
  [database {:keys [hash-store hash-revision]}]
  (if (and (some? hash-revision)
           (identical? hash-store (:store database))
           (= hash-revision (evidence/revision database)))
    true
    (do (allowance/record! :count-hash-target :stale) false)))

(defn- extendable?
  "Every later key must still exist before the proposed expansion."
  [earlier branches]
  (let [width (count (:cols (peek earlier)))]
    (every? #(< (long (:index %)) width) branches)))

(defn- hash-terminal
  [{:keys [database] :as component} steps estimates step-type]
  (let [prefix (pop steps)
        step   (peek steps)]
    (when (and (get estimates (:out (peek prefix)))
               (or (hash-probe? step)
                   (posting-branch database prefix step-type)))
      (when-let [branch (hash-branch component step step-type)]
        (assoc branch :prefix prefix)))))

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
                      (hash-terminal component steps estimates step-type)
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
  (when (and (instance? DB database)
             (instance? Store (.-store ^DB database)))
    (db/with-read-view
      database
      #(component-alternatives {:database database :rows (volatile! {})}
                               steps estimates step-type))))

(defn choose-plan
  "Step-only callers already implement the ordinary streaming sink."
  [database steps estimates step-type]
  (let [offers (alternatives database steps estimates step-type)
        best   (cost/winner offers)]
    (when (= :suffix (:kind best))
      (:plan best))))
