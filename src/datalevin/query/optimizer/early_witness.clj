;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.early-witness
  "Collapse private witness branches and choose where and how to test them."
  (:require [datalevin.constants :as c]
            [datalevin.db :as db]
            [datalevin.interface :as i]
            [datalevin.parser :as dp]
            [datalevin.pipe :as pipe]
            [datalevin.query-util :as qu]
            [datalevin.query.optimizer.estimates
             :refer [estimate-hash-join-cost estimate-link-cost estimate-round]]
            [datalevin.query.optimizer.existence :as existence]
            [datalevin.query.optimizer.plan-cost :refer [estimate-scan-v-cost]]
            [datalevin.query.plan :as qplan :refer [find-index]]
            [datalevin.query.plan.columns :refer [column-var]]
            [datalevin.query.plan.pipeline :as pipeline]
            [datalevin.storage :as storage]
            [datalevin.timeout :as timeout]
            [datalevin.util :as u])
  (:import [datalevin.parser Pattern PlainSymbol Predicate Variable]
           [datalevin.storage Store]
           [java.util Arrays List]
           [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *enabled?* true)

(def ^:private ^:const sample-limit 256)
(def ^:private ^:const min-sample-rows 16)
(def ^:private ^:const min-cost-saving 0.15)

(defn- scalar-extrema?
  [{:keys [qfind qwhere]}]
  (and (every? (fn [{:keys [args] :as element}]
                 (and (dp/aggregate? element) (instance? PlainSymbol (:fn element))
                      (#{'min 'max} (get-in element [:fn :symbol]))
                      (= 1 (count args)) (instance? Variable (first args))))
               (dp/find-elements qfind))
       (every? #(or (instance? Pattern %)
                    (and (instance? Predicate %)
                         (existence/simple-predicate? (dp/source %))))
               qwhere)))

(defn- local-lookup?
  "A single EAV lookup on a branch-local column, independent of outer values."
  [step index]
  (and (= :merge (qplan/step-type step)) (= index (:index step))
       (nil? (:result step)) (= 1 (count (:attrs-v step)))
       (nil? (:fidx (second (first (:attrs-v step)))))))

(defn- witness-chain
  "Recognize key -> link entity -> referenced entity -> constant filter.
  Only the correlation key may be read from the incoming tuple."
  [prefix branch tail required]
  (let [[link lookup :as pair] (:steps branch)
        [check :as checks] (:steps tail)
        cols (:cols (peek (:steps (peek prefix))))
        width (count cols)]
    (when (and (= 2 (count pair)) (= 1 (count checks))
               (= :link (qplan/step-type link)) (symbol? (:var link))
               (nil? (:fidx link)) (local-lookup? lookup width)
               (local-lookup? check (inc width)))
      (let [[_ ref-opts] (first (:attrs-v lookup))
            [_ check-opts] (first (:attrs-v check))
            key (column-var (nth cols (:index link)))
            locals (qu/collect-vars (subvec (:cols check) width))]
        (when (and (some? key) (not (:skip? ref-opts)) (:skip? check-opts)
                   (:constant-pred? check-opts) (not-any? required locals))
          {:key key
           :steps [link lookup check]
           :width width})))))

(defn- witness-sites
  "Walk back over streaming scans while the correlation key is bound."
  [prefix key]
  (loop [site (dec (count prefix)) sites #{}]
    (if (neg? site)
      sites
      (let [stage (nth prefix site)]
        (if (nil? (find-index key (:cols (peek (:steps stage)))))
          sites
          (let [sites (conj sites site)]
            (if (every? #(and (#{:merge :link} (qplan/step-type %))
                              (nil? (:result %))) (:steps stage))
              (recur (dec site) sites)
              sites)))))))

(defn- witness-step
  [input {:keys [key steps width]}]
  (let [cols (:cols input)
        key-idx (find-index key cols)
        ;; The two new columns follow the earlier, narrower input tuple.
        shifted (mapv (fn [s index]
                        (assoc s :index index
                               :cols (into cols (subvec (:cols s) width))))
                      steps [key-idx (count cols) (inc (count cols))])]
    (assoc (qplan/->SemiJoinStep
             (:out input) (:out input) cols cols (:strata input)
             (:seen-or-joins input) shifted)
           :key-indices [key-idx])))

(defn- sample-postings [store attr value ranks]
  (let [out (FastList.) bound [:closed value]]
    (i/ave-tuples store out attr [[bound bound]] nil false ranks)
    (pipe/remove-end-scan out)))

(defn- initial-sample [store step]
  (when (and (= :init (qplan/step-type step)) (not (:know-e? step))
             (some? (:val step)) (= 1 (count (:cols step))))
    (let [n (long (i/av-size store (:attr step) (:val step)))
          k (min n sample-limit)]
      (when (pos? k)
        (let [^List rows (sample-postings store (:attr step) (:val step)
                                         (u/reservoir-sampling n k))]
          (when (= k (.size rows))
            [rows (/ (double n) k)]))))))

(defn- reverse-sample
  "Sample uniformly from the postings of the current cohort. Count each
  posting list first so a heavy key never expands the planning sample."
  [store step ^List input ^double weight]
  (let [{:keys [attr index]} step
        index (int index)
        n (.size input)
        ends (long-array n)]
    (loop [i 0 total 0]
      (if (< i n)
        (let [_ (timeout/assert-time-left)
              key (aget ^objects (.get input i) index)
              next-total (+ total (long (i/av-size store attr key)))]
          (aset-long ends i next-total)
          (recur (inc i) next-total))
        (let [k (min total sample-limit)
              ranks (u/reservoir-sampling total k)
              out (FastList. (int k))]
          (loop [i 0 from 0]
            (when (< from k)
              (let [lo (if (zero? i) 0 (aget ends (dec i)))
                    hi (aget ends i)
                    to (long (loop [j from]
                               (if (and (< j k) (< (aget ranks j) hi))
                                 (recur (inc j))
                                 j)))]
                (when (< from to)
                  (let [^objects row (.get input i)
                        local (long-array (map #(- (aget ranks (int %)) lo)
                                               (range from to)))]
                    (doseq [^objects match (sample-postings store attr (aget row index) local)]
                      (let [width (alength row)
                            joined (Arrays/copyOf row (inc width))]
                        (aset joined width (aget match 0))
                        (.add out joined)))))
                (recur (inc i) to))))
          (when (and (pos? k) (= k (.size out)))
            [out (* weight (/ (double total) k))]))))))

(defn- sample-step [database schema [rows weight] step]
  (case (qplan/step-type step)
    :link (when (and (#{:_ref :val-eq} (:type step)) (symbol? (:var step))
                     (nil? (:fidx step))
                     (#{:db.type/ref :db.type/long}
                       (get-in schema [(:attr step) :db/valueType])))
            (reverse-sample (:store database) step rows (double weight)))
    :merge (when (every? (fn [[attr opts]]
                           (or (:skip? opts)
                               (not= :db.cardinality/many
                                     (get-in schema [attr :db/cardinality]))))
                         (:attrs-v step))
             [(qplan/step-execute (assoc step :result nil) database rows) weight])
    :identity [rows weight]
    nil))

(defn- indexed-work [store steps check-keys key-index [^List rows weight]]
  (when (and (some? key-index) (pos? (.size rows))
             (or (= 1.0 (double weight)) (<= min-sample-rows (.size rows))))
    (let [[link lookup check] steps
          summary (storage/long-key-fanout-summary store (:attr link) rows key-index)]
      (when summary
        (let [inputs (estimate-round (* (.size rows) (double weight)))
              postings (estimate-round (* (double (:sum summary)) (double weight)))
              checks (min postings (long check-keys))]
          {:inputs inputs :postings postings :sample-rows (.size rows)
           :sampled? (< 1.0 (double weight))
           :cost (estimate-round
                   (+ (double (estimate-link-cost inputs postings))
                      ;; Exclude equality checks elided by scan fusion.
                      (double (estimate-scan-v-cost
                                (dissoc lookup :cost-attrs-v :cost-var-count) postings))
                      (double (estimate-scan-v-cost
                                (dissoc check :cost-attrs-v :cost-var-count) checks))
                      (* (+ inputs postings) (double c/magic-cost-link-retrieval))))})))))

(defn- sample-sites [database prefix sites {:keys [key steps]}]
  (let [schema (db/-schema database)
        store (:store database)
        [_ lookup check] steps
        root (first (:steps (first prefix)))
        ;; The terminal EAV step caches the qualifying result by entity
        ;; within each pipeline. Charge each partition for the whole domain.
        check-keys (if (false? (get-in check [:attrs-v 0 1 :cache-eids?]))
                     Long/MAX_VALUE
                     (* (long (.availableProcessors (Runtime/getRuntime)))
                        (long (i/cardinality store (ffirst (:attrs-v lookup))))))]
    (loop [i 0 sample (initial-sample store root) work {}]
      (if (and sample (< i (count prefix)))
        (let [physical (:steps (nth prefix i))
              sample (reduce (fn [sample step]
                               (or (sample-step database schema sample step)
                                   (reduced nil)))
                             sample (if (zero? i) (next physical) physical))]
          (if sample
            (recur (inc i) sample
                   (if (sites i)
                     (assoc work i (indexed-work store steps check-keys
                                                (find-index key (:cols (peek physical)))
                                                sample))
                     work))
            work))
        work))))

(defn- scan-witness [database {:keys [key steps]}]
  (let [[link lookup check] steps
        key-attr (:attr link)
        [[ref-attr ref-opts]] (:attrs-v lookup)
        [[check-attr check-opts]] (:attrs-v check)
        value (:constant-value check-opts)
        schema (db/-schema database)
        store (:store database)]
    (when (and (= :_ref (:type link)) (nil? (:pred ref-opts))
               (some? value) (not (get-in schema [check-attr :db/noindex]))
               (every? (fn [attr]
                         (let [props (schema attr)]
                           (and (= :db.type/ref (:db/valueType props))
                                (not (:db/noindex props))
                                (not= :db.cardinality/many (:db/cardinality props)))))
                       [key-attr ref-attr])
               (= 1 (long (i/av-size store check-attr value))))
      (when-let [owner (:e (db/-first database [nil check-attr value]))]
        (let [witness (:var link)
              ref-var (column-var (peek (:cols lookup)))
              n (long (i/av-size store ref-attr owner))
              projection (qplan/map->MergeScanStep
                           {:index 1 :attrs-v [[key-attr {:skip? false}]]
                            :vars [key] :cols [ref-var witness key]})]
          ;; The count prices the scan. Execution resolves the constant again
          ;; and remains valid even if the counted evidence is stale.
          {:postings n
           :steps [(qplan/map->InitStep
                     {:attr check-attr :val value :vars [ref-var] :cols [ref-var]})
                   (assoc link :attr ref-attr :index 0 :cols [ref-var witness])
                   projection]})))))

(defn- scan-cost [{:keys [postings steps]} inputs]
  (estimate-round (+ (double (estimate-link-cost 1 postings))
                     (double (estimate-scan-v-cost (peek steps) postings))
                     (double (estimate-hash-join-cost inputs postings)))))

(defn- choose-witness [database prefix tail {:keys [key] :as chain}]
  (let [late (dec (count prefix))
        baseline {:site late :access :index
                  :cost (- (long (:cost tail)) (long (:cost (peek prefix))))}
        store (:store database)]
    (if (and (instance? Store store) (not (db/pending-tx-cache? database))
             (not (pipeline/writing? database))
             (<= (count prefix) 12)
             (<= (long c/hash-join-min-input-size) (long (:size (peek prefix)))))
      (let [sites (witness-sites prefix key)
            evidence (sample-sites database prefix sites chain)
            late-work (get evidence late)
            scan (when late-work (scan-witness database chain))
            alternatives
            (into []
                  (mapcat (fn [[site work]]
                            (when work
                              (cond-> [(assoc work :site site :access :index)]
                                scan (conj (assoc work :site site :access :scan
                                                  :postings (:postings scan)
                                                  :cost (scan-cost scan (:inputs work))))))))
                  (sort-by first evidence))]
        (if late-work
          (let [baseline (merge baseline late-work)
                best (first (sort-by (juxt :cost :access) alternatives))
                ;; Sampled prefixes can be thin after selective filters.
                ;; Require more headroom on top of the ordinary cost margin.
                margin (+ min-cost-saving
                          (if (:sampled? baseline)
                            (/ 2.0 (Math/sqrt (double (:sample-rows baseline))))
                            0.0))
                choice (if (< (double (:cost best))
                              (* (- 1.0 margin) (double (:cost baseline))))
                         best baseline)]
            (cond-> choice
              true (assoc :alternatives alternatives)
              (= :scan (:access choice)) (assoc :scan-steps (:steps scan))))
          baseline))
      baseline)))

(defn- place-witness [database prefix tail chain]
  (let [{:keys [site access cost alternatives scan-steps] :as choice}
        (choose-witness database prefix tail chain)
        stage (nth prefix site)
        indexed (witness-step (peek (:steps stage)) chain)
        semi (if (= access :scan)
               (assoc indexed :join-steps scan-steps :scan-key-index 2)
               indexed)]
    (when qplan/*explain*
      (vswap! qplan/*explain* update :witness-semijoin (fnil conj [])
              {:selected (dissoc choice :scan-steps :alternatives)
               :alternatives alternatives}))
    (if (= site (dec (count prefix)))
      (conj prefix (assoc tail :size (:size stage)
                          :cost (estimate-round (+ (double (:cost stage)) (long cost)))
                          :steps [(assoc semi :out (:out (peek (:steps tail))))]))
      (into (subvec prefix 0 site)
            (map #(update % :cost (fn [old] (estimate-round (+ (double old) (long cost))))))
            (update-in (subvec prefix site) [0 :steps] conj semi)))))

(defn place
  "Use a late semijoin for a private terminal witness chain of a scalar extrema
  query, with earlier and scan alternatives when counted samples support them."
  [database plans required parsed-q]
  (when (and *enabled?* (<= 3 (count plans)))
    (let [tail (peek plans) remaining (pop plans)
          branch (peek remaining) prefix (pop remaining)]
      (when-let [chain (witness-chain prefix branch tail required)]
        (when (scalar-extrema? parsed-q)
          (place-witness database prefix tail chain))))))
