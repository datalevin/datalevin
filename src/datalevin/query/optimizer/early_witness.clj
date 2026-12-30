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
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.parser :as dp]
   [datalevin.query.shape :as shape]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.memo.choice :as mc]
   [datalevin.query.optimizer.estimates
    :refer [add-plan-cost estimate-hash-join-cost estimate-link-cost
            estimate-round]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.plan-cost :refer [estimate-scan-v-cost]]
   [datalevin.query.explain :as qe]
   [datalevin.query.plan :as qplan :refer [find-index]]
   [datalevin.query.plan.columns :refer [column-var]]
   [datalevin.storage :as storage]
   [datalevin.query.optimizer.posting-sample :as sampling])
  (:import
   [datalevin.parser Pattern PlainSymbol Predicate Variable]
   [datalevin.storage Store]
   [datalevin.utl QueryKey$KeyAccumulator]
   [java.util List]))

(def ^:private ^:const min-sample-rows 16)
(def ^:private ^:const min-cost-saving 0.15)

(defn- scalar-extrema?
  [{:keys [qfind qwhere]}]
  (and (every?
         (fn [{:keys [args] :as element}]
           (and (dp/aggregate? element)
                (instance? PlainSymbol (:fn element))
                (#{'min 'max} (get-in element [:fn :symbol]))
                (= 1 (count args))
                (instance? Variable (first args))))
         (dp/find-elements qfind))
       (every?
         #(or (instance? Pattern %)
              (and (instance? Predicate %)
                   (shape/scalar-comparison-predicate? (dp/source %))))
         qwhere)))

(defn- local-lookup?
  "A single EAV lookup on a branch-local column, independent of outer values."
  [step index]
  (and (= :merge (qplan/step-type step))
       (= index (:index step))
       (nil? (:result step))
       (= 1 (count (:attrs-v step)))
       (nil? (:fidx (second (first (:attrs-v step)))))))

(defn- witness-chain
  "Recognize key -> link entity -> referenced entity -> constant filter.
  Only the correlation key may be read from the incoming tuple."
  [prefix branch tail required]
  (let [[link lookup :as pair] (:steps branch)
        [check :as checks]     (:steps tail)
        cols                   (:cols (peek (:steps (peek prefix))))
        width                  (count cols)]
    (when (and (= 2 (count pair))
               (= 1 (count checks))
               (= :link (qplan/step-type link))
               (symbol? (:var link))
               (nil? (:fidx link))
               ;; A second input key cannot move with this single-key chain.
               (nil? (:posting-guard-index link))
               (local-lookup? lookup width)
               (local-lookup? check (inc width)))
      (let [[_ ref-opts]   (first (:attrs-v lookup))
            [_ check-opts] (first (:attrs-v check))
            key            (column-var (nth cols (:index link)))
            locals         (shape/collect-vars (subvec (:cols check) width))]
        (when (and (some? key)
                   (not (:skip? ref-opts))
                   (:skip? check-opts)
                   (:constant-pred? check-opts)
                   (not-any? required locals))
          {:key   key
           :steps [link lookup check]
           :width width})))))

(defn- witness-sites
  "Walk back over streaming scans while the correlation key is bound."
  [prefix key]
  (loop [site  (dec (count prefix))
         sites #{}]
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
  (let [cols    (:cols input)
        key-idx (find-index key cols)
        ;; The two new columns follow the earlier, narrower input tuple.
        shifted (mapv
                  (fn [s index]
                    (assoc s :index index
                           :cols (into cols (subvec (:cols s) width))))
                  steps [key-idx (count cols) (inc (count cols))])]
    (assoc (qplan/->SemiJoinStep
             (:out input) (:out input) cols cols (:strata input)
             (:seen-or-joins input) shifted)
           :key-indices [key-idx])))

(defn- repeated-postings
  "Sum the measured degrees of repeated keys without a second index pass."
  ^long [^List rows ^long index ^longs degrees]
  (let [seen (QueryKey$KeyAccumulator.)]
    (loop [i 0
           n 0]
      (if (< i (.size rows))
        (recur (inc i)
               (if (.add seen (aget ^objects (.get rows i) index))
                 n
                 (+ n (aget degrees i))))
        n))))

(defn- indexed-work
  [store steps check-keys key-index [^List rows weight]]
  (when (and (some? key-index)
             (pos? (.size rows))
             (or (= 1.0 (double weight)) (<= min-sample-rows (.size rows))))
    (let [[link lookup check] steps
          degrees             (when (= :_ref (:type link))
                                (long-array (.size rows)))
          summary             (storage/long-key-fanout-summary-into
                                store (:attr link) rows key-index degrees)]
      (when summary
        (let [inputs   (estimate-round (* (.size rows) (double weight)))
              postings (double (:sum summary))
              avoided  (if degrees
                         (repeated-postings rows key-index degrees)
                         0)
              ;; Exclude equality checks elided by scan fusion.
              lookup   (dissoc lookup :cost-attrs-v :cost-var-count)
              check    (dissoc check :cost-attrs-v :cost-var-count)
              price
              (fn [^double degree]
                (let [visits (estimate-round (* degree (double weight)))
                      checks (min visits (long check-keys))]
                  {:inputs inputs :postings visits :sample-rows (.size rows)
                   :sampled? (< 1.0 (double weight))
                   :cost
                   (estimate-round
                     (+ (double (estimate-link-cost inputs visits))
                        (double (estimate-scan-v-cost lookup visits))
                        (double (estimate-scan-v-cost check checks))
                        (* (+ (double inputs) visits)
                           (double c/magic-cost-link-retrieval))))}))]
          (cond-> (price postings)
            (pos? avoided)
            (assoc :distinct
                   (update (price (- postings avoided)) :cost add-plan-cost
                           (estimate-hash-join-cost inputs 0)))))))))

(defn- sample-sites
  [database prefix sites {:keys [key steps]}]
  (let [schema           (db/-schema database)
        store            (:store database)
        [_ lookup check] steps
        root             (first (:steps (first prefix)))
        ;; The terminal EAV step caches the qualifying result by entity
        ;; within each pipeline. Charge each partition for the whole domain.
        domain
        (when-not (false? (get-in check [:attrs-v 0 1 :cache-eids?]))
          (evidence/distinct-values database (ffirst (:attrs-v lookup))
                                    :witness-checks))
        workers (long (.availableProcessors (Runtime/getRuntime)))
        check-keys
        (if (and domain
                 (<= (long domain) (quot Long/MAX_VALUE workers)))
          (* workers (long domain))
          Long/MAX_VALUE)]
    (loop [i      0
           sample (sampling/initial-sample store root sampling/sample-limit)
           work   {}]
      (if (and sample
               (< i (count prefix)))
        (let [physical (:steps (nth prefix i))
              sample
              (reduce
                (fn [sample step]
                  (or (sampling/sample-step
                        database schema sample step sampling/sample-limit)
                      (reduced nil)))
                sample (if (zero? i) (next physical) physical))]
          (if sample
            (recur (inc i) sample
                   (if (sites i)
                     (assoc work i
                            (indexed-work
                              store steps check-keys
                              (find-index key (:cols (peek physical)))
                              sample))
                     work))
            work))
        work))))

(defn- scan-witness
  [database {:keys [key steps]}]
  (let [[link lookup check]       steps
        key-attr                  (:attr link)
        [[ref-attr ref-opts]]     (:attrs-v lookup)
        [[check-attr check-opts]] (:attrs-v check)
        value                     (:constant-value check-opts)
        schema                    (db/-schema database)
        store                     (:store database)]
    (when (and (= :_ref (:type link))
               (nil? (:pred ref-opts))
               (some? value)
               (not (get-in schema [check-attr :db/noindex]))
               (every?
                 (fn [attr]
                   (let [props (schema attr)]
                     (and (= :db.type/ref (:db/valueType props))
                          (not (:db/noindex props))
                          (not= :db.cardinality/many (:db/cardinality props)))))
                 [key-attr ref-attr])
               (evidence/admit-positions? database :witness-scan check-attr 3)
               (= 1 (long (i/av-size store check-attr value))))
      (when-let [owner (:e (db/-first database [nil check-attr value]))]
        (let [witness    (:var link)
              ref-var    (column-var (peek (:cols lookup)))
              n          (long (i/av-size store ref-attr owner))
              projection (qplan/map->MergeScanStep
                           {:index 1     :attrs-v [[key-attr {:skip? false}]]
                            :vars  [key] :cols    [ref-var witness key]})]
          ;; The count prices the scan. Execution resolves the constant again
          ;; and remains valid even if the counted evidence is stale.
          {:postings n
           :steps    [(qplan/map->InitStep
                        {:attr check-attr :val value :vars [ref-var]
                         :cols [ref-var]})
                      (assoc link :attr ref-attr
                             :index 0 :cols [ref-var witness])
                      projection]})))))

(defn- scan-cost
  [{:keys [postings steps]} inputs]
  (estimate-round (+ (double (estimate-link-cost 1 postings))
                     (double (estimate-scan-v-cost (peek steps) postings))
                     (double (estimate-hash-join-cost inputs postings)))))

(defn- site-options [scan [site work]]
  (when work
    (let [base (assoc (dissoc work :distinct) :site site)]
      (cond-> [(assoc base :access :index)]
        (:distinct work)
        (conj (assoc (:distinct work) :site site :access :distinct-index))
        scan
        (conj (assoc base :access :scan :postings (:postings scan)
                     :cost (scan-cost scan (:inputs work))))))))

(defn- choose-witness
  [database prefix tail {:keys [key] :as chain}]
  (let [late     (dec (count prefix))
        baseline {:site late :access :index
                  :cost (- (long (:cost tail)) (long (:cost (peek prefix))))}
        store    (:store database)]
    (if (and (instance? Store store)
             (not (db/pending-tx-cache? database))
             (not (db/writing? database))
             (<= (count prefix) 12)
             (<= (long c/hash-join-min-input-size)
                 (long (:size (peek prefix))))
             (evidence/admit-positions?
               database :witness-sites key
               (+ 1 (sampling/prefix-positions (mapcat :steps prefix)
                                               sampling/sample-limit)
                  (* sampling/sample-limit (count prefix)))))
      (let [sites     (witness-sites prefix key)
            evidence  (sample-sites database prefix sites chain)
            late-work (get evidence late)
            scan      (when late-work (scan-witness database chain))
            alternatives
            (into [] (mapcat #(site-options scan %)) (sort-by first evidence))]
        (if late-work
          (let [baseline (merge baseline (dissoc late-work :distinct))
                demand   {:required-vars #{key} :quality :exact}
                offer    (fn [option]
                           (let [stage (nth prefix (:site option))
                                 cols  (:cols (peek (:steps stage)))]
                             {:plan option :cost (:cost option)
                              :properties
                              {:bindings (set (keys (qplan/cols->attrs cols)))
                               :quality :exact :complete? true}}))
                ranked   (map offer (sort-by :access alternatives))
                ;; The distinct and ordinary probes share measured degrees.
                ;; A change of site or scan has more sampling uncertainty.
                baseline
                (if-let [compact (:distinct late-work)]
                  (let [alt (assoc compact :site late :access :distinct-index)
                        fee (* min-cost-saving (double (:cost baseline)))
                        pick (memo/choose-realized
                               demand (offer baseline) [(offer alt)] fee)]
                    (or (:plan pick) baseline))
                  baseline)
                ;; Sampled prefixes can be thin after selective filters.
                ;; Require more headroom on top of the ordinary cost margin.
                margin   (+ min-cost-saving
                            (if (:sampled? baseline)
                              (/ 2.0
                                 (Math/sqrt (double (:sample-rows baseline))))
                              0.0))
                chosen   (memo/choose-realized
                           demand (offer baseline) ranked
                           (* margin (double (:cost baseline))))
                winner   (or (:plan chosen) baseline)
                choice   (if mc/*select-plan*
                           (mc/*select-plan*
                             [:witness-semijoin key] winner
                             (->> ranked
                                  (filter #(memo/alternative-satisfies?
                                             % demand))
                                  (map :plan)
                                  (remove #{winner})
                                  (sort-by :cost)))
                           winner)]
            (cond-> choice
              true                       (assoc :alternatives alternatives)
              (= :scan (:access choice)) (assoc :scan-steps (:steps scan))))
          baseline))
      baseline)))

(defn- place-witness
  [database prefix tail chain]
  (let [{:keys [site access cost alternatives scan-steps] :as choice}
        (choose-witness database prefix tail chain)
        stage   (nth prefix site)
        indexed (witness-step (peek (:steps stage)) chain)
        semi    (if (= access :scan)
                  (let [[_ link projection] scan-steps
                        ref-attr (:attr link)
                        key-attr (ffirst (:attrs-v projection))]
                    (cond-> (assoc indexed :join-steps scan-steps
                                   :scan-key-index 2)
                      (and (not (:posting-guard link))
                           (not= ref-attr key-attr))
                      (assoc :column-refs [ref-attr key-attr])))
                  (cond-> indexed
                    (= access :distinct-index) (assoc :distinct-probes? true)))]
    (when qe/*explain*
      (vswap! qe/*explain* update :witness-semijoin (fnil conj [])
              {:selected     (dissoc choice :scan-steps :alternatives)
               :alternatives alternatives}))
    (if (= site (dec (count prefix)))
      (conj prefix
            (assoc tail :size (:size stage)
                   :cost (estimate-round (+ (double (:cost stage)) (long cost)))
                   :steps [(assoc semi :out (:out (peek (:steps tail))))]))
      (into (subvec prefix 0 site)
            (map #(update % :cost
                          (fn [old]
                            (estimate-round (+ (double old) (long cost))))))
            (update-in (subvec prefix site) [0 :steps] conj semi)))))

(defn place
  "Use a late semijoin for a private terminal witness chain of a scalar extrema
  query, with earlier and scan alternatives when counted samples support them."
  [database plans required parsed-q]
  (when (<= 3 (count plans))
    (let [tail      (peek plans)
          remaining (pop plans)
          branch    (peek remaining)
          prefix    (pop remaining)]
      (when-let [chain (witness-chain prefix branch tail required)]
        (when (scalar-extrema? parsed-q)
          (place-witness database prefix tail chain))))))
