;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.live-projection
  "Price a distinct projection by the reverse postings its repeated keys would
  read."
  (:require
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.estimates :as est]
   [datalevin.query.optimizer.posting-sample :as sample]
   [datalevin.query.optimizer.sampling :as sampling]
   [datalevin.query.plan :as p]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.pipeline :as pipeline]
   [datalevin.query.shape :as shape]
   [datalevin.relation :as r]
   [datalevin.storage :as storage]
   [datalevin.util :as u])
  (:import
   [datalevin.db DB]
   [datalevin.parser BindScalar Constant DefaultSrc Pattern PlainSymbol
    Predicate SrcVar Variable]
   [datalevin.storage Store]
   [java.util List]))

(def ^:dynamic *enabled?* true)

(defn- extremum?
  [x]
  (and (dp/aggregate? x)
       (instance? PlainSymbol (:fn x))
       (#{'min 'max} (get-in x [:fn :symbol]))
       (= 1 (count (:args x)))
       (instance? Variable (first (:args x)))))

(defn- safe-clause?
  [schema clause]
  ;; Sampling may execute pushed-down filters again. Admit only calls to
  ;; known built-ins on database values and literals.
  (or (and (instance? Pattern clause)
           (instance? DefaultSrc (:source clause))
           (let [attr  (:value (second (:pattern clause)))
                 props (schema attr)]
             (and (#{:db.type/string :db.type/ref :db.type/long :db.type/keyword
                     :db.type/boolean}
                    (:db/valueType props))
                  (not= :db.cardinality/many (:db/cardinality props)))))
      (and (instance? Predicate clause)
           (instance? PlainSymbol (:fn clause))
           (#{'= 'not= '< '<= '> '>= 'in} (get-in clause [:fn :symbol]))
           (every?
             #(or (instance? Variable %) (instance? Constant %))
             (:args clause)))))

(defn- single-db-input?
  [[input :as inputs]]
  (and (= 1 (count inputs))
       (instance? BindScalar input)
       (instance? SrcVar (:variable input))
       (= '$ (:symbol (:variable input)))))

(defn- eligible-query?
  [{:keys [qfind qin qwith qhaving qorder qlimit qoffset]}]
  (let [elements (dp/find-elements qfind)]
    (and (extremum? (first elements))
         (every? extremum? (next elements))
         (empty? qwith)
         (empty? qhaving)
         (not-any? some? [qorder qlimit qoffset])
         (single-db-input? qin))))

(defn- native-component?
  [{:keys [plan rels late-clauses access-plans]} database]
  (and (= 1 (count plan))
       (= 1 (count (get plan '$)))
       (not-any? seq [rels late-clauses access-plans])
       (instance? DB database)
       (instance? Store (:store database))
       (not (db/pending-tx-cache? database))
       (not (pipeline/writing? database))))

(defn- stable-layout?
  [before after]
  (and (<= (count before) (count after))
       (= (mapv cols/column-var before)
          (mapv cols/column-var (subvec after 0 (count before))))))

(defn- candidates
  [steps sizes required]
  ;; Walk back only through append-only layouts. A live cell is either part
  ;; of the final projection or read by a later join or comparison.
  (let [attrs (p/cols->attrs (:cols (peek steps)))]
    (when (every? #(contains? attrs %) required)
      (loop [i    (dec (count steps))
             live (set (map attrs required))
             out  {}]
        (if (pos? i)
          (let [step  (steps i)
                site  (dec i)
                input (:cols (steps site))
                type  (p/step-type step)]
            (if (and (#{:link :merge :identity} type)
                     (nil? (:result step))
                     (stable-layout? input (:cols step)))
              (let [live
                    (into (sorted-set)
                          (filter #(and (some? %) (< (long %) (count input))))
                          (concat live (cols/lookup-inputs step)))
                    candidate? (and (= :_ref (:type step))
                                    (= type :link)
                                    (nil? (:fidx step))
                                    (symbol? (:var step))
                                    (>= (long (or (sizes site) 0)) 10000)
                                    (< (count live) (count input)))
                    indices    (when candidate? (vec live))
                    variables  (when candidate?
                                 (mapv #(cols/column-var (input %)) indices))]
                (recur
                  site live
                  (if (and candidate?
                           (every? shape/binding-var? variables)
                           (= indices (mapv (p/cols->attrs input) variables)))
                    (assoc out site {:site      site
                                     :indices   indices
                                     :variables variables
                                     :size      (sizes site)
                                     :attr      (:attr step)})
                    out)))
              out))
          out)))))

(defn- price
  [database step input {:keys [indices variables]} rows]
  (let [n (count rows)]
    (when (>= n 16)
      (let [rel       (r/relation! (p/cols->attrs input) rows)
            projected (r/project-distinct rel variables)
            compact   (:tuples projected)
            d         (count compact)]
        (when (< d n)
          (let [store           (:store database)
                attr            (:attr step)
                index           (:index step)
                projected-index (get (:attrs projected)
                                     (cols/column-var (input index)))
                before          (storage/long-key-fanout-summary
                                  store attr rows index)
                after           (storage/long-key-fanout-summary
                                  store attr compact projected-index)]
            (when (and before
                       after)
              (let [postings (- (long (:sum before)) (long (:sum after)))
                    saved    (+ (long (est/estimate-link-cost
                                        (- n d) postings))
                                (est/materialized-output-cost
                                  postings (inc (count indices))))
                    cost     (+ (long (est/estimate-hash-join-cost n 0))
                                (est/materialized-output-cost
                                  d (count indices)))]
                {:rows             n
                 :distinct         d
                 :postings         (:sum before)
                 :avoided-postings postings
                 :net              (- saved cost)
                 :cost             cost}))))))))

(defn- root-sample
  [database init limit]
  (if-let [^List rows (or (:result init) (:sample init))]
    (let [n (.size rows)
          k (min (long limit) n)]
      (when (pos? k)
        [(mapv #(.get rows (int %))
               (u/reservoir-sampling n k))
         (/ (double n) k)]))
    (sample/initial-sample (:store database) init limit)))

(defn- measurements
  [database steps sites limit]
  (let [schema (db/-schema database)
        end    (long (apply max (keys sites)))
        root   (first steps)
        cost   (+ (if (or (:result root) (:sample root)) 0 1)
                  (sample/prefix-positions (subvec steps 0 (inc end)) limit)
                  (* 2 (long limit) (count sites)))]
    (loop [i      0
           cohort (when (evidence/admit-positions?
                          database :live-projection (keys sites) cost)
                    (root-sample database root limit))
           out    {}]
      (if (and cohort
               (seq (first cohort)))
        (let [step (steps (inc i))
              work (when-let [site (sites i)]
                     (price
                       database step (:cols (steps i)) site (first cohort)))
              out  (cond-> out work (assoc i work))]
          (if (= i end)
            out
            (recur (inc i)
                   (sample/sample-step database schema cohort step limit)
                   out)))
        out))))

(defn- close-call?
  [{:keys [net cost rows distinct]}]
  ;; A thin cohort with repeated keys can miss a few very expensive posting
  ;; lists. Reprice once with a wider cohort near the decision boundary.
  ;; Both draws may use the same root pool, so never sum their evidence.
  (let [rows (long rows)]
    (and (< rows 64)
         (<= (* 2 (long distinct)) rows)
         (<= (* -0.25 (double cost)) (double net) 0.0))))

(defn- choose
  [database steps sites]
  (let [init       (first steps)
        ;; Cached plans keep sample sizes but strip tuple data. Recover the
        ;; bounded root pool once so both passes see the same filtered input.
        steps
        (if (and (pos? (long (or (:sample-size init) 0)))
                 (nil? (:val init))
                 (nil? (:sample init))
                 (nil? (:result init))
                 (>= (long (or (:mcount init) 0))
                     (long c/init-exec-size-threshold))
                 (evidence/admit-positions?
                   database :projection-root (:attr init)
                   (sampling/initial-positions
                     database init (long c/init-exec-size-threshold))))
          (assoc-in steps [0 :sample] (p/step-sample init database nil))
          steps)
        first-pass (measurements database steps sites sample/sample-limit)
        uncertain  (select-keys sites (keep (fn [[i m]]
                                              (when (close-call? m) i))
                                            first-pass))
        second-pass
        (when (seq uncertain)
          (binding [u/*reservoir-sampling-seed*
                    (when-some [seed u/*reservoir-sampling-seed*]
                      (unchecked-inc (long seed)))]
            (measurements database steps uncertain (* 4 sample/sample-limit))))]
    (reduce-kv
      (fn [best i first-work]
        (let [other  (get second-pass i)
              work   (or other first-work)
              site   (sites i)
              saving (* (double (:size site))
                        (/ (double (:net work)) (long (:rows work))))]
          (if (> saving (double (or (:saving best) 0)))
            (assoc site :saving saving
                   :samples (if other 2 1)
                   :evidence work)
            best)))
      nil first-pass)))

(defn- place
  [stages {:keys [site variables indices]} steps]
  (let [site      (long site)
        input     (steps site)
        width     (count (:cols input))
        offset    (- width (count indices))
        layout    (fn [cols] (into (mapv cols indices) (subvec cols width)))
        positions (zipmap indices (range))
        idx       (fn [i]
                    (let [i (long i)]
                      (if (< i width) (positions i) (- i offset))))
        remap
        (fn [step]
          (cond-> (update step :cols layout)
            (some? (:index step)) (update :index idx)
            (some? (:fidx step))  (update :fidx idx)
            (some? (:posting-guard-index step))
            (update :posting-guard-index idx)
            (:attrs-v step)
            (update :attrs-v
                    #(mapv
                       (fn [[a opts]]
                         [a (cond-> opts
                              (some? (:fidx opts))
                              (update :fidx idx))])
                       %))))
        projection
        (p/->ProjectDistinctStep (:out input) [::distinct (:out input)]
                                 (:cols input) (layout (:cols input))
                                 variables)]
    (loop [stages stages
           start  0
           out    []]
      (if-let [stage (first stages)]
        (let [old (:steps stage)
              end (+ start (count old))
              new (cond
                    (<= end site)  old
                    (> start site) (mapv remap old)
                    :else
                    (let [cut (- (inc site) start)]
                      (into (conj (subvec (vec old) 0 cut) projection)
                            (map remap) (drop cut old))))]
          (recur (next stages) end (conj out (assoc stage :steps new))))
        out))))

(defn plan
  [{:keys [parsed-q] :as context}]
  (or
    (when (and *enabled?*
               (eligible-query? parsed-q))
      (let [stages   (get-in context [:plan '$ 0])
            steps    (vec (mapcat :steps stages))
            database (get-in context [:sources '$])]
        (when (and (<= 2 (count steps) 32)
                   (= :init (p/step-type (first steps)))
                   (native-component? context database))
          (let [sizes (vec (mapcat #(repeat (count (:steps %)) (:size %))
                                   stages))
                sites (candidates steps sizes (dp/find-vars (:qfind parsed-q)))]
            (when (and (seq sites)
                       (every?
                         (partial safe-clause? (db/-schema database))
                         (:qwhere parsed-q)))
              (when-let [choice (choose database steps sites)]
                (when p/*explain*
                  (vswap! p/*explain* assoc :live-projection choice))
                (assoc-in context [:plan '$ 0]
                          (place stages choice steps))))))))
    context))
