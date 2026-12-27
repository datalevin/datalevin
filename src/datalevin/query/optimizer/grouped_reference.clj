;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.grouped-reference
  "Cost grouping a ranged reference before joining its owner."
  (:require
   [datalevin.query.view :as view]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as lmdb]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.parallel :as parallel]
   [datalevin.query.plan.physical-ir :as ir]
   [datalevin.storage.columns :as columns])
  (:import
   [datalevin.binding.cpp CppLMDB]
   [datalevin.cpp EavProjection]
   [datalevin.db DB]
   [datalevin.parser Aggregate FindRel Pattern Predicate PlainSymbol Variable]
   [datalevin.storage Store]
   [java.util Date]))

(def ^:dynamic *enabled?* true)
(def ^:dynamic *range-pruning?* true)
(def ^:dynamic *ordered-owner-lookup?* true)
(def ^:dynamic *columnar?* true)

(defn- scalar-indexed? [props type?]
  (and (integer? (:db/aid props))
       (not (:db/noindex props))
       (not= :db.cardinality/many (:db/cardinality props))
       (type? (:db/valueType props))))

(defn- aggregate-var [element operation]
  (when (and (instance? Aggregate element)
             (instance? PlainSymbol (:fn element))
             (= operation (:symbol (:fn element)))
             (= 1 (count (:args element)))
             (instance? Variable (first (:args element))))
    (:symbol (first (:args element)))))

(defn- free-clause [node variable]
  (let [free (:free node)]
    (when (and (= 2 (count free))
               (empty? (:bound node))
               (every? #(and (nil? (:pred %)) (nil? (:val %))) free))
      (let [[value date] (sort-by #(not= variable (:var %)) free)]
        (when (and (= variable (:var value))
                   (nil? (:range value))
                   (= 1 (count (:range date))))
          [value date])))))

(defn- query-shape [parsed nodes schema]
  (when (and (instance? FindRel (:qfind parsed))
             (empty? (:qwith parsed))
             (= 2 (count nodes))
             (= 4 (count (filter #(instance? Pattern %) (:qwhere parsed))))
             (every? #(or (and (instance? Pattern %) (= 3 (count (:pattern %))))
                          (instance? Predicate %))
                     (:qwhere parsed)))
    (let [[group roots facts :as elements] (dp/find-elements (:qfind parsed))
          owner  (:symbol group)
          root   (aggregate-var roots 'count-distinct)
          fact   (aggregate-var facts 'count)]
      (when (and (= 3 (count elements))
                 (instance? Variable group)
                 root fact
                 (distinct? owner root fact))
        (let [[link fact-date]  (free-clause (nodes fact) root)
              [field root-date] (free-clause (nodes root) owner)
              window            (first (:range fact-date))
              [lower upper]     window
              date-attr         (:attr fact-date)
              date              (schema date-attr)
              ref               (schema (:attr link))
              owner-props       (schema (:attr field))
              value?            (case (:db/valueType date)
                                  :db.type/instant #(= Date (class %))
                                  :db.type/long int?
                                  (constantly false))]
          (when (and link field
                     (= date-attr (:attr root-date))
                     (= window (first (:range root-date)))
                     (= :closed (first lower) (first upper))
                     (value? (second lower))
                     (value? (second upper))
                     (distinct? owner root fact (:var fact-date)
                                (:var root-date))
                     (scalar-indexed? date #{:db.type/instant :db.type/long})
                     (scalar-indexed? ref #{:db.type/ref})
                     (scalar-indexed? owner-props #{:db.type/ref}))
            {:date-attr date-attr :date date :window window
             :output-vars [owner root fact]
             :ref-attr (:attr link) :reference ref
             :owner-attr (:attr field)}))))))

(defn- parallel-cost
  ^double [^double work ^long workers ^double serial-fraction]
  (if (= workers 1)
    work
    ;; Cursor setup and merging remain serial. Charge the extra readers
    ;; even when the input is spread evenly across their partitions.
    (+ (* serial-fraction work)
       (/ (* (- 1.0 serial-fraction) work) workers)
       (* 2048.0 (dec workers)))))

(defn access-costs
  "Price the two ways to feed the same per-reference reducer."
  [{:keys [root-keys]} ^long n ^double live-keys ^double live-postings]
  (let [root-keys    (long root-keys)
        cell         (double c/magic-cost-hash-join-output-cell)
        merge-read   (double c/magic-cost-merge-scan-v)
        lookup-reads (parallel/participants n
                                            parallel/*witness-keys-per-worker*)
        scan-readers (parallel/participants (+ root-keys live-postings)
                                            parallel/*scan-rows-per-worker*)
        ;; Batched seeks and the hash-table merge scale less readily than
        ;; ordered ranges whose root counts are independent.
        lookup       (parallel-cost (* n (+ merge-read (* 2.0 cell)))
                                    lookup-reads 0.55)
        merge-limit  (if (< 1 lookup-reads) (* n cell) 0.0)
        merge-work   (min merge-limit (* live-keys (dec lookup-reads) cell))
        scan         (parallel-cost
                       (+ (* root-keys merge-read)
                          (* live-keys (double c/magic-cost-link-probe))
                          (* live-postings
                             (+ (double c/magic-cost-link-retrieval) cell)))
                       scan-readers 0.25)]
    {:lookup (+ 256.0 lookup merge-work) :scan (+ 256.0 scan)
     :lookup-upper-bound (+ 256.0 lookup merge-limit)
     :lookup-workers lookup-reads :scan-workers scan-readers}))

(defn scan-costs
  "Compare ordered scan ranges covering the same exact key domain."
  [full bounded n live-keys live-postings]
  (let [original (access-costs full n live-keys live-postings)
        pruned   (when bounded
                   (access-costs bounded n live-keys live-postings))]
    (if (and pruned
             (< (double (:scan pruned)) (double (:scan original))))
      (assoc pruned :scan-range bounded)
      (assoc original :scan-range full))))

(defn choose-access
  "Use the exact ID domain for both methods. Sample only when the scan
  could win. A declined sample leaves the complete lookup available."
  [{:keys [database ref-attr root-keys reference-rows]} ^long n bounds sample]
  (let [full    {:window [[:closed c/v0] [:closed c/vmax]]
                 :root-keys root-keys :reference-rows reference-rows}
        bounded (when (and *range-pruning?*
                           (pos? n)
                           (evidence/admit-positions?
                             database :group-bounds ref-attr 2))
                  (bounds))
        floor   (scan-costs full bounded n 0.0 0.0)
        scope   (or bounded full)
        draws   (min 128 (long (:reference-rows scope)))
        ;; Each distinct sampled root also needs its posting length.
        ;; Only the bounded range counted keys on the execution reader.
        degrees (if bounded (min draws (long (:root-keys bounded))) draws)]
    (cond
      (or (zero? n)
          (zero? (long reference-rows))
          (<= (double (:lookup-upper-bound floor)) (double (:scan floor))))
      [(assoc floor :access :lookup :scan-lower-bound? true)]

      (not (evidence/admit-positions?
             database :group-postings ref-attr (+ draws degrees)))
      [(assoc floor :access :lookup :sample-declined? true)]

      :else
      (let [[keys postings samples] (sample scope draws)
            costs (scan-costs full bounded n keys postings)]
        [(assoc costs :estimated-live-keys keys :estimated-postings postings
                :access (if (< (double (:scan costs)) (double (:lookup costs)))
                          :scan :lookup))
         (when (= scope (:scan-range costs)) samples)]))))

(def ^:private ^:const ranges-per-reader 16)

(defn partition-count
  "Reserve one rank per interior boundary. A single range needs no sample."
  ^long [{:keys [database ref-attr ordered?]} choice]
  (let [workers (long (:scan-workers choice))
        rows    (long (get-in choice [:scan-range :reference-rows]))
        n       (min rows (if ordered? (* workers ranges-per-reader) workers))]
    (if (and (< 1 workers)
             (< 1 n)
             (evidence/admit-positions?
               database :group-reference-partitions ref-attr (dec n)))
      n
      1)))

(defn dynamic-ranges?
  "Estimate the busiest round-robin reader's share of qualifying roots.
  Samples are in posting order. Repeated observations of a root each
  contribute the reciprocal of its list length."
  [^long workers ranges {:keys [roots sizes]}]
  (boolean
    (when (and (< 1 workers (count ranges))
               (seq roots))
      (let [loads (double-array workers)
            final (dec (count ranges))]
        ;; Use the actual half-open cuts. A long list can span several
        ;; sampled ranks but still belongs to just one range.
        (loop [i 0
               ks (seq roots)]
          (when-let [root (first ks)]
            (if (and (< i final)
                     (>= (long root) (long (peek (peek (nth ranges i))))))
              (recur (inc i) ks)
              (let [reader (rem i workers)
                    weight (/ 1.0 (double (sizes root)))]
                (aset-double loads reader (+ (aget loads reader) weight))
                (recur i (next ks))))))
        ;; With 128 samples, even balanced BI9 scans estimated up to 1.43
        ;; times the mean. Leave room for sampling noise.
        (> (* workers (double (reduce max loads)))
           (* 1.6 (double (reduce + loads))))))))

(defn- build-plan
  "Building requires a separate EAV scan. At SF1 it cost roughly as
  much as the savings on two populations of qualifying rows. Require
  that much prior work on this snapshot before paying for the scan."
  [^DB database attrs schema population fraction]
  (let [^Store store (.-store database)
        population (long population)
        fields     (vec (sort-by #(:db/aid (schema %)) attrs))
        layout     (columns/layout schema fields nil true)
        workers    (parallel/participants
                     population parallel/*scan-rows-per-worker*)
        limit      (long (get @(.-column-pool store) :limit 0))]
    (when (and (<= (columns/full-bytes layout population workers) limit)
               (evidence/admit-positions?
                 database :grouped-column (last attrs) 1)
               (>= (long (i/a-size store (last attrs))) population))
      {:attrs attrs :workers workers :column-layout layout
       :observation-weight (* 0.5 (double fraction))
       :summary {:attributes fields} :entity-value? true
       :aids (int-array (map #(:db/aid (schema %)) fields))
       :scan-columns (int-array [1 2 3])})))

(defn- endpoint ^long [[_ value]]
  (if (instance? Date value) (.getTime ^Date value) (long value)))

(defn- column-program [schema attrs [lower upper]]
  ;; Count once per matching root, then sum its incoming facts by owner.
  (ir/terminal-plan
    schema attrs true
    [{:op :reference-frequency :entity 0 :reference 2
      :window {:slot 1 :lower (endpoint lower) :upper (endpoint upper)}
      :slot 4 :type :long}]
    nil {:op :group-aggregate :outputs [[:key 3] [:count] [:sum 4]]}))

(defn- column-plan
  "BI9 window sweeps favored borrowing above 2% coverage. Only consider
  building for broad scans already priced for grouped execution."
  [^DB database {:keys [date-attr ref-attr owner-attr window]} schema
   population fraction refs grouped?]
  (let [store      (.-store database)
        attrs      [date-attr ref-attr owner-attr]
        population (long population)
        fraction   (double fraction)]
    (when (and *columnar?*
               (instance? Store store)
               (>= population 65536)
               (>= fraction 0.02)
               (distinct? date-attr ref-attr owner-attr))
      (let [pool (.-column-pool ^Store store)
            lmdb (.-lmdb ^Store store)
            plan
            (cond
              (columns/available? pool lmdb attrs 1.0) {:attrs attrs}
              (and grouped?
                   (>= fraction 0.2)
                   (>= (long refs) population)
                   (pos? (long (get @pool :limit 0)))
                   (EavProjection/selectiveAvailable))
              (build-plan database attrs schema population fraction))]
        (when plan
          (assoc plan :physical-ir (column-program schema attrs window)))))))

(defn- price-plan [database shape incumbent schema]
  (let [{:keys [date-attr window ref-attr]} shape
        n        (long (db/-index-range-size database date-attr
                                             (second (first window))
                                             (second (second window))))
        refs     (long (db/-count database [nil ref-attr nil]))
        domain   (evidence/distinct-values database ref-attr :grouped-reference)
        root-keys (long (or domain refs))
        date-size (max 1 (long (db/-count database [nil date-attr nil])))
        fraction  (min 1.0 (/ (double n) date-size))
        live-keys (* root-keys fraction)
        live-postings (* refs fraction)
        estimates (assoc shape :root-keys root-keys :reference-rows refs)
        costs   (access-costs estimates n live-keys live-postings)
        lookup  (double (:lookup costs))
        scan    (double (:scan costs))
        workers (parallel/participants n parallel/*scan-rows-per-worker*)
        k       (min (double n) live-keys)
        cell    (double c/magic-cost-hash-join-output-cell)
        bitmap  (parallel-cost
                  (* n (+ (double c/magic-cost-init-scan-e) cell))
                  workers 0.25)
        enrich  (* k (+ (double c/magic-cost-merge-scan-v) (* 2.0 cell)))
        grouped (+ bitmap enrich (min lookup scan))
        output    (* (double (:size incumbent))
                     (+ (double c/magic-cost-hash-join-output-tuple)
                        (* 3.0 cell)))
        ;; Allow for the ordinary range path to batch both its fact lookup
        ;; and the root filter/enrichment. The join search prices additional
        ;; columns separately, which can overstate the cost of these reads.
        range-work (* n (+ (double c/magic-cost-init-scan-e)
                           (* 2.0 (double c/magic-cost-merge-scan-v))))
        original  (+ output (min (double (:cost incumbent)) range-work))
        grouped?  (< grouped (* 0.65 original))
        columns   (column-plan database shape schema date-size fraction
                               refs grouped?)]
    ;; Pricing before the bitmap only approximates the correlated root
    ;; domain. Require headroom before replacing an existing pipeline.
    (when (or grouped? columns)
      (assoc estimates
             :columns columns :requires-columns? (not grouped?)
             :date-workers workers :estimated-window n
             :summary {:operator :grouped-reference
                       :estimated-window n :root-keys root-keys
                       :estimated-lookup-cost (+ bitmap enrich lookup)
                       :estimated-scan-cost (+ bitmap enrich scan)
                       :conventional-cost original :cost grouped}))))

(defn plan
  [{:keys [parsed-q sources graph plan rules rels late-clauses access-plans]}]
  (let [database (get sources '$)
        plans    (first (get plan '$))]
    (when (and *enabled?*
               (instance? DB database)
               (= 1 (count sources))
               (= 1 (count (:qin parsed-q)))
               (= 1 (count (get plan '$)))
               (peek plans)
               (empty? rules) (empty? rels) (empty? late-clauses)
               (empty? access-plans)
               (= 3 (count (dp/find-elements (:qfind parsed-q))))
               (not (.isVirtual (Thread/currentThread)))
               (not (db/pending-tx-cache? database)))
      (when-let [lmdb (db/standalone-local-kv database)]
        (when (and (instance? CppLMDB (kv/raw-lmdb lmdb))
                   (not (lmdb/writing? lmdb)))
          (let [store (.-store ^DB database)
                {:keys [schema stamp]} (view/schema-snapshot store)]
            (when-let [shape (query-shape parsed-q (get graph '$) schema)]
              (when (evidence/admit-positions?
                      database :grouped-population
                      (select-keys shape [:date-attr :window :ref-attr]) 3)
                (when-let [choice (price-plan database shape (peek plans)
                                              schema)]
                  (assoc choice :database database :lmdb lmdb
                         :schema schema :stamp stamp))))))))))
