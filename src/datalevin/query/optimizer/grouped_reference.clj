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
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as lmdb]
   [datalevin.parser :as dp]
   [datalevin.query.optimizer.parallel :as parallel])
  (:import
   [datalevin.binding.cpp CppLMDB]
   [datalevin.db DB]
   [datalevin.parser Aggregate FindRel Pattern Predicate PlainSymbol Variable]
   [java.util Date]))

(def ^:dynamic *enabled?* true)
(def ^:dynamic *range-pruning?* true)
(def ^:dynamic *ordered-owner-lookup?* true)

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
             :ref-attr (:attr link) :reference ref
             :owner-attr (:attr field)}))))))

(defn- parallel-cost [work ^long workers serial-fraction]
  (if (= workers 1)
    work
    ;; Cursor setup and merging remain serial. Charge the extra readers
    ;; even when the input is spread evenly across their partitions.
    (+ (* serial-fraction work)
       (/ (* (- 1.0 serial-fraction) work) workers)
       (* 2048.0 (dec workers)))))

(defn access-costs
  "Price the two ways to feed the same per-reference reducer."
  [{:keys [root-keys]} n live-keys live-postings]
  (let [cell         (double c/magic-cost-hash-join-output-cell)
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
    (if (and pruned (< (:scan pruned) (:scan original)))
      (assoc pruned :scan-range bounded)
      (assoc original :scan-range full))))

(defn- price-plan [database shape incumbent]
  (let [{:keys [date-attr window ref-attr]} shape
        n        (long (db/-index-range-size database date-attr
                                             (second (first window))
                                             (second (second window))))
        refs     (long (db/-count database [nil ref-attr nil]))
        root-keys (long (db/-cardinality database ref-attr))
        date-size (max 1 (long (db/-count database [nil date-attr nil])))
        fraction  (min 1.0 (/ (double n) date-size))
        live-keys (* root-keys fraction)
        live-postings (* refs fraction)
        estimates (assoc shape :root-keys root-keys :reference-rows refs)
        {:keys [lookup scan]} (access-costs estimates n live-keys live-postings)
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
        original  (+ output (min (double (:cost incumbent)) range-work))]
    ;; Pricing before the bitmap only approximates the correlated root
    ;; domain. Require headroom before replacing an existing pipeline.
    (when (< grouped (* 0.65 original))
      (assoc estimates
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
                {:keys [schema revision]} (i/schema-snapshot store)]
            (when-let [shape (query-shape parsed-q (get graph '$) schema)]
              (when-let [choice (price-plan database shape (peek plans))]
                (assoc choice :database database :lmdb lmdb
                       :schema schema :schema-revision revision)))))))))
