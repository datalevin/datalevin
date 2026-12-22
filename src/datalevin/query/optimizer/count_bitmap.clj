;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.count-bitmap
  "Price a bitmap presence check for an exact count over scalar references."
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.query.optimizer.count-anchor :as anchor]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.parallel :as parallel]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.columns :as cols])
  (:import
   [datalevin.binding.cpp CppLMDB]
   [datalevin.db DB]
   [datalevin.storage Store]))

(def ^:private ^:const min-rows-per-worker 65536)
(def ^:private ^:const max-scan-rows 1000000)

(defn- reference-to?
  [schema node target]
  (some
    (fn [{:keys [attr var]}]
      (and (= target var)
           (= :db.type/ref (:db/valueType (schema attr)))))
    (:free node)))

(defn- bitmap-shapes
  [schema nodes]
  (let [vars (into {}
                   (map
                     (fn [[e node]]
                       [e (anchor/scalar-node-vars schema e node)]))
                   nodes)]
    (when (every? some? (vals vars))
      (for [[root node] nodes
            dimension   (keys nodes)
            :when       (and
                          (not= root dimension)
                          (reference-to? schema node dimension)
                          (= #{dimension}
                             (set/intersection (vars root) (vars dimension))))
            :let        [fact (first (keys (dissoc nodes root dimension)))
                         node (nodes fact)]
            :when
            (and (= 2 (count (:free node)))
                 (empty? (:bound node))
                 (every? #(and (nil? (:val %)) (nil? (:range %))) (:free node))
                 (reference-to? schema node root)
                 (= #{root} (set/intersection (vars root) (vars fact)))
                 (empty? (set/intersection (vars dimension) (vars fact))))]
        [root dimension fact]))))

(defn- bitmap-access
  [database schema nodes fact root]
  (when-let [{:keys [attr attrs-v] :as access}
             (anchor/key-access database schema nodes fact root)]
    (let [[[presence options]] attrs-v
          props                (schema presence)]
      (when (and (= 1 (count attrs-v))
                 (:skip? options)
                 (nil? (:pred options))
                 (nil? (:fidx options))
                 (#{:db.type/long :db.type/ref} (:db/valueType props))
                 (not (:db/noindex props))
                 (evidence/admit-positions?
                   database :count-presence presence 1))
        (assoc access
               :postings (select-keys (schema attr) [:db/aid :db/valueType])
               :presence (select-keys props [:db/aid :db/valueType])
               :presence-attr presence
               :presence-rows (db/-count database [nil presence nil]))))))

(defn- price-plan
  [database schema nodes estimates incumbent surviving-size
   [root dimension fact]]
  (when-let [{:keys [attr rows domain presence-attr presence-rows postings
                     presence]}
             (bitmap-access database schema nodes fact root)]
    (let [rows          (long rows)
          presence-rows (long presence-rows)
          workers       (parallel/participants
                          (min rows presence-rows) min-rows-per-worker)
          init          (double c/magic-cost-init-scan-e)
          cell          (double c/magic-cost-hash-join-output-cell)
          presence-work (* presence-rows (+ init (* 0.5 cell)))
          surviving     (* rows
                           (min 1.0
                                (/ (double surviving-size) (double domain))))]
      ;; Compare one full presence scan with the EAV checks left after
      ;; filtering by the estimated qualifying root keys.
      (when (and (< 1 workers)
                 (<= presence-rows max-scan-rows)
                 (< presence-work (* surviving
                                     (double c/magic-cost-merge-scan-v))))
        (let [required #{root dimension}
              bases    (anchor/base-scans
                         database (select-keys nodes required) required)]
          (when-let [{:keys [steps branches cost work]}
                     (anchor/price-shape
                       database nodes required bases estimates {}
                       {:anchor [root] :keys {dimension dimension}})]
            (let [posting-work (* rows (+ init (* 2.0 cell)))
                  filter-work  (* (+ rows surviving) cell)
                  scan-work    (+ posting-work presence-work)
                  total-work   (+ (double work) scan-work filter-work)
                  ;; The two partitioned scans share workers. Root and
                  ;; dimension scans can run alongside them.
                  elapsed      (+ (max (double cost)
                                       (/ scan-work (double workers)))
                                  (* 0.5
                                     (min (double cost)
                                          (/ scan-work (double workers))))
                                  filter-work)
                  root-index   (cols/find-index root (:cols (peek steps)))
                  dim          (first branches)]
              (when (and (some? root-index)
                         (< elapsed (* 0.8 (double incumbent)))
                         (< total-work (* 1.5 (double incumbent))))
                {:steps         steps
                 :root-index    root-index
                 :dimension     dim
                 :attr          attr
                 :rows          rows
                 :postings      postings
                 :presence-attr presence-attr
                 :presence-rows presence-rows
                 :presence      presence
                 :workers       workers
                 :cost          elapsed}))))))))

(defn choose-plan
  "Consider scanning an indexed presence attribute once for a scalar count."
  [database graph steps estimates anchored]
  (let [entities (:out (peek steps))]
    (when (and (= 3 (count entities))
               (instance? DB database)
               (instance? Store (.-store ^DB database))
               (not (.isVirtual (Thread/currentThread)))
               (not (scan/writing? database))
               (not (db/pending-tx-cache? database))
               (every?
                 #(#{:init :merge :link :hash-join :identity}
                   (plan/step-type %))
                 steps))
      (let [^Store store (.-store ^DB database)
            nodes        (select-keys graph entities)]
        (when (and (= 3 (count nodes))
                   (instance? CppLMDB (kv/raw-lmdb (.-lmdb store))))
          (let [schema (db/-schema database)]
            (when-let [shapes (seq (bitmap-shapes schema nodes))]
              (let [original
                    (anchor/original-count
                      database
                      (filterv #(not= :identity (plan/step-type %)) steps)
                      estimates)
                    incumbent (or (:cost anchored) (:cost original))]
                (when incumbent
                  (let [nodes (scan/update-nodes database nodes)]
                    (when (scan/within-scan-limit? database nodes max-scan-rows)
                      (->> shapes
                           (keep
                             (fn [[root dimension :as shape]]
                               (when-let [size
                                          (some
                                            (fn [[out estimate]]
                                              (when (= #{root dimension}
                                                       (set out))
                                                (:size estimate)))
                                            estimates)]
                                 (price-plan
                                   database schema nodes estimates
                                   (double incumbent) (double size) shape))))
                           (sort-by :cost)
                           first
                           (#(when %
                               (let [snapshot (i/schema-snapshot store)]
                                 (when (= schema (:schema snapshot))
                                   (assoc % :schema-revision
                                          (:revision snapshot))))))))))))))))))
