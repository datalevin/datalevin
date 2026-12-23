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
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.query.optimizer.count :as counts]
   [datalevin.query.optimizer.count-anchor :as anchor]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.parallel :as parallel]
   [datalevin.query.plan.columns :as cols])
  (:import
   [datalevin.binding.cpp CppLMDB]
   [datalevin.db DB]
   [datalevin.storage Store]))

(def ^:private ^:const min-rows-per-worker 65536)
(def ^:private ^:const max-scan-rows 1000000)

(defn admit-partitions?
  "Reserve both scans before starting either. Each worker gets one
  presence range and two posting ranges."
  [database {:keys [attr presence-attr workers]}]
  (let [n (long workers)]
    (evidence/admit-positions?
      database :count-bitmap-partitions [presence-attr attr]
      (+ (dec n) (dec (* 2 n))))))

(defn- reference-to?
  [schema node target]
  (some
    (fn [{:keys [attr var]}]
      (and (= target var)
           (= :db.type/ref (:db/valueType (schema attr)))))
    (:free node)))

(defn shapes
  "A scalar fact points to a root which references a dimension."
  [^DB database schema nodes vars]
  (when (and (= 3 (count nodes))
             (not (.isVirtual (Thread/currentThread)))
             (instance? CppLMDB
                        (kv/raw-lmdb (.-lmdb ^Store (.-store ^DB database)))))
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
      [root dimension fact])))

(defn- bitmap-access
  [{:keys [schema] :as component} fact root]
  (when-let [{:keys [attr attrs-v] :as access}
             (anchor/key-access component fact root)]
    (let [[[presence options]] attrs-v
          props                (schema presence)]
      (when (and (= 1 (count attrs-v))
                 (:skip? options)
                 (nil? (:pred options))
                 (nil? (:fidx options))
                 (#{:db.type/long :db.type/ref} (:db/valueType props))
                 (not (:db/noindex props)))
        (when-some [n (counts/attr-rows component :count-presence presence)]
          (assoc access
                 :postings (select-keys (schema attr) [:db/aid :db/valueType])
                 :presence (select-keys props [:db/aid :db/valueType])
                 :presence-attr presence
                 :presence-rows n))))))

(defn- price-plan
  [{:keys [database nodes] :as component} estimates incumbent surviving-size
   [root dimension fact]]
  (when-let [{:keys [attr rows domain presence-attr presence-rows postings
                     presence]}
             (bitmap-access component fact root)]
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
                     (anchor/scan-pair
                       database nodes required bases estimates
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

(defn plans
  "Bind the schema revision only after pricing both scans."
  [{:keys [schema database] :as component} estimates original shapes]
  (let [offers
        (keep
          (fn [[root dimension :as shape]]
            (when-let [size (some (fn [[out estimate]]
                                    (when (= #{root dimension} (set out))
                                      (:size estimate)))
                                  estimates)]
              (when-let [choice (price-plan component estimates
                                            (:cost original) size shape)]
                (assoc choice :entities shape))))
          shapes)]
    (when (seq offers)
      (let [snapshot (i/schema-snapshot (.-store ^DB database))]
        (when (= schema (:schema snapshot))
          (map #(assoc % :schema-revision (:revision snapshot)) offers))))))
