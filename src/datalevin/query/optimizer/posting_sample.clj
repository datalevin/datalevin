;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.posting-sample
  "Bounded samples of native lookup pipelines using counted posting ranks."
  (:require
   [datalevin.interface :as i]
   [datalevin.pipe :as pipe]
   [datalevin.query.plan :as qplan]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [java.util Arrays List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:const sample-limit 256)

(defn prefix-positions
  "Reserve the root cohort and one input per scalar lookup. Each reverse
  expansion first reads a degree per input, then samples output ranks.
  Callers add any initial population read and the tests at candidate sites."
  ^long [steps ^long limit]
  (reduce (fn [^long n step]
            (case (qplan/step-type step)
              :identity n
              :link (+ n (* 2 limit))
              (+ n limit)))
          0 steps))

(defn- sample-postings
  [store attr value ranks]
  (let [out   (FastList.)
        bound [:closed value]]
    (i/ave-tuples store out attr [[bound bound]] nil false ranks)
    (pipe/remove-end-scan out)))

(defn initial-sample
  [store step limit]
  (when (and (= :init (qplan/step-type step))
             (not (:know-e? step))
             (some? (:val step))
             (= 1 (count (:cols step))))
    (let [n (long (i/av-size store (:attr step) (:val step)))
          k (min n (long limit))]
      (when (pos? k)
        (let [^List rows (sample-postings store (:attr step) (:val step)
                                          (u/reservoir-sampling n k))]
          (when (= k (.size rows))
            [rows (/ (double n) k)]))))))

(defn- reverse-sample
  "Sample uniformly from the postings of the current cohort. Count each
  posting list first so a heavy key never expands the planning sample."
  [store step ^List input weight limit]
  (let [{:keys [attr index]} step
        index                (int index)
        n                    (.size input)
        ends                 (long-array n)]
    (loop [i     0
           total 0]
      (if (< i n)
        (let [_          (timeout/assert-time-left)
              key        (aget ^objects (.get input i) index)
              next-total (+ total (long (i/av-size store attr key)))]
          (aset-long ends i next-total)
          (recur (inc i) next-total))
        (let [k     (min total (long limit))
              ranks (u/reservoir-sampling total k)
              out   (FastList. (int k))]
          (loop [i    0
                 from 0]
            (when (< from k)
              (let [lo (if (zero? i) 0 (aget ends (dec i)))
                    hi (aget ends i)
                    to (long (loop [j from]
                               (if (and (< j k)
                                        (< (aget ranks j) hi))
                                 (recur (inc j))
                                 j)))]
                (when (< from to)
                  (let [^objects row (.get input i)
                        local        (long-array
                                       (map #(- (aget ranks (int %)) lo)
                                            (range from to)))]
                    (doseq [^objects match (sample-postings
                                             store attr (aget row index) local)]
                      (let [width  (alength row)
                            joined (Arrays/copyOf row (inc width))]
                        (aset joined width (aget match 0))
                        (.add out joined)))))
                (recur (inc i) to))))
          (when (and (pos? k)
                     (= k (.size out)))
            [out (* (double weight) (/ (double total) k))]))))))

(defn sample-step
  [database schema [rows weight] step limit]
  (case (qplan/step-type step)
    :link     (when (and (#{:_ref :val-eq} (:type step))
                         (symbol? (:var step))
                         (nil? (:fidx step))
                         (#{:db.type/ref :db.type/long}
                           (get-in schema [(:attr step) :db/valueType])))
                (reverse-sample (:store database) step rows weight limit))
    :merge    (when (every?
                      (fn [[attr opts]]
                        (or (:skip? opts)
                            (not= :db.cardinality/many
                                  (get-in schema [attr :db/cardinality]))))
                      (:attrs-v step))
                [(qplan/step-execute (assoc step :result nil) database rows)
                 weight])
    :identity [rows weight]
    nil))
