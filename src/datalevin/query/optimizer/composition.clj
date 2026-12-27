;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.composition
  "Price terminal distinct joins over a materialized EAV input."
  (:require
   [datalevin.db :as db]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.plan.columns :as cols])
  (:import
   [java.util List]))

(def ^:private ^:const min-candidates 65536)
(def ^:private ^:const min-fanout 4.0)
(def ^:private ^:const full-scan-ratio 4.0)

(defn- tuple-list-size
  ^long [tuples]
  (if (instance? List tuples)
    (.size ^List tuples)
    0))

(defn- estimated-pairs
  [db input-step merge-step ^List source attr]
  (let [sample-input    (or (:sample input-step) (:result input-step))
        sample-output   (or (:sample merge-step) (:result merge-step))
        observed-input  (tuple-list-size sample-input)
        observed-output (tuple-list-size sample-output)
        input-size      (long (if (pos? observed-input)
                                observed-input
                                (or (:sample-size input-step) 0)))
        output-size     (long (if (pos? observed-output)
                                observed-output
                                (or (:sample-size merge-step) 0)))
        source-size     (.size source)
        sampled-fanout  (when (and (pos? input-size)
                                   (pos? output-size))
                           (/ (double output-size) (double input-size)))
        ;; The shared prior can price an attempt, never certify a result.
        fanout          (double (or sampled-fanout
                                    (evidence/fanout-prior db nil attr)))
        estimate        (* (double source-size) fanout)]
    (when (and (>= fanout min-fanout)
               (>= estimate (double min-candidates)))
      (long (Math/ceil (min estimate (double Long/MAX_VALUE)))))))

(defn- shape
  [steps terminal-symbols step-type]
  (when (and (= 2 (count steps))
             (= 2 (count terminal-symbols))
             (= 2 (count (distinct terminal-symbols))))
    (let [input-step (first steps)
          merge-step (peek steps)
          attrs-v    (:attrs-v merge-step)]
      (when (and (identical? :merge (step-type merge-step))
                 (nil? (:result merge-step))
                 (= 1 (count attrs-v))
                 (= 1 (count (:vars merge-step))))
        (let [[attr opts]  (first attrs-v)
              input-attrs  (cols/cols->attrs (:cols input-step))
              index        (long (:index merge-step))
              join-var     (some-> (:cols input-step) (nth index)
                                   (#(if (set? %)
                                       (some (fn [x]
                                               (when (symbol? x) x)) %)
                                       %)))
              value-var    (first (:vars merge-step))
              target-vars  (set [join-var value-var])
              source-only  (filterv #(and (contains? input-attrs %)
                                          (not (contains? target-vars %)))
                                    terminal-symbols)
              target-only  (filterv #(and (contains? target-vars %)
                                          (not (contains? input-attrs %)))
                                    terminal-symbols)]
          (when (and join-var
                     (keyword? attr)
                     (not (:skip? opts))
                     (nil? (:fidx opts))
                     (= 1 (count source-only))
                     (= 1 (count target-only))
                     ;; A target value already present in the input is a
                     ;; tuple-dependent equality, even if an unusual plan did
                     ;; not retain an explicit fidx.
                     (not (contains? input-attrs value-var)))
            {:attr          attr
             :index         index
             :input-attrs   input-attrs
             :join-var      join-var
             :merge-options opts
             :target-attrs  {join-var 0, value-var 1}}))))))

(defn plan
  "Offer a dense distinct composition before the ordinary terminal merge.
  Read the target only after admitting the trial. The original input
  remains intact if the realized dense build cannot finish."
  [database steps ^List source symbols step-type]
  (when-let [{:keys [attr] :as candidate} (shape steps symbols step-type)]
    (let [n (.size source)]
      (when (and (pos? n)
                 (not (db/pending-tx-cache? database))
                 (not (get-in (db/-schema database) [attr :db/noindex]))
                 (evidence/admit-sample? database :terminal-composition
                                         {:attribute attr :rows n}))
        (when-let [pairs (estimated-pairs database (first steps) (peek steps)
                                          source attr)]
          (when (and (allowance/admit! :positions :terminal-composition 1)
                     (allowance/admit! :trials :terminal-composition 1))
            (let [size (long (db/-count database [nil attr nil]))
                  mode (if (<= size (* full-scan-ratio n))
                         :full-ave :distinct-bound-eav)]
              (allowance/record! :terminal-composition :scan-count)
              (allowance/record! :terminal-composition mode)
              (assoc candidate :estimated-pairs pairs :target-count size
                     :scan-mode mode))))))))
