;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.column-access
  "Compare retained columns with an ordinary witness scan or tuple build."
  (:require
   [datalevin.interface :as i]
   [datalevin.query.optimizer.admission :as admission]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.runtime :as runtime]
   [datalevin.query.plan.columns :as cols]))

(defn broad-sip-range?
  "A narrow first-column interval favors the ordinary indexed hash target."
  [database attr low high rows]
  (when (admission/positions? database :column-range
                              {:attribute attr :bounds [low high]} 1)
    (allowance/record! :column-range :scan-count)
    (cols/broad-scan? rows (i/av-range-size (:store database) attr low high))))

(defn witness-owner
  "Use the leased reference column only for one live owner with a broad
  reverse posting. An advisory count cannot establish uniqueness."
  [database attr value ref-attr rows]
  (when (admission/positions? database :column-witness
                              {:attribute attr :reference ref-attr :rows rows}
                              3)
    (let [store (:store database)]
      (allowance/record! :column-witness :degree-read)
      (when (= 1 (i/av-size store attr value))
        (allowance/record! :column-witness :owner-read)
        (when-let [owner (i/av-first-e store attr value)]
          (allowance/record! :column-witness :degree-read)
          (when (cols/broad-scan? rows (i/av-size store ref-attr owner))
            owner))))))

(defn- sizes
  [database path purpose]
  (when (admission/positions? database :column-build
                              {:attributes path :purpose purpose} (count path))
    (mapv (fn [attr]
            (allowance/record! :column-build :scan-count)
            (i/a-size (:store database) attr))
          path)))

(defn worthwhile?
  "Retain the indexed join if the build population is unknown or too large."
  [database {:keys [path] :as build} ^long rows]
  (when-let [[n] (sizes database [(first path)] :eligibility)]
    (runtime/column-build? rows (long n) build)))

(defn direct-sizes
  "Price one physical build on the current reader. A chain can be inverted
  only if its suffix fits. Expanded payloads can still use leased columns
  when an independent numeric scan would be too wide."
  [database {:keys [path limit op]}]
  (when-let [[n & suffix :as counts] (sizes database path :direct)]
    (when (and (<= (long n) (long limit))
               (or (#{:multi-hash-build :frequency-hash-build} op)
                   (runtime/fits? (long n) suffix)))
      counts)))
