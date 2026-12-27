;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.explain
  "The report that `explain` collects while planning and running a query.
  This namespace has no dependencies, so every query namespace can record
  into the same report.")

(def ^:dynamic *explain*
  "A volatile map collecting the explain report, or nil when not explaining."
  nil)

(def ^:dynamic *intermediate-counts?*
  "Whether an explaining run counts intermediate results."
  true)

(defn note-intermediate-size!
  "Record `n` as an intermediate result size when an explaining run counts
  intermediate results. The report keeps the largest size noted."
  [^long n]
  (when-let [report *explain*]
    (when *intermediate-counts?*
      (locking report
        (vswap! report update :max-intermediate-size (fnil max 0) n)))))
