;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.runtime
  "Admission limits for optional methods with a complete fallback. These
  checks use actual input sizes before any output becomes visible.")

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn fits?
  "Charge counts against a remaining allowance. Neither a sum of counts
  nor the corresponding byte estimate needs to fit in a long."
  [^long allowance counts]
  (loop [left allowance
         xs   (seq counts)]
    (cond
      (neg? left) false
      (nil? xs) true
      :else
      (let [n (long (first xs))]
        (and (<= 0 n left)
             (recur (- left n) (next xs)))))))

(defn column-build?
  "Bound the build by both the physical limit and the probe population."
  [^long probes ^long rows {:keys [path limit]}]
  (and (<= 1 rows (long limit))
       (<= rows (quot probes (max 2 (count path))))))

(defn numeric-scan?
  "Avoid reading a payload more than twice as wide as the key population."
  [[n & payload]]
  (let [n (long n)]
    (and (pos? n)
         (every? (fn [^long size]
                   (and (<= 0 size)
                        (<= (- size n) n)))
                 payload))))

(defn filtered-access
  "Both methods consume the same selected IDs. Without a measured
  probe price, scan the admitted branches. No output needs replay."
  [^long n ^long scan-work probe-work forced]
  {:access (or forced (if (and (some? probe-work)
                               (<= (long probe-work) scan-work))
                        :probe :scan))
   :selected n :probe-work probe-work :scan-work scan-work})

(defn reduce-groups?
  "Check producer rows before reducing and distinct identities before
  publishing. A failed second check replays the original union."
  [^long minimum ^double ratio ^long rows ^long outer]
  (and (<= minimum rows)
       (<= (* ratio (double (max 1 outer))) (double rows))))
