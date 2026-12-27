;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.batch
  "Shared validation and reservation transfer for provider cursor batches."
  (:require
   [datalevin.query.source.control :as control]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :as value
    :refer [ensure! fail! nonnegative-long?]]))

(defn- limit!
  [category actual maximum]
  (when-not (value/at-most? actual (long maximum))
    (fail! :query-source/limit :batch
           {:category category :maximum maximum :attempted actual})))

(defn accept!
  "Validate an input-free or dependent batch before transferring its reservation
  to consume!. The consumer owns release, including when consumption throws.
  Temporary validation charges remain live until consume! returns."
  [runtime columns dependent? request batch consume!]
  (let [ctl    (:control runtime)
        tokens (volatile! [])
        keep!  #(vswap! tokens conj %)]
    (try
      (keep! (control/reserve! ctl {:retained-bytes 512}))
      (when (nil? batch) (fail! :query-source/incomplete :batch))
      (ensure! (and (value/plain-map? batch)
                    (or (not dependent?) (contains? batch :binding-ids)))
               :batch)
      (let [annotated?
            (reduce-kv
              (fn [annotations k _]
                (control/check-active! ctl)
                (case k
                  (:columns :rows :row-count :byte-count :exhausted?
                            :reservation) annotations
                  :binding-ids (do (ensure! dependent? :batch) annotations)
                  (do (ensure! (qualified-keyword? k) :batch) true)))
              false batch)
            rows      (:rows batch)
            row-count (:row-count batch)]
        (ensure! (and (vector? rows)
                      (nonnegative-long? row-count)
                      (= row-count (count rows))
                      (boolean? (:exhausted? batch))
                      (or (pos? (long row-count)) (:exhausted? batch)))
                 :batch)
        (ensure! (and (nonnegative-long? (:byte-count batch))
                      (vector? (:columns batch))
                      (= columns (:columns batch)))
                 :batch)
        ;; Reject oversized envelopes before walking any rows or annotations.
        (limit! :batch-rows (:row-count batch) (:max-rows request))
        (limit! :batch-bytes (:byte-count batch) (:max-bytes request))
        (keep! (rt/charge-metadata! runtime (meta batch) :batch))
        ;; Empty input-free batches charge zero row bytes, but their columns
        ;; still need independent admission for retained metadata and backing.
        (let [[column-token column-bytes]
              (rt/charge-batch-columns!
                runtime (:columns batch))
              _        (keep! column-token)
              _        (when annotated?
                         (doseq [[k x] batch :when (qualified-keyword? k)]
                           (keep! (rt/charge-metadata! runtime [k x] :batch))))
              charged  (volatile! 0)
              maximum  (:max-bytes request)
              ;; A zero increment leaves the charge unchanged.
              observe! (fn [n]
                         (control/check-active! ctl)
                         (when-not (zero? (long n))
                           (limit!
                             :batch-bytes (vswap! charged value/add-charge n)
                             maximum)))
              bytes
              (if dependent?
                (value/dependent-batch-charge-bytes
                  (:columns batch) (:rows batch) (:binding-ids batch) observe!
                  column-bytes)
                (value/batch-charge-bytes
                  (:columns batch) (:rows batch) observe! column-bytes))]
          (ensure! (= bytes (:byte-count batch)) :batch)
          (when (or (not (value/at-most? bytes 0)) (:reservation batch))
            (control/accept! ctl (:reservation batch) bytes)))
        (consume! batch))
      (finally
        (doseq [token @tokens] (control/release! token))))))
