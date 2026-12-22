;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice.
;;
(ns ^:no-doc datalevin.query.access.vector
  "Ranked and resumable access paths over existing approximate vector results."
  (:require
   [datalevin.util :refer [raise]]
   [datalevin.built-ins :as built-ins]
   [datalevin.interface :refer [vecs-info]]
   [datalevin.query.access :as access]
   [datalevin.query.access.function :as function]
   [datalevin.query.access.ranked :as ranked]
   [datalevin.vector :as vector])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [datalevin.vector VectorIndex]))

(defn- display-width
  [display]
  (case display
    :refs       3
    :refs+dists 4
    nil))

(defn- effective-display
  [^VectorIndex index opts]
  (or (:display opts)
      (:display (.-search-opts index))
      (:display vector/default-search-opts)))

(defn- effective-top
  ^long [^VectorIndex index opts]
  (long
    (or (:top opts)
        (:top (.-search-opts index))
        (:top vector/default-search-opts))))

(defn- request-for [source spec]
  (when-let [make-request (case (:function spec)
                            vec-neighbors built-ins/vec-neighbors-request
                            embedding-neighbors
                            built-ins/embedding-neighbors-request
                            nil)]
    (ranked/request source spec make-request)))

(defn- request-range-rows
  ^long [indices opts]
  (reduce
    (fn [^long total index]
      (let [size (long (:size (vecs-info index)))]
        (+ total (min size (effective-top index opts)))))
    0 indices))

(defrecord VectorAccessMethod []
  function/IFunctionAccessBackend
  (-function-access-plans [this _ spec]
    (let [source (:source-value spec)
          {:keys [domains indices opts] :as request}
          (when (and (empty? (:requires spec))
                     (instance? DB source)
                     (instance? Store (.-store ^DB source)))
            (request-for source spec))
          active (when request (into [] (keep indices) domains))
          width  (get-in spec [:projection :source-width])]
      (if (and (seq active)
               (every? #(= width (display-width (effective-display % opts)))
                       active))
        [(ranked/plan this spec request (request-range-rows active opts)
                      {:backend :vector :strategy :approximate-ranked-scan
                       :rank-key :distance-idx :direction :asc
                       :ordered? (and (= 1 (count active))
                                      (= :refs+dists
                                         (effective-display (first active)
                                                            opts)))})]
        [])))

  access/IAccessMethod
  (-access-plans [_ _] [])

  (-open-access [_ path _demand _bounds work source]
    (let [source (or source (get-in path [:options :spec :source-value]))]
      (when-not (instance? DB source)
        (raise "Vector access requires a database source" {:source source}))
      (ranked/open-cursor path work built-ins/vector-request-results
                          :distance-idx)))

  (-frontier-satisfies? [_ _path _demand frontier cutoff]
    (when-let [certificate (:certificate frontier)]
      (not (neg? (compare certificate (:primary-value cutoff)))))))

(def access-method (->VectorAccessMethod))
