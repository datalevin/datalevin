;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice.
;;
(ns ^:no-doc datalevin.query.access.fulltext
  "Ranked and resumable access paths for fulltext query functions."
  (:require
   [datalevin.util :refer [raise]]
   [datalevin.built-ins :as built-ins]
   [datalevin.constants :as c]
   [datalevin.interface :refer [doc-count]]
   [datalevin.query.access :as access]
   [datalevin.query.access.function :as function]
   [datalevin.query.access.ranked :as ranked]
   [datalevin.search :as search])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]))

(defn- display-width
  [display]
  (case display
    :refs          3
    :refs+scores   4
    :texts         4
    :offsets       4
    :texts+offsets 5
    nil))

(defn- effective-display
  [engine opts]
  (or (:display opts)
      (get-in engine [:search-opts :display])
      c/default-display))

(defn- request-compatible?
  [request spec]
  (let [{:keys [engines domains opts]}
        request
        source-width (get-in spec [:projection :source-width])]
    (and (seq domains)
         (every? engines domains)
         (every? #(= source-width
                     (display-width (effective-display (engines %) opts)))
                 domains))))

(defn- request-range-rows
  ^long [{:keys [engines domains opts]}]
  (reduce
    (fn [^long total domain]
      (let [engine    (engines domain)
            {:keys [offset limit]}
            (search/search-page opts (get engine :search-opts))
            available (max 0 (- (long (doc-count engine)) (long offset)))]
        (+ total (min available (long limit)))))
    0 domains))

(defn- ranked-domain?
  [{:keys [engines domains opts]}]
  (and (= 1 (count domains))
       (= :refs+scores (effective-display (engines (first domains)) opts))))

(defrecord FulltextAccessMethod []
  function/IFunctionAccessBackend
  (-function-access-plans [this _ spec]
    (let [source (:source-value spec)
          request
          (when (and (empty? (:requires spec))
                     (instance? DB source)
                     (instance? Store (.-store ^DB source)))
            (some-> (ranked/request source spec built-ins/fulltext-request)
                    (update :domains vec)))]
      (if (and request
               (request-compatible? request spec))
        [(ranked/plan this spec request (request-range-rows request)
                      {:backend :fulltext :strategy :ranked-scan
                       :rank-key :score-idx :direction :desc
                       :ordered? (ranked-domain? request)})]
        [])))

  access/IAccessMethod
  (-access-plans [_ _] [])

  (-open-access [_ path _demand _bounds work source]
    (let [source (or source (get-in path [:options :spec :source-value]))]
      (when-not (instance? DB source)
        (raise "Fulltext access requires a database source" {:source source}))
      (ranked/open-cursor path work built-ins/fulltext-request-results
                          :score-idx)))

  (-frontier-satisfies? [_ _path _demand frontier cutoff]
    (when-let [certificate (:certificate frontier)]
      (not (pos? (compare certificate (:primary-value cutoff)))))))

(def access-method (->FulltextAccessMethod))
