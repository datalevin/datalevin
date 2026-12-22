;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.admission
  "Shared admission for planning and decisions on materialized inputs.
  Independent of the estimators that invoke clause resolution."
  (:require
   [datalevin.db :as db]
   [datalevin.query.optimizer.acquisition :as-alias acq]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.population :as pop]
   [datalevin.query.snapshot :as snapshot])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]))

(defn policy [database] (db/runtime-opt database ::acq/policy))

(defn decide
  "Ask only about optional work. The caller specifies the legal choices
  for this scope, including the default if the policy declines."
  [database request default choices]
  (if-let [{:keys [id invoke]} (policy database)]
    (let [answer (invoke (assoc request :default default :choices choices))]
      (cond
        (nil? answer) default
        (contains? choices answer) answer
        :else (throw (ex-info "Invalid evidence acquisition decision"
                              {:policy id :quantity (:quantity request)
                               :decision answer :choices choices}))))
    default))

(defn revision [^DB database]
  (let [store (.-store database)]
    (when (and (instance? Store store)
               (not (db/pending-tx-cache? database)))
      (snapshot/revision (.-lmdb ^Store store)))))

(defn admit-sample?
  "Offer optional work on the current reader before spending its allowance."
  [database quantity scope on-skip]
  (or (not (instance? DB database))
      (nil? (policy database))
      (let [request {:quantity quantity :scope (pop/describe scope)
                     :revision (revision database)}]
        (if (= :skip (decide database request :sample #{:sample :skip}))
          (do
            (when on-skip (on-skip request))
            (allowance/record! quantity :skipped)
            false)
          true))))

(defn positions?
  "A declined observation cannot decide which rows execution returns."
  [database quantity scope ^long n]
  (and (admit-sample? database quantity scope nil)
       (allowance/admit! :positions quantity n)))
