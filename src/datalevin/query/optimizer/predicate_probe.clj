;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.predicate-probe
  "Identify hash targets whose known join keys can restrict the initial scan."
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.range :as qr]
   [datalevin.query.optimizer.reference-filters :as filters]
   [datalevin.query.plan :as plan]
   [datalevin.query.optimizer.hash-probe :as probe]
   [datalevin.query.predicate :as qpred])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.nio.charset StandardCharsets]))

(defn- entity-merge-on?
  [step attr]
  (and (= :merge (plan/step-type step))
       (= 0 (:index step))
       (nil? (:result step))
       (some #(= attr (first %)) (:attrs-v step))))

(defn- point-values
  "Prove the AVE scan visits each allowed value once and that membership of
  the decoded EAV value implements the same equality as the index."
  [value-type ranges]
  (when (and (vector? ranges)
             (seq ranges))
    (let [valid? (case value-type
                   :db.type/string
                   (let [encoder (.newEncoder StandardCharsets/UTF_8)]
                     #(and (string? %)
                           (.canEncode encoder ^String %)))
                   (:db.type/long :db.type/ref) int?
                   nil)]
      (when valid?
        (reduce (fn [values [[edge value :as lo] hi]]
                  (if (and (= :closed edge)
                           (= lo hi)
                           (valid? value)
                           (not (contains? values value)))
                    (conj values value)
                    (reduced nil)))
                #{} ranges)))))

(defn- value-lookup
  [{:keys [attr range vars] :as init} value-type]
  (cond
    (nil? range) [[attr {:skip? false}]]
    (qr/numeric-interval? value-type range)
    [[attr (assoc (scan/merge-pred-options (second vars) init) :skip? false)]]
    :else
    (when-let [values (point-values value-type range)]
      [[attr {:skip? false
              :pred  (qpred/shareable-predicate #(contains? values %))}]])))

(defn- posting-lookup
  [database tgt-steps attr]
  (when (and (instance? DB database)
             (instance? Store (:store database))
             (= 2 (count tgt-steps)))
    (let [[init merge-step] tgt-steps]
      (when (and (not= attr (:attr init))
                 (plan/projected-init-key init)
                 (entity-merge-on? merge-step attr))
        (let [schema (db/-schema database)
              key    (schema attr)
              value  (schema (:attr init))]
          (when (and (#{:db.type/ref :db.type/long} (:db/valueType key))
                     (not (:db/noindex key))
                     (not= :db.cardinality/many (:db/cardinality key))
                     (filters/safe-check? value {})
                     (not= :db.cardinality/many (:db/cardinality value)))
            (value-lookup init (:db/valueType value))))))))

(defn- bitmap-points?
  "After posting-lookup has proved exact point equality, require inline
  indexed strings so each literal identifies one complete AVE posting."
  [database {:keys [attr range mcount]}]
  (and (vector? range)
       (<= 1 (count range) (long c/hash-join-max-probe-keys))
       (>= (long mcount) (long c/hash-join-min-input-size))
       (let [props (get (db/-schema database) attr)
             aid   (:db/aid props)]
         (and (= :db.type/string (:db/valueType props))
              (not (:db/noindex props))
              (every?
                (fn [[[_ value]]]
                  (not (b/giant? (b/indexable nil aid value
                                             :db.type/string c/g0))))
                range)))))

(defn- filtered-posting-target
  [database {:keys [link link-e in-cols tgt-steps]}]
  (let [init (first tgt-steps)]
    (when (and (:range init)
               (>= (long (or (:mcount init) 0))
                   (long c/hash-join-min-input-size)))
      (when-let [[attr key]
                 (case (:type link)
                   :_ref   [(:attr link) link-e]
                   :val-eq [(get (:attrs link) (:tgt link)) (:var link)]
                   nil)]
        (let [cols  (:cols (peek tgt-steps))
              index (get (plan/cols->attrs in-cols) key)]
          ;; The hash join and the posting list must refer to the same column.
          (when-let [target-index (plan/find-index attr cols)]
            (when (and index
                       (= target-index (get (plan/cols->attrs cols) key)))
              (when-let [lookup (posting-lookup database tgt-steps attr)]
                {:attr         attr
                 :index        index
                 :initial-rows (:mcount init)
                 :bitmap?      (bitmap-points? database init)
                 :lookup       lookup}))))))))

(defn annotate-target
  "After join ordering, offer a posting lookup on a shared scalar column.
  Compare its actual domain with the filtered initialization at execution."
  [database {:keys [link tgt-steps in-size tgt-size sip-target-attr] :as step}]
  (if (or sip-target-attr (probe/late-sip? link in-size tgt-size))
    (if-let [lookup (posting-lookup database tgt-steps
                                   (or sip-target-attr (:attr link)))]
      (update-in step [:tgt-steps 0]
                 (fn [init]
                   (assoc init :sip-lookup lookup
                          :bitmap? (bitmap-points? database init))))
      step)
    (if-let [target (filtered-posting-target database step)]
      (assoc step :posting-target target)
      step)))
