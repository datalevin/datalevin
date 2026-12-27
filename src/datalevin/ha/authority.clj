;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.authority
  "Consensus-lease authority observation helpers."
  (:require
   [datalevin.constants :as c]
   [datalevin.ha.control :as ctrl]
   [datalevin.util :as u]
   [taoensso.timbre :as log])
  (:import
   [java.util.concurrent TimeUnit]))

(defn authority-observation-from-state
  [m]
  {:lease                      (:ha-authority-lease m)
   :version                    (:ha-authority-version m)
   :authority-now-ms           (:ha-authority-now-ms m)
   :lease-local-deadline-ms    (:ha-lease-local-deadline-ms m)
   :lease-local-deadline-nanos (:ha-lease-local-deadline-nanos m)
   :authority-membership-hash  (:ha-authority-membership-hash m)
   :db-identity-mismatch?      (true? (:ha-db-identity-mismatch? m))
   :membership-mismatch?       (true? (:ha-membership-mismatch? m))
   :observed-at-ms             (:ha-last-authority-refresh-ms m)})

(defn authority-lease-local-deadline-ms
  [lease authority-now-ms local-start-ms]
  (when (and (integer? authority-now-ms)
             (integer? local-start-ms))
    (let [lease-until-ms (:lease-until-ms lease)]
      (when (integer? lease-until-ms)
        (+ (long local-start-ms)
           (max 0
                (- (long lease-until-ms)
                   (long authority-now-ms))))))))

(defn authority-lease-local-deadline-nanos
  [lease authority-now-ms local-start-nanos]
  (when (and (integer? authority-now-ms)
             (integer? local-start-nanos))
    (let [lease-until-ms (:lease-until-ms lease)]
      (when (integer? lease-until-ms)
        (+ (long local-start-nanos)
           (.toNanos TimeUnit/MILLISECONDS
                     (max 0
                          (- (long lease-until-ms)
                             (long authority-now-ms)))))))))

(defn control-result-authority-observation?
  [result]
  (and (map? result)
       (contains? result :version)
       (contains? result :authority-now-ms)))

(defn control-result-authority-observation
  ([m local-start-ms local-start-nanos result]
   (control-result-authority-observation
     #(System/currentTimeMillis)
     m
     local-start-ms
     local-start-nanos
     result))
  ([ha-now-ms-fn m local-start-ms local-start-nanos
    {:keys [lease version authority-now-ms observed-at-ms]
     :as   result}]
   (let [authority-membership-hash
         (if (contains? result :membership-hash)
           (:membership-hash result)
           (:ha-authority-membership-hash m))
         db-identity    (:ha-db-identity m)
         db-identity-mismatch?
         (and lease
              (not= db-identity (:db-identity lease)))
         membership-mismatch?
         (and authority-membership-hash
              (not= authority-membership-hash (:ha-membership-hash m)))
         observed-at-ms (or observed-at-ms (ha-now-ms-fn))]
     {:lease                     lease
      :version                   version
      :authority-now-ms          authority-now-ms
      :lease-local-deadline-ms
      (authority-lease-local-deadline-ms
        lease authority-now-ms local-start-ms)
      :lease-local-deadline-nanos
      (authority-lease-local-deadline-nanos
        lease authority-now-ms local-start-nanos)
      :authority-membership-hash authority-membership-hash
      :db-identity-mismatch?     db-identity-mismatch?
      :membership-mismatch?      membership-mismatch?
      :observed-at-ms            observed-at-ms})))

(defn observe-authority-state
  ([m]
   (observe-authority-state m nil))
  ([m timeout-ms]
   (let [authority         (:ha-authority m)
         db-identity       (:ha-db-identity m)
         local-start-ms    (System/currentTimeMillis)
         local-start-nanos (System/nanoTime)
         result            (ctrl/read-state authority db-identity timeout-ms)]
     (control-result-authority-observation
      m
      local-start-ms
      local-start-nanos
      result))))

(defn observe-authority-state-compat
  [observe-authority-state-fn m timeout-ms]
  (let [observe-fn (or observe-authority-state-fn observe-authority-state)]
    (if (some? timeout-ms)
      (try
        (observe-fn m timeout-ms)
        (catch clojure.lang.ArityException e
          (if (re-find #"Wrong number of args" (or (ex-message e) ""))
            (observe-fn m)
            (throw e))))
      (observe-fn m))))

(defn apply-authority-observation
  "Apply an authority observation, using a fallback time for unstamped reads."
  ([m observation]
   (apply-authority-observation m observation nil))
  ([m {:keys [lease version authority-now-ms
              lease-local-deadline-ms lease-local-deadline-nanos
              authority-membership-hash
              db-identity-mismatch? membership-mismatch?
              observed-at-ms]}
    now-ms]
   (let [refresh-ms             (or observed-at-ms now-ms)
         observed-term          (:term lease)
         observed-owner-node-id (:leader-node-id lease)
         old-lease              (:ha-authority-lease m)
         same-lease-deadline?
         (and (map? lease)
              (map? old-lease)
              (= (:leader-node-id lease) (:leader-node-id old-lease))
              (= (:term lease) (:term old-lease))
              (= (:lease-until-ms lease) (:lease-until-ms old-lease)))
         next-authority-now-ms
         (if (integer? authority-now-ms)
           authority-now-ms
           (:ha-authority-now-ms m))
         next-lease-local-deadline-ms
         (cond
           (integer? lease-local-deadline-ms) lease-local-deadline-ms
           same-lease-deadline?               (:ha-lease-local-deadline-ms m)
           :else                              nil)
         next-lease-local-deadline-nanos
         (cond
           (integer? lease-local-deadline-nanos) lease-local-deadline-nanos
           same-lease-deadline?
           (:ha-lease-local-deadline-nanos m)
           :else                                 nil)]
     (cond-> (assoc m
                    :ha-authority-lease lease
                    :ha-authority-version version
                    :ha-authority-now-ms next-authority-now-ms
                    :ha-lease-local-deadline-ms next-lease-local-deadline-ms
                    :ha-lease-local-deadline-nanos
                    next-lease-local-deadline-nanos
                    :ha-authority-owner-node-id observed-owner-node-id
                    :ha-authority-term observed-term
                    :ha-lease-until-ms (:lease-until-ms lease)
                    :ha-authority-membership-hash authority-membership-hash
                    :ha-db-identity-mismatch? db-identity-mismatch?
                    :ha-membership-mismatch? membership-mismatch?
                    :ha-last-authority-refresh-ms refresh-ms)
       (and (= :leader (:ha-role m))
            (= (:ha-node-id m) observed-owner-node-id)
            (integer? observed-term)
            (or (not (integer? (:ha-leader-term m)))
                (<= (long (:ha-leader-term m))
                    (long observed-term))))
       (assoc :ha-leader-term (long observed-term))))))

(defn authority-read-error
  [e]
  {:reason :authority-read-failed
   :message (ex-message e)
   :data (ex-data e)})

(defn- authority-read-interrupted?
  [e]
  (boolean
   (some #(instance? InterruptedException %)
         (u/cause-chain e))))

(defn apply-authority-read-failure
  [m error]
  (assoc m :ha-authority-read-ok? false :ha-authority-read-error error))

(defn apply-authority-read-success
  [m]
  (assoc m :ha-authority-read-ok? true :ha-authority-read-error nil))

(defn ha-authority-read-fresh-timeout-ms
  "Maximum age for a cached authority observation used by admission paths.

  A cached read must not remain trusted for the whole lease timeout after the
  renew loop stalls. Give it one scheduled renew interval plus the larger of
  one more renew interval or the write-admission margin, capped by the actual
  lease timeout."
  [m]
  (let [lease-timeout-ms (long (or (:ha-lease-timeout-ms m)
                                   c/*ha-lease-timeout-ms*))
        renew-ms         (long (or (:ha-lease-renew-ms m)
                                   c/*ha-lease-renew-ms*))
        margin-ms        (long (max 0
                                    (long
                                      (or (:ha-write-admission-lease-margin-ms
                                            m)
                                          c/*ha-write-admission-lease-margin-ms*
                                          0))))
        timeout-ms       (long (max 1
                                    (+ renew-ms
                                       (max renew-ms margin-ms))))]
    (long (min lease-timeout-ms timeout-ms))))

(defn ha-authority-read-fresh?
  [m now-ms]
  (let [ok?        (true? (:ha-authority-read-ok? m))
        last-ms    (:ha-last-authority-refresh-ms m)
        timeout-ms (long (ha-authority-read-fresh-timeout-ms m))]
    (and ok?
         (or (not (integer? last-ms))
             (< (- (long now-ms) (long last-ms))
                timeout-ms)))))

(defn current-authority-observation
  [m now-ms]
  (when (ha-authority-read-fresh? m now-ms)
    (authority-observation-from-state m)))

(defn promotion-authority-observation
  [observe-authority-state-fn m now-ms]
  (or (current-authority-observation m now-ms)
      (observe-authority-state-compat observe-authority-state-fn m nil)))

(defn ha-authority-read-failure-details
  ([m]
   (ha-authority-read-failure-details m (System/currentTimeMillis)))
  ([m now-ms]
   (or (when (and (true? (:ha-authority-read-ok? m))
                  (integer? (:ha-last-authority-refresh-ms m))
                  (not (ha-authority-read-fresh? m now-ms)))
         {:reason :authority-read-stale
          :last-authority-refresh-ms (:ha-last-authority-refresh-ms m)
          :timeout-ms (ha-authority-read-fresh-timeout-ms m)
          :lease-renew-ms (long (or (:ha-lease-renew-ms m)
                                    c/*ha-lease-renew-ms*))
          :lease-timeout-ms (long (or (:ha-lease-timeout-ms m)
                                      c/*ha-lease-timeout-ms*))
          :write-admission-margin-ms
          (long (max 0
                     (long (or (:ha-write-admission-lease-margin-ms m)
                               c/*ha-write-admission-lease-margin-ms*
                               0))))})
       (:ha-authority-read-error m)
       {:reason :authority-read-failed})))

(defn refresh-ha-authority-state
  ([deps db-name m]
   (refresh-ha-authority-state deps db-name m nil))
  ([{:keys [demote-ha-leader-fn ha-now-ms-fn observe-authority-state-fn]
     :or   {ha-now-ms-fn #(System/currentTimeMillis)}}
    db-name m timeout-ms]
   (if-not (:ha-authority m)
     m
     (try
       (let [db-identity (:ha-db-identity m)
             observation (observe-authority-state-compat
                           observe-authority-state-fn m timeout-ms)
             {:keys [lease authority-membership-hash
                     db-identity-mismatch? membership-mismatch? observed-at-ms]}
             observation
             now-ms      (when-not observed-at-ms (ha-now-ms-fn))
             m1          (-> m
                             (apply-authority-observation observation now-ms)
                             apply-authority-read-success)]
         (cond
           (and db-identity-mismatch?
                (= :leader (:ha-role m1)))
           (demote-ha-leader-fn
             db-name m1 :db-identity-mismatch
             {:local-db-identity db-identity
              :authority-lease   lease}
             (or now-ms (ha-now-ms-fn)))

           (and membership-mismatch?
                (= :leader (:ha-role m1)))
           (demote-ha-leader-fn
             db-name m1 :membership-hash-mismatch
             {:local-membership-hash (:ha-membership-hash m1)
              :authority-membership-hash
              authority-membership-hash}
             (or now-ms (ha-now-ms-fn)))

           :else
           m1))
       (catch Exception e
         (let [error    (authority-read-error e)
               failed-m (apply-authority-read-failure m error)]
           (if (authority-read-interrupted? e)
             (do
               (.interrupt (Thread/currentThread))
               (log/debug "HA read-lease interrupted"
                          {:db-name db-name
                           :ha-role (:ha-role m)}))
             (log/warn e "HA read-lease failed"
                       {:db-name db-name
                        :ha-role (:ha-role m)}))
           failed-m))))))
