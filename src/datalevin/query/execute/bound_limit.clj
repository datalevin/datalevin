;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.bound-limit
  "Evaluate bound index joins until the unordered result window is full."
  (:require
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.custom-data :as custom]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.direct :as direct]
   [datalevin.lmdb :as l]
   [datalevin.query.execute.result :refer [result-window]]
   [datalevin.query.optimizer.bound-limit :as planner]
   [datalevin.scan :as scan]
   [datalevin.storage.scan :as storage-scan]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.nio ByteBuffer]
   [java.util ArrayList HashSet List]))

(def ^:dynamic *enabled?* true)

(defn- value-range [aid lo hi]
  (storage-scan/ave-key-range aid :db.type/ref [lo hi]))

(defn- page
  [dbis rtx index aid e v after check? size]
  (let [^List ids (ArrayList. (int size))
        forward?  (= index :eav)
        values    (cond
                    check? (value-range aid [:closed v] [:closed v])
                    forward? (value-range
                               aid (if after [:open after] [:closed c/v0])
                               [:closed c/vmax])
                    (some? after) [:greater-than after]
                    :else [:all])
        keys      (if forward? [:closed e e]
                      (value-range aid [:closed v] [:closed v]))]
    ;; Detach each page before another step reuses the reader's range buffers.
    (scan/visit-list-range-at
      (dbis index) rtx
      (fn [entry]
        (let [^ByteBuffer buf (l/v entry)]
          (.add ids (if forward? (bits/avg->inline-value buf)
                        (.getLong buf 0))))
        (when (= size (.size ids)) :datalevin/terminate-visit))
      keys (if forward? :id :avg) values (if forward? :avg :id))
    ids))

(defn- bound-value [bindings term]
  (if (symbol? term) (bindings term) term))

(defn- run-plan
  [kv rtx {:keys [steps bindings find target limit offset max-rows]}]
  (let [dbis      {:eav (i/get-dbi kv c/eav false)
                   :ave (i/get-dbi kv c/ave false)}
        seen      (HashSet.)
        page-size (min 8 (long target))
        rows      (ArrayList. (int page-size))
        work      (long-array 1)
        probe     (volatile! {:work 0 :distinct 0
                              :work-limit planner/probe-work})]
    (letfn [(admit-page [requested]
              (let [spent (aget work 0)
                    left  (- (long (:work-limit @probe)) spent)]
                (if (< 1 left)
                  (min (long requested) (dec left))
                  ;; Extend the same walk with the rows it already produced.
                  (let [decision (planner/probe-decision target spent
                                                        (.size rows) @probe)]
                    (vreset! probe decision)
                    (if-let [granted (:work-limit decision)]
                      (min (long requested) (- (long granted) spent 1))
                      0)))))
            (walk [steps bindings]
              (if-let [{:keys [index aid e v bind check?]} (first steps)]
                (let [e    (bound-value bindings e)
                      v    (bound-value bindings v)
                      more (next steps)]
                  (loop [after nil]
                    (timeout/assert-time-left)
                    (let [size (long (admit-page (if check? 1 page-size)))]
                      (if (pos? size)
                        (let [^List ids (page dbis rtx index aid e v after
                                              check? size)
                              n         (.size ids)]
                          (aset-long work 0 (+ (aget work 0) 1 n))
                          (or (some #(walk more (if check? bindings
                                                   (assoc bindings bind %)))
                                    ids)
                              (when (and (not check?) (= n size))
                                (recur (.get ids (dec n))))))
                        :work-budget))))
                (let [row (mapv bindings find)]
                  (if (< (.size rows) (long max-rows))
                    (when (.add seen row)
                      (.add rows row)
                      (when (= target (.size rows)) :window-full))
                    (when-not (.contains seen row) :retention-budget)))))]
      (let [status (or (walk steps bindings) :exhausted)]
        (timeout/assert-time-left)
        (cond-> {:status status :work (aget work 0)
                 :distinct (.size rows)}
          (pos? (long (:work @probe))) (assoc :probe @probe)
          (= :work-budget status) (assoc :reason (:reason @probe))
          (#{:exhausted :window-full} status)
          (assoc :result (result-window rows limit offset)))))))

(defn attempt
  "Plan and execute on one native read snapshot. Budget exhaustion returns
  diagnostics so the caller can run the general plan from the start."
  [parsed inputs run? planned!]
  (when (and *enabled?* (:qlimit parsed))
    (when-let [{:keys [db steps] :as shape} (planner/shape parsed inputs)]
      (when (and (instance? DB db)
                 (instance? Store (.-store ^DB db))
                 (not (db/pending-tx-cache? db)))
        (let [kv (.-lmdb ^Store (.-store ^DB db))]
          (when-not (l/writing? kv)
            (let [rtx (i/get-rtx kv)]
              (try
                (let [schema (into {}
                                   (map (fn [attr]
                                          [attr (custom/metadata-value-at
                                                  kv rtx c/schema attr :attr)]))
                                   (distinct (map :attr steps)))]
                  (when-let [choice (planner/plan shape schema)]
                    (when-let [memo (direct/choose parsed :bound-limit choice)]
                      (let [{:keys [find indexes]} (direct/layout memo)
                            steps   (mapv #(assoc %1 :index %2)
                                          (:steps choice) indexes)
                            plan    (assoc choice :find find :steps steps)
                            summary (assoc (select-keys plan
                                                       [:target :max-rows])
                                           :steps (mapv #(dissoc % :aid) steps)
                                           :budget planner/max-work
                                           :probe-work planner/probe-work)]
                        (when planned! (planned! memo))
                        (if run?
                          (merge summary (run-plan kv rtx plan))
                          summary)))))
                (finally (i/return-rtx kv rtx))))))))))
