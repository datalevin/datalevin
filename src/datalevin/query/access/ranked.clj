;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice.
;;
(ns ^:no-doc datalevin.query.access.ranked
  "Planning and resumable cursors for ranked search function results."
  (:require
   [datalevin.constants :as c]
   [datalevin.query.access :as access]
   [datalevin.query.access.function :as function])
  (:import
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:private ^:const ^long default-batch-size 128)

(defn request
  "Decline invalid options so ordinary function execution reports the error."
  [source spec make-request]
  (when-let [[arg1 arg2 arg3]
             (function/search-arguments (function/resolve-arguments spec))]
    (let [opts (if (keyword? arg1) arg3 arg2)]
      (when (or (nil? opts) (map? opts))
        (try
          (make-request source arg1 arg2 arg3
                        (get-in spec [:projection :needed]))
          (catch clojure.lang.ExceptionInfo _ nil))))))

(defn plan
  "Advertise order only for a projected rank from a single ordered domain.
  Quality describes equivalence to the underlying search function, which
  can itself be approximate."
  [method spec request rows
   {:keys [backend strategy rank-key direction ordered?]}]
  (let [rank-var (when ordered?
                   (some (fn [[sym i]] (when (= 3 i) sym))
                         (get-in spec [:projection :source-attrs])))
        rank-idx (long (if rank-var (.indexOf ^List (:cols spec) rank-var) -1))
        ordering (when (<= 0 rank-idx) [[rank-var direction]])
        caps     (cond-> #{:complete :resumable}
                   ordering (into access/top-k-proof-capabilities))
        startup  (max 1.0 (* (double rows) (double c/magic-cost-pred)))
        cost     (if (zero? (long rows)) 0.0 (+ startup (double rows)))
        expr     (function/access-expr spec backend (:produces spec))
        path     (access/->AccessPath
                   backend method strategy ordering caps
                   {:request request :spec spec rank-key rank-idx}
                   (access/access-policy :none :execution))
        estimate (access/->AccessEstimate startup 1.0 rows cost :low)]
    (access/->AccessPlan
      (assoc expr :conventional-cost cost)
      (assoc path :quality :exact)
      (access/source-bounds)
      (access/access-work default-batch-size)
      (assoc estimate :range-rows rows :scan-rows rows :output-rows rows))))

(defn- frontier
  [^FastList batch remaining ^long index ^long rank-idx]
  (when (pos? (.size batch))
    ;; A tie crossing the batch boundary cannot certify a top-k cutoff.
    (let [^objects last-row (.get batch (dec (.size batch)))
          ^objects next-row (first remaining)
          boundary  (when (<= 0 rank-idx) (aget last-row rank-idx))
          complete? (and boundary
                         (or (nil? next-row)
                             (not= boundary (aget next-row rank-idx))))]
      (access/->AccessFrontier {:index index} (when complete? boundary)))))

(deftype RankedCursor [^long batch-size max-candidates ^long rank-idx state]
  access/IAccessCursor
  (-next-batch [_]
    (if-let [{:keys [remaining index scanned]} @state]
      (let [size (function/page-size batch-size max-candidates scanned)]
        (if (zero? size)
          (access/->AccessBatch (FastList.) nil false)
          (let [batch (FastList. (int size))
                rest-rows
                (loop [rows (seq remaining)]
                  (if (and rows
                           (< (.size batch) size))
                    (do (.add batch (first rows))
                        (recur (next rows)))
                    rows))
                n     (.size batch)
                index (+ (long index) n)
                edge  (frontier batch rest-rows index rank-idx)]
            (vreset! state (when rest-rows
                             {:remaining rest-rows :index index
                              :scanned (+ (long scanned) n)}))
            (assoc (access/->AccessBatch batch edge (nil? rest-rows))
                   :scanned (long n)))))
      (access/->AccessBatch (FastList.) nil true)))

  (-close-cursor [_]
    (vreset! state nil)
    true))

(defn open-cursor
  "Defer search until the first admitted batch. Resume by result index,
  accounting separately for the candidates already consumed."
  [{:keys [options]} work results rank-key]
  (let [resume (:resume work)
        index  (long (or (get-in resume [:continuation :index])
                         (:index resume) 0))
        rows   (lazy-seq (drop index (results (:request options))))]
    (RankedCursor.
      (max 1 (long (or (:batch-size work) default-batch-size)))
      (:max-candidates work)
      (long (get options rank-key -1))
      (volatile! {:remaining rows :index index
                  :scanned (long (or (:emitted work) index))}))))
