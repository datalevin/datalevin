;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.indexing
  "Batched fulltext, vector, embedding, and document index updates."
  (:require
   [datalevin.idoc :as idoc]
   [datalevin.interface :refer [add-doc remove-doc add-vec remove-vec]]
   [datalevin.search :as s]
   [datalevin.vector :as v])
  (:import
   [java.util HashMap IdentityHashMap]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.list.mutable.primitive IntArrayList]))

(defn- op-ref
  "Extract the document reference from a fulltext or idoc index operation."
  [op]
  (let [kind (nth op 0)
        d    (nth op 1)]
    (case kind
      ;; Keep e and aid in giant refs so projected reads need not load the
      ;; value.
      (:g :r) [:g (nth d 2) (nth d 0) (nth d 1)]
      (:a :d) d)))

(defn- apply-fulltext-op!
  [search-engines res]
  (let [op  (peek res)
        d   (nth op 1)
        ref (op-ref op)]
    (doseq [domain (nth res 0)
            :let   [engine (search-engines domain)]]
      (case (nth op 0)
        (:a :g) (add-doc engine ref (peek d) false)
        (:d :r) (remove-doc engine ref)))))

(defn- index-entry
  [ref value]
  (let [entry (object-array 2)]
    (aset entry 0 ref)
    (aset entry 1 value)
    entry))

(defn- fulltext-op-entry
  [kind ref text]
  (let [entry (object-array 3)]
    (aset entry 0 kind)
    (aset entry 1 ref)
    (aset entry 2 text)
    entry))

(def ^:private ^:const max-fulltext-batch-size 1024)

(defn- record-fulltext-transition!
  [^objects state kind ^long position]
  (when-let [last-kind (aget state 1)]
    ;; Repeated same-kind operations do not prove initial membership.
    (if (= kind last-kind)
      (aset state 1 nil)
      (do
        (aset state 1 kind)
        (aset state 3 (Long/valueOf position))))))

(defn- retain-fulltext-transition?
  [^objects state ^long position]
  (if-let [last-kind (when state (aget state 1))]
    (let [first-kind (aget state 0)]
      (and (= first-kind last-kind)
           (== position (long (aget state (if (= first-kind :add) 3 2))))))
    true))

(defn coalesce-fulltext-operations
  "Retain net effects of resolved transitions, in their original order.
   References must include the domain unless the input belongs to one engine.
   Unchecked bulk operations must retain their original execution."
  [^FastList operations kind-fn ref-fn]
  (let [n (.size operations)]
    (cond
      (<= n 1) operations

      (= n 2)
      (let [first-op (.get operations 0)
            last-op  (.get operations 1)]
        (if (and (not= (kind-fn first-op) (kind-fn last-op))
                 (= (ref-fn first-op) (ref-fn last-op)))
          (FastList. 0)
          operations))

      (not-any? #(identical? :delete (kind-fn %)) operations) operations

      :else
      (let [states (HashMap.)]
        (dotimes [position n]
          (let [op   (.get operations position)
                ref  (ref-fn op)
                kind (kind-fn op)]
            (if-let [state (.get states ref)]
              (record-fulltext-transition! state kind position)
              (.put states ref (object-array [kind kind position position])))))
        (loop [idx    0
               result nil]
          (if (< idx n)
            (let [op    (.get operations idx)
                  keep? (retain-fulltext-transition? (.get states (ref-fn op))
                                                     idx)
                  ^FastList result
                  (if keep?
                    (when result (doto ^FastList result (.add op)))
                    (or result (FastList/newList ^java.util.Collection
                                                (.subList operations 0 idx))))]
              (recur (unchecked-inc-int idx) result))
            (or result operations)))))))

(defn index-add?
  [op]
  (case (nth op 0)
    (:a :g) true
    false))

(defn- add-only-index-ops?
  [^FastList operations]
  (loop [idx 0]
    (or (= idx (.size operations))
        (and (index-add? (peek (.get operations idx)))
             (recur (unchecked-inc-int idx))))))

(defn- engine-state
  [^IdentityHashMap engines engine]
  (or (.get engines engine)
      (let [state (HashMap.)]
        (.put engines engine state)
        state)))

(defn- add-engine-entry!
  [^IdentityHashMap batches engine entry]
  (let [^FastList entries
        (or (.get batches engine)
            (let [entries (FastList.)]
              (.put batches engine entries)
              entries))]
    (.add entries entry)))

(defn- fulltext-batches
  [search-engines ^FastList operations add-only?]
  (let [batches (IdentityHashMap.)]
    (doseq [res operations
            :let [op   (peek res)
                  ref  (op-ref op)
                  add? (or add-only? (index-add? op))
                  text (when add? (peek (nth op 1)))]
            domain (nth res 0)]
      (add-engine-entry! batches (search-engines domain)
                         (if add-only?
                           (index-entry ref text)
                           (fulltext-op-entry (if add? :add :delete) ref
                                              text))))
    batches))

(defn- coalesced-fulltext-batches
  [search-engines ^FastList operations]
  (let [n (.size operations)]
    ;; Two operations on distinct physical references cannot cancel each other.
    (if (and (= n 2)
             (not= (op-ref (peek (.get operations 0)))
                   (op-ref (peek (.get operations 1)))))
      (fulltext-batches search-engines operations false)
      (let [engines     (IdentityHashMap.)
            transitions (FastList. n)
            source-rows (IntArrayList. n)
            batches     (IdentityHashMap.)]
        ;; One shared state per engine/reference. Keep occurrence positions
        ;; because callers can reuse a raw operation object or alias an engine.
        (dotimes [row n]
          (let [res  (.get operations row)
                op   (peek res)
                ref  (op-ref op)
                kind (if (index-add? op) :add :delete)]
            (doseq [domain (nth res 0)]
              (let [engine          (search-engines domain)
                    ^HashMap states (engine-state engines engine)
                    position        (.size transitions)
                    state
                    (if-let [state (.get states ref)]
                      (do (record-fulltext-transition!
                            state kind position)
                          state)
                      (let [state (object-array
                                    [kind kind position position engine])]
                        (.put states ref state)
                        state))]
                (.add transitions state)
                (.add source-rows (int row))))))
        (dotimes [position (.size transitions)]
          (let [^objects state (.get transitions position)]
            (when (retain-fulltext-transition? state position)
              (let [op   (peek (.get operations (.get source-rows position)))
                    add? (index-add? op)]
                (add-engine-entry!
                  batches (aget state 4)
                  (fulltext-op-entry (if add? :add :delete) (op-ref op)
                                     (when add? (peek (nth op 1)))))))))
        batches))))

(defn- add-fulltext-batches!
  [engine ^FastList entries]
  (let [n (long (.size entries))]
    (loop [start (long 0)]
      (when (< start n)
        (let [end (long (min n (+ start max-fulltext-batch-size)))]
          (s/add-docs engine (.subList entries (int start) (int end)))
          (recur end))))))

(defn- transact-fulltext-batches!
  [engine ^FastList entries]
  (let [n (long (.size entries))]
    (loop [start (long 0)]
      (when (< start n)
        (let [end (long (min n (+ start max-fulltext-batch-size)))]
          (s/transact-docs engine (.subList entries (int start) (int end)))
          (recur end))))))

(defn fulltext-index
  ([search-engines ft-ds]
   (fulltext-index search-engines ft-ds false))
  ([search-engines ft-ds coalesce?]
   (fulltext-index search-engines ft-ds coalesce? nil))
  ([search-engines ^FastList ft-ds coalesce? add-only?]
   (if (= 1 (.size ft-ds))
     (apply-fulltext-op! search-engines (.get ft-ds 0))
     (let [add-only? (if (nil? add-only?) (add-only-index-ops? ft-ds) add-only?)
           batches   (if (and coalesce?
                              (not add-only?))
                       (coalesced-fulltext-batches search-engines ft-ds)
                       (fulltext-batches search-engines ft-ds add-only?))
           apply!    (if add-only? add-fulltext-batches!
                       transact-fulltext-batches!)]
       (doseq [[engine entries] batches]
         (apply! engine entries))))))

(defn- apply-vector-op!
  [vector-indices res]
  (let [op (peek res)
        d  (nth op 1)]
    (doseq [domain (nth res 0)
            :let   [index (vector-indices domain)]]
      (case (nth op 0)
        :a (add-vec index d (peek d))
        :d (remove-vec index d)
        :g (add-vec index [:g (nth d 2) (nth d 0) (nth d 1)] (peek d))
        :r (remove-vec index [:g (nth d 2) (nth d 0) (nth d 1)])))))

(defn vector-index
  ([vector-indices vi-ds]
   (vector-index vector-indices vi-ds nil))
  ([vector-indices ^FastList vi-ds add-only?]
   (cond
     (= 1 (.size vi-ds)) (apply-vector-op! vector-indices (.get vi-ds 0))

     (if (nil? add-only?) (add-only-index-ops? vi-ds) add-only?)
     (let [batches (IdentityHashMap.)]
       (doseq [[domains op] vi-ds
               :let   [ref   (op-ref op)
                       value (peek (nth op 1))]
               domain domains
               :let   [index (vector-indices domain)
                       ^FastList entries
                       (or (.get batches index)
                           (let [entries (FastList.)]
                             (.put batches index entries)
                             entries))]]
         (.add entries (index-entry ref value)))
       (doseq [[index entries] batches]
         (v/add-vecs index entries)))

     :else
     (doseq [res vi-ds]
       (apply-vector-op! vector-indices res)))))

(defn embedding-index
  [embedding-indices em-ds]
  (doseq [res em-ds
          :let [[domain op] res
                index       (embedding-indices domain)]]
    (case (nth op 0)
      :a (let [[doc-ref vec-data] (nth op 1)]
           (add-vec index doc-ref vec-data))
      :d (remove-vec index (nth op 1)))))

(defn- plan-idoc-update!
  [index txs state-actions pending-paths pending-doc-ids old-op new-op]
  (let [old-d   (nth old-op 1)
        new-d   (nth new-op 1)
        old-ref (op-ref old-op)
        new-ref (op-ref new-op)
        old-doc (peek old-d)
        new-doc (peek new-d)
        patch   (some-> (meta new-op) :idoc/patch)
        res     (if patch
                  (idoc/patch-doc-plan!
                    index txs state-actions
                    pending-paths pending-doc-ids
                    old-ref old-doc new-ref new-doc patch)
                  (idoc/update-doc-plan!
                    index txs state-actions
                    pending-paths pending-doc-ids
                    old-ref old-doc new-ref new-doc))]
    (when (= res :doc-missing)
      (idoc/remove-doc-plan! index txs state-actions
                             pending-paths pending-doc-ids
                             old-ref old-doc)
      (idoc/add-doc-plan! index txs state-actions
                          pending-paths pending-doc-ids
                          new-ref new-doc false))))

(defn- fast-idoc-update!
  [idoc-indices ^FastList id-ds txs state-actions]
  (when (= 2 (.size id-ds))
    (let [res0    (.get id-ds 0)
          res1    (.get id-ds 1)
          domain0 (nth res0 0)
          domain1 (nth res1 0)
          op0     (peek res0)
          op1     (peek res1)
          kind0   (nth op0 0)
          kind1   (nth op1 0)
          [old-op new-op]
          (cond
            (and (or (identical? kind0 :d) (identical? kind0 :r))
                 (or (identical? kind1 :a) (identical? kind1 :g)))
            [op0 op1]

            (and (or (identical? kind1 :d) (identical? kind1 :r))
                 (or (identical? kind0 :a) (identical? kind0 :g)))
            [op1 op0])]
      (when (and old-op
                 (= domain0 domain1)
                 (let [old-d (nth old-op 1)
                       new-d (nth new-op 1)]
                   (and (= (nth old-d 0) (nth new-d 0))
                        (= (nth old-d 1) (nth new-d 1)))))
        (let [index (idoc-indices domain0)]
          (plan-idoc-update! index txs state-actions
                              (HashMap.) (HashMap.) old-op new-op))
        true))))

(defn idoc-index
  [idoc-indices id-ds txs]
  (let [state-actions (FastList.)]
    (if (fast-idoc-update! idoc-indices id-ds txs state-actions)
      state-actions
      (let [updates    (volatile! {})
            path-plans (IdentityHashMap.)
            doc-plans  (IdentityHashMap.)
            path-plan  (fn [index]
                         (or (.get path-plans index)
                             (let [m (HashMap.)]
                               (.put path-plans index m)
                               m)))
            doc-plan   (fn [index]
                         (or (.get doc-plans index)
                             (let [m (HashMap.)]
                               (.put doc-plans index m)
                               m)))]
        (doseq [res  id-ds
                :let [op     (peek res)
                      d      (nth op 1)
                      domain (nth res 0)
                      kind   (nth op 0)]]
          (case kind
            (:a :g)
            (let [k [(nth d 0) (nth d 1)]]
              (vswap! updates update-in [domain k :a] (fnil conj []) op))
            (:d :r)
            (let [k [(nth d 0) (nth d 1)]]
              (vswap! updates update-in [domain k :d] (fnil conj []) op))))
        (doseq [[domain domain-ops] @updates
                :let         [index           (idoc-indices domain)
                              pending-paths   (path-plan index)
                              pending-doc-ids (doc-plan index)]]
          (doseq [[_ {:keys [a d]}] domain-ops
                  :let              [na (count a)
                                     nd (count d)]]
            (cond
              (and (= 1 na)
                   (= 1 nd))
              (plan-idoc-update! index txs state-actions
                                  pending-paths pending-doc-ids
                                  (first d) (first a))

              (and (= 1 na)
                   (zero? nd))
              (let [op (first a)
                    od (nth op 1)]
                (idoc/add-doc-plan! index txs state-actions
                                    pending-paths pending-doc-ids
                                    (op-ref op) (peek od) false))

              (and (zero? na)
                   (= 1 nd))
              (let [op (first d)
                    od (nth op 1)]
                (idoc/remove-doc-plan! index txs state-actions
                                       pending-paths pending-doc-ids
                                       (op-ref op) (peek od)))

              :else
              (let [adds (mapv (fn [op]
                                 (let [d (nth op 1)]
                                   [(op-ref op) (peek d)]))
                               a)
                    rems (mapv (fn [op]
                                 (let [d (nth op 1)]
                                   [(op-ref op) (peek d)]))
                               d)]
                (idoc/add-docs-plan! index txs state-actions
                                     pending-paths pending-doc-ids adds false)
                (idoc/remove-docs-plan! index txs state-actions
                                        pending-paths pending-doc-ids rems)))))
        state-actions))))

(defn remove-fulltext-doc-idempotently!
  [engine ref]
  (try
    (remove-doc engine ref)
    (catch clojure.lang.ExceptionInfo e
      (when-not (= "Document does not exist." (ex-message e))
        (throw e)))))
