;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.scan
  "Index scan routines that use iterators"
  (:require
   [datalevin.bits :as b]
   [datalevin.spill :as sp]
   [datalevin.util :as u :refer [raise]]
   [datalevin.lmdb :as l]
   [datalevin.read-encode :as enc]
   [datalevin.interface :as i])
  (:import
   [clojure.lang Seqable IReduceInit]
   [java.nio ByteBuffer]
   [java.util IdentityHashMap Iterator]
   [java.lang AutoCloseable Iterable]))

(defn record-native-read-failure!
  "Retain a native transaction's failure at the common read boundary. This runs
   only on an exception, so catching a native failure cannot salvage its
   writer."
  [lmdb error]
  (when-let [failed! (l/transaction-failed lmdb)]
    (failed! error)))

(defn get-value
  [lmdb dbi-name k k-type v-type ignore-key?]
  (i/check-ready lmdb)
  (let [dbi (i/get-dbi lmdb dbi-name false)
        rtx (if (l/writing? lmdb)
              @(l/write-txn lmdb)
              (i/get-rtx lmdb))]
    (try
      (l/put-read-key dbi rtx k k-type)
      (when-let [^ByteBuffer bb (l/get-kv dbi rtx)]
        (if ignore-key?
          (b/read-buffer bb v-type)
          [(b/expected-return k k-type) (b/read-buffer bb v-type)]))
      (catch Throwable e
        (record-native-read-failure! lmdb e)
        (raise "Fail to get-value: " e
               {:dbi dbi-name :k k :k-type k-type :v-type v-type}))
      (finally
        (when-not (l/writing? lmdb)
          (i/return-rtx lmdb rtx))))))

(defn write-value!
  "Encode a point read directly into a response, releasing its snapshot before
  the caller sends bytes. Buffer overflow propagates so the caller can retry."
  [lmdb dbi-name k k-type v-type ignore-key? out]
  (i/check-ready lmdb)
  (let [dbi      (i/get-dbi lmdb dbi-name false)
        writing? (l/writing? lmdb)
        rtx      (if writing? @(l/write-txn lmdb) (i/get-rtx lmdb))]
    (try
      (l/put-read-key dbi rtx k k-type)
      (if-let [buffer (l/get-kv dbi rtx)]
        (do
          (when-not ignore-key?
            (enc/start-pair! out)
            (enc/write-value! out (b/expected-return k k-type)))
          (enc/write-buffer! out buffer v-type))
        (enc/write-value! out nil))
      (finally (when-not writing? (i/return-rtx lmdb rtx))))))

(defn read-prepared-value
  "Read through an already resolved DBI. The caller checks the environment and
  DBI metadata generation. Every invocation owns its current transaction."
  [lmdb dbi k k-type decode-value encode-value ignore-key? out]
  (let [writing? (l/writing? lmdb)
        rtx      (if writing? @(l/write-txn lmdb) (i/get-rtx lmdb))]
    (try
      (l/put-read-key dbi rtx k k-type)
      (if-let [buffer (l/get-kv dbi rtx)]
        (if out
          (do
            (when-not ignore-key?
              (enc/start-pair! out)
              (enc/write-value! out (b/expected-return k k-type)))
            (encode-value out buffer))
          (if ignore-key?
            (decode-value buffer)
            [(b/expected-return k k-type) (decode-value buffer)]))
        (when out (enc/write-value! out nil)))
      (finally (when-not writing? (i/return-rtx lmdb rtx))))))

(defn get-rank
  [lmdb dbi-name k k-type]
  (i/check-ready lmdb)
  (let [dbi (i/get-dbi lmdb dbi-name false)
        rtx (if (l/writing? lmdb)
              @(l/write-txn lmdb)
              (i/get-rtx lmdb))]
    (try
      (l/put-read-key dbi rtx k k-type)
      (l/get-key-rank dbi rtx)
      (catch Throwable e
        (record-native-read-failure! lmdb e)
        (raise "Fail to get-rank: " e
               {:dbi dbi-name :k k :k-type k-type}))
      (finally
        (when-not (l/writing? lmdb)
          (i/return-rtx lmdb rtx))))))

(defn get-by-rank
  [lmdb dbi-name rank k-type v-type ignore-key?]
  (i/check-ready lmdb)
  (let [dbi (i/get-dbi lmdb dbi-name false)
        rtx (if (l/writing? lmdb)
              @(l/write-txn lmdb)
              (i/get-rtx lmdb))]
    (try
      (let [cur (l/get-cursor dbi rtx)]
        (try
          (let [indices  (long-array [rank])
                iterable (if (i/list-dbi? lmdb dbi-name)
                           (l/iterate-list-sample dbi rtx cur indices [:all]
                                                  k-type)
                           (l/iterate-key-sample dbi rtx cur indices [:all]
                                                 k-type))]
            (with-open [^AutoCloseable iter (.iterator ^Iterable iterable)]
              (when (.hasNext ^Iterator iter)
                (let [kv (.next ^Iterator iter)
                      v  (b/read-buffer (l/v kv) v-type)]
                  (if ignore-key?
                    v
                    [(b/read-buffer (l/k kv) k-type) v])))))
          (finally
            (if (l/read-only? rtx)
              (l/return-cursor dbi cur)
              (l/close-cursor dbi cur)))))
      (catch Throwable e
        (record-native-read-failure! lmdb e)
        (raise "Fail to get-by-rank: " e
               {:dbi dbi-name :rank rank :k-type k-type :v-type v-type}))
      (finally
        (when-not (l/writing? lmdb)
          (i/return-rtx lmdb rtx))))))

(defmacro scan
  ([lmdb dbi-name call error]
   `(scan ~lmdb ~dbi-name ~call ~error false))
  ([lmdb dbi-name call error keep-rtx?]
   (let [release-cursor `(if (l/read-only? ~'rtx)
                           (l/return-cursor ~'dbi ~'cur)
                           (l/close-cursor ~'dbi ~'cur))
         release-rtx    `(when-not (l/writing? ~lmdb)
                           (i/return-rtx ~lmdb ~'rtx))]
     `(do
        (i/check-ready ~lmdb)
        (let [~'dbi (i/get-dbi ~lmdb ~dbi-name false)
              ~'rtx (if (l/writing? ~lmdb)
                      @(l/write-txn ~lmdb)
                      (i/get-rtx ~lmdb))
              ~'cur (try
                      (l/get-cursor ~'dbi ~'rtx)
                      (catch Throwable ~'e
                        (try
                          (record-native-read-failure! ~lmdb ~'e)
                          (throw ~'e)
                          (finally ~release-rtx))))]
          (try
            ~call
            (catch Throwable ~'e
              (try
                (record-native-read-failure! ~lmdb ~'e)
                (finally
                  (when ~keep-rtx?
                    (try ~release-cursor (finally ~release-rtx)))))
              ~error)
            (finally
              (when-not ~keep-rtx?
                (try ~release-cursor (finally ~release-rtx))))))))))

(defn sample-kv
  [lmdb dbi-name n k-type v-type ignore-key?]
  ;; Count and fetch ranks on the same reader, even for standalone calls.
  (scan lmdb dbi-name
    (when-let [indices (u/reservoir-sampling (i/entries lmdb dbi-name) n)]
      (let [items   (if (i/list-dbi? lmdb dbi-name)
                      (l/iterate-list-sample dbi rtx cur indices [:all] k-type)
                      (l/iterate-key-sample dbi rtx cur indices [:all] k-type))
            holder  (sp/new-spillable-vector
                      nil (:spill-opts (l/read-env-opts lmdb)))
            append! (sp/spill-vector-appender holder)]
        (with-open [^AutoCloseable iter (.iterator ^Iterable items)]
          (while (.hasNext ^Iterator iter)
            (let [kv (.next ^Iterator iter)
                  v  (b/read-buffer (l/v kv) v-type)]
              (append! (if ignore-key?
                         v
                         [(b/read-buffer (l/k kv) k-type) v])))))
        holder))
    (raise "Fail to sample-kv: " e
           {:dbi dbi-name :n n :k-type k-type :v-type v-type})))

(defn get-first
  [lmdb dbi-name k-range k-type v-type ignore-key?]
  (scan lmdb dbi-name
    (with-open [^AutoCloseable iter
                (.iterator
                  ^Iterable (l/iterate-kv dbi rtx cur k-range k-type v-type))]
      (when (.hasNext ^Iterator iter)
        (let [kv (.next ^Iterator iter)
              v  (when (not= v-type :ignore)
                   (b/read-buffer (l/v kv) v-type))]
          (if ignore-key?
            (if v v true)
            [(b/read-buffer (l/k kv) k-type) v]))))
    (raise "Fail to get-first: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn get-first-n
  [lmdb dbi-name n k-range k-type v-type ignore-key?]
  (scan lmdb dbi-name
    (with-open [^AutoCloseable iter
                (.iterator
                  ^Iterable (l/iterate-kv dbi rtx cur k-range k-type v-type))]
      (let [holder  (sp/new-spillable-vector
                      nil (:spill-opts (l/read-env-opts lmdb)))
            append! (sp/spill-vector-appender holder)]
        (loop [i 0]
          (if (and (< i ^long n)
                   (.hasNext ^Iterator iter))
            (let [kv (.next ^Iterator iter)
                  v  (when (not= v-type :ignore)
                       (b/read-buffer (l/v kv) v-type))]
              (append! (if ignore-key?
                         v
                         [(b/read-buffer (l/k kv) k-type) v]))
              (recur (inc i)))
            holder))))
    (raise "Fail to get-first-n: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn get-range
  [lmdb dbi-name k-range k-type v-type ignore-key?]
  (assert (not (and (= v-type :ignore)
                    ignore-key?))
          "Cannot ignore both key and value")
  (scan lmdb dbi-name
    (with-open [^AutoCloseable iter
                (.iterator
                  ^Iterable (l/iterate-kv dbi rtx cur k-range k-type v-type))]
      (let [holder  (sp/new-spillable-vector
                      nil (:spill-opts (l/read-env-opts lmdb)))
            append! (sp/spill-vector-appender holder)]
        (loop []
          (if (.hasNext ^Iterator iter)
            (let [kv (.next ^Iterator iter)
                  v  (when (not= v-type :ignore)
                       (b/read-buffer (l/v kv) v-type))]
              (append! (if ignore-key?
                         v
                         [(b/read-buffer (l/k kv) k-type) v]))
              (recur))
            holder))))
    (raise "Fail to get-range: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn write-range!
  "Encode a range within its snapshot without materializing keys or values.
  Counts at or above max-count request copy-out before any bytes are sent.
  Overflow and copy-out signals propagate after cursor/transaction cleanup."
  [lmdb dbi-name k-range k-type v-type ignore-key? max-count out]
  (assert (not (and (= v-type :ignore)
                    ignore-key?))
          "Cannot ignore both key and value")
  (let [encode-key   (when-not ignore-key? (enc/buffer-writer k-type))
        encode-value (if (= v-type :ignore)
                       (fn [out _] (enc/write-value! out nil))
                       (enc/buffer-writer v-type))
        maximum      (long max-count)]
    (scan lmdb dbi-name
      (with-open [^AutoCloseable iter
                  (.iterator ^Iterable (l/iterate-kv dbi rtx cur k-range k-type
                                                     v-type))]
        (let [start (enc/start-range! out)]
          (loop [n 0]
            (if (.hasNext ^Iterator iter)
              (do
                (when (>= (inc n) maximum) (enc/require-copy!))
                (let [kv (.next ^Iterator iter)]
                  (when encode-key
                    (enc/start-pair! out)
                    (encode-key out (l/k kv)))
                  (encode-value out (l/v kv)))
                (recur (inc n)))
              (enc/finish-range! out start n)))))
      (throw e))))

(defn- range-seq*
  [lmdb dbi rtx cur ^IdentityHashMap cursors k-range k-type v-type ignore-key?
   {:keys [batch-size] :or {batch-size 100} :as opts}]
  (assert (not (and (= v-type :ignore)
                    ignore-key?))
          "Cannot ignore both key and value")
  (let [owner (Thread/currentThread)
        check-owner!
        (fn []
          (when-not (identical? owner (Thread/currentThread))
            (throw (IllegalStateException.
                     "Range cursor belongs to another thread"))))
        done? (volatile! false)
        iter  (.iterator
                ^Iterable (l/iterate-kv dbi rtx cur k-range k-type v-type))
        item  (if-let [mapper (:datalevin.scan/map-kv opts)]
                #(mapper % rtx)
                (fn [kv]
                  (let [v (when (not= v-type :ignore)
                            (b/read-buffer (l/v kv) v-type))]
                    (if ignore-key?
                      (if v v true)
                      [(b/read-buffer (l/k kv) k-type) v]))))
        fetch (fn [^long k]
                (check-owner!)
                (when @done?
                  (throw (IllegalStateException. "Range cursor is closed")))
                (loop [i      0
                       holder (transient [])]
                  (if (.hasNext ^Iterator iter)
                    (let [holder (conj! holder (item (.next ^Iterator iter)))]
                      (if (< i k)
                        (recur (inc i) holder)
                        {:batch (persistent! holder) :next-k k}))
                    {:batch (persistent! holder) :next-k nil})))]
    (reify
      Seqable
      (seq [_]
        (u/lazy-concat
          ((fn next [ret]
             (when (clojure.core/seq (:batch ret))
               (cons (:batch ret)
                     (when-some [k (:next-k ret)]
                       (lazy-seq (next (fetch k)))))))
           (fetch batch-size))))

      IReduceInit
      (reduce [_ rf init]
        (loop [acc init
               ret (fetch batch-size)]
          (if (clojure.core/seq (:batch ret))
            (let [acc (rf acc (:batch ret))]
              (if (reduced? acc)
                @acc
                (if-some [k (:next-k ret)]
                  (recur acc (fetch k))
                  acc)))
            acc)))

      AutoCloseable
      (close [this]
        (check-owner!)
        (when-not @done?
          (vreset! done? true)
          (when cursors (.remove cursors this))
          (try
            (.close ^AutoCloseable iter)
            (finally
              (try
                (if (l/read-only? rtx)
                  (l/return-cursor dbi cur)
                  (l/close-cursor dbi cur))
                (finally
                  (when-not (l/writing? lmdb)
                    (i/return-rtx lmdb rtx))))))))

      Object
      (toString [this] (str (apply list this))))))

(defn range-seq
  ([lmdb dbi-name k-range k-type v-type ignore-key?]
   (range-seq lmdb dbi-name k-range k-type v-type ignore-key? nil))
  ([lmdb dbi-name k-range k-type v-type ignore-key? opts]
   (scan lmdb dbi-name
     (let [cursors (l/read-cursors lmdb)
           rows    (range-seq* lmdb dbi rtx cur cursors k-range k-type
                               v-type ignore-key? opts)]
       (when cursors
         (.put cursors rows [rows #(.close ^AutoCloseable %)]))
       rows)
     (raise "Fail in range-seq: " e
            {:dbi    dbi-name :k-range k-range
             :k-type k-type   :v-type  v-type})
     true)))

(defn key-range
  [lmdb dbi-name k-range k-type]
  (scan lmdb dbi-name
    (with-open [^AutoCloseable iter
                (.iterator
                  ^Iterable (l/iterate-key dbi rtx cur k-range k-type))]
      (let [holder  (sp/new-spillable-vector
                      nil (:spill-opts (l/read-env-opts lmdb)))
            append! (sp/spill-vector-appender holder)]
        (loop []
          (if (.hasNext ^Iterator iter)
            (let [kv (.next ^Iterator iter)]
              (append! (b/read-buffer (l/k kv) k-type))
              (recur))
            holder))))
    (raise "Fail to get key-range: " e
           {:dbi dbi-name :k-range k-range :k-type k-type })))

(defn visit-key-range
  [lmdb dbi-name visitor k-range k-type raw-pred?]
  (scan lmdb dbi-name
    (with-open [^AutoCloseable iter
                (.iterator ^Iterable (l/iterate-key dbi rtx cur k-range
                                                    k-type))]
      (loop []
        (when (.hasNext ^Iterator iter)
          (let [k   (l/k (.next ^Iterator iter))
                res (if raw-pred?
                      (visitor k)
                      (visitor (b/read-buffer k k-type)))]
            (when-not (identical? res :datalevin/terminate-visit)
              (recur))))))
    (raise "Fail to visit key range: " e
           {:dbi dbi-name :k-range k-range :k-type k-type })))

(defn get-some
  [lmdb dbi-name pred k-range k-type v-type ignore-key? raw-pred?]
  (assert (not (and (= v-type :ignore)
                    ignore-key?))
          "Cannot ignore both key and value")
  (scan lmdb dbi-name
    (with-open [^AutoCloseable iter
                (.iterator
                  ^Iterable (l/iterate-kv dbi rtx cur k-range k-type v-type))]
      (loop []
        (when (.hasNext ^Iterator iter)
          (let [kv             (.next ^Iterator iter)
                ^ByteBuffer kb (l/k kv)
                ^ByteBuffer vb (l/v kv)]
            (if raw-pred?
              (if (pred kv)
                (let [v (when (not= v-type :ignore)
                          (b/read-buffer (.rewind vb) v-type))]
                  (if ignore-key?
                    v [(b/read-buffer (.rewind kb) k-type) v]))
                (recur))
              (let [rk (b/read-buffer kb k-type)
                    rv (b/read-buffer vb v-type)]
                (if (pred rk rv)
                  (let [v (when (not= v-type :ignore) rv)]
                    (if ignore-key? v [rk v]))
                  (recur))))))))
    (raise "Fail to get-some: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn range-filter
  [lmdb dbi-name pred k-range k-type v-type ignore-key? raw-pred?]
  (assert (not (and (= v-type :ignore)
                    ignore-key?))
          "Cannot ignore both key and value")
  (scan lmdb dbi-name
    (let [holder  (sp/new-spillable-vector nil
                                           (:spill-opts (l/read-env-opts lmdb)))
          append! (sp/spill-vector-appender holder)]
      (with-open [^AutoCloseable iter
                  (.iterator
                    ^Iterable (l/iterate-kv dbi rtx cur k-range k-type v-type))]
        (loop []
          (if (.hasNext ^Iterator iter)
            (let [kv             (.next ^Iterator iter)
                  ^ByteBuffer kb (l/k kv)
                  ^ByteBuffer vb (l/v kv)]
              (if raw-pred?
                (if (pred kv)
                  (let [v (when (not= v-type :ignore)
                            (b/read-buffer (.rewind vb) v-type))]
                    (append! (if ignore-key?
                               v
                               [(b/read-buffer (.rewind kb) k-type) v]))
                    (recur))
                  (recur))
                (let [rk (b/read-buffer kb k-type)
                      rv (b/read-buffer vb v-type)]
                  (if (pred rk rv)
                    (let [v (when (not= v-type :ignore) rv)]
                      (append! (if ignore-key? v [rk v]))
                      (recur))
                    (recur)))))
            holder))))
    (raise "Fail to range-filter: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn- range-keep*
  [^Iterable iterable holder pred k-type v-type raw-pred?]
  (let [append! (sp/spill-vector-appender holder)]
    (with-open [^AutoCloseable iter (.iterator iterable)]
      (loop []
        (if (.hasNext ^Iterator iter)
          (let [kv (.next ^Iterator iter)]
            (if raw-pred?
              (do (when-let [res (pred kv)] (append! res))
                  (recur))
              (let [^ByteBuffer kb (l/k kv)
                    ^ByteBuffer vb (l/v kv)
                    rk             (b/read-buffer kb k-type)
                    rv             (b/read-buffer vb v-type)]
                (when-let [res (pred rk rv)] (append! res))
                (recur))))
          holder)))))

(defn range-keep
  [lmdb dbi-name pred k-range k-type v-type raw-pred?]
  (scan lmdb dbi-name
    (let [holder (sp/new-spillable-vector nil
                                          (:spill-opts (l/read-env-opts lmdb)))

          iterable
          (l/iterate-kv dbi rtx cur k-range k-type v-type)]
      (range-keep* iterable holder pred k-type v-type raw-pred?))
    (raise "Fail to range-keep: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn- range-some*
  [iterable pred k-type v-type raw-pred?]
  (with-open [^AutoCloseable iter (.iterator ^Iterable iterable)]
    (loop []
      (when (.hasNext ^Iterator iter)
        (let [kv (.next ^Iterator iter)]
          (if raw-pred?
            (or (pred kv)
                (recur))
            (or (pred (b/read-buffer (l/k kv) k-type)
                      (b/read-buffer (l/v kv) v-type))
                (recur))))))))

(defn range-some
  [lmdb dbi-name pred k-range k-type v-type raw-pred?]
  (scan lmdb dbi-name
    (let [iterable (l/iterate-kv dbi rtx cur k-range k-type v-type)]
      (range-some* iterable pred k-type v-type raw-pred?))
    (raise "Fail to find some in range: " e
           {:dbi dbi-name :key-range k-range})))

(defn- filter-count*
  [iterable pred raw-pred? k-type v-type]
  (with-open [^AutoCloseable iter (.iterator ^Iterable iterable)]
    (loop [c 0]
      (if (.hasNext ^Iterator iter)
        (let [kv (.next ^Iterator iter)]
          (if raw-pred?
            (if (pred kv)
              (recur (unchecked-inc c))
              (recur c))
            (if (pred (b/read-buffer (l/k kv) k-type)
                      (when v-type (b/read-buffer (l/v kv) v-type)))
              (recur (unchecked-inc c))
              (recur c))))
        c))))

(defn range-filter-count
  [lmdb dbi-name pred k-range k-type v-type raw-pred?]
  (scan lmdb dbi-name
    (let [iterable (l/iterate-kv dbi rtx cur k-range k-type v-type)]
      (filter-count* iterable pred raw-pred? k-type v-type))
    (raise "Fail to range-filter-count: " e
           {:dbi dbi-name :k-range k-range :k-type k-type :v-type v-type})))

(defn- visit*
  [iterable visitor raw-pred? k-type v-type]
  (with-open [^AutoCloseable iter (.iterator ^Iterable iterable)]
    (loop []
      (when (.hasNext ^Iterator iter)
        (let [kv  (.next ^Iterator iter)
              res (if raw-pred?
                    (visitor kv)
                    (visitor (b/read-buffer (l/k kv) k-type)
                             (b/read-buffer (l/v kv) v-type)))]
          (when-not (identical? res :datalevin/terminate-visit)
            (recur)))))))

(defn visit
  [lmdb dbi-name visitor k-range k-type v-type raw-pred?]
  (scan lmdb dbi-name
    (let [iterable (l/iterate-kv dbi rtx cur k-range k-type v-type)]
      (visit* iterable visitor raw-pred? k-type v-type))
    (raise "Fail to visit: " e
           {:dbi dbi-name :k-range k-range :k-type k-type :v-type v-type})))

(defn list-range
  [lmdb dbi-name k-range k-type v-range v-type]
  (scan lmdb dbi-name
    (let [holder  (sp/new-spillable-vector nil
                                           (:spill-opts (l/read-env-opts lmdb)))
          append! (sp/spill-vector-appender holder)]
      (with-open [^AutoCloseable iter
                  (.iterator
                    ^Iterable (l/iterate-list dbi rtx cur k-range k-type
                                              v-range v-type))]
        (loop []
          (if (.hasNext ^Iterator iter)
            (let [kv (.next ^Iterator iter)]
              (append! [(b/read-buffer (l/k kv) k-type)
                        (b/read-buffer (l/v kv) v-type)])
              (recur))
            holder))))
    (raise "Fail to get list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})) )

(defn list-range-first
  [lmdb dbi-name k-range k-type v-range v-type]
  (scan lmdb dbi-name
    (with-open [^AutoCloseable iter
                (.iterator ^Iterable (l/iterate-list dbi rtx cur k-range k-type
                                                     v-range v-type))]
      (when (.hasNext ^Iterator iter)
        (let [kv (.next ^Iterator iter)]
          [(b/read-buffer (l/k kv) k-type)
           (b/read-buffer (l/v kv) v-type)])))
    (raise "Fail to get first of list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})) )

(defn list-range-first-n
  [lmdb dbi-name n k-range k-type v-range v-type]
  (scan lmdb dbi-name
    (let [holder  (sp/new-spillable-vector nil
                                           (:spill-opts (l/read-env-opts lmdb)))
          append! (sp/spill-vector-appender holder)]
      (with-open [^AutoCloseable iter
                  (.iterator
                    ^Iterable (l/iterate-list dbi rtx cur k-range k-type
                                              v-range v-type))]
        (loop [i 0]
          (if (and (< i ^long n)
                   (.hasNext ^Iterator iter))
            (let [kv (.next ^Iterator iter)]
              (append! [(b/read-buffer (l/k kv) k-type)
                        (b/read-buffer (l/v kv) v-type)])
              (recur (inc i)))
            holder))))
    (raise "Fail to get first n of list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})) )

(defn list-range-filter
  [lmdb dbi-name pred k-range k-type v-range v-type raw-pred?]
  (scan lmdb dbi-name
    (let [holder  (sp/new-spillable-vector nil
                                           (:spill-opts (l/read-env-opts lmdb)))
          append! (sp/spill-vector-appender holder)]
      (with-open [^AutoCloseable iter
                  (.iterator
                    ^Iterable (l/iterate-list dbi rtx cur k-range k-type
                                              v-range v-type))]
        (loop []
          (if (.hasNext ^Iterator iter)
            (let [kv             (.next ^Iterator iter)
                  ^ByteBuffer kb (l/k kv)
                  ^ByteBuffer vb (l/v kv)]
              (if raw-pred?
                (if (pred kv)
                  (do (append! [(b/read-buffer (.rewind kb) k-type)
                                (b/read-buffer (.rewind vb) v-type)])
                      (recur))
                  (recur))
                (let [rk (b/read-buffer kb k-type)
                      rv (b/read-buffer vb v-type)]
                  (if (pred rk rv)
                    (do (append! [rk rv])
                        (recur))
                    (recur)))))
            holder))))
    (raise "Fail to filter list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})) )

(defn list-range-keep
  [lmdb dbi-name pred k-range k-type v-range v-type raw-pred?]
  (scan lmdb dbi-name
    (let [holder
          (sp/new-spillable-vector nil (:spill-opts (l/read-env-opts lmdb)))
          iterable (l/iterate-list dbi rtx cur k-range k-type
                                   v-range v-type)]
      (range-keep* iterable holder pred k-type v-type raw-pred?))
    (raise "Fail to keep list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})))

(defn list-range-some
  [lmdb dbi-name pred k-range k-type v-range v-type raw-pred?]
  (scan lmdb dbi-name
    (let [iterable (l/iterate-list dbi rtx cur k-range k-type
                                   v-range v-type)]
      (range-some* iterable pred k-type v-type raw-pred?))
    (raise "Fail to find some in list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})))

(defn list-range-filter-count
  [lmdb dbi-name pred k-range k-type v-range v-type raw-pred?]
  (scan lmdb dbi-name
    (let [iterable (l/iterate-list dbi rtx cur k-range k-type v-range v-type)]
      (filter-count* iterable pred raw-pred? k-type v-type))
    (raise "Fail to count filtered list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})))

(defn visit-list-range
  [lmdb dbi-name visitor k-range k-type v-range v-type raw-pred?]
  (scan lmdb dbi-name
    (let [iterable (l/iterate-list dbi rtx cur k-range k-type
                                   v-range v-type)]
      (visit* iterable visitor raw-pred? k-type v-type))
    (raise "Fail to visit list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})))

(defn visit-list-range-at
  "Visit raw entries on a caller-owned read snapshot."
  [dbi rtx visitor k-range k-type v-range v-type]
  (let [cursor (l/get-cursor dbi rtx)]
    (try
      (visit* (l/iterate-list dbi rtx cursor k-range k-type v-range v-type)
              visitor true k-type v-type)
      (finally (l/return-cursor dbi cursor)))))

(defn visit-list-key-range
  [lmdb dbi-name visitor k-range k-type v-type raw-pred?]
  (scan lmdb dbi-name
    (let [range-type (first k-range)
          iterable   (if (and (keyword? range-type)
                              (.endsWith ^String (name range-type) "-back"))
                       (l/iterate-list dbi rtx cur k-range k-type [:all] v-type)
                       (l/iterate-list-key-range-val-full dbi rtx cur
                                                         k-range k-type))]
      (visit* iterable visitor raw-pred? k-type v-type))
    (raise "Fail to visit list key range: " e
           {:dbi dbi-name :key-range k-range})))

(defn visit-list-sample
  [lmdb dbi-name indices visitor k-range k-type v-type raw-pred?]
  (scan lmdb dbi-name
    (let [iterable (l/iterate-list-sample dbi rtx cur indices k-range k-type)]
      (visit* iterable visitor raw-pred? k-type v-type))
    (raise "Fail to visit list sample: " e
           {:dbi dbi-name :key-range k-range})))

(defn visit-key-sample
  [lmdb dbi-name indices visitor k-range k-type raw-pred?]
  (scan lmdb dbi-name
    (let [iterable (l/iterate-key-sample dbi rtx cur indices k-range k-type)]
      (visit* iterable visitor raw-pred? k-type nil))
    (raise "Fail to visit key sample: " e
           {:dbi dbi-name :key-range k-range})))

(defn visit-list*
  [iter visitor k kt vt raw-pred?]
  (loop [next? (l/seek-key iter k kt)]
    (when next?
      (let [vb (l/next-val iter)]
        (if raw-pred?
          (visitor vb)
          (visitor (b/read-buffer vb vt))))
      (recur (l/has-next-val iter)))))

(defn visit-list
  [lmdb dbi-name visitor k kt vt raw-pred?]
  (when k
    (scan lmdb dbi-name
      (with-open [^AutoCloseable iter
                  (l/val-iterator (l/iterate-list-val-full dbi rtx cur))]
        (visit-list* iter visitor k kt vt raw-pred?))
      (raise "Fail to visit list: " e {:dbi dbi-name :k k}))))

(defn get-list*
  [lmdb iter k kt vt]
  (let [holder  (sp/new-spillable-vector nil
                                         (:spill-opts (l/read-env-opts lmdb)))
        append! (sp/spill-vector-appender holder)]
    (loop [next? (l/seek-key iter k kt)]
      (when next?
        (append! (b/read-buffer (l/next-val iter) vt))
        (recur (l/has-next-val iter))))
    holder))

(defn get-list
  [lmdb dbi-name k kt vt]
  (when k
    (scan lmdb dbi-name
      (with-open [^AutoCloseable iter
                  (l/val-iterator (l/iterate-list-val-full dbi rtx cur))]
        (get-list* lmdb iter k kt vt))
      (raise "Fail to get a list: " e {:dbi dbi-name :key k}))))
