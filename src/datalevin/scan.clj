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

(defn- new-results [lmdb]
  (sp/new-spillable-vector nil (:spill-opts (l/read-env-opts lmdb))))

(defn- range-item [kv k-type v-type ignore-key?]
  (let [v (when-not (= v-type :ignore)
            (b/read-buffer (l/v kv) v-type))]
    (if ignore-key? v [(b/read-buffer (l/k kv) k-type) v])))

(defn- collect-range [lmdb ^Iterable items limit k-type v-type ignore-key?]
  (with-open [^AutoCloseable iter (.iterator items)]
    (let [holder  (new-results lmdb)
          append! (sp/spill-vector-appender holder)]
      (loop [left (long limit)]
        (if (and (pos? left)
                 (.hasNext ^Iterator iter))
          (do
            (append! (range-item (.next ^Iterator iter) k-type v-type
                                 ignore-key?))
            (recur (dec left)))
          holder)))))

(defn- first-item [^Iterable items k-type v-type ignore-key?]
  (with-open [^AutoCloseable iter (.iterator items)]
    (when (.hasNext ^Iterator iter)
      (range-item (.next ^Iterator iter) k-type v-type ignore-key?))))

(defn- sample-items [lmdb dbi-name dbi rtx cur indices k-type]
  (if (i/list-dbi? lmdb dbi-name)
    (l/iterate-list-sample dbi rtx cur indices [:all] k-type)
    (l/iterate-key-sample dbi rtx cur indices [:all] k-type)))

(defn get-by-rank
  [lmdb dbi-name rank k-type v-type ignore-key?]
  (scan lmdb dbi-name
    (let [indices (long-array [rank])
          items   (sample-items lmdb dbi-name dbi rtx cur indices k-type)]
      (first-item items k-type v-type ignore-key?))
    (raise "Fail to get-by-rank: " e
           {:dbi dbi-name :rank rank :k-type k-type :v-type v-type})))

(defn sample-kv
  [lmdb dbi-name n k-type v-type ignore-key?]
  ;; Count and fetch ranks on the same reader, even for standalone calls.
  (scan lmdb dbi-name
    (when-let [indices (u/reservoir-sampling (i/entries lmdb dbi-name) n)]
      (let [items (sample-items lmdb dbi-name dbi rtx cur indices k-type)]
        (collect-range lmdb items Long/MAX_VALUE k-type v-type ignore-key?)))
    (raise "Fail to sample-kv: " e
           {:dbi dbi-name :n n :k-type k-type :v-type v-type})))

(defn get-first
  [lmdb dbi-name k-range k-type v-type ignore-key?]
  (scan lmdb dbi-name
    (let [items (l/iterate-kv dbi rtx cur k-range k-type v-type)]
      (if (and ignore-key?
               (= v-type :ignore))
        (with-open [^AutoCloseable iter (.iterator ^Iterable items)]
          (when (.hasNext ^Iterator iter) true))
        (first-item items k-type v-type ignore-key?)))
    (raise "Fail to get-first: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn get-first-n
  [lmdb dbi-name n k-range k-type v-type ignore-key?]
  (scan lmdb dbi-name
    (collect-range lmdb (l/iterate-kv dbi rtx cur k-range k-type v-type)
                   n k-type v-type ignore-key?)
    (raise "Fail to get-first-n: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn get-range
  [lmdb dbi-name k-range k-type v-type ignore-key?]
  (assert (not (and (= v-type :ignore)
                    ignore-key?))
          "Cannot ignore both key and value")
  (scan lmdb dbi-name
    (collect-range lmdb (l/iterate-kv dbi rtx cur k-range k-type v-type)
                   Long/MAX_VALUE k-type v-type ignore-key?)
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

(defn range-batch-size ^long [opts]
  (max 1 (long (or (:batch-size opts) 100))))

(defn paged-range
  "Expose individual rows to seq and whole pages to reduce. Each fetch
  returns a :chunk and an optional :next state. A page can become empty
  between reads without exhausting the rest of the range."
  [initial fetch-page & [check-owner! release!]]
  (let [closed? (volatile! false)
        fetch
        (fn [state]
          (when check-owner! (check-owner!))
          (when @closed?
            (throw (IllegalStateException. "Range cursor is closed")))
          (let [{:keys [chunk next] :as page} (fetch-page state)]
            (if (and (empty? chunk)
                     (some? next))
              (recur next)
              page)))]
    (reify
      Seqable
      (seq [_]
        (u/lazy-concat
          ((fn pages [state]
             (let [{:keys [chunk next]} (fetch state)]
               (when (seq chunk)
                 (cons chunk (when (some? next)
                               (lazy-seq (pages next)))))))
           initial)))

      IReduceInit
      (reduce [_ rf init]
        (loop [acc   init
               state initial]
          (let [{:keys [chunk next]} (fetch state)]
            (if (seq chunk)
              (let [result (rf acc chunk)]
                (cond
                  (reduced? result) @result
                  (some? next)      (recur result next)
                  :else             result))
              acc))))

      AutoCloseable
      (close [this]
        (when check-owner! (check-owner!))
        (when-not @closed?
          (vreset! closed? true)
          (when release! (release! this))))

      Object
      (toString [this] (str (apply list this))))))

(defn- range-seq*
  [lmdb dbi rtx cur ^IdentityHashMap cursors k-range k-type v-type ignore-key?
   opts]
  (assert (not (and (= v-type :ignore)
                    ignore-key?))
          "Cannot ignore both key and value")
  (let [owner (Thread/currentThread)
        size  (range-batch-size opts)
        item  (if-let [decoder (::decoder opts)]
                (decoder rtx)
                #(range-item % k-type v-type ignore-key?))
        iter  (.iterator
                ^Iterable (l/iterate-kv dbi rtx cur k-range k-type v-type))]
    (paged-range
      size
      (fn [remaining]
        (loop [left (long remaining)
               rows (transient [])]
          (cond
            (zero? left) {:chunk (persistent! rows) :next size}
            (.hasNext ^Iterator iter)
            (recur (dec left) (conj! rows (item (.next ^Iterator iter))))
            :else {:chunk (persistent! rows)})))
      (fn []
        (when-not (identical? owner (Thread/currentThread))
          (throw (IllegalStateException.
                   "Range cursor belongs to another thread"))))
      (fn [rows]
        (when cursors (.remove cursors rows))
        (try
          (.close ^AutoCloseable iter)
          (finally
            (try
              (if (l/read-only? rtx)
                (l/return-cursor dbi cur)
                (l/close-cursor dbi cur))
              (finally
                (when-not (l/writing? lmdb)
                  (i/return-rtx lmdb rtx))))))))))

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
      (let [holder  (new-results lmdb)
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

(defn- filter-range*
  "Append matches to holder, or return the first match when holder is nil."
  [^Iterable items pred k-type v-type ignore-key? raw-pred? holder]
  (with-open [^AutoCloseable iter (.iterator items)]
    (let [append! (when holder (sp/spill-vector-appender holder))]
      (loop []
        (if (.hasNext ^Iterator iter)
          (let [kv             (.next ^Iterator iter)
                ^ByteBuffer kb (l/k kv)
                ^ByteBuffer vb (when-not (= v-type :ignore) (l/v kv))
                k              (when-not raw-pred? (b/read-buffer kb k-type))
                v              (when (and vb
                                          (not raw-pred?))
                                 (b/read-buffer vb v-type))
                match?         (if raw-pred? (pred kv) (pred k v))]
            (if match?
              ;; Raw callbacks may consume either buffer.
              (let [v    (if (and vb
                                  raw-pred?)
                           (b/read-buffer (.rewind vb) v-type)
                           v)
                    item (if ignore-key?
                           v
                           [(if raw-pred? (b/read-buffer (.rewind kb) k-type) k)
                            v])]
                (if append!
                  (do (append! item) (recur))
                  item))
              (recur)))
          holder)))))

(defn get-some
  [lmdb dbi-name pred k-range k-type v-type ignore-key? raw-pred?]
  (assert (not (and (= v-type :ignore)
                    ignore-key?))
          "Cannot ignore both key and value")
  (scan lmdb dbi-name
    (filter-range* (l/iterate-kv dbi rtx cur k-range k-type v-type)
                   pred k-type v-type ignore-key? raw-pred? nil)
    (raise "Fail to get-some: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn range-filter
  [lmdb dbi-name pred k-range k-type v-type ignore-key? raw-pred?]
  (assert (not (and (= v-type :ignore)
                    ignore-key?))
          "Cannot ignore both key and value")
  (scan lmdb dbi-name
    (filter-range* (l/iterate-kv dbi rtx cur k-range k-type v-type)
                   pred k-type v-type ignore-key? raw-pred? (new-results lmdb))
    (raise "Fail to range-filter: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn- invoke-callback [f kv raw? k-type v-type]
  (if raw?
    (f kv)
    (f (b/read-buffer (l/k kv) k-type)
       (b/read-buffer (l/v kv) v-type))))

(defn- range-keep*
  [lmdb ^Iterable items pred k-type v-type raw-pred? keep?]
  (with-open [^AutoCloseable iter (.iterator items)]
    (let [holder  (new-results lmdb)
          append! (sp/spill-vector-appender holder)]
      (while (.hasNext ^Iterator iter)
        (let [kv     (.next ^Iterator iter)
              result (invoke-callback pred kv raw-pred? k-type v-type)]
          (when (keep? result) (append! result))))
      holder)))

(defn range-keep
  [lmdb dbi-name pred k-range k-type v-type raw-pred?]
  (scan lmdb dbi-name
    (range-keep* lmdb (l/iterate-kv dbi rtx cur k-range k-type v-type)
                 pred k-type v-type raw-pred? some?)
    (raise "Fail to range-keep: " e
           {:dbi    dbi-name :k-range k-range
            :k-type k-type   :v-type  v-type})))

(defn- range-some*
  [^Iterable items pred k-type v-type raw-pred?]
  (with-open [^AutoCloseable iter (.iterator items)]
    (loop []
      (when (.hasNext ^Iterator iter)
        (let [kv (.next ^Iterator iter)]
          (or (invoke-callback pred kv raw-pred? k-type v-type)
              (recur)))))))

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
              res (invoke-callback visitor kv raw-pred? k-type v-type)]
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
    (collect-range lmdb (l/iterate-list dbi rtx cur k-range k-type v-range
                                       v-type)
                   Long/MAX_VALUE k-type v-type false)
    (raise "Fail to get list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})))

(defn list-range-first
  [lmdb dbi-name k-range k-type v-range v-type]
  (scan lmdb dbi-name
    (first-item (l/iterate-list dbi rtx cur k-range k-type v-range v-type)
                k-type v-type false)
    (raise "Fail to get first of list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})))

(defn list-range-first-n
  [lmdb dbi-name n k-range k-type v-range v-type]
  (scan lmdb dbi-name
    (collect-range lmdb (l/iterate-list dbi rtx cur k-range k-type v-range
                                       v-type)
                   n k-type v-type false)
    (raise "Fail to get first n of list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})))

(defn list-range-filter
  [lmdb dbi-name pred k-range k-type v-range v-type raw-pred?]
  (scan lmdb dbi-name
    (filter-range* (l/iterate-list dbi rtx cur k-range k-type v-range v-type)
                   pred k-type v-type false raw-pred? (new-results lmdb))
    (raise "Fail to filter list range: " e
           {:dbi dbi-name :key-range k-range :val-range v-range})))

(defn list-range-keep
  [lmdb dbi-name pred k-range k-type v-range v-type raw-pred?]
  (scan lmdb dbi-name
    (range-keep* lmdb (l/iterate-list dbi rtx cur k-range k-type v-range v-type)
                 pred k-type v-type raw-pred? identity)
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
  (when (some? k)
    (scan lmdb dbi-name
      (with-open [^AutoCloseable iter
                  (l/val-iterator (l/iterate-list-val-full dbi rtx cur))]
        (visit-list* iter visitor k kt vt raw-pred?))
      (raise "Fail to visit list: " e {:dbi dbi-name :k k}))))

(defn get-list*
  [lmdb iter k kt vt]
  (let [holder (new-results lmdb)]
    (visit-list* iter (sp/spill-vector-appender holder) k kt vt false)
    holder))

(defn get-list
  [lmdb dbi-name k kt vt]
  (when (some? k)
    (scan lmdb dbi-name
      (with-open [^AutoCloseable iter
                  (l/val-iterator (l/iterate-list-val-full dbi rtx cur))]
        (get-list* lmdb iter k kt vt))
      (raise "Fail to get a list: " e {:dbi dbi-name :key k}))))
