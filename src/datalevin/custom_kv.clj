;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0/)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.custom-kv
  "Logical KV operations over registered custom keys and duplicate items."
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-data :as custom]
   [datalevin.custom-value :as cv]
   [datalevin.interface :as i]
   [datalevin.lmdb :as l]
   [datalevin.validate :as validate]
   [datalevin.util :refer [raise]])
  (:import
   [datalevin.lmdb RangeContext KVTxData DatomKVTxData]
   [java.nio ByteBuffer]
   [java.util Arrays]))

(defn custom-dbi?
  [kv dbi]
  (and (not l/*raw-kv?*)
       (contains? (:custom-dbis @(i/kv-info kv)) dbi)))

(defn prepare-dbi!
  "Validate declarations before native creation. Omitted declarations retain
  installed types; changing the interpretation of an existing DBI is rejected."
  [kv raw dbi opts]
  (let [old   (i/dbi-opts raw dbi)
        opts  (merge (select-keys old [:key-type :value-type]) opts)
        types (select-keys opts [:key-type :value-type])]
    (doseq [[field name] types]
      (when (and old
                 (not= (get old field) name))
        (raise "Cannot change a DBI's installed custom type"
               {:error :custom-type/dbi-conflict :dbi dbi :option field}))
      (custom/resolve-type kv name))
    (when (seq types)
      (when (.startsWith ^String dbi "datalevin/")
        (raise "Custom DBI declarations require a user DBI"
               {:error :custom-type/dbi :dbi dbi}))
      (let [flags (set (or (:flags opts) (:flags old) c/default-dbi-flags))]
        (when (and old
                   (or (not= (contains? (set (:flags old)) :dupsort)
                             (contains? flags :dupsort))
                       (and (:key-type old)
                            (:key-size opts)
                            (not= (:key-size old) (:key-size opts)))))
          (raise "Cannot change a custom index's layout or key-size budget"
                 {:error :custom-type/dbi-conflict :dbi dbi}))
        (when (or (some flags [:reversekey :integerkey :reversedup
                               :integerdup :dupfixed])
                  (and (:value-type opts)
                       (not (flags :dupsort))))
          (raise "Custom values require ordinary byte ordering and "
                 "duplicate items require dupsort"
                 {:error :custom-type/dbi :dbi dbi :flags flags})))
      (cv/open-store! kv))
    opts))

(defn initialize!
  [kv raw]
  (when (or (seq (:custom-dbis @(i/kv-info raw)))
            (i/dbi-opts raw c/custom-values))
    (cv/open-store! kv)
    (doseq [dbi (:custom-dbis @(i/kv-info raw))]
      (i/get-dbi raw dbi false)))
  kv)

(defn field-type
  [opts field supplied]
  (if-let [declared (get opts field)]
    (if (or (nil? supplied) (= supplied :data) (= supplied declared)
            (and (= field :value-type)
                 (= supplied :ignore)))
      declared
      (raise "Operation type disagrees with the DBI's custom type"
             {:error    :custom-type/type-mismatch
              :declared declared
              :supplied supplied}))
    (let [t (or supplied :data)]
      (when (qualified-keyword? t)
        (raise "Custom storage types must be declared when opening the DBI"
               {:error :custom-type/undeclared :supplied t}))
      t)))

(defn custom-txs?
  [raw dbi txs]
  (when (and (not l/*raw-kv?*)
             (seq (:custom-dbis @(i/kv-info raw))))
    (if dbi
      (custom-dbi? raw dbi)
      (some (fn [row]
              (when-not (instance? DatomKVTxData row)
                (custom-dbi? raw (.-dbi-name ^KVTxData (l/->kv-tx-data row)))))
            txs))))

(defn- index
  [raw dbi position key]
  (cond-> {:dbi dbi :position position
           :max-size (if (= position :key)
                       (:key-size (i/dbi-opts raw dbi)) c/+max-key-size+)}
    (= position :item) (assoc :key key)))

(defn- key-ref
  [kv raw dbi opts key kt]
  (if-let [name (:key-type opts)]
    (:reference (cv/find-value kv (index raw dbi :key nil)
                               (custom/resolve-type kv name) key))
    (cv/encode-order kt key)))

(defn- prepare-key
  [kv raw dbi opts key kt]
  (if-let [name (:key-type opts)]
    (let [current-type (custom/operation-type kv (custom/resolve-type kv name))
          prefix       (cv/order-prefix (current-type) key (:key-size opts))
          payload      ((:serialize (current-type)) key)]
      (if-let [ref (:reference (cv/find-value
                                 kv (index raw dbi :key nil)
                                 (current-type) key prefix))]
        {:reference ref
         :txs       [(l/kv-tx :put c/custom-values (cv/reference-id ref) payload
                              :id :raw)]}
        (let [{:keys [id txs]} (cv/allocate-payload kv payload)]
          {:reference (cv/reference prefix id) :txs txs})))
    {:reference (cv/encode-order kt key) :txs []}))

(defn- delete-key!
  [kv raw dbi opts ref]
  (let [item-refs (when (:value-type opts) (i/get-list raw dbi ref :raw :raw))
        payloads  (cond-> (vec item-refs) (:key-type opts) (conj ref))]
    (cv/transact! kv (into [(l/kv-tx :del dbi ref :raw)]
                           (map cv/delete-payload-tx) payloads))))

(defn- write-row!
  [kv raw ^KVTxData row]
  (let [dbi    (.-dbi-name row)
        opts   (i/dbi-opts raw dbi)
        kt     (field-type opts :key-type (.-kt row))
        vt     (field-type opts :value-type (.-vt row))
        op     (.-op row)
        key    (.-k row)
        values (if (#{:put-list :del-list} op) (.-v row) [(.-v row)])
        flags  (set (.-flags row))]
    (validate/validate-kv-op op)
    (validate/validate-kv-key key kt (and (:validate-data? opts)
                                          (not (:key-type opts))))
    (when (and (#{:put-list :del-list} op)
               (not (or (sequential? values)
                        (instance? java.util.List values))))
      (raise "List value must be a sequential collection"
             {:error :custom-type/transaction}))
    (when (#{:put :put-list} op)
      (doseq [value values]
        (validate/validate-kv-value value vt (and (:validate-data? opts)
                                                  (not (:value-type opts))))))
    (when (some flags [:reserve :current])
      (raise "Unsupported custom index write flags"
             {:error :custom-type/write-flags :flags flags}))
    (case op
      (:put :put-list)
      (when (seq values)
        (when (and (flags :nooverwrite)
                   (when-let [ref (key-ref kv raw dbi opts key kt)]
                     (some? (i/get-value raw dbi ref :raw :raw))))
          (raise "Custom key already exists" {:error :custom-type/key-exists}))
        (let [{ref :reference txs :txs} (prepare-key kv raw dbi opts key kt)]
          (if-let [name (:value-type opts)]
            (do
              ;; Item matching/allocation must see a newly allocated key ID.
              (when (seq txs) (cv/transact! kv txs))
              (doseq [value values]
                (cv/put-value! kv (assoc (index raw dbi :item ref) :flags flags)
                               (custom/resolve-type kv name) value nil)))
            (cv/transact!
              kv (into txs
                       (map #(l/kv-tx :put dbi ref (cv/encode-order vt %)
                                      :raw :raw flags))
                       values)))))

      :del
      (when-let [ref (key-ref kv raw dbi opts key kt)]
        (delete-key! kv raw dbi opts ref))

      :del-list
      (when-let [ref (key-ref kv raw dbi opts key kt)]
        (doseq [value values]
          (if-let [name (:value-type opts)]
            (cv/delete-value!
              kv (index raw dbi :item ref)
              (custom/resolve-type kv name) value)
            (cv/transact!
              kv [(l/kv-tx :del-list dbi ref
                           [(cv/encode-order vt value)] :raw :raw)])))
        (when (and (:key-type opts)
                   (nil? (i/get-value raw dbi ref :raw :raw)))
          (cv/transact! kv [(cv/delete-payload-tx ref)])))

      (raise "Unsupported custom index transaction operation"
             {:error :custom-type/transaction :op op}))))

(defn transact!
  "Translate a logical batch under one writer; generated physical rows retain
  the KV wrapper's WAL path. Staged values participate in subsequent matches.
  Contiguous ordinary rows are applied together before the next custom
  operation.
  raw-view unwraps the elected writer without creating another writer view."
  [kv raw dbi rows kt vt raw-view]
  (let [rows (mapv (fn [row]
                     (if dbi
                       (let [^KVTxData r (l/->kv-tx-data row kt vt)]
                         (l/kv-tx (.-op r) dbi (.-k r) (.-v r)
                                  (.-kt r) (.-vt r) (.-flags r)))
                       (if (instance? DatomKVTxData row)
                         row
                         (l/->kv-tx-data row))))
                   rows)]
    (l/with-transaction-kv [tx kv]
      ;; Native reads must share the elected writer's resize refresh and
      ;; scoped validity, including when kv originally held a reading handle.
      (let [raw-tx (raw-view tx)]
        (try
          (loop [start 0
                 idx   0]
            (if (< idx (count rows))
              (let [row      (nth rows idx)
                    next-idx (inc idx)]
                (if (and (instance? KVTxData row)
                         (custom-dbi? raw (.-dbi-name ^KVTxData row)))
                  (do
                    (when (< start idx)
                      (cv/transact! tx (subvec rows start idx)))
                    (write-row! tx raw-tx row)
                    (recur next-idx next-idx))
                  (recur start next-idx)))
              (when (< start idx)
                (cv/transact! tx (subvec rows start idx)))))
          :transacted
          (catch Throwable e
            (when-not (l/resized? e) (i/abort-transact-kv tx))
            (throw e)))))))

(declare read-operation)

(defn guard-internal! [raw dbi]
  (when (and (not l/*raw-kv?*)
             (or (seq (:custom-dbis @(i/kv-info raw)))
                 (and (i/dbi-opts raw c/custom-values)
                      (i/dbi-opts raw c/eav)))
             (#{c/kv-info c/custom-values} dbi))
    (raise "Custom indexes depend on this internal DBI"
           {:error :custom-type/dependency :dbi dbi})))

(defn clear!
  "Remove an owning DBI's references and payloads together, without user code."
  [kv raw dbi]
  (let [opts (i/dbi-opts raw dbi)]
    (l/with-compatibility-transaction-kv [tx kv]
      (let [rows (i/get-range (l/mark-write raw) dbi [:all] :raw :raw)
            ids  (into #{}
                       (mapcat (fn [[k v]]
                                 (cond-> []
                                   (:key-type opts)
                                   (conj (cv/reference-id k))
                                   (:value-type opts)
                                   (conj (cv/reference-id v)))))
                       rows)]
        (cv/transact! tx (into
                           (mapv #(l/kv-tx :del dbi (first %) :raw) rows)
                           (map #(l/kv-tx :del c/custom-values % :id))
                           ids)))))
  nil)

(defmacro read-kv
  [op kv raw dbi & args]
  `(if (custom-dbi? ~raw ~dbi)
     (read-operation ~kv ~raw ~(keyword op) ~dbi [~@args])
     (~(symbol "datalevin.interface" (name op)) ~raw ~dbi ~@args)))

(defn- defaults
  [args defaults]
  (into (vec args) (drop (count args) defaults)))

(defn- with-snapshot
  [kv raw f]
  (let [writing?    (l/writing? raw)
        rtx         (when-not writing? (i/get-rtx raw))
        ;; A custom order callback may replace the native writer before the
        ;; index is read. Readers keep their leased snapshot; writers borrow
        ;; the collector's current transaction after each callback boundary.
        current-rtx (if writing? #(deref (l/write-txn raw)) (constantly rtx))]
    (try (f current-rtx)
         (finally (when-not writing? (i/return-rtx kv rtx))))))

(defn- decode-field
  [kv opts field supplied current-rtx]
  (let [t (field-type opts field supplied)]
    (cond
      (= supplied :ignore) (constantly nil)
      (get opts field)
      (let [cached (volatile! nil)]
        (fn [ref]
          (let [rtx             (current-rtx)
                [previous read] @cached
                read
                (if (identical? previous rtx)
                  read
                  (let [read (cv/value-reader
                               kv (custom/resolve-type-at kv t rtx) rtx)]
                    (vreset! cached [rtx read])
                    read))]
            (read ref))))
      :else
      #(b/read-buffer (ByteBuffer/wrap ^bytes %) t))))

(defn- pair-decoder
  [kv opts kt vt ignore-key? current-rtx]
  (when (and ignore-key?
             (= vt :ignore))
    (raise "Cannot ignore both key and value" {}))
  (let [dk (when-not ignore-key?
             (decode-field kv opts :key-type kt current-rtx))
        dv (decode-field kv opts :value-type vt current-rtx)]
    (fn [[k v]] (if ignore-key? (dv v) [(dk k) (dv v)]))))

(defn- physical-range
  [kv opts field supplied r]
  (let [t (field-type opts field supplied)]
    (if-let [name (get opts field)]
      (let [[kind a b]            r
            ^RangeContext context (l/range-table kind a b)
            forward?              (.-forward? context)
            start                 (.-start-bf context)
            stop                  (.-stop-bf context)
            current-type
            (delay (custom/operation-type kv (custom/resolve-type kv name)))

            budget
            (if (= field :key-type) (:key-size opts) c/+max-key-size+)
            bound
            (fn [v side inclusive?]
              (when (some? v)
                (cv/boundary
                  (cv/order-prefix (@current-type) v budget) side inclusive?)))
            lower
            (bound (if forward? start stop) :lower
                   (if forward?
                     (.-include-start? context)
                     (.-include-stop? context)))
            upper
            (bound (if forward? stop start) :upper
                   (if forward?
                     (.-include-stop? context)
                     (.-include-start? context)))]
        [(cond
           (and lower
                upper)
           (if forward? [:closed lower upper] [:closed-back upper lower])
           lower
           (if forward? [:at-least lower] [:at-least-back lower])
           upper
           (if forward? [:at-most upper] [:at-most-back upper])
           :else
           [(if forward? :all :all-back)]) :raw])
      [(into [(first r)]
             (map #(when (some? %) (cv/encode-order t %)))
             (rest r))
       :raw])))

(defn- raw-pair
  [entry]
  [(b/read-buffer (l/k entry) :raw) (b/read-buffer (l/v entry) :raw)])

(defn- check-range-position!
  [position ^RangeContext context dupsort?]
  (let [valid-bytes? (fn [x]
                       (and (bytes? x)
                            (<= 1 (alength ^bytes x) c/+max-key-size+)))]
    (when-not (and (vector? position)
                   (= (count position) (if dupsort? 2 1))
                   (every? valid-bytes? position))
      (raise "Invalid custom range position" {:error :range/invalid-position})))
  (let [key   (first position)
        start (.-start-bf context)
        stop  (.-stop-bf context)
        cmp   (if (.-forward? context)
                #(Arrays/compareUnsigned ^bytes %1 ^bytes %2)
                #(Arrays/compareUnsigned ^bytes %2 ^bytes %1))]
    (when (or (and start
                   (let [order (long (cmp key start))]
                     (or (neg? order)
                         (and (zero? order)
                              (not (.-include-start? context))))))
              (and stop
                   (let [order (long (cmp key stop))]
                     (or (pos? order)
                         (and (zero? order)
                              (not (.-include-stop? context)))))))
      (raise "Custom range position is outside the range"
             {:error :range/invalid-position}))))

(defn- range-after-key
  [^RangeContext context key]
  (let [stop     (.-stop-bf context)
        forward? (.-forward? context)]
    (if stop
      [(if (.-include-stop? context)
         (if forward? :open-closed :open-closed-back)
         (if forward? :open :open-back))
       key stop]
      [(if forward? :greater-than :less-than-back) key])))

(defn range-page
  "Read a custom DBI page and return [pairs position]. The position holds
  the last physical key and, for a list, its last physical item."
  [kv raw dbi n kr kt vt position]
  (when-not (pos-int? n)
    (raise "Custom range page size must be a positive integer"
           {:error :range/invalid-page-size}))
  (let [opts     (i/dbi-opts raw dbi)
        dupsort? (contains? (set (:flags opts)) :dupsort)]
    (with-snapshot kv raw
      (fn [current-rtx]
        (let [[kr]               (physical-range kv opts :key-type kt kr)
              [kind start stop]  kr
              context            (l/range-table kind start stop)
              [key value]        (when (some? position)
                                   (check-range-position!
                                     position context dupsort?)
                                   position)
              decode             (pair-decoder kv opts kt vt false current-rtx)
              value-type         (if (and (not dupsort?)
                                          (= vt :ignore))
                                   :ignore :raw)
              ;; Items ascend within a key even in a backward key range.
              same-key           (if (and key
                                          dupsort?)
                                   (vec (i/list-range-first-n
                                          raw dbi n [:closed key key] :raw
                                          [:greater-than value] :raw))
                                   [])
              remaining          (- (long n) (count same-key))
              pairs              (if (pos? remaining)
                                   (let [kr (if key
                                              (range-after-key context key)
                                              kr)]
                                     (into same-key
                                           (i/get-first-n raw dbi remaining kr
                                                          :raw value-type
                                                          false)))
                                   same-key)
              next-position      (when (= (count pairs) n)
                                   (let [[k v] (peek pairs)]
                                     (if dupsort? [k v] [k])))]
          [(mapv decode pairs) next-position])))))

(defn- scan-callback
  [kv raw dbi opts op pred kr kt vr vt ignore-key? raw? current-rtx]
  (let [[kr pkt]    (physical-range kv opts :key-type kt kr)
        [vr pvt]    (when vr (physical-range kv opts :value-type vt vr))
        decode      (pair-decoder kv opts kt vt ignore-key? current-rtx)
        decode-pair (delay (pair-decoder kv opts kt vt false current-rtx))
        mode        (case op
                      (:get-some :range-filter :list-range-filter)     :filter
                      (:range-filter-count :list-range-filter-count)   :count
                      (:visit :visit-list-range :visit-list-key-range) :visit
                      :keep)
        first?      (#{:get-some :range-some :list-range-some} op)
        count       (volatile! 0)
        f
        (fn [entry]
          ;; Copy before a raw callback or payload lookup can reuse buffers.
          (let [pair   (raw-pair entry)
                result (if raw? (pred entry) (apply pred (@decode-pair pair)))]
            (case mode
              :filter (when result [(decode pair)])
              :count  (do (when result (vswap! count #(inc (long %)))) nil)
              :visit  result
              (when (if first? result (some? result)) [result]))))
        result
        (cond
          (= mode :visit)
          (if vr
            (i/visit-list-range raw dbi f kr pkt vr pvt true)
            (i/visit raw dbi f kr pkt :raw true))
          vr
          ((if first? i/list-range-some i/list-range-keep)
           raw dbi f kr pkt vr pvt true)
          :else
          ((if first? i/range-some i/range-keep)
           raw dbi f kr pkt :raw true))]
    (case mode
      :count @count
      :visit nil
      (if first? (first result) (mapv first result)))))

(defn- read-range-seq
  [kv raw dbi args opts]
  (let [[kr kt vt ignore? seq-opts]
        (defaults args [nil :data :data false nil])
        [kr pkt] (physical-range kv opts :key-type kt kr)

        kt       (field-type opts :key-type kt)
        vt       (if (= vt :ignore) :ignore (field-type opts :value-type vt))
        key-type (when (and (:key-type opts)
                            (not ignore?))
                   (custom/resolve-type kv kt))
        val-type (when (and (:value-type opts)
                            (not= vt :ignore))
                   (custom/resolve-type kv vt))]
    ;; Decode in the iterator's own snapshot, including deferred batches.
    (i/range-seq
      raw dbi kr pkt :raw false
      (assoc seq-opts :datalevin.scan/map-kv
             (fn [entry rtx]
               (let [[k v] (raw-pair entry)
                     v     (cond (= vt :ignore) nil
                                 val-type       (cv/read-value-at kv val-type
                                                                  v rtx)
                                 :else          (b/read-buffer
                                                  (ByteBuffer/wrap ^bytes v)
                                                  vt))]
                 (if ignore? v
                     [(if key-type
                        (cv/read-value-at kv key-type k rtx)
                        (b/read-buffer
                          (ByteBuffer/wrap ^bytes k)
                          kt))
                      v])))))))

(defn- read-get-value
  [kv raw dbi args opts current-rtx]
  (let [[key kt vt ignore?] (defaults args [nil :data :data true])
        kt                  (field-type opts :key-type kt)]
    (if-let [name (:key-type opts)]
      (do
        (when (and ignore?
                   (= vt :ignore))
          (raise "Cannot ignore both key and value" {}))
        (let [decode       (decode-field kv opts :value-type vt current-rtx)
              current-type (custom/operation-type
                             kv (custom/resolve-type-at kv name (current-rtx)))
              prefix       (cv/order-prefix (current-type) key (:key-size opts))
              ;; Matching and decoding must follow the order callback's
              ;; writer, without evaluating its prepared prefix again.
              rtx          (current-rtx)]
          (when-let [match (cv/find-value-at kv (index raw dbi :key nil)
                                             (current-type) key rtx prefix)]
            ;; Matching already copied the associated index bytes and
            ;; reconstructed the stored key in this snapshot.
            (let [value (decode (:associated match))]
              (if ignore? value [(:value match) value])))))
      (let [decode (pair-decoder kv opts kt vt ignore? current-rtx)
            ref    (cv/encode-order kt key)]
        (when-let [pair (i/get-value raw dbi ref :raw :raw false)]
          (decode pair))))))

(defn- read-range
  [kv raw dbi op args opts current-rtx]
  (let [[n args]           (if (= op :get-first-n)
                             [(first args) (subvec args 1)]
                             [nil args])
        [kr kt vt ignore?] (defaults args [nil :data :data false])
        [kr pkt]           (physical-range kv opts :key-type kt kr)
        decode             (pair-decoder kv opts kt vt ignore? current-rtx)]
    (case op
      :get-first (some-> (i/get-first raw dbi kr pkt :raw false) decode)
      :get-first-n (mapv decode (i/get-first-n raw dbi n kr pkt :raw false))
      (mapv decode (i/get-range raw dbi kr pkt :raw false)))))

(defn- read-range-count
  [kv raw dbi op args opts]
  (let [[kr kt]  (defaults args [nil :data])
        [kr pkt] (physical-range kv opts :key-type kt kr)]
    ((case op :key-range-count i/key-range-count
           :range-count i/range-count
           :list-range-count i/list-range-count
           i/key-range-list-count)
     raw dbi kr pkt)))

(defn- read-key-range
  [kv raw dbi args opts current-rtx]
  (let [[kr kt]  (defaults args [nil :data])
        [kr pkt] (physical-range kv opts :key-type kt kr)
        decode   (decode-field kv opts :key-type kt current-rtx)]
    (mapv decode (i/key-range raw dbi kr pkt))))

(defn- read-get-rank
  [kv raw dbi args opts]
  (let [[key kt] (defaults args [nil :data])
        kt       (field-type opts :key-type kt)]
    (when-let [ref (key-ref kv raw dbi opts key kt)]
      (i/get-rank raw dbi ref :raw))))

(defn- read-by-rank
  [kv raw dbi op args opts current-rtx]
  (let [[n kt vt ignore?] (defaults args [nil :data :data true])
        decode            (pair-decoder kv opts kt vt ignore? current-rtx)]
    (if (= op :sample-kv)
      (mapv decode (i/sample-kv raw dbi n :raw :raw false))
      (some-> (i/get-by-rank raw dbi n :raw :raw false) decode))))

(defn- read-list
  [kv raw dbi op args opts current-rtx]
  (let [[visitor args] (if (= op :visit-list)
                         [(first args) (subvec args 1)]
                         [nil args])
        [key value kt vt raw?]
        (if (#{:in-list? :near-list} op)
          (defaults args [nil nil :data :data true])
          (let [[key kt vt raw?] (defaults args [nil :data :data true])]
            [key nil kt vt raw?]))
        kt             (field-type opts :key-type kt)
        vt             (field-type opts :value-type vt)
        ref            (key-ref kv raw dbi opts key kt)]
    (case op
      :list-count (if ref (i/list-count raw dbi ref :raw) 0)
      :get-list (if ref (mapv (decode-field kv opts :value-type vt current-rtx)
                              (i/get-list raw dbi ref :raw :raw))
                    [])
      :in-list? (boolean
                  (when ref
                    (if-let [name (:value-type opts)]
                      (cv/find-value kv (index raw dbi :item ref)
                                     (custom/resolve-type kv name) value)
                      (i/in-list? raw dbi ref value :raw vt))))
      :near-list
      (when ref
        (let [[vr pvt] (physical-range kv opts :value-type vt
                                       [:at-least value])]
          (when-let [[_ v] (i/list-range-first raw dbi [:closed ref ref]
                                               :raw vr pvt)]
            (if (:value-type opts)
              (ByteBuffer/wrap
                ^bytes (i/get-value raw c/custom-values
                                    (cv/reference-id v) :id :raw))
              (ByteBuffer/wrap ^bytes v)))))
      :visit-list
      (when ref
        (i/visit-list raw dbi
                      (if raw? visitor
                          (let [decode (decode-field kv opts :value-type vt
                                                     current-rtx)]
                            (fn [v] (visitor (decode v)))))
                      ref :raw :raw raw?)))))

(defn- read-list-range
  [kv raw dbi op args opts current-rtx]
  (let [[n args] (if (= op :list-range-first-n)
                   [(first args) (subvec args 1)]
                   [nil args])
        [kr kt vr vt]
        args
        [kr pkt] (physical-range kv opts :key-type kt kr)
        [vr pvt] (physical-range kv opts :value-type vt vr)
        decode   (pair-decoder kv opts kt vt false current-rtx)
        physical (fn [[k v]] [(if (= pkt :raw) k (cv/encode-order pkt k))
                              (if (= pvt :raw) v (cv/encode-order pvt v))])]
    (case op
      :list-range-first (some-> (i/list-range-first raw dbi kr pkt vr pvt)
                                physical decode)
      :list-range-first-n (mapv (comp decode physical)
                                (i/list-range-first-n raw dbi n kr pkt vr pvt))
      (mapv (comp decode physical) (i/list-range raw dbi kr pkt vr pvt)))))

(defn- read-filter-scan
  [kv raw dbi op args opts current-rtx]
  (let [[pred kr kt vt & tail] (defaults args [nil nil :data :data])
        [ignore? raw?]         (if (#{:get-some :range-filter} op)
                                 (defaults tail [false true])
                                 [false (first (defaults tail [true]))])]
    (scan-callback
      kv raw dbi opts op pred kr kt nil vt ignore? raw? current-rtx)))

(defn- read-list-filter-scan
  [kv raw dbi op args opts current-rtx]
  (let [[pred kr kt vr vt raw?]
        (if (= op :visit-list-key-range)
          (let [[pred kr kt vt raw?] (defaults args
                                               [nil nil :data :data true])]
            [pred kr kt [:all] vt raw?])
          (defaults args [nil nil :data nil :data true]))]
    (scan-callback kv raw dbi opts op pred kr kt vr vt false raw? current-rtx)))

(defn- read-visit
  [kv raw dbi op args opts current-rtx]
  (let [[indices args]
        (if (#{:visit-key-sample :visit-list-sample} op)
          [(first args) (subvec args 1)]
          [nil args])
        [visitor kr kt vt raw?]
        (if (= op :visit-list-sample)
          (defaults args [nil nil :data :data true])
          (let [[visitor kr kt raw?] (defaults args [nil nil :data true])]
            [visitor kr kt :ignore raw?]))
        [kr pkt] (physical-range kv opts :key-type kt kr)
        decode   (pair-decoder kv opts kt vt false current-rtx)
        dk       (decode-field kv opts :key-type kt current-rtx)
        f        (if raw? visitor
                     (if (= op :visit-list-sample)
                       #(apply visitor (decode (raw-pair %)))
                       (if (= op :visit-key-range)
                         #(visitor (dk (b/read-buffer % :raw)))
                         #(visitor (dk (b/read-buffer (l/k %) :raw)) nil))))]
    (case op
      :visit-key-range (i/visit-key-range raw dbi f kr pkt true)
      :visit-key-sample (i/visit-key-sample raw dbi indices f kr pkt true)
      (i/visit-list-sample raw dbi indices f kr pkt :raw true))))

(defn read-operation [kv raw op dbi args]
  (let [opts (i/dbi-opts raw dbi)]
    (if (= op :range-seq)
      (read-range-seq kv raw dbi args opts)
      (with-snapshot kv raw
        (fn [current-rtx]
          (case op
            :get-value
            (read-get-value kv raw dbi args opts current-rtx)

            (:get-range :get-first :get-first-n)
            (read-range kv raw dbi op args opts current-rtx)

            (:range-count :key-range-count :key-range-list-count
                          :list-range-count)
            (read-range-count kv raw dbi op args opts)

            :key-range
            (read-key-range kv raw dbi args opts current-rtx)

            :get-rank
            (read-get-rank kv raw dbi args opts)

            (:get-by-rank :sample-kv)
            (read-by-rank kv raw dbi op args opts current-rtx)

            (:get-list :list-count :in-list? :near-list :visit-list)
            (read-list kv raw dbi op args opts current-rtx)

            (:list-range :list-range-first :list-range-first-n)
            (read-list-range kv raw dbi op args opts current-rtx)

            (:get-some :range-filter :range-keep :range-some
                       :range-filter-count :visit)
            (read-filter-scan kv raw dbi op args opts current-rtx)

            (:list-range-filter :list-range-filter-count :list-range-keep
                                :list-range-some :visit-list-range
                                :visit-list-key-range)
            (read-list-filter-scan kv raw dbi op args opts current-rtx)

            (:visit-key-range :visit-key-sample :visit-list-sample)
            (read-visit kv raw dbi op args opts current-rtx)

            (raise "Unsupported custom KV read" {:operation op})))))))
