;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.storage.scan
  "Datom conversion, indexed tuple scans, and ordered parallel scan chunks."
  (:require
   [datalevin.binding.cpp :as cpp]
   [datalevin.binding.cpp.iter :as cpp-iter]
   [datalevin.binding.cpp.list-seek :as seek]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.custom-datalog :as cd]
   [datalevin.custom-value :as cv]
   [datalevin.datom :as d]
   [datalevin.index :as idx
    :refer [datom->indexable index->ktype index->vtype gt->datom retrieved->v]]
   [datalevin.interface :as i
    :refer [visit-list-sample visit-list-key-range near-list get-list]]
   [datalevin.lmdb :as lmdb]
   [datalevin.query.parallel :as parallel]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.snapshot :as snapshot]
   [datalevin.relation :as r]
   [datalevin.scan :as scan :refer [visit-list*]]
   [datalevin.storage.schema :as schema]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.util List Comparator Collection Map Arrays Iterator]
   [datalevin.utl BufOps QueryKey QueryKey$KeyMap TupleSort]
   [java.util.concurrent ExecutionException]
   [java.nio ByteBuffer]
   [java.nio.charset StandardCharsets]
   [java.lang AutoCloseable]
   [java.lang.reflect Array]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongObjectHashMap]
   [datalevin.bits Indexable Retrieved]
   [datalevin.cpp ColumnBuild$Writer Cursor EavProjection
    EavProjection$DoubleCell
    EavProjection$EntityCell EavStringCache]))

(defn retrieved->attr [attrs ^Retrieved r] (attrs (.-a r)))

(defn kv->datom
  [lmdb attrs ^long k ^Retrieved v]
  (let [g (.-g v)]
    (if (= g c/normal)
      (d/datom k (attrs (.-a v)) (retrieved->v lmdb v))
      (gt->datom lmdb g))))

(defn retrieved->datom
  [lmdb attrs [k v :as kv]]
  (when kv
    (if (integer? k)
      (let [r ^Retrieved v]
        (if (.-g r)
          (kv->datom lmdb attrs k r)
          (d/datom (.-e r) (attrs (.-a r)) k)))
      (kv->datom lmdb attrs v k))))

(defn vpred
  [v]
  (cond
    (string? v)  (fn [x] (if (string? x) (.equals ^String v x) false))
    (integer? v) (fn [x] (if (integer? x) (= (long v) (long x)) false))
    (keyword? v) (fn [x] (.equals ^Object v x))
    (nil? v)     (fn [x] (nil? x))
    :else        (fn [x] (QueryKey/equiv v x))))

(defn value-filter
  "Send a value comparison as data so remote scans need no serialized closure."
  [v]
  [::value= v])

(defn- datom-filter
  [pred]
  (if (and (vector? pred)
           (= ::value= (first pred)))
    (let [matches? (vpred (second pred))]
      (fn [^datalevin.datom.Datom d] (when (matches? (.-v d)) d)))
    pred))

(defn datom-pred->kv-pred
  [lmdb attrs index pred]
  (let [pred (datom-filter pred)]
    (fn [kv]
      (let [k (b/read-buffer (lmdb/k kv) (index->ktype index))
            v (b/read-buffer (lmdb/v kv) (index->vtype index))]
        (pred (retrieved->datom lmdb attrs [k v]))))))

(defn content-scan?
  "Serialized generic keys cannot bound byte-content equality: map/set order
  and host collection representations may differ between equal values."
  [value-type value]
  (and (= value-type :data)
       (QueryKey/containsBytes value)))

(defn content-entities
  "Match a generic byte-containing value within one attribute's AVE range.
  The caller supplies predicate or join-key equality as appropriate."
  [lmdb aid value equal?]
  (i/list-range-keep
    lmdb c/ave
    (fn [retrieved eid]
      (when (equal? value (retrieved->v lmdb retrieved)) eid))
    [:closed (b/indexable nil aid c/v0 :data c/g0)
     (b/indexable nil aid c/vmax :data c/gmax)]
    :avg [:all] :id false))

(defn content-present?
  "Match within an entity/attribute EAV range, including unindexed values."
  [lmdb aid eid value equal?]
  (boolean
    (i/list-range-some
      lmdb c/eav
      (fn [_ retrieved] (equal? value (retrieved->v lmdb retrieved)))
      [:closed eid eid] :id
      [:closed (b/indexable nil aid c/v0 :data c/g0)
       (b/indexable nil aid c/vmax :data c/gmax)] :avg false)))

(defn- giant-value-equal? [a b] (QueryKey/equiv a b))

(defn scan-giant-av
  "Apply a list-range reader to complete-value matches across giant IDs.
  The low key must use c/g0 as its giant ID.
  Decode both cursor fields before the payload lookup can reuse native buffers."
  ([lmdb scan-fn low] (scan-giant-av lmdb scan-fn low nil))
  ([lmdb scan-fn ^Indexable low eid]
   (let [v (.-v low)]
     (scan-fn lmdb c/ave
              (fn [r e]
                (when (giant-value-equal? v (retrieved->v lmdb r)) e))
              [:closed low
               (Indexable. nil (.-a low) v (.-f low) (.-b low) c/gmax)]
              :avg (if (some? eid) [:closed eid eid] [:all]) :id false))))

(defn- giant-av-match? [lmdb key eid]
  (boolean (scan-giant-av lmdb i/list-range-some key eid)))

(defn av-entities [lmdb schema a v]
  (let [props (schema a)
        vt    (idx/storage-type lmdb props)]
    (if (map? vt)
      (cd/exact-entities lmdb (:db/aid props) vt v)
      (let [key (datom->indexable lmdb schema (d/datom c/e0 a v) false)]
        (if (b/giant? key)
          (scan-giant-av lmdb i/list-range-keep key)
          (get-list lmdb c/ave key :avg :id))))))

(defn ave-key-range
  "Encode an attribute/value interval shared by AVE keys and EAV duplicates.
  Callers must reserve encoding scratch and admit any custom codec first."
  [aid vt val-range]
  (let [[[cl lv] [ch hv]] val-range
        op                (cond
                            (and (identical? cl :closed)
                                 (identical? ch :closed)) :closed
                            (identical? ch :closed)       :open-closed
                            (identical? cl :closed)       :closed-open
                            :else                         :open)]
    (if (map? vt)
      [:closed
       (b/indexable nil aid lv vt (if (= cl :closed) cv/min-id cv/max-id))
       (b/indexable nil aid hv vt (if (= ch :closed) cv/max-id cv/min-id))]
      [op (b/indexable nil aid lv vt
                      (if (and (= cl ch :closed)
                               (= lv hv)) c/g0 c/gmax))
       (b/indexable nil aid hv vt c/gmax)])))

(defn- ranked-visitor
  "Apply sorted ranks to the entries that passed full-value equality."
  [^longs ranks work]
  (let [position (long-array 2)
        n        (alength ranks)]
    (fn [entry]
      (let [rank (aget position 0)
            i    (aget position 1)]
        (aset-long position 0 (inc rank))
        (when (== rank (aget ranks i))
          (aset-long position 1 (inc i))
          (let [result (work entry)]
            (if (== (inc i) n) :datalevin/terminate-visit result)))))))

(defn- visit-matching-point
  "Giant prefixes and custom order keys can include other values. Count only
  full matches toward a rank, before any additional query predicate."
  [lmdb k-range value ^longs ranks work]
  (when (or (nil? ranks) (pos? (alength ranks)))
    (let [emit (if ranks (ranked-visitor ranks work) work)]
      (visit-list-key-range
        lmdb c/ave
        (fn [entry]
          (let [entry (cd/copy-kv entry)
                v     (idx/avg-buffer->v lmdb (lmdb/k entry))]
            (when (giant-value-equal? value v) (emit entry))))
        k-range :avg :id))))

(defn- point-range?
  [[[cl lv] [ch hv]]]
  (and (identical? cl :closed)
       (identical? ch :closed)
       (= lv hv)))

(defn- checked-point? [vt interval bounds]
  (and (point-range? interval)
       (or (map? vt) (b/giant? (second bounds)))))

(defn- range-population
  ^long [lmdb vt interval bounds]
  (if (checked-point? vt interval bounds)
    (let [n (volatile! 0)]
      (visit-matching-point lmdb bounds (second (first interval)) nil
                            (fn [_] (vswap! n #(inc (long %)))))
      (long @n))
    (i/key-range-list-count lmdb c/ave bounds :avg)))

(defn- rank-offset
  "Native list ranks include the start key even for an open lower bound.
  Skip its entire posting for both sampling and parallel split points."
  ^long [lmdb [op lo] charge!]
  (if (#{:open :open-closed} op)
    (do (when charge! (charge!))
        (long (i/list-count lmdb c/ave lo :avg)))
    0))

(defn- visit-ranked-ranges
  "Partition sorted global ranks across the concatenated AVE spans.
  Count with the scan's actual endpoints, including full-value checks.
  Never mutate the caller's ranks, which can be shared between samples."
  [lmdb aid vt ranges draw charge! visit!]
  (let [sizes
        (mapv (fn [interval]
                (parallel/check!)
                (when charge! (charge!))
                (range-population lmdb vt interval
                                  (ave-key-range aid vt interval)))
              ranges)
        population   (reduce + 0 sizes)
        ^longs ranks (draw population)
        n            (alength ranks)]
    (loop [i      0
           offset 0
           start  0]
      (when (and (< start n)
                 (< i (count sizes)))
        (let [end  (+ offset (long (sizes i)))
              stop (long (loop [j start]
                           (if (and (< j n)
                                    (< (aget ranks j) end))
                             (recur (inc j))
                             j)))]
          (when (< start stop)
            (let [interval (nth ranges i)
                  bounds   (ave-key-range aid vt interval)
                  skip     (rank-offset lmdb bounds charge!)
                  local    (long-array (- stop start))]
              (dotimes [j (alength local)]
                (aset-long local j (+ skip (- (aget ranks (+ start j))
                                             offset))))
              (visit! interval bounds local)))
          (recur (inc i) end stop))))
    {:population population :drawn n}))

(defn measure-spans?
  "Planner counts include both endpoints. Open or multiple spans need
  exact counts to draw ranks from the rows the scan actually visits."
  [ranges]
  (boolean (or (next ranges)
               (some #(= :open (first %)) (first ranges)))))

(defn- visit-ave-interval
  [lmdb vt interval bounds ranks work]
  (if (checked-point? vt interval bounds)
    (visit-matching-point lmdb bounds (second (first interval)) ranks work)
    (let [visit (if (map? vt) (comp work cd/copy-kv) work)]
      (if ranks
        (visit-list-sample lmdb c/ave ranks visit bounds :avg :id)
        (visit-list-key-range lmdb c/ave visit bounds :avg :id)))))

(defn sample-ave-ranges
  "Return the population used for the draw and its pre-predicate size."
  [lmdb aid vt ranges population limit charge! work]
  (let [draw  (fn [^long n]
                (u/reservoir-sampling n (min n (long limit))))
        read! (fn [interval bounds ranks]
                (visit-ave-interval lmdb vt interval bounds ranks work))]
    (if (measure-spans? ranges)
      (visit-ranked-ranges lmdb aid vt ranges draw charge! read!)
      (let [^longs ranks (draw population)
            interval     (first ranges)]
        (when (and interval
                   (pos? (alength ranks)))
          (read! interval (ave-key-range aid vt interval) ranks))
        {:population population :drawn (alength ranks)}))))

(defn ave-tuples-scan*
  [lmdb aid vt val-ranges sample-indices work]
  (if (and sample-indices
           (measure-spans? val-ranges))
    (:drawn
      (visit-ranked-ranges
        lmdb aid vt val-ranges (constantly sample-indices) nil
        (fn [interval bounds ranks]
          (visit-ave-interval lmdb vt interval bounds ranks work))))
    (doseq [interval val-ranges]
      (visit-ave-interval lmdb vt interval (ave-key-range aid vt interval)
                          sample-indices work))))

(defn- possible-string-match?
  "Only reject inline strings. A giant key may omit the matching suffix."
  [^ByteBuffer key ^objects literals]
  (let [end (- (.limit key) 2)]
    (or (not= c/normal (b/avg->giant-id key))
        (not= c/type-string (.get key 4))
        (loop [i 0]
          (and (< i (alength literals))
               (or (BufOps/contains key 5 end (aget literals i))
                   (recur (inc i))))))))

(defn ave-tuple-visitor
  "Return a visitor that adds one tuple per AVE entry to out. Read the entity
  first: decoding a giant value or running a predicate can reuse cursor
  buffers."
  [lmdb ^Collection out vpred get-v?]
  (cond
    (::qpred/literals (meta vpred))
    (let [literals (::qpred/literals (meta vpred))]
      (fn [kv]
        (let [key (lmdb/k kv)]
          (when (possible-string-match? key literals)
            (let [e (.getLong ^ByteBuffer (lmdb/v kv) 0)
                  v (idx/avg-buffer->v lmdb key)]
              (when (vpred v)
                (.add out (object-array (if get-v? [e v] [e])))))))))

    (and vpred
         get-v?)
    (fn [kv]
      (let [e (.getLong ^ByteBuffer (lmdb/v kv) 0)
            v (idx/avg-buffer->v lmdb (lmdb/k kv))]
        (when (vpred v)
          (.add out (object-array [e v])))))

    vpred
    (fn [kv]
      (let [e (.getLong ^ByteBuffer (lmdb/v kv) 0)
            v (idx/avg-buffer->v lmdb (lmdb/k kv))]
        (when (vpred v)
          (.add out (object-array [e])))))

    get-v?
    (fn [kv]
      (let [e (.getLong ^ByteBuffer (lmdb/v kv) 0)
            v (idx/avg-buffer->v lmdb (lmdb/k kv))]
        (.add out (object-array [e v]))))

    :else
    (fn [kv]
      (.add out (object-array [(.getLong ^ByteBuffer (lmdb/v kv) 0)])))))

(defn ave-tuples-scan-need-v
  [lmdb ^Collection out aid vt val-ranges sample-indices]
  (let [visit (ave-tuple-visitor lmdb out nil true)]
    (if (and (= vt :db.type/string)
             (nil? sample-indices))
      (doseq [interval val-ranges]
        (let [bounds (ave-key-range aid vt interval)
              key    ^Indexable (second bounds)]
          (if (and (point-range? interval)
                   (string? (.-v key))
                   (not (b/giant? key)))
            ;; Decode the stored representation once for the whole posting.
            ;; An unpaired surrogate need not round-trip through UTF-8.
            (let [v (String. ^bytes (.-b key) StandardCharsets/UTF_8)]
              (i/visit-list
                lmdb c/ave
                (fn [^ByteBuffer row]
                  (let [tuple (object-array 2)]
                    (aset tuple 0 (Long/valueOf (.getLong row 0)))
                    (aset tuple 1 v)
                    (.add out tuple)))
                key :avg :id true))
            (visit-ave-interval lmdb vt interval bounds nil visit))))
      (ave-tuples-scan* lmdb aid vt val-ranges sample-indices visit))))

(defn- posting-string
  [lmdb rtx ^ByteBuffer key]
  (let [id (b/avg->giant-id key)]
    (if (= id c/normal)
      (b/avg->inline-value (.duplicate key))
      (let [giants (i/get-dbi lmdb c/giants false)]
        (lmdb/put-read-key giants rtx id :id)
        (if-let [buffer (lmdb/get-kv giants rtx)]
          (d/datom-v (idx/decode-giant-datom (b/get-bytes buffer)))
          (raise "Missing giant string" {:giant-id id}))))))

(defn string-posting-scan
  "Check each distinct string once. Both cursors and giant reads must see
  the same transaction. Seek the original encoded key, including its giant ID."
  [lmdb ^Collection out aid pred get-v?]
  (let [bounds (ave-key-range aid :db.type/string
                              [[:closed c/v0] [:closed c/vmax]])]
    (scan/scan lmdb c/ave
      (let [post-cur (lmdb/get-cursor dbi rtx)]
        (try
          (with-open [^AutoCloseable keys
                      (.iterator ^Iterable
                                 (lmdb/iterate-key dbi rtx cur bounds :avg))
                      ^AutoCloseable postings (lmdb/val-iterator
                                                (lmdb/iterate-list-val-full
                                                  dbi rtx post-cur))]
            (while (.hasNext ^Iterator keys)
              (let [^ByteBuffer key (lmdb/k (.next ^Iterator keys))
                    ;; Giant reads can reuse the transaction's decode buffer.
                    giant-key       (when (not= c/normal (b/avg->giant-id key))
                                      (b/get-bytes (.duplicate key)))
                    value           (posting-string lmdb rtx key)]
                (when (pred value)
                  (visit-list* postings
                    (fn [^ByteBuffer row]
                      (let [e (.getLong row 0)]
                        (.add out (object-array (if get-v? [e value] [e])))))
                    (or giant-key (b/get-bytes (.duplicate key))) :raw :id
                               true)))))
          (finally
            (if (lmdb/read-only? rtx)
              (lmdb/return-cursor dbi post-cur)
              (lmdb/close-cursor dbi post-cur)))))
      (raise "Failed to scan string postings" e {:aid aid}))))

(defn- controlled-key! [policy key scan!]
  (if-let [with-key! (:with-key! policy)]
    (with-key! key (fn [key-policy]
                     (when-not (:empty? key-policy)
                       (scan! (merge policy key-policy)))))
    (scan! policy)))

(defn ave-tuples-scan-controlled
  "Read an attribute or selected ranks with explicit row admission and a
  bounded raw-value visitor. The visitor must complete synchronously before
  the cursor advances. No native tuple or result caches are populated."
  [lmdb ^Collection out aid get-v? {:keys [check! key value-first?] :as policy}]
  (check!)
  (let [failure (volatile! nil)]
    (try
      (controlled-key! policy key
        (fn [{:keys [index-range admit-row! visit-value! sample-indices
                     sample-ranges]}]
          (let [[key-range key-type] (or index-range
                                          [[:closed-open (int aid)
                                            (unchecked-inc-int (int aid))]
                                           :int])
                visit
                (fn [kv]
                  (try
                    (check!)
                    (let [eid (.getLong ^ByteBuffer (lmdb/v kv) 0)]
                      (if get-v?
                        (visit-value!
                          (lmdb/k kv) eid
                          (fn [value]
                            (check!) (admit-row!)
                            (.add out (object-array
                                        (if value-first? [value eid]
                                            [eid value])))))
                        (do (admit-row!) (.add out (object-array [eid])))))
                    (catch Throwable e (vreset! failure e) (throw e))))]
            (cond
              sample-ranges
              (let [{:keys [type ranges population limit charge!]}
                    sample-ranges]
                (sample-ave-ranges lmdb aid type ranges population limit
                                   charge! visit))
              sample-indices
              (visit-list-sample lmdb c/ave sample-indices visit
                                 key-range key-type :id)
              :else
              (visit-list-key-range lmdb c/ave visit key-range key-type :id)))))
      ;; The ordinary storage visitor adds native context to failures. Preserve
      ;; the original controlled admission/cancellation error after that scan
      ;; has unwound its cursor and transaction leases.
      (catch Throwable e (throw (or @failure e)))))
  (check!))

(defn ave-value-tuples-scan-controlled
  "Read indexed candidates once for each distinct value key. The policy owns
  bound construction and logical matching; the shared driver owns cursors."
  [lmdb out aid ^List values {:keys [check!] :as policy}]
  (dotimes [i (.size values)]
    (check!)
    (ave-tuples-scan-controlled lmdb out aid true
                               (assoc policy :key (.get values i) :value-first?
                                      true)))
  (check!))

(defn eav-tuples-scan-controlled
  "Read a fixed attribute for distinct entity keys through the ordinary list
  range visitor. Match every fact, including many-valued wildcard witnesses;
  never decode an ignored value or invoke a value codec to construct bounds."
  [lmdb ^Collection out aid ^List entities get-v? {:keys [check!] :as policy}]
  (check!)
  (let [failure         (volatile! nil)
        attribute-range [:closed-open (int aid) (unchecked-inc-int (int aid))]]
    (try
      (dotimes [i (.size entities)]
        (check!)
        (let [key (.get entities i)
              eid (aget ^objects key 0)]
          (controlled-key! policy (or (:key policy) key)
            (fn [{:keys [index-range admit-row! visit-value!]}]
              (let [[value-range value-type] (or index-range
                                                 [attribute-range :int])]
                (i/visit-list-range
                  lmdb c/eav
                  (fn [kv]
                    (try
                      (check!)
                      (if get-v?
                        (visit-value! (lmdb/v kv) eid
                                      (fn [value]
                                        (check!) (admit-row!)
                                        (.add out
                                              (object-array
                                                (if (:value-first? policy)
                                                  [value eid] [eid value])))))
                        (do (admit-row!) (.add out (object-array [eid]))))
                      (catch Throwable e (vreset! failure e) (throw e))))
                  [:closed eid eid] :id value-range value-type))))))
      (catch Throwable e (throw (or @failure e)))))
  (check!))

(defn eav-attribute-tuples-scan-controlled
  "Enumerate entity keys for an unindexed attribute, then use the shared
  controlled EAV visitor. Entity keys and payloads are borrowed synchronously;
  no unbounded entity collection or ignored payload decoding is needed."
  [lmdb out aid get-v? {:keys [check!] :as policy}]
  (check!)
  (let [failure (volatile! nil)]
    (try
      (i/visit-key-range lmdb c/eav
        (fn [^ByteBuffer key]
          (try
            (check!)
            (eav-tuples-scan-controlled lmdb out aid
              [(object-array [(.getLong key 0)])] get-v? policy)
            (catch Throwable e (vreset! failure e) (throw e))))
        [:all] :id true)
      (catch Throwable e (throw (or @failure e)))))
  (check!))

(defn ave-tuples-scan-need-v-vpred
  [lmdb ^Collection out vpred aid vt val-ranges sample-indices]
  (ave-tuples-scan* lmdb aid vt val-ranges sample-indices
                    (ave-tuple-visitor lmdb out vpred true)))

(defn ave-tuples-scan-no-v
  [lmdb ^Collection out aid vt val-ranges sample-indices]
  (ave-tuples-scan* lmdb aid vt val-ranges sample-indices
                    (ave-tuple-visitor lmdb out nil false)))

(defn ave-tuples-scan-no-v-vpred
  [lmdb ^Collection out vpred aid vt val-ranges sample-indices]
  (ave-tuples-scan* lmdb aid vt val-ranges sample-indices
                    (ave-tuple-visitor lmdb out vpred false)))

(defn sort-tuples-by-eid
  "Sort a private list of tuples that may be shared by query plans."
  [^List tuples ^long eid-idx]
  (doto (FastList. ^Collection tuples)
    (TupleSort/sortByLong (int eid-idx))))

(defn sort-tuples-by-val
  [^List tuples ^long v-idx vt]
  (if (or (identical? vt :db.type/ref)
          (identical? vt :db.type/long))
    (sort-tuples-by-eid tuples v-idx)
    (doto (FastList. ^Collection tuples)
      (.sort (reify Comparator
               (compare [_ a b]
                 (d/compare-with-type (aget ^objects a v-idx)
                                      (aget ^objects b v-idx))))))))

(defn sorted-distinct-tuple-values
  ^long [^List tuples ^long value-idx]
  (let [n (.size tuples)]
    (if (zero? n)
      0
      (loop [i          (long 1)
             last-value (aget ^objects (.get tuples 0) value-idx)
             total      (long 1)]
        (if (== i n)
          total
          (let [value (aget ^objects (.get tuples (int i)) value-idx)]
            (if (== 0 (long (d/compare-with-type value last-value)))
              (recur (u/long-inc i) last-value total)
              (recur (u/long-inc i) value (u/long-inc total)))))))))

(def ^:private ^:const parallel-scan-target-chunk-size 4000)

(defn eav-filter-presence-chunk
  [lmdb ^List in eid-idx aid]
  (let [out      (FastList. (.size in))
        dbi-name c/eav]
    (scan/scan lmdb dbi-name
      (cpp/filter-list-id-int-prefix! rtx cur in eid-idx aid out)
      (raise "Fail to filter EAV attribute presence: " e
               {:eid-idx eid-idx :aid aid}))))

(declare val-eq-scan-e-bound* val-eq-filter-e*)

(defn ave-filter-bound-id-chunk
  [lmdb ^List in value-idx aid value-type bound-id]
  (let [out      (FastList. (.size in))
        dbi-name c/ave]
    (scan/scan lmdb dbi-name
      (if (or (map? value-type)
              (some #(content-scan? value-type (aget ^objects % value-idx)) in))
        (do
          (doseq [^objects tuple in]
            (val-eq-scan-e-bound* lmdb rtx cur out tuple aid
                                  (aget tuple value-idx) value-type bound-id))
          out)
        (cpp/filter-list-avg-bound-id!
          rtx cur in value-idx aid value-type bound-id out lmdb
          giant-av-match?))
      (raise "Fail to filter AVE by bound entity: " e
               {:value-idx value-idx :aid aid :bound-id bound-id}))))

(defn ave-filter-tuple-id-chunk
  [lmdb ^List in value-idx entity-idx aid value-type]
  (let [out      (FastList. (.size in))
        dbi-name c/ave]
    (scan/scan lmdb dbi-name
      (if (or (map? value-type)
              (some #(content-scan? value-type (aget ^objects % value-idx)) in))
        (do
          (doseq [^objects tuple in]
            (val-eq-filter-e* lmdb rtx cur out tuple aid
                              (aget tuple value-idx) value-type
                              (aget tuple entity-idx)))
          out)
        (cpp/filter-list-avg-tuple-id!
          rtx cur in value-idx entity-idx aid value-type out lmdb
          giant-av-match?))
      (raise "Fail to filter AVE by tuple entity: " e
               {:value-idx value-idx :entity-idx entity-idx :aid aid}))))

(defn parallel-scan-participant-capacity
  ^long [^long n ^long cpu-count ^long pool-slots]
  (parallel/participant-capacity n cpu-count pool-slots
                                 parallel-scan-target-chunk-size))

(defn parallel-scan-participant-count
  ^long [^long n]
  (parallel/participant-count n parallel-scan-target-chunk-size))

(defn ordered-parallel-list-chunks
  [^List in ^long requested-participants f]
  (let [n            (.size in)
        participants (long (max 1 (min requested-participants (max 1 n))))]
    (if (== 1 participants)
      (f in)
      (let [chunks (mapv (fn [^long i]
                           (let [start (quot (* i n) participants)
                                 end   (quot (* (inc i) n) participants)]
                             (.subList in (int start) (int end))))
                         (range participants))
            out    (FastList. n)]
        (snapshot/run-chunks! chunks f #(.addAll out ^Collection %))
        out))))

(defn- avg-bytes
  ^bytes [x]
  (let [bf (ByteBuffer/allocate c/+max-key-size+)]
    (b/put-buffer bf x :avg)
    (.flip bf)
    (b/get-bytes bf)))

(defn- range-op
  [start? stop?]
  (if start?
    (if stop? :closed :closed-open)
    (if stop? :open-closed :open)))

(defn- ave-range-chunks
  "Split an AVE key range into raw key ranges at keys found by list rank, so
  each chunk visits about the same number of entries. A key keeps its whole
  entity list in one chunk. The chunks cover the range exactly and in index
  order, so their concatenated scans equal the serial scan."
  [lmdb [op lo hi :as k-range] ^long total ^long chunks]
  (let [splits (FastList.)]
    (when (< 1 chunks)
      (let [skip (rank-offset lmdb k-range nil)
            rank (fn [^long j] (+ skip (quot (* total j) chunks)))]
        (visit-list-sample
          lmdb c/ave (long-array (map rank (range 1 chunks)))
          (fn [kv]
            (let [^bytes k (b/get-bytes (.duplicate ^ByteBuffer (lmdb/k kv)))]
              (when-not (and (pos? (.size splits))
                             (Arrays/equals ^bytes (.getLast splits) k))
                (.add splits k))))
          k-range :avg :id true)))
    (let [bounds (doto (FastList.)
                   (.add (avg-bytes lo))
                   (.addAll splits)
                   (.add (avg-bytes hi)))
          n      (dec (.size bounds))
          start? (or (identical? op :closed)
                     (identical? op :closed-open))
          stop?  (or (identical? op :closed)
                     (identical? op :open-closed))]
      (mapv (fn [^long j]
              [(range-op (or (pos? j) start?)
                         (and (== j (dec n)) stop?))
               (.get bounds j) (.get bounds (inc j))])
            (range n)))))

(defn- read-build-range
  "Borrow a cursor view for a disjoint AVE slice. Reject the whole build
  if any value is not inline or the observed range size changes."
  [lmdb ^ColumnBuild$Writer writer column double? [bounds start end]]
  (scan/scan lmdb c/ave
    (with-open [^AutoCloseable it
                (.iterator ^Iterable
                  (lmdb/iterate-list-key-range-val-full
                    dbi rtx cur bounds :raw))]
      (let [^Iterator iter it
            kv   (when (instance? datalevin.lmdb.IBorrowedKVIterator iter)
                   (lmdb/current-kv iter))
            slot (int column)
            stop (long end)]
        (loop [i (long start)]
          (timeout/check-every! i (parallel/check!))
          (if (.hasNext iter)
            (when (< i stop)
              (let [pair (or kv (.next iter))
                    eid  (.getLong ^ByteBuffer (lmdb/v pair) 0)
                    buf  ^ByteBuffer (lmdb/k pair)]
                (cond
                  double?
                  (when (b/inline-double? buf)
                    (.putDouble writer slot eid (b/avg->double buf))
                    (recur (inc i)))
                  (b/inline-long? buf)
                  (do (if (== 1 slot)
                        (.putKey writer (int i) eid (.getLong buf 5))
                        (.putLong writer slot eid (.getLong buf 5)))
                      (recur (inc i))))))
            (== i stop)))))
    (throw e)))

(defn- build-ranges [lmdb spec ^long n ^long workers]
  (let [bounds (ave-key-range (:db/aid spec) (:db/valueType spec)
                              [[:closed c/v0] [:closed c/vmax]])
        ranges (ave-range-chunks lmdb bounds n (min n workers))
        sizes  (if (= 1 (count ranges))
                 [n]
                 (mapv #(i/key-range-list-count lmdb c/ave % :raw) ranges))
        starts (reductions + 0 sizes)]
    (when (= n (last starts))
      (mapv vector ranges starts (next starts)))))

(defn numeric-build
  "Read the key first, then fill payload vectors by entity ID. A scalar
  attribute has one value per entity, so each payload row has one writer.
  Finish all workers for one attribute before reading the next."
  [lmdb snapshot specs types sizes workers]
  (let [writer (ColumnBuild$Writer. types (first sizes))
        read!  (fn [^long i]
                 (let [spec    (specs i)
                       double? (= :db.type/double (:db/valueType spec))
                       scan!   #(read-build-range
                                  lmdb writer (inc i) double? %)]
                   (when-let [ranges (build-ranges lmdb spec (sizes i) workers)]
                     (if (next ranges)
                       (every? true?
                               (parallel/map-read lmdb snapshot scan! ranges))
                       (scan! (first ranges))))))]
    (parallel/check!)
    (when (read! 0)
      (.index writer parallel/check!)
      (when (every? read! (range 1 (count specs)))
        (parallel/check!)
        (.finish writer)))))

(def ^:dynamic *ave-scan-participants*
  "Optional test function of the live range size. Only the number of
  chunks changes. Rank calculations always use the real population."
  nil)

(defn ave-tuples-parallel
  "Scan large AVE value ranges in rank-split key chunks on the common pool.
  Pass each chunk's tuples to emit in index order, as soon as the chunks
  before it have been passed, and return true. Return nil when the scan
  should stay serial: custom value types and point ranges need whole-value
  checks, an opaque predicate cannot be copied for each worker, and small
  ranges do not repay the split."
  [lmdb aid vt val-ranges vpred get-v? emit]
  (when (and (not (map? vt))
             (qpred/forkable-predicate? vpred)
             (not-any? point-range? val-ranges))
    (let [k-ranges     (mapv #(ave-key-range aid vt %) val-ranges)
          totals       (mapv #(long (i/key-range-list-count
                                      lmdb c/ave % :avg))
                             k-ranges)
          total        (long (reduce + 0 totals))
          participants (if *ave-scan-participants*
                         (min total (long (*ave-scan-participants* total)))
                         (parallel-scan-participant-count total))]
      (when (< 1 participants)
        (let [^List chunks
              (into []
                    (mapcat
                      (fn [k-range ^long n]
                        (ave-range-chunks
                          lmdb k-range n
                          (max 1 (Math/round (/ (* (double n) participants)
                                                total)))))
                      k-ranges totals))
              scan-chunk
              (fn [k-range]
                (let [out (FastList.)]
                  (visit-list-key-range
                    lmdb c/ave
                    (ave-tuple-visitor
                      lmdb out (qpred/fork-predicate vpred) get-v?)
                    k-range :raw :id true)
                  out))]
          (try
            (snapshot/run-chunks! chunks scan-chunk emit)
            true
            (catch ExecutionException e
              (throw (or (.getCause e) e)))))))))

(defn group-counts
  [aids]
  (sequence (comp (partition-by identity) (map count)) aids))

(defn group-starts
  [counts]
  (int-array (->> counts (reductions +) butlast (into [0]))))

(defn bounded-attribute-cardinality
  "Count an attribute's distinct AVE keys, stopping at limit + 1. This bounds
  the cost of rejecting a high-cardinality grouping during physical planning."
  ^long [lmdb schema attr limit]
  (let [seen  (long-array 1)
        limit (long limit)]
    (i/visit-key-range
      lmdb c/ave
      (fn [_]
        (let [n (inc (aget seen 0))]
          (aset seen 0 n)
          (when (> n limit) :datalevin/terminate-visit)))
      [:closed
       (datom->indexable lmdb schema (d/datom c/e0 attr nil) false)
       (datom->indexable lmdb schema (d/datom c/emax attr nil) true)]
      :avg true)
    (aget seen 0)))

(defn legacy-fanout
  "Estimate fanout when the attribute has no stored distinct count.
  A posting of length d is d times as likely to be sampled as a singleton.
  The mean inverse posting length estimates distinct keys divided by rows."
  ^double [lmdb schema attr ^long rows]
  (let [limit c/legacy-fanout-limit
        seen  (bounded-attribute-cardinality lmdb schema attr limit)]
    (cond
      (zero? seen)    1.0
      (<= seen limit) (/ (double rows) seen)
      :else
      (let [keys  (FastList. (int limit))
            ;; This prior is shared across queries, independent of their seeds.
            ranks (binding [u/*reservoir-sampling-seed* (:db/aid (schema attr))]
                    (u/reservoir-sampling rows limit))]
        (visit-list-sample
          lmdb c/ave ranks
          (fn [kv]
            (.add keys (b/get-bytes (.duplicate ^ByteBuffer (lmdb/k kv)))))
          [:closed
           (datom->indexable lmdb schema (d/datom c/e0 attr nil) false)
           (datom->indexable lmdb schema (d/datom c/emax attr nil) true)]
          :avg :id true)
        (loop [i   0
               sum 0.0]
          (if (< i (.size keys))
            (let [n (long (i/list-count lmdb c/ave (.get keys i) :raw))]
              (recur (inc i) (+ sum (/ 1.0 n))))
            (min (/ (double rows) seen) (/ (double i) sum))))))))

(defn bounded-ea-count
  "Count just the EAV duplicates for one attribute of one entity. Stop at
  cap without decoding values or fetching giant datoms."
  [lmdb schema e attr cap]
  (let [seen (long-array 1)
        cap  (long cap)
        key  (d/datom e attr nil)]
    (i/visit-list-range
      lmdb c/eav
      (fn [_]
        (let [n (inc (aget seen 0))]
          (aset seen 0 n)
          (timeout/check-every! n (parallel/check!))
          (when (= n cap) :datalevin/terminate-visit)))
      [:closed e e] :id
      [:closed (datom->indexable lmdb schema key false)
       (datom->indexable lmdb schema key true)] :avg true)
    (aget seen 0)))

(def ^:dynamic *project-entity-rows?*
  "Use native EAV projection when the binding and uncompressed DBI support it."
  true)

(def ^:dynamic *selective-materialization?*
  "Choose native EAV materialization once per fused scan. The default :auto
  compares requested fields with the anchor population's estimated row width.
  Bind true/false to force selective/full materialization for diagnostics.
  The datalevin.eav.selective-materialization JVM property accepts auto, true,
  or false. Direct folds without an estimate conservatively use full mode."
  (case (System/getProperty "datalevin.eav.selective-materialization" "auto")
    "auto" :auto
    "true" true
    "false" false
    (throw (IllegalArgumentException.
             (clojure.core/str
               "datalevin.eav.selective-materialization must be auto, true, "
               "or false")))))

(def ^:dynamic *cache-string-values?*
  "Reuse short decoded strings within one projected entity scan. Bind false
  for diagnostic comparisons; caches never survive a scan or read snapshot."
  true)

(defn- first-short-string?
  [lmdb key-range]
  (let [short? (volatile! false)]
    (i/visit-key-range lmdb c/ave
      (fn [^ByteBuffer key]
        (let [n (.limit key)]
          (vreset! short? (and (<= 7 n EavStringCache/MAX_KEY_BYTES)
                               (= c/type-string (.get key 4))
                               (= c/false-value (.get key (dec n))))))
        :datalevin/terminate-visit)
      key-range :avg true)
    @short?))

(defn string-value-cache-capacity
  "Compute advisory dictionary capacity from distinct AVE keys and the first
  encoded key's width. The caller can memoize this metadata by attribute."
  [lmdb schema attr]
  (let [key-range
        [:closed
         (datom->indexable lmdb schema (d/datom c/e0 attr nil) false)
         (datom->indexable lmdb schema (d/datom c/emax attr nil) true)]
        cardinality (long (i/key-range-count lmdb c/ave key-range :avg))]
    (if (and (<= 1 cardinality EavStringCache/MAX_ENTRIES)
             (first-short-string? lmdb key-range))
      cardinality 0)))

(defn string-value-cache-plan
  "Choose bounded string dictionaries. capacity-for supplies attribute-cached
  metadata; runtime misses always retain the ordinary decoder."
  [schema attributes capacity-for]
  (when *cache-string-values?*
    (let [capacities
          (int-array
            (map (fn [attr]
                   (if (= :db.type/string (get-in schema [attr :db/valueType]))
                     (capacity-for attr)
                     0))
                 attributes))]
      (when (some pos? capacities)
        {:capacities capacities
         :summary {:max-entries EavStringCache/MAX_ENTRIES
                   :max-key-bytes EavStringCache/MAX_KEY_BYTES
                   :attributes (into {} (keep (fn [[attr capacity]]
                                                (when (pos? (long capacity))
                                                  [attr capacity])))
                                     (map vector attributes capacities))}}))))

(defn- sampled-entity-widths
  [lmdb schema anchor population-size]
  (when (pos? (long population-size))
    (let [n          (min 8 (long population-size))
          last-index (dec (long population-size))
          denominator
          (max 1 (dec n))
          step       (quot last-index denominator)
          remainder  (rem last-index denominator)
          ;; Divide before multiplying so offsets stay within the long range.
          indices    (long-array
                       (map (fn [^long i]
                              (+ (* i step) (quot (* i remainder) denominator)))
                            (range n)))
          entities   (volatile! [])]
      ;; Spread the bounded sample across the anchor population: early entity
      ;; ids can have a different shape (including co-located entity types).
      (i/visit-list-sample lmdb c/ave indices
        (fn [entry]
          (vswap! entities conj (.getLong ^ByteBuffer (lmdb/v entry) 0)))
        [:closed
         (datom->indexable lmdb schema (d/datom c/e0 anchor nil) false)
         (datom->indexable lmdb schema (d/datom c/emax anchor nil) true)]
        :avg :id true)
      (mapv #(long (i/list-count lmdb c/eav % :id)) @entities))))

(defn- sparse-projection?
  [^long requested ^long width]
  (and (<= 12 width)
       (< (* 2 requested) width)))

(defn entity-materialization-plan
  "Estimate row width from at most eight entities carrying the anchor attribute.
  Count EAV duplicates, including cardinality-many values, without materializing
  whole rows. The smallest observed width conservatively estimates the
  population rather than treating unrelated schema attributes as one row type.
  This is advisory costing only; it never changes row eligibility or results."
  [lmdb schema anchor requested population-size]
  (let [dbi        (i/get-dbi lmdb c/eav false)
        native?    (and *project-entity-rows?*
                        (nil? (cpp-iter/dbi-key-codec dbi))
                        (nil? (cpp-iter/dbi-value-codec dbi)))
        auto?      (= :auto *selective-materialization?*)
        widths     (when (and native?
                              auto?
                              (EavProjection/selectiveAvailable))
                     (sampled-entity-widths lmdb schema anchor population-size))
        width      (when (seq widths) (reduce min widths))
        ;; End-to-end controls admit 12-value rows, while smaller wide-string
        ;; rows can regress despite cheaper JNI arguments. Keep dense rows full.
        selective? (if auto?
                     (and width
                          (sparse-projection? requested width))
                     (true? *selective-materialization?*))
        mode       (cond
                     (not native?) :ordinary
                     (and selective?
                          (EavProjection/selectiveAvailable)) :selective
                     (EavProjection/available false) :full
                     :else :ordinary)]
    {:mode mode :requested-attributes requested
     :estimated-row-values width :sampled-entities (count widths)
     :decision (if auto? :estimated :override)}))

(defn- put-entity! [^objects row ^EavProjection projection]
  (let [cell (aget row 0)]
    (if (instance? EavProjection$EntityCell cell)
      (set! (.-value ^EavProjection$EntityCell cell) (.entity projection))
      (aset row 0 (Long/valueOf (.entity projection))))))

(defn- fold-projected-uncached-rows
  [^EavProjection projection lmdb ^ints columns ^objects row consume! check!
   entity-value?]
  (let [n (alength columns)]
    (loop [visited (long 0)]
      (timeout/check-every! visited (check!))
      (let [status (.advance projection)]
        (if (neg? status)
          (do (check!) true)
          (do
            (when (pos? status)
              (when entity-value? (put-entity! row projection))
              (dotimes [i n]
                (aset row (aget columns i)
                      (idx/avg-buffer->v lmdb (.value projection i))))
              (consume! row))
            (recur (inc visited))))))))

(defn- fold-projected-specialized-rows
  [^EavProjection projection lmdb ^ints columns ^objects row consume! check!
   entity-value? ^objects decoders ^ints active]
  (let [n (alength columns)]
    (loop [visited (long 0)]
      (if (zero? (aget active 0))
        (fold-projected-uncached-rows projection lmdb columns row consume!
                                      check! entity-value?)
        (do
          (timeout/check-every! visited (check!))
          (let [status (.advance projection)]
            (if (neg? status)
              (do (check!) true)
              (do
                (when (pos? status)
                  (when entity-value? (put-entity! row projection))
                  (dotimes [i n]
                    (let [value   (.value projection i)
                          decoder (aget decoders i)]
                      (aset row (aget columns i)
                            (cond
                              (instance? EavProjection$DoubleCell decoder)
                              (if (b/inline-double? value)
                                (do (set! (.-value ^EavProjection$DoubleCell
                                                   decoder)
                                          (b/avg->double value))
                                    decoder)
                                (idx/avg-buffer->v lmdb value))
                              decoder
                              (let [^EavStringCache cache decoder]
                                (or (.lookup cache value)
                                    (let [v (idx/avg-buffer->v lmdb value)]
                                      (if (.isEnabled cache)
                                        (.remember cache v)
                                        (do
                                          (aset decoders i nil)
                                          (aset active 0 (dec (aget active 0)))
                                          v)))))
                              :else (idx/avg-buffer->v lmdb value)))))
                  (consume! row))
                (recur (inc visited))))))))))

(defn- fold-projected-entity-rows
  [^EavProjection projection lmdb ^ints columns ^objects row consume! check!
   entity-value? ^ints string-cache-capacities]
  (with-open [projection projection]
    (let [n        (alength columns)
          decoders (object-array n)
          active   (int-array 1)]
      (dotimes [i n]
        (let [cell     (aget row (aget columns i))
              capacity (if (and *cache-string-values?*
                                string-cache-capacities)
                         (aget string-cache-capacities i)
                         (int 0))
              decoder
              (cond
                (instance? EavProjection$DoubleCell cell) cell
                (pos? capacity)
                (EavStringCache. capacity c/type-string c/false-value))]
          (when decoder
            (aset decoders i decoder)
            (aset active 0 (inc (aget active 0))))))
      (fold-projected-specialized-rows projection lmdb columns row consume!
                                       check! entity-value? decoders active))))

(defn- fold-unprojected-entity-rows
  [dbi rtx cur lmdb ^ints aids ^ints columns ^objects row consume! check!
   entity-value?
   entity-range]
  (let [n     (alength aids)
        low   (aget aids 0)
        high  (aget aids (dec n))
        slots (int-array (inc (- high low)))]
    (Arrays/fill slots (int -1))
    (dotimes [i n] (aset-int slots (- (aget aids i) low) (aget columns i)))
    (with-open [^AutoCloseable iterator
                (.iterator ^Iterable
                  (lmdb/iterate-list-key-range-val-full
                    dbi rtx cur
                    (if-let [[start end] entity-range]
                      (if end [:closed-open start end] [:at-least start])
                      [:all]) :id))]
      (let [^Iterator iterator iterator
            borrowed
            (when (instance? datalevin.lmdb.IBorrowedKVIterator iterator)
              (lmdb/current-kv iterator))]
        (loop [entity       (long -1)
               seen         (long 0)
               previous-aid (long -1)
               visited      (long 0)]
          (if (.hasNext iterator)
            (let [entry  (or borrowed (.next iterator))
                  eid    (.getLong ^ByteBuffer (lmdb/k entry) 0)
                  same?  (== entity eid)
                  _      (timeout/check-every! visited (check!))
                  _
                  (when (and (not same?)
                             (== seen n))
                    (when entity-value? (aset row 0 (Long/valueOf entity)))
                    (consume! row))
                  ^ByteBuffer value
                  (lmdb/v entry)
                  aid    (.getInt value 0)
                  column (if (and (<= low aid)
                                  (<= aid high))
                           (aget slots (- aid low)) (int -1))
                  read?  (and (not (neg? column))
                              (or (not same?) (not= aid previous-aid)))
                  seen   (if same? seen 0)]
              (when read? (aset row column (idx/avg-buffer->v lmdb value)))
              (recur eid (if read? (inc seen) seen) aid (inc visited)))
            (do
              (when (== seen n)
                (when entity-value? (aset row 0 (Long/valueOf entity)))
                (consume! row))
              (check!)
              true)))))))

(defn fold-entity-rows
  "Stream required cardinality-one attributes in entity order into a borrowed
  scratch row. `consume!` must not retain the row. Unrequested attributes are
  never decoded; incomplete entities are skipped. The caller supplies sorted
  attribute ids, their output columns, a row with entity in column zero, and
  an invocation-local cancellation check. Return true on completion, or nil
  before delivering any rows if the optional schema revision has changed.
  Set entity-value? false only when the consumer does not read column zero.
  An EntityCell in slot zero borrows the projected entity ID unboxed.
  A compiled consumer can initialize a column with a borrowed DoubleCell.
  Projection mutates the cell only for inline doubles. Other values and
  ordinary scans use boxed cells, which the consumer must handle.
  Optional entity-range is [inclusive-start exclusive-end], with nil end
  meaning unbounded. Every entity belongs to exactly one adjacent range."
  ([lmdb aids columns row consume! check!]
   (fold-entity-rows lmdb aids columns row consume! check! nil))
  ([lmdb aids columns row consume! check! revision]
   (fold-entity-rows lmdb aids columns row consume! check! revision true))
  ([lmdb aids columns row consume! check! revision entity-value?]
   (fold-entity-rows lmdb aids columns row consume! check! revision
                     entity-value? nil))
  ([lmdb ^ints aids ^ints columns ^objects row consume! check! revision
    entity-value?
    string-cache-capacities]
   (fold-entity-rows lmdb aids columns row consume! check! revision
                     entity-value?
                     string-cache-capacities nil))
  ([lmdb ^ints aids ^ints columns ^objects row consume! check! revision
    entity-value?
    string-cache-capacities entity-range]
   (check!)
   (scan/scan lmdb c/eav
     (when (or (nil? revision)
               (= revision (schema/schema-revision-at lmdb rtx)))
       (if (and *project-entity-rows?*
                (EavProjection/available (true? *selective-materialization?*))
                (nil? (cpp-iter/dbi-key-codec dbi))
                (nil? (cpp-iter/dbi-value-codec dbi)))
         (fold-projected-entity-rows (if-let [[start end] entity-range]
                                      (EavProjection.
                                        ^Cursor cur
                                        aids
                                        (true? *selective-materialization?*)
                                        (long start)
                                        (long (or end -1)))
                                      (EavProjection.
                                        ^Cursor cur
                                        aids
                                        (true? *selective-materialization?*)))
                                    lmdb columns row consume! check!
                                     entity-value?
                                    string-cache-capacities)
         (fold-unprojected-entity-rows dbi rtx cur lmdb aids columns row
                                       consume! check! entity-value?
                                       entity-range)))
     (throw e))))

(defn entity-ranges
  "Partition an EAV walk at entity boundaries sampled by datom rank. This
  balances stored work even with sparse IDs and never splits one entity."
  [lmdb participants]
  (let [total      (long (i/entries lmdb c/eav))
        boundaries (volatile! [0])]
    (when (pos? total)
      (i/visit-list-sample lmdb c/eav
        (long-array (map #(+ (* (quot total (long participants)) (long %))
                             (quot (* (rem total (long participants)) (long %))
                                   (long participants)))
                         (range 1 participants)))
        (fn [entry] (vswap! boundaries conj (.getLong ^ByteBuffer (lmdb/k entry)
                                                      0)))
        [:all] :id :raw true))
    (mapv vec (partition 2 1 (conj (vec (distinct @boundaries)) nil)))))

(deftype EavScanDimensions [^int attr-count ^int value-count ^int entity-index])

(defn eav-iterator
  "Sample one entity in a large scalar batch. Its width estimates whether
  selective reads pay off. Closely spaced aids favor ordinary cursor steps.
  Both estimates affect cost only."
  ([dbi rtx cur aids single?]
   (eav-iterator dbi rtx cur aids single? nil 0))
  ([dbi rtx cur ^ints aids single? ^List rows index]
   (let [n     (alength aids)
         width (when (and single?
                          (< 1 n)
                          rows
                          (<= 128 (.size rows)))
                 (let [row (.get rows (quot (.size rows) 2))
                       eid (aget ^objects row (int index))]
                   (cpp/list-count-at rtx cur eid :id)))]
     (cond
       ;; For a few fields the combined cursor seek costs less than
       ;; preparing and filling the projection descriptors.
       (and (<= 4 n)
            width
            *project-entity-rows?*
            (EavProjection/seekAvailable)
            (sparse-projection? n width)
            (>= (- (aget aids (dec n)) (aget aids 0)) (* 2 (dec n)))
            (lmdb/read-only? rtx)
            (nil? (cpp-iter/dbi-key-codec dbi))
            (nil? (cpp-iter/dbi-value-codec dbi)))
       (seek/projected-values cur aids)

       (or (not single?)
           (>= n 16)
           (and width
                (< (long width) 12)))
       (lmdb/val-iterator (lmdb/iterate-list-val-full dbi rtx cur))

       :else (seek/eav-iterator dbi rtx cur (aget aids 0))))))

(defn- read-scalar-attributes
  "Fill the scalar columns after an optional input prefix. A missing
  attribute returns nil, a failed check returns :reject, and a successful
  presence check without projected columns returns :skip."
  [lmdb iter ^EavScanDimensions dimensions ^objects tuple eid ^ints aids
   ^objects preds ^objects fidxs ^booleans skips include-input?]
  (let [na           (.-attr-count dimensions)
        nvs          (.-value-count dimensions)
        base         (long (if include-input? (alength tuple) 0))
        ^objects res (when (pos? nvs)
                       (Array/newInstance Object (int (+ base nvs))))]
    (when (and res
               include-input?)
      (System/arraycopy tuple 0 res 0 base))
    (loop [next? (lmdb/seek-key iter eid :id)
           ai    0
           vi    base]
      (if (and next?
               (< ai na))
        (let [vb ^ByteBuffer (lmdb/next-val iter)
              a  (.getInt vb 0)]
          (cond
            (== ^int a ^int (aget aids ai))
            (let [pred (aget preds ai)
                  fidx (aget fidxs ai)
                  skip (aget skips ai)]
              (if (and skip
                       (nil? pred)
                       (nil? fidx))
                ;; Presence-only attribute: the value is never needed.
                (recur (and (< (inc ai) na)
                            (lmdb/has-next-val iter))
                       (u/long-inc ai) vi)
                (let [v (idx/avg-buffer->v lmdb vb)]
                  (if (and (or (nil? pred) (pred v))
                           (or (nil? fidx)
                               (QueryKey/equiv v (aget tuple (int fidx)))))
                    (if skip
                      (recur (and (< (inc ai) na)
                                  (lmdb/has-next-val iter))
                             (u/long-inc ai) vi)
                      (do (aset res (int vi) v)
                          ;; Stop moving the cursor after the final match.
                          (recur (and (< (inc ai) na)
                                      (lmdb/has-next-val iter))
                                 (u/long-inc ai) (u/long-inc vi))))
                    :reject))))
            (< ^int a ^int (aget aids ai))
            (recur (seek/skip-to-aid iter a (aget aids ai)) ai vi)
            ;; Past a required attribute: it is missing, so stop walking.
            :else nil))
        (when (== ai na)
          (if (zero? nvs) :skip res))))))

(defn prepare-scalar-row
  "Read required scalar fields in aid order without a batch or input
  prefix. Return a fresh array, or nil if the entity lacks a field."
  [schema attrs]
  (let [fields (mapv schema attrs)
        aids   (mapv :db/aid fields)
        n      (count aids)]
    (when (and (pos? n)
               (every? some? aids)
               (apply < aids)
               (not-any? #(= :db.cardinality/many (:db/cardinality %))
                         fields))
      (let [dimensions (EavScanDimensions. n n 0)
            ids        (int-array aids)
            empty-opts (object-array n)
            skips      (boolean-array n)]
        (fn [lmdb eid]
          (scan/scan lmdb c/eav
            (with-open [^AutoCloseable iter (eav-iterator dbi rtx cur ids true)]
              (read-scalar-attributes lmdb iter dimensions nil eid ids
                                      empty-opts empty-opts skips false))
            (raise "Fail to read scalar fields: " e {:eid eid})))))))

(defn filter-projected-reference
  "Read a scalar projection once, decoding its payload only for references
  in the supplied domain. The reference attribute is last in aid order."
  [lmdb ^List input entity-index ^ints aids contains-ref? keep-row? check!]
  (let [entity-index     (int entity-index)
        ^List input      (sort-tuples-by-eid input entity-index)
        n                (.size input)
        out              (FastList.)
        base-width       (alength ^objects (.get input 0))
        payload-size     (dec (alength aids))
        row              (object-array (+ base-width (alength aids)))
        ^objects buffers (object-array
                           (repeatedly payload-size
                             #(ByteBuffer/allocate c/+max-key-size+)))]
    (scan/scan lmdb c/eav
      (with-open [^AutoCloseable iter
                  (eav-iterator dbi rtx cur aids true input entity-index)]
        (dotimes [i n]
          (timeout/check-every! i (check!))
          (let [^objects tuple (.get input i)]
            (loop [more? (lmdb/seek-key iter (aget tuple entity-index) :id)
                   pos   0]
              (when more?
                (let [^ByteBuffer value (lmdb/next-val iter)
                      aid               (.getInt value 0)
                      expected          (aget aids pos)]
                  (cond
                    (< aid expected)
                    (recur (seek/skip-to-aid iter aid expected) pos)
                    (= aid expected)
                    (if (< pos payload-size)
                      (let [^ByteBuffer saved (aget buffers pos)]
                        ;; The iterator reuses its value buffer on advance.
                        (.clear saved)
                        (.put saved value)
                        (.flip saved)
                        (recur (lmdb/has-next-val iter)
                               (unchecked-inc-int pos)))
                      (let [ref (idx/avg-buffer->v lmdb value)]
                        (when (contains-ref? ref)
                          (System/arraycopy tuple 0 row 0 base-width)
                          (dotimes [j payload-size]
                            (aset row (+ base-width j)
                                  (idx/avg-buffer->v lmdb (aget buffers j))))
                          (aset row (+ base-width payload-size) ref)
                          (when (keep-row? row)
                            (.add out (aclone row)))))))))))))
      (throw e))
    out))

(defn read-entity-many-values
  "Read and group one entity's multi-valued attributes. Returns the many-tuples
  result or nil when a required attribute has no matching value."
  [lmdb iter ^EavScanDimensions dimensions ^objects tuple eid ^ints aids
   ^objects preds ^objects fidxs ^booleans skips ^ints gstarts ^ints gcounts]
  (let [na          (.-attr-count dimensions)
        ^objects vs (Array/newInstance Object na)
        fa          (aget aids 0)
        la          (aget aids (dec na))]
    (dotimes [i na] (aset vs i (FastList.)))
    (loop [next? (lmdb/seek-key iter eid :id)
           gi    0
           pa    fa
           in?   false]
      (when next?
        (let [vb ^ByteBuffer (lmdb/next-val iter)
              a  (.getInt vb 0)]
          (cond
            (neg? (Integer/compare a fa))
            (recur (lmdb/has-next-val iter) gi pa false)
            (not (pos? (Integer/compare a la)))
            (let [gi (if (== pa ^int a)
                       gi
                       (if in? (inc gi) gi))
                  s  (aget gstarts gi)]
              (if (== ^int a ^int (aget aids s))
                (let [v (idx/avg-buffer->v lmdb vb)]
                  (dotimes [i (aget gcounts gi)]
                    (let [aj   (+ s i)
                          pred (aget preds aj)
                          fidx (aget fidxs aj)]
                      (when (and (or (nil? pred) (pred v))
                                 (or (nil? fidx)
                                     (QueryKey/equiv
                                       v (aget tuple (int fidx)))))
                        (.add ^FastList (aget vs aj) v))))
                  (recur (lmdb/has-next-val iter) gi (int a) true))
                (recur (lmdb/has-next-val iter) gi pa false)))
            :else :done))))
    (when-not (some #(.isEmpty ^FastList %) vs)
      (r/many-tuples (sequence
                       (comp (map (fn [v s] (when-not s v)))
                          (remove nil?))
                       vs skips)))))

(defn eav-scan-v-single*
  [lmdb iter ^EavScanDimensions dimensions ^Collection out ^objects tuple
   ^LongObjectHashMap seen ^ints aids ^objects preds ^objects fidxs
   ^booleans skips]
  (let [eid (aget tuple (.-entity-index dimensions))
        te  (long eid)
        ts  (when seen (.get seen te))]
    (if ts
      (if (identical? ts :skip)
        (.add out tuple)
        (.add out (r/join-tuples tuple ts)))
      (let [x (read-scalar-attributes lmdb iter dimensions tuple eid aids
                                      preds fidxs skips false)]
        (cond
          (identical? x :reject) nil
          (nil? x) nil
          (identical? x :skip)
          (do (when seen (.put seen te :skip))
              (.add out tuple))
          :else
          (do (when seen (.put seen te x))
              (.add out (r/join-tuples tuple x))))))))

(defn eav-scan-v-multi*
  [lmdb iter ^EavScanDimensions dimensions ^Collection out ^objects tuple
   ^LongObjectHashMap seen ^ints aids ^objects preds ^objects fidxs
   ^booleans skips ^ints gstarts ^ints gcounts]
  (let [eid (aget tuple (.-entity-index dimensions))
        te  (long eid)
        ts  (when seen (.get seen te))]
    (if ts
      (.addAll out (r/prod-tuples (r/single-tuples tuple) ts))
      (let [vst (read-entity-many-values
                  lmdb iter dimensions tuple eid aids preds fidxs skips
                  gstarts gcounts)]
        (when vst
          (when seen (.put seen te vst))
          (.addAll out (r/prod-tuples (r/single-tuples tuple) vst)))))))

(defn visit-ave-postings
  "Visit fixed-width AVE keys using one cursor. Pass each input and matching
  entity to the visitor. Termination stops only the current posting."
  [lmdb ^List inputs input-key index-key check! visitor]
  (scan/scan lmdb c/ave
    (with-open [^AutoCloseable iter
                (lmdb/val-iterator (lmdb/iterate-list-val-full dbi rtx cur))]
      (dotimes [i (.size inputs)]
        (check!)
        (let [input (input-key (.get inputs i))]
          (loop [next? (lmdb/seek-key iter (index-key input) :avg)]
            (when next?
              (check!)
              (let [^ByteBuffer value-buffer
                    (lmdb/next-val iter)
                    result (visitor input (.getLong value-buffer 0))]
                (when-not (identical? result :datalevin/terminate-visit)
                  (recur (lmdb/has-next-val iter)))))))))
    (throw e)))

(defn visit-ave-entities
  "Probe one pinned attribute with the values in the first input column."
  [lmdb aid vt keys check! visitor]
  (visit-ave-postings
    lmdb keys #(aget ^objects % 0) #(b/indexable nil aid % vt c/g0)
    check! visitor))

(defn- append-postings
  [^Collection out tuple ^List entities]
  (dotimes [i (.size entities)]
    (.add out (r/conj-tuple tuple (.get entities i)))))

(defn val-eq-scan-e*
  [lmdb iter ^Collection out tuple ^Map seen aid v vt]
  (if-let [entities (.get seen v)]
    (when-not (identical? entities :no-result)
      (append-postings out tuple entities))
    (let [entities (FastList.)]
      (cond
        (content-scan? vt v)
        (doseq [e (content-entities lmdb aid v #(QueryKey/equals %1 %2))]
          (.add entities e))

        (map? vt)
        (doseq [e (cd/exact-entities lmdb aid vt v)] (.add entities e))

        :else
        (let [key (b/indexable nil aid v vt c/g0)]
          (if (b/giant? key)
            (doseq [e (scan-giant-av lmdb i/list-range-keep key)]
              (.add entities e))
            (visit-list* iter
                         (fn [^ByteBuffer vb] (.add entities (.getLong vb 0)))
                         key :avg vt true))))
      (if (.isEmpty entities)
        (.put seen v :no-result)
        (do (.put seen v entities)
            (append-postings out tuple entities))))))

(defn scan-postings
  "Probe a required sibling posting before expanding the current list.
  Both seeks share the cursor. Only a shared key makes a failed probe
  conclusive for every row with the same expansion key."
  [lmdb input index attr aid vt [guard-aid guard-index]]
  (let [^List rows (sort-tuples-by-val input index vt)
        separate?  (and guard-aid (not= index guard-index))
        n          (.size rows)
        out        (FastList. (* 2 n))
        seen       (QueryKey$KeyMap. n)]
    (scan/scan lmdb c/ave
      (with-open [^AutoCloseable iter
                  (lmdb/val-iterator (lmdb/iterate-list-val-full dbi rtx cur))]
        (dotimes [i n]
          (let [^objects tuple (.get rows i)
                v              (aget tuple index)]
            (if (and guard-aid
                     (or separate? (not (.containsKey seen v)))
                     (not (lmdb/seek-key
                            iter (b/indexable nil guard-aid
                                              (aget tuple guard-index) vt c/g0)
                            :avg)))
              (when-not separate? (.put seen v :no-result))
              (val-eq-scan-e* lmdb iter out tuple seen aid v vt)))))
      (raise "Fail to val-eq-scan-e-list: " e {:v-idx index :attr attr}))
    out))

(defn val-eq-scan-e-bound*
  [lmdb rtx cur ^Collection out tuple aid v vt bound]
  (when (cond
          (content-scan? vt v)
          (content-present? lmdb aid bound v #(QueryKey/equals %1 %2))
          (map? vt) (some #{bound} (cd/exact-entities lmdb aid vt v))
          :else (cpp/list-avg-id? rtx cur aid v vt bound lmdb giant-av-match?))
    (.add out (r/conj-tuple tuple (long bound)))))

(defn val-eq-filter-e*
  [lmdb rtx cur ^Collection out tuple aid v vt old-e]
  (when (cond
          (content-scan? vt v)
          (content-present? lmdb aid old-e v #(QueryKey/equals %1 %2))
          (map? vt) (some #{old-e} (cd/exact-entities lmdb aid vt v))
          :else (cpp/list-avg-id? rtx cur aid v vt old-e lmdb giant-av-match?))
    (.add out tuple)))

(defn single-attrs?
  [schema attrs-v]
  (let [attrs (mapv first attrs-v)]
    (and (apply distinct? attrs)
         (not-any? #(identical? (-> % schema :db/cardinality)
                                :db.cardinality/many)
                   attrs))))

(defn eav-scan-v-list-chunk
  [lmdb ^List in ^EavScanDimensions dimensions attrs-v single? ^ints aids
   ^objects preds ^objects fidxs ^booleans skips cache-eids?
   ^ints gstarts ^ints gcounts]
  (let [eid-idx         (.-entity-index dimensions)
        nt              (.size in)
        out             (FastList. nt)
        ;; Batch input is sorted by entity id, so equal ids are adjacent. A
        ;; one-slot cache replaces the per-batch hash map where caching is
        ;; permitted, avoiding its allocation and hashing.
        last-eid        (when cache-eids? (long-array 1))
        last-val        (when cache-eids? (object-array 1))
        cached?         (when cache-eids? (boolean-array 1))
        ;; A constant or pure index range has the same outcome for every
        ;; occurrence of this entity, including a missing value or rejection.
        reuse-failure?  (when (= 1 (count attrs-v))
                          (let [opts (second (first attrs-v))]
                            (or (:constant-pred? opts)
                                (:range-pred? opts)
                                (:disjoint-range-pred? opts))))
        preds           (qpred/fork-predicates preds)
        dbi-name        c/eav]
    (scan/scan lmdb dbi-name
      (with-open [^AutoCloseable iter
                  (eav-iterator dbi rtx cur aids single? in eid-idx)]
        (if single?
          (dotimes [i nt]
            (let [^objects tuple
                  (.get in i)
                  eid     (aget tuple eid-idx)
                  te      (long eid)
                  hit?    (and cached?
                               (aget ^booleans cached? 0)
                               (== te (aget ^longs last-eid 0)))
                  repeat? (and (not hit?)
                               cached?
                               (< (inc i) nt)
                               (== te (long (aget ^objects
                                                  (.get in (inc i)) eid-idx))))
                  direct? (not (or hit? repeat?))
                  x       (cond
                            hit? (aget ^objects last-val 0)
                            repeat?
                            (let [x (read-scalar-attributes
                                      lmdb iter dimensions tuple eid aids preds
                                      fidxs skips false)]
                              (when (and cached?
                                         (or reuse-failure?
                                             (identical? x :skip)
                                             (and (some? x)
                                                  (not (keyword? x)))))
                                (aset ^longs last-eid 0 te)
                                (aset ^objects last-val 0 x)
                                (aset ^booleans cached? 0 true))
                              x)
                            :else
                            (read-scalar-attributes
                              lmdb iter dimensions tuple eid aids preds fidxs
                              skips true))]
              (cond
                (identical? x :reject) nil
                (nil? x) nil
                (identical? x :skip) (.add out tuple)
                direct? (.add out x)
                :else (.add out (r/join-tuples tuple x)))))
          (dotimes [i nt]
            (let [^objects tuple
                  (.get in i)
                  eid (aget tuple eid-idx)
                  te  (long eid)
                  x   (if (and cached?
                              (aget ^booleans cached? 0)
                              (== te (aget ^longs last-eid 0)))
                       (aget ^objects last-val 0)
                       (let [x (read-entity-many-values
                                 lmdb iter dimensions tuple eid aids preds fidxs
                                 skips gstarts gcounts)]
                         (when (and cached?
                                    (some? x))
                           (aset ^longs last-eid 0 te)
                           (aset ^objects last-val 0 x)
                           (aset ^booleans cached? 0 true))
                         x))]
              (when (some? x)
                (.addAll out (r/prod-tuples (r/single-tuples tuple) x)))))))
      (raise "Fail to eav-scan-v: " e
               {:eid-idx eid-idx :attrs-v attrs-v}))
    out))

(defn ea->avg-buffer
  "Read the first EAV value buffer, optionally using a resolved attribute ID."
  ([schema lmdb e a]
   (ea->avg-buffer lmdb e (:db/aid (schema a))))
  ([lmdb e aid]
   (when aid
     (when-let [^ByteBuffer bf (near-list lmdb c/eav e aid :id :int)]
       (when (= ^int aid (.getInt bf 0))
         bf)))))
