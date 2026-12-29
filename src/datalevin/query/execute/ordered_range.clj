;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.ordered-range
  "Reusable ordered range access and projection for prepared queries."
  (:require
   [datalevin.datom :as datom]
   [datalevin.db :as db]
   [datalevin.inline :as inl]
   [datalevin.parser :as dp]
   [datalevin.pull-api :as pull]
   [datalevin.query.access :as access]
   [datalevin.query.access.ave :as ave]
   [datalevin.query.execute.point-lookup :refer [unsupported]]
   [datalevin.query.execute.result :as result]
   [datalevin.query.optimizer.direct :as direct]
   [datalevin.query.explain :as qe]
   [datalevin.read-encode :as enc]
   [datalevin.storage :as storage]
   [datalevin.timeout :as timeout])
  (:import
   [clojure.lang MapEntry]
   [datalevin.db DB]
   [datalevin.parser BindScalar Constant DefaultSrc FindRel Pattern Predicate
    SrcVar Variable]
   [datalevin.storage Store]
   [java.nio ByteBuffer]
   [java.util List]
   [java.util.concurrent.atomic AtomicReference]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- input-reader
  [indexes term]
  (if (instance? Constant term)
    (constantly (:value term))
    (when-some [idx (get indexes (if (instance? DefaultSrc term)
                                   '$ (:symbol term)))]
      #(nth % idx))))

(defn- range-input-indexes
  [qin]
  (let [source (:variable (first qin))]
    (when (and (instance? SrcVar source)
               (= '$ (:symbol source))
               (every? #(instance? BindScalar %) qin)
               (not-any? #(instance? SrcVar (:variable %)) (rest qin)))
      (into {} (map-indexed #(vector (:symbol (:variable %2)) %1)) qin))))

(defn- range-clauses
  [qwhere indexes order-var]
  (let [patterns (filterv #(instance? Pattern %) qwhere)]
    (when (= (inc (count patterns)) (count qwhere))
      (when-let [pred (some #(when (instance? Predicate %) %) qwhere)]
        (let [parts (mapv #(ave/free-pattern indexes %) patterns)]
          (when (every? some? parts)
            (let [anchor (some #(when (= order-var (:value %)) %) parts)
                  entity (:entity anchor)
                  fields (filterv #(not (identical? anchor %)) parts)]
              (when (and anchor
                         (every? #(= entity (:entity %)) fields)
                         (apply distinct? (map :attr parts)))
                {:anchor anchor :fields fields :predicate pred}))))))))

(defn- range-bound
  [pred indexes order-var direction]
  (when (= 2 (count (:args pred)))
    (let [[lhs rhs]        (:args pred)
          lhs-key?         (and (instance? Variable lhs)
                                (= order-var (:symbol lhs)))
          [key-term bound] (if lhs-key? [lhs rhs] [rhs lhs])
          lower-bound?     (= (= :asc direction) lhs-key?)
          operators        (if lower-bound? {'> true '>= false}
                                            {'< true '<= false})]
      (when (and (instance? Variable key-term)
                 (= order-var (:symbol key-term)))
        (when-some [strict? (get operators (access/static-call-name
                                             indexes pred))]
          (when-let [start (input-reader indexes bound)]
            {:start start :strict? strict?}))))))

(defn- range-projection
  [qfind qorder indexes columns]
  (let [elements (dp/find-elements qfind)
        vars     (into #{} (comp (filter #(instance? Variable %)) (map :symbol))
                       elements)]
    ;; All ordering columns must refer to ordinary projected values.
    (when (and (every? vars (take-nth 2 qorder))
               (every? #(or (instance? Variable %) (dp/pull? %)) elements))
      (let [projection (mapv
                         #(columns (:symbol (if (dp/pull? %) (:variable %) %)))
                         elements)
            pulls      (into []
                             (keep-indexed
                               (fn [idx element]
                                 (when (dp/pull? element)
                                   {:index   idx
                                    :source  (input-reader
                                               indexes (:source element))
                                    :pattern (input-reader
                                               indexes (:pattern element))})))
                             elements)]
        (when (and (every? some? projection)
                   (every? #(and (:source %) (:pattern %)) pulls))
          {:projection projection :pulls pulls})))))

(defn- range-shape
  [{:keys [qin qfind qwhere qorder qlimit qwith qhaving qreturn-map]}]
  (let [[order-var direction] qorder]
    (when (and (symbol? order-var)
               (instance? FindRel qfind)
               (or (symbol? qlimit) (pos-int? qlimit))
               (nil? qwith)
               (empty? qhaving)
               (nil? qreturn-map))
      (when-let [indexes (range-input-indexes qin)]
        (when-let [{:keys [anchor fields predicate]}
                   (range-clauses qwhere indexes order-var)]
          (when-let [bound (range-bound predicate indexes order-var direction)]
            (let [vars (into [(:entity anchor) order-var] (map :value) fields)]
              (when (apply distinct? vars)
                (when-let [output (range-projection qfind qorder indexes
                                                    (zipmap vars (range)))]
                  (merge bound output
                         {:attr      (:attr anchor)
                          :direction direction :vars vars
                          :fields    (mapv :attr fields)}))))))))))

(defn- materialize
  [pulls inputs rows]
  (if (seq rows)
    (reduce
      (fn [rows {:keys [index source pattern]}]
        (let [values (pull/pull-many (source inputs) (pattern inputs)
                                     (mapv #(nth % index) rows))]
          (mapv #(assoc %1 index %2) rows values)))
      rows pulls)
    []))

(defn- encoded-row-writer
  "Encode one find-order tuple from the ordered value, entity id and field
  buffers read by the compiled field reader."
  [^longs slots]
  (let [width (alength slots)]
    (fn [^ByteBuffer out key eid ^objects row]
      (enc/start-tuple! out width)
      (dotimes [i width]
        (let [slot (aget slots i)]
          (cond
            (== slot -1) (enc/write-value! out eid)
            (== slot -2) (enc/write-value! out key)
            :else        (enc/write-avg! out (aget row (int slot)))))))))

(deftype ^:private FieldLayout [attrs-v projection scan reader write-row])

(defn- field-layout
  [schema fields projection encoded?]
  (when (every? #(let [props (schema %)]
                   (and (some? (:db/aid props))
                        (not= :db.cardinality/many (:db/cardinality props))))
                fields)
    (let [ordered (vec (sort-by #(get-in schema [% :db/aid]) fields))
          ;; Field scans retain an ordinal beside [eid key] so the existing
          ;; EAV scan may sort by eid without changing the selected key order.
          indexes (zipmap ordered (range 3 (+ 3 (count ordered))))
          projection
          (mapv (fn [^long index]
                  (if (< index 2) index (indexes (nth fields (- index 2)))))
                projection)]
      (if encoded?
        (when-let [reader (storage/prepare-encoded-field-reader schema ordered)]
          ;; The writer takes entity (-1) and key (-2) from the selected page
          ;; and the other columns from the aid-sorted field buffers.
          (let [slots (long-array
                        (map (fn [^long index]
                               (case index 0 -1 1 -2 (- index 3)))
                             projection))]
            (FieldLayout. nil nil nil reader (encoded-row-writer slots))))
        (let [attrs-v (mapv #(vector % {:skip? false}) ordered)]
          (FieldLayout. attrs-v projection
                        (storage/prepare-eav-scan-v-list schema attrs-v)
                        nil nil))))))

(defn- layout-reader
  [attr fields projection encoded? [order-term direction]]
  (let [cache (AtomicReference.)]
    (fn [schema]
      (let [^MapEntry cached (.get cache)]
        (if (and cached
                 (identical? schema (.key cached)))
          (.val cached)
          (let [props (get schema attr)
                layout
                ;; Reference resolution and custom ordering use the general
                ;; planner's normalization and residual predicates.
                (when (and (or (empty? fields) (:db/unique props))
                           (not= :db.type/ref (:db/valueType props)))
                  (when-let [path (ave/ordered-template schema attr direction
                                                         order-term)]
                    (when-let [fields (field-layout schema fields projection
                                                    encoded?)]
                      [fields path])))]
            (.set cache (MapEntry/create schema layout))
            layout))))))

(defn- select-key-page
  [database path demand accepts? start-value strict?]
  (let [limit    (long (:limit demand))
        ;; A unique key contributes at most one excluded boundary for > or <.
        work     (assoc (access/access-work (min 1024 limit))
                        :max-candidates (access/window-end
                                          (if strict? 1 0) limit))
        cursor   (access/open-access path demand work database)
        selected (FastList.)]
    (try
      (loop []
        (timeout/assert-time-left)
        (let [{:keys [tuples exhausted?]} (access/next-batch cursor)]
          (doseq [^objects tuple tuples
                  :while (< (.size selected) limit)]
            (when (accepts? (datom/compare-with-type (aget tuple 1)
                                                     start-value))
              (.add selected (inl/array (aget tuple 0) (aget tuple 1)
                                        (.size selected)))))
          (cond
            (or exhausted? (>= (.size selected) limit)) selected
            ;; A spent allowance cannot prove a short page. Decline before
            ;; projection or encoding and let the general plan finish.
            (empty? tuples) nil
            :else (recur))))
      (finally (access/close-cursor cursor)))))

(defn- project-key-page
  [database ^FieldLayout layout ^List selected]
  (if (.isEmpty selected)
    #{}
    (let [^List tuples (db/-eav-scan-v-list
                         database selected 0 (.-attrs-v layout) (.-scan layout))
          n            (.size selected)]
      ;; Missing fields make these clauses filters. Let general execution
      ;; handle that case; this access path never refills its limited key page.
      (if (= n (count tuples))
        (let [rows (object-array n)]
          (dotimes [i n]
            (let [^objects tuple (.get tuples i)]
              (aset rows (int (aget tuple 2))
                    (mapv #(aget tuple (int %)) (.-projection layout)))))
          (vec rows))
        unsupported))))

(defn- range-page-reader
  [parsed-q projection accepts?]
  (let [find-vars     (vec (dp/find-vars (:qfind parsed-q)))
        order         (result/prepare-order find-vars (:qorder parsed-q))
        primary-index (.indexOf ^List find-vars (first (:qorder parsed-q)))]
    (fn [database _ path demand start-value _]
      (let [window-end (long (:required-count demand))
            cursor     (access/open-access
                         path demand (access/access-work (min 1024 window-end))
                         database)]
        (try
          (loop [rows #{}]
            (timeout/assert-time-left)
            (let [{:keys [tuples frontier exhausted?]} (access/next-batch
                                                         cursor)
                  rows
                  (reduce
                    (fn [rows ^objects tuple]
                      (if (accepts? (datom/compare-with-type
                                      (aget tuple 1) start-value))
                        (conj rows (mapv #(aget tuple (int %)) projection))
                        rows))
                    rows tuples)
                  selected
                  (when (or exhausted? (<= window-end (count rows)))
                    (order rows (:limit demand) (:offset demand)))]
              (if (or exhausted?
                      (and selected
                           (<= window-end (count rows))
                           (access/frontier-satisfies?
                             path demand frontier
                             {:primary-value (nth (peek selected)
                                                  primary-index)})))
                selected
                (recur rows))))
          (finally (access/close-cursor cursor)))))))

(defn- write-key-page!
  [^ByteBuffer out ^DB database ^FieldLayout layout ^FastList selected]
  (if (.isEmpty selected)
    (enc/start-tuple! out 0)
    (let [reader (.-reader layout)
          eids   (mapv #(aget ^objects % 0) selected)]
      ;; A missing or giant field requires general execution. Do not emit
      ;; even the vector header until the entire page is available.
      (if-let [rows (reader (.-store database) eids)]
        (let [write-row (.-write-row layout)
              n         (.size selected)]
          (enc/start-tuple! out n)
          (dotimes [i n]
            (let [^objects tuple (.get selected i)]
              (write-row out (aget tuple 1) (aget tuple 0) (nth rows i)))))
        unsupported))))

(defn- range-db
  [inputs]
  (let [database (first inputs)]
    (when (and (db/db? database)
               (not (db/pending-tx-cache? database))
               (not-any? db/-searchable? (rest inputs)))
      database)))

(defn- encoded-range-db
  [inputs]
  (when (and (nil? timeout/*deadline*)
             (not qe/*explain*))
    (when-let [^DB database (range-db inputs)]
      (when (instance? Store (.-store database))
        database))))

(defn- bind-range-reader
  [parsed-q {:keys [attr direction start strict? projection pulls fields]}
   encoded?]
  (let [get-db        (if encoded? encoded-range-db range-db)
        ordering      (:qorder parsed-q)
        layout-for    (layout-reader attr fields projection encoded? ordering)
        bind-layout   (fn [database start]
                        (let [schema (db/-schema database)]
                          (when-let [[layout template] (layout-for schema)]
                            (when-let [path (ave/bind-start template schema
                                                            attr start)]
                              [layout path]))))
        check-offset? (and (seq fields)
                           (symbol? (:qoffset parsed-q)))
        accepts?      (if (= :asc direction)
                        (if strict? pos? #(not (neg? (long %))))
                        (if strict? neg? #(not (pos? (long %)))))
        select-page   (fn [database path demand start-value]
                        (select-key-page database path demand accepts?
                                         start-value strict?))
        read-page
        (cond
          encoded?
          (fn [database _ _ demand start-value _]
            (fn [out]
              ;; Check the schema and endpoint on every pinned read.
              (if-let [[layout path] (bind-layout database start-value)]
                (if-let [page (select-page database path demand start-value)]
                  (write-key-page! out database layout page)
                  unsupported)
                unsupported)))

          (seq fields)
          (fn [database layout path demand start-value _]
            (if-let [page (select-page database path demand start-value)]
              (project-key-page database layout page)
              unsupported))

          :else
          (range-page-reader parsed-q projection accepts?))
        read-page
        (if (seq pulls)
          (fn [database layout path demand start-value inputs]
            (let [rows (read-page database layout path demand start-value
                                  inputs)]
              (if (identical? unsupported rows)
                rows
                (materialize pulls inputs rows))))
          read-page)]
    (fn [resolved-q inputs]
      (or (when (or (not check-offset?) (zero? (long (:qoffset resolved-q))))
            (when-some [start-value (start inputs)]
              (when-let [database (get-db inputs)]
                (let [demand (access/top-k-demand
                               ordering (:qoffset resolved-q)
                               (:qlimit resolved-q))]
                  (when-let [[layout path] (bind-layout database start-value)]
                    (read-page database layout path demand start-value
                               inputs))))))
          unsupported))))

(defn- prepare-range-reader [parsed shape encoded?]
  (let [reader
        (fn [resolved]
          (let [choice (assoc shape :limit (:qlimit resolved)
                              :offset (:qoffset resolved)
                              :ordering (:qorder parsed))]
            (when-let [memo (direct/choose resolved :ordered-range choice)]
              (bind-range-reader parsed (merge shape (direct/layout memo))
                                 encoded?))))]
    (if (or (symbol? (:qlimit parsed))
            (symbol? (:qoffset parsed)))
      (fn [resolved inputs]
        (if-let [run (reader resolved)]
          (run resolved inputs)
          unsupported))
      (reader parsed))))

(defn prepared-executor
  "Prepare an ordered AVE scan. A page may be projected after selection when
  the key is unique and there is no offset. Sources and results are supplied
  for each execution."
  [parsed-q]
  (when-let [shape (range-shape parsed-q)]
    (when (or (empty? (:fields shape)) (not (pos-int? (:qoffset parsed-q))))
      (prepare-range-reader parsed-q shape false))))

(defn prepared-encoded-executor
  "Prepare direct transport encoding for ordered field projections. The
  reader returns a writer for the query snapshot or `unsupported`."
  [parsed-q]
  (when (and (nil? (:qtimeout parsed-q))
             (not (pos-int? (:qoffset parsed-q))))
    (when-let [shape (range-shape parsed-q)]
      (when (and (seq (:fields shape))
                 (empty? (:pulls shape)))
        (prepare-range-reader parsed-q shape true)))))

(defn transport-writer
  "If a local range declines, run the general reader inside the transport
  snapshot on each write. Never retain a materialized page across retries."
  [reader resolved inputs]
  (let [write (reader resolved inputs)]
    (if (and (identical? unsupported write)
             (encoded-range-db inputs))
      (constantly unsupported)
      write)))
