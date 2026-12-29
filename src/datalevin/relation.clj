;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.relation
  "Functions for relational algebra"
  (:require
   [clojure.pprint :as pp]
   [datalevin.inline :as inl]
   [datalevin.util :as u :refer [raise]]
   [datalevin.timeout :as timeout])
  (:import
   [datalevin.utl ArrayUtil QueryKey QueryKey$KeySet]
   [java.util AbstractList List]
   [java.io Writer]
   [org.eclipse.collections.impl.list.mutable FastList]))

(definterface ^:private IArrayKey
  (^"[Ljava.lang.Object;" keyArray []))

(deftype ArrayWrapper [^objects a ^int h]
  IArrayKey
  (keyArray [_] a)
  Object
  (hashCode [_] h)
  (equals [_ that]
    (and (instance? IArrayKey that)
         (QueryKey/arrayEquals a (.keyArray ^IArrayKey that)))))

(defn wrap-array [^objects a]
  (ArrayWrapper. a (ArrayUtil/hashObjectArray a)))

(defn wrap-array-with-hash
  [^objects a ^long h]
  (ArrayWrapper. a (int h)))

(defprotocol IArrayLookup
  (reset-lookup [this a]))

(definterface ^:private IHashedArrayLookup
  (^Object resetLookupHash [^"[Ljava.lang.Object;" a ^int h]))

(deftype ArrayLookup [^:unsynchronized-mutable ^objects a
                      ^:unsynchronized-mutable ^int h]
  IArrayKey
  (keyArray [_] a)
  IArrayLookup
  (reset-lookup [this a']
    (set! a a')
    (set! h (ArrayUtil/hashObjectArray ^objects a'))
    this)
  IHashedArrayLookup
  (resetLookupHash [this a' h']
    (set! a a')
    (set! h h')
    this)
  Object
  (hashCode [_] h)
  (equals [_ that]
    (and (instance? IArrayKey that)
         (QueryKey/arrayEquals a (.keyArray ^IArrayKey that)))))

(defn array-lookup
  []
  (ArrayLookup. (object-array 0) 0))

(defn reset-array-lookup!
  [^ArrayLookup lookup ^objects a]
  (reset-lookup lookup a))

(defn reset-array-lookup-with-hash!
  [^ArrayLookup lookup ^objects a ^long h]
  (.resetLookupHash ^IHashedArrayLookup lookup a (int h)))

;; attrs: {?e 0, ?v 1}
;; tuples is a list of objects: [ objects ... ]
(defrecord Relation [attrs tuples])

(defmethod print-method Relation [^Relation r, ^Writer w]
  (binding [*out* w]
    (let [{:keys [attrs tuples]} r]
      (pp/pprint {:attrs attrs :tuples (mapv vec tuples)}))))

(defn relation!
  ([attrs tuples]
   (timeout/assert-time-left)
   (Relation. attrs tuples))
  ([attrs tuples deadline]
   (timeout/assert-time-left deadline)
   (Relation. attrs tuples)))

(defn checked-tuples
  "Borrow a list of rows, checking for cancellation on size and access."
  ^List [^List tuples check!]
  (when tuples
    (proxy [AbstractList] []
      (size [] (check!) (.size tuples))
      (get [i] (check!) (.get tuples (int i))))))

(defn checked-relation
  "Wrap a relation's tuples for a cancellable operation, preserving nil."
  [rel check!]
  (assoc rel :tuples (checked-tuples (:tuples rel) check!)))

(defn ^:no-doc with-unique-key
  "Record that `rel` contains at most one tuple for each value of `vars`."
  [rel vars]
  (vary-meta rel update ::unique-keys (fnil conj #{}) (set vars)))

(defn ^:no-doc unique-on?
  "Return true when relation metadata proves uniqueness on `vars`. A unique
   key also proves uniqueness for every superset of that key."
  [rel vars]
  (boolean
    (when-let [unique-keys (::unique-keys (meta rel))]
      (let [vars (set vars)]
        (some #(every? vars %) unique-keys)))))

(defn ^:no-doc with-unique-keys-from
  "Preserve keys through an operator that emits at most one row per input."
  [rel source]
  (reduce (fn [rel key]
            (if (every? #(and (contains? (:attrs source) %)
                             (contains? (:attrs rel) %)) key)
              (with-unique-key rel key)
              rel))
          rel (::unique-keys (meta source))))

(defn- exact-tuple-layout?
  [rel attrs]
  (and (= (:attrs rel) attrs)
       (let [^List tuples (:tuples rel)]
         (or (nil? tuples)
             (zero? (.size tuples))
             (= (count attrs)
                (alength ^objects (.get tuples 0)))))))

;; Relation algebra

(defn project-into!
  "Copy selected cells into the prefix of an owned or borrowed output row."
  ^objects [^objects tuple ^ints indexes ^objects row]
  (dotimes [i (alength indexes)]
    (aset row i (aget tuple (aget indexes i))))
  row)

(def ^:private objects-class (class (object-array 0)))

(defn project-tuple
  "Project an array or collection into a fresh row in the requested order."
  ^objects [tuple ^ints indexes]
  (let [n   (alength indexes)
        row (object-array n)]
    (if (instance? objects-class tuple)
      (project-into! tuple indexes row)
      (do
        (dotimes [i n]
          (aset row i (nth tuple (aget indexes i))))
        row))))

(defn project-tuples
  "Resolve columns once per nonempty relation. Keep every input witness,
  including duplicates and rows projected to zero columns."
  ^FastList [{:keys [attrs ^List tuples]} vars check!]
  (let [n    (.size tuples)
        rows (FastList. n)]
    (when (pos? n)
      (let [indexes (int-array (map attrs vars))]
        (dotimes [i n]
          (check!)
          (.add rows (project-tuple (.get tuples i) indexes)))))
    rows))

(defn join-tuples
  ([^objects t1 ^objects t2]
   (let [l1  (alength t1)
         l2  (alength t2)
         res (object-array (+ l1 l2))]
     (System/arraycopy t1 0 res 0 l1)
     (System/arraycopy t2 0 res l1 l2)
     res))
  ([^objects t1 ^ints idxs1 ^objects t2 ^ints idxs2]
   (let [l1  (alength idxs1)
         l2  (alength idxs2)
         res (object-array (+ l1 l2))]
     (dotimes [i l1] (aset res i (aget t1 (aget idxs1 i))))
     (dotimes [i l2] (aset res (+ l1 i) (aget t2 (aget idxs2 i))))
     res)))

(defn conj-tuple
  [^objects tuple item]
  (let [len (alength tuple)
        res (object-array (inc len))]
    (System/arraycopy tuple 0 res 0 len)
    (aset res len item)
    res))

(defn same-keys?
  [a b]
  (and (= (count a) (count b))
       (every? #(contains? b %) (keys a))
       (every? #(contains? a %) (keys b))))

(defn- attrs-tuple-length
  ^long [attrs]
  (loop [entries (seq attrs)
         max-idx (long -1)]
    (if entries
      (let [[_ idx] (first entries)
            idx     (long idx)]
        (recur (next entries)
               (if (> idx max-idx) idx max-idx)))
      (unchecked-inc max-idx))))

(defn- attrs-numbered?
  [attrs]
  (loop [entries (seq attrs)]
    (if entries
      (let [[_ idx] (first entries)]
        (and (number? idx)
             (recur (next entries))))
      true)))

(defn- renumber-attrs
  [attrs]
  (persistent!
    (loop [entries (seq attrs)
           idx     0
           acc     (transient {})]
      (if entries
        (let [[sym _] (first entries)]
          (recur (next entries)
                 (unchecked-inc-int idx)
                 (assoc! acc sym idx)))
        acc))))

(defn- append-distinct!
  [^FastList out ^QueryKey$KeySet seen ^List tuples]
  (dotimes [i (.size tuples)]
    (let [tuple (.get tuples i)]
      (when (.add seen (wrap-array tuple))
        (.add out tuple))))
  out)

(defn- append-reordered!
  "Copy tuples into the destination layout, including gaps in sparse layouts.
  When supplied, seen compares the complete destination tuples."
  [^FastList out ^QueryKey$KeySet seen dest-attrs src-attrs ^List tuples]
  (let [n          (count src-attrs)
        ^ints from (int-array n)
        ^ints to   (int-array n)
        width      (attrs-tuple-length dest-attrs)]
    (loop [i       0
           entries (seq src-attrs)]
      (when entries
        (let [[sym idx] (first entries)]
          (aset from i (int idx))
          (aset to i (int (dest-attrs sym)))
          (recur (unchecked-inc i) (next entries)))))
    (dotimes [i (.size tuples)]
      (let [^objects src (.get tuples i)
            tuple        (object-array width)]
        (dotimes [j n]
          (aset tuple (aget to j) (aget src (aget from j))))
        (when (or (nil? seen) (.add seen (wrap-array tuple)))
          (.add out tuple))))
    out))

(defn- sum-rel*
  [attrs-a ^List tuples-a attrs-b ^List tuples-b deadline]
  (let [out (FastList. (+ (.size tuples-a) (.size tuples-b)))]
    (.addAll out tuples-a)
    (append-reordered! out nil attrs-a attrs-b tuples-b)
    (relation! attrs-a out deadline)))

(defn sum-rel
  ([] (relation! {} (FastList.)))
  ([a] a)
  ([a b] (sum-rel a b timeout/*deadline*))
  ([a b deadline]
   (let [{attrs-a :attrs, tuples-a :tuples} a
         {attrs-b :attrs, tuples-b :tuples} b]

     (cond
       (= attrs-a attrs-b)
       (relation! attrs-a (let [size-a (.size ^List tuples-a)
                                size-b (.size ^List tuples-b)]
                            (doto (FastList. (+ size-a size-b))
                              (.addAll tuples-a)
                              (.addAll tuples-b))) deadline)

       (empty? tuples-a) b
       (empty? tuples-b) a

       (not (same-keys? attrs-a attrs-b))
       (raise
         "Can’t sum relations with different attrs: " attrs-a " and " attrs-b
         {:error :query/where})

       (attrs-numbered? attrs-a)
       (sum-rel* attrs-a tuples-a attrs-b tuples-b deadline)

       :else
       (let [number-attrs (renumber-attrs attrs-a)
             size-a       (.size ^List tuples-a)
             size-b       (.size ^List tuples-b)]
         (-> (sum-rel* number-attrs (FastList. (+ size-a size-b))
                       attrs-a tuples-a deadline)
             (sum-rel b deadline)))))))

(defn dedupe-rel
  [rel]
  (let [^List tuples (:tuples rel)]
    (if (or (nil? tuples) (zero? (.size tuples)))
      rel
      (assoc rel :tuples
             (append-distinct! (FastList.) (QueryKey$KeySet. (.size tuples))
                               tuples)))))

(defn project-distinct
  "Physically project `rel` to `vars` and retain one tuple per distinct key.
   Unlike changing `:attrs`, this removes hidden tuple cells before deduping."
  [rel vars]
  (let [attrs        (:attrs rel)
        vars         (vec (distinct vars))
        missing      (into [] (remove #(contains? attrs %)) vars)
        _            (when (seq missing)
                       (raise "Cannot project missing relation attributes"
                              {:missing missing
                               :available (keys attrs)}))
        output-attrs (zipmap vars (range))]
    (if (and (exact-tuple-layout? rel output-attrs)
             (unique-on? rel vars))
      rel
      (let [^List tuples (:tuples rel)
            size         (long (if tuples (.size tuples) 0))
            ^ints idxs   (int-array (map attrs vars))
            width        (alength idxs)
            output       (FastList. (int size))]
        (with-unique-key
          (cond
            (zero? size)
            (relation! output-attrs output)

            (zero? width)
            (do
              (.add output (object-array 0))
              (relation! output-attrs output))

            (unique-on? rel vars)
            (do
              ;; Projection retains a proven key, so it cannot introduce
              ;; duplicate rows even when columns are reordered or dropped.
              (dotimes [i size]
                (.add output (project-tuple (.get tuples i) idxs)))
              (relation! output-attrs output))

            (= 1 width)
            (let [idx  (aget idxs 0)
                  seen (QueryKey$KeySet. (int size))]
              (dotimes [i size]
                (let [value (aget ^objects (.get tuples i) idx)]
                  (when (.add seen value)
                    (.add output (inl/array value)))))
              (relation! output-attrs output))

            :else
            (let [seen    (QueryKey$KeySet. (int size))
                  scratch (object-array width)
                  lookup  (array-lookup)]
              (dotimes [i size]
                (project-into! (.get tuples i) idxs scratch)
                (reset-array-lookup! lookup scratch)
                (when-not (.contains seen lookup)
                  (let [key (aclone scratch)]
                    (.add seen (wrap-array key))
                    (.add output key))))
              (relation! output-attrs output)))
          vars)))))

(defn sum-rel-dedupe
  ([] (relation! {} (FastList.)))
  ([a] a)
  ([a b]
   (let [attrs-a        (:attrs a)
         attrs-b        (:attrs b)
         same-layout?   (= attrs-a attrs-b)
         ^List tuples-a (:tuples a)
         ^List tuples-b (:tuples b)]
     (cond
       (or (nil? tuples-a) (zero? (.size tuples-a))) b
       (or (nil? tuples-b) (zero? (.size tuples-b))) a

       (and (not same-layout?)
            (not (same-keys? attrs-a attrs-b)))
       (raise
         "Can’t sum relations with different attrs: " attrs-a " and " attrs-b
         {:error :query/where})

       (or same-layout? (attrs-numbered? attrs-a))
       (let [size (+ (.size tuples-a) (.size tuples-b))
             out  (FastList. size)
             seen (QueryKey$KeySet. (int size))]
         (append-distinct! out seen tuples-a)
         (if same-layout?
           (append-distinct! out seen tuples-b)
           (append-reordered! out seen attrs-a attrs-b tuples-b))
         (relation! attrs-a out))

       :else
       (dedupe-rel (sum-rel a b))))))

(defn prod-tuples
  ([] (doto (FastList.) (.add (object-array 0))))
  ([tuples] tuples)
  ([^List tuples1 ^List tuples2]
   (let [l1  (.size tuples1)
         l2  (.size tuples2)
         acc (FastList. (* l1 l2))]
     (dotimes [i l1]
       (dotimes [j l2]
         (.add acc (join-tuples (.get tuples1 i) (.get tuples2 j)))))
     acc)))

(defn prod-rel
  ([] (relation! {} (doto (FastList.) (.add (make-array Object 0)))))
  ([rel1] rel1)
  ([rel1 rel2]
   (let [attrs1        (keys (:attrs rel1))
         attrs2        (keys (:attrs rel2))
         idxs1         (int-array (->Eduction (map (:attrs rel1)) attrs1))
         idxs2         (int-array (->Eduction (map (:attrs rel2)) attrs2))
         ^List tuples1 (:tuples rel1)
         ^List tuples2 (:tuples rel2)
         l1            (.size tuples1)
         l2            (.size tuples2)
         acc           (FastList. (* l1 l2))]
     (dotimes [i l1]
       (dotimes [j l2]
         (.add acc (join-tuples (.get tuples1 i) idxs1
                                (.get tuples2 j) idxs2))))
     (let [result (relation! (zipmap (u/concatv attrs1 attrs2) (range)) acc)]
       ;; A disjoint scalar binding adds one column set per row.
       (cond-> result
         (and (= 1 l2)
              (::unique-keys (meta rel1))
              (not-any? (:attrs rel2) attrs1))
         (with-unique-keys-from rel1)

         (and (= 1 l1)
              (::unique-keys (meta rel2))
              (not-any? (:attrs rel1) attrs2))
         (with-unique-keys-from rel2))))))

(defn vertical-tuples [coll] (u/map-fl #(inl/array %) coll))

(defn single-tuples [tuple] (doto (FastList.) (.add tuple)))

(defn many-tuples [values] (transduce (map vertical-tuples) prod-tuples values))

(defn difference
  "Returns r1 - r2. Assumes r1 and r2 have same attrs."
  [r1 r2]
  (let [^List t1 (:tuples r1)
        ^List t2 (:tuples r2)]
    (if (.isEmpty t2)
      r1
      (assoc r1 :tuples (let [l1         (.size t1)
                              l2         (.size t2)
                              s2         (QueryKey$KeySet. l2)
                              lookup     (array-lookup)
                              new-tuples (FastList.)]
                          (dotimes [i l2]
                            (.add s2 (wrap-array (.get t2 i))))
                          (dotimes [i l1]
                            (let [tuple (.get t1 i)]
                              (when-not (.contains s2
                                                   (reset-array-lookup!
                                                     lookup tuple))
                                (.add new-tuples tuple))))
                          new-tuples)))))

(defn difference-with-seen!
  "Returns tuples from r1 not already in seen-set. Mutates seen-set by adding
   new tuples. More efficient than difference for iterative algorithms."
  [r1 ^java.util.Set seen-set]
  (let [^List t1 (:tuples r1)]
    (if (or (nil? t1) (.isEmpty t1))
      r1
      (assoc r1 :tuples (let [size       (.size t1)
                              new-tuples (FastList.)]
                          (if (.isEmpty seen-set)
                            (dotimes [i size]
                              (let [tuple (.get t1 i)]
                                (when (.add seen-set (wrap-array tuple))
                                  (.add new-tuples tuple))))
                            (let [lookup (array-lookup)]
                              (dotimes [i size]
                                (let [tuple (.get t1 i)]
                                  (when-not (.contains seen-set
                                                       (reset-array-lookup!
                                                         lookup tuple))
                                    (.add seen-set (wrap-array tuple))
                                    (.add new-tuples tuple))))))
                          new-tuples)))))

(defn add-to-seen!
  "Add all tuples from relation to seen-set. Returns the seen-set."
  [rel ^java.util.Set seen-set]
  (let [^List tuples (:tuples rel)]
    (when (and tuples
               (pos? (.size tuples)))
      (let [size (.size tuples)]
        (dotimes [i size]
          (.add seen-set (wrap-array (.get tuples i))))))
    seen-set))

(defn select-tuples
  [pred ^List tuples]
  (let [size (.size tuples)
        res  (FastList.)]
    (dotimes [i size]
      (let [t (.get tuples i)]
        (when (pred t)
          (.add res t))))
    res))

(defn rel-not-empty
  [rel]
  (let [tuples (:tuples rel)]
    (and tuples
         (< 0 (.size ^List tuples)))))

(defn rel-empty
  [rel]
  (let [tuples (:tuples rel)]
    (or (nil? tuples) (zero? (.size ^List tuples)))))
