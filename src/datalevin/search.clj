;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.search
  "Full-text search engine"
  (:require
   [datalevin.inline :as inl]
   [datalevin.binding.cpp :as cpp]
   [datalevin.kv :as kv]
   [datalevin.lmdb :as l]
   [datalevin.interface :as if
    :refer [clear-dbi env-dir get-value visit transact-kv closed-kv? open-dbi]]
   [datalevin.util :as u :refer [cond+ raise]]
   [datalevin.spill :as sp]
   [datalevin.sparselist :as sl]
   [datalevin.analyzer :as a]
   [datalevin.search.query :as sq]
   [datalevin.secondary-index :as si]
   [datalevin.udf :as udf]
   [datalevin.constants :as c]
   [datalevin.bits :as b]
   [taoensso.nippy :as nippy]
   [clojure.set :as set]
   [clojure.string :as s])
  (:import
   [datalevin.utl PriorityQueue GrowingIntArray]
   [datalevin.sparselist SparseIntArrayList]
   [datalevin.spill SpillableMap]
   [datalevin.interface IAdmin ISearchEngine]
   [datalevin.utl LRUCache]
   [datalevin.search TermDictionary TermDictionary$Match TermDictionary$Budget
    TermDictionary$WorkLimitException]
   [java.util.function IntPredicate]
   [java.util ArrayList List Map$Entry Arrays HashMap HashSet IdentityHashMap
    WeakHashMap]
   [java.util.concurrent.atomic AtomicInteger]
   [java.io Writer FileOutputStream FileInputStream DataOutputStream
    DataInputStream]
   [org.eclipse.collections.impl.map.mutable.primitive IntShortHashMap
    IntDoubleHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive IntHashSet]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.list.mutable.primitive IntArrayList]
   [org.roaringbitmap ImmutableBitmapDataProvider RoaringBitmap
    PeekableIntIterator]
   [org.roaringbitmap.buffer ImmutableRoaringBitmap]))

(defn- collect-terms
  [result]
  (let [terms (HashMap.)]
    (doseq [[term position offset] result]
      (when (< (count term) c/+max-term-length+)
        (.put terms term
              (if-let [[positions offsets] (.get terms term)]
                (do (.add ^IntArrayList positions position)
                    (.add ^IntArrayList offsets offset)
                    [positions offsets])
                [(doto (IntArrayList.) (.add (int position)))
                 (doto (IntArrayList.) (.add (int offset)))]))))
    terms))

(defn idf
  "inverse document frequency of a term"
  [^long freq N]
  (if (zero? freq) 0 (Math/log10 (/ ^long N freq))))

(defn tf*
  "log-weighted term frequency"
  [freq]
  (if (zero? ^short freq) 0 (+ (Math/log10 ^short freq) 1)))

(defn- add-max-weight
  [mw tf norm]
  (let [w (/ ^double (tf* tf) ^short norm)]
    (if (< ^double mw w) w mw)))

(defn- del-max-weight
  [^SparseIntArrayList sl ^IntShortHashMap norms doc-id mw tf norm]
  (let [norm-factor (double ^short norm)
        w           (/ ^double (tf* tf) norm-factor)]
    (if (<= ^double mw w)
      (if (= (sl/size sl) 1)
        0.0
        (let [indices ^RoaringBitmap (.-indices sl)
              items   ^GrowingIntArray (.-items sl)
              doc-id  (int doc-id)]
          (loop [max-w                     0.0
                 item-idx                  0
                 ^PeekableIntIterator iter (.getIntIterator indices)]
            (if (.hasNext iter)
              (let [did (.next iter)
                    tf' (.get items item-idx)]
                (recur (if (= doc-id did)
                         max-w
                         (let [candidate-w
                               (/ ^double (tf* tf')
                                  (double ^short (.get norms did)))]
                           (if (< max-w candidate-w) candidate-w max-w)))
                       (unchecked-inc-int item-idx)
                       iter))
              max-w))))
      mw)))

(defn- priority-queue
  [top]
  (proxy [PriorityQueue] [top]
    (lessThan [a b]
      (< ^double (nth a 0) ^double (nth b 0)))))

(defn- pouring
  [coll ^PriorityQueue pq ^RoaringBitmap result]
  (let [lst (ArrayList.)]
    (dotimes [_ (.size pq)]
      (let [[_ did :as res] (.pop pq)]
        (.add lst 0 res)
        (.add result (int did))))
    (reduce conj! coll lst)))

(defn- real-score
  [tid did tf ^IntDoubleHashMap wqs ^IntShortHashMap norms]
  (/ (* ^double (.get wqs tid) ^double (tf* tf))
     (double (.get norms did))))

(defprotocol ICandidate
  (skip-before [this limit] "move the iterator to just before the limit")
  (advance [this] "move the iterator to the next position")
  (has-next? [this] "return true if there's next in iterator")
  (get-did [this] "return the current did the iterator points to")
  (get-tf [this did] "return tf of the given did"))

(deftype Candidate [^int tid
                    ^SparseIntArrayList sl
                    ^objects alternatives
                    ^PeekableIntIterator iter]
  ICandidate
  (skip-before [this limit] (.advanceIfNeeded iter limit) this)

  (advance [this] (.next iter) this)

  (has-next? [_] (.hasNext iter))

  (get-did [_] (.peekNext iter))

  (get-tf [_ did]
    (.get ^GrowingIntArray (.-items sl)
          (dec (.rank ^ImmutableBitmapDataProvider (.-indices sl) did)))))

(defn- candidate-comp
  [^Candidate a ^Candidate b]
  (- ^int (get-did a) ^int (get-did b)))

(defmethod print-method Candidate [^Candidate c, ^Writer w]
  (.write w (pr-str
              (let [hn? (has-next? c)]
                (cond-> {:tid (.-tid c)
                         :sl  (.-sl c)}
                  hn?  ((fn [m]
                          (let [did (get-did c)]
                            (merge m {:did did
                                      :tf  (when (.-sl c) (get-tf c did))}))))
                  true (merge {:has-next? hn?}))))))

(defn- candidate-score
  ^double [^Candidate candidate did ^IntDoubleHashMap wqs ^IntShortHashMap
           norms]
  (if-let [^objects alternatives (.-alternatives candidate)]
    (let [best (loop [i    (int 0),
                      best (double 0.0)]
                 (if (< i (alength alternatives))
                   (let [^objects entry (aget alternatives i)
                         postings       (aget entry 0)
                         boost          (double (aget entry 1))
                         tf             (sl/get postings did)]
                     (recur (unchecked-inc-int i)
                            (if tf (max best (* boost (double (tf* tf))))
                              best)))
                   best))]
      (/ (* (.get wqs (.-tid candidate)) (double best))
         (double (.get norms did))))
    (real-score (.-tid candidate) did (get-tf candidate did) wqs norms)))

(defn- find-pivot
  [^IntDoubleHashMap mxs tao-1 minimal-score
   ^"[Ldatalevin.search.Candidate;" candidates]
  (let [n (alength candidates)]
    (loop [score 0.0
           p     0]
      (if (< p n)
        (let [candidate ^Candidate (aget candidates p)
              s         (+ score ^double (.get mxs (.-tid candidate)))]
          (if (and (<= ^long tao-1 p)
                   (< ^double minimal-score s))
            [s p (get-did candidate)]
            (recur s (inc p))))
        (let [n-1 (dec n)]
          [score n-1 (get-did (aget candidates n-1))])))))

(defn- score-pivot
  [wqs ^IntDoubleHashMap mxs norms pivot-did minimal-score mxscore tao n
   ^"[Ldatalevin.search.Candidate;" candidates]
  (let [c (alength candidates)]
    (loop [score mxscore
           hits  0
           k     0]
      (if (< k c)
        (let [candidate ^Candidate (aget candidates k)
              did       (get-did candidate)]
          (if (= ^int did ^int pivot-did)
            (let [h (inc hits)]
              (if (< ^long (+ h ^long (- ^long n k 1)) ^long tao)
                :prune
                (let [tid (.-tid candidate)
                      s   (+ (- ^double score ^double (.get mxs tid))
                             (candidate-score candidate did wqs norms))]
                  (if (< s ^double minimal-score)
                    :prune
                    (recur s h (inc k))))))
            score))
        score))))

(defmacro candidate-array
  [& body]
  `(let [~'lst (FastList.)]
     ~@body
     (.toArray ~'lst ^"[Ldatalevin.search.Candidate;"
               (make-array Candidate (.size ~'lst)))))

(defn- bitmap-provider->roaring
  ^RoaringBitmap [bm]
  (cond
    (instance? RoaringBitmap bm)
    (doto (RoaringBitmap.) (.or ^RoaringBitmap bm))

    (instance? ImmutableRoaringBitmap bm)
    (.toRoaringBitmap ^ImmutableRoaringBitmap bm)

    (instance? ImmutableBitmapDataProvider bm)
    (let [result (RoaringBitmap.)
          iter   (.getIntIterator ^ImmutableBitmapDataProvider bm)]
      (while (.hasNext iter) (.add result (.next iter)))
      result)

    :else
    (RoaringBitmap.)))

(defn- prefix-union-bm
  ^RoaringBitmap [^"[Lorg.roaringbitmap.ImmutableBitmapDataProvider;" rbms
                  ^long z]
  (let [limit    (min (alength rbms) (int z))
        union-bm (bitmap-provider->roaring (aget rbms 0))]
    (loop [i (int 1)]
      (if (< i limit)
        (do
          (.or union-bm (bitmap-provider->roaring (aget rbms i)))
          (recur (unchecked-inc-int i)))
        union-bm))))

(defn- first-candidates
  [{:keys [tids rbms rsls bbm score-groups]} ^RoaringBitmap result tao n]
  (let [rbms     ^"[Lorg.roaringbitmap.ImmutableBitmapDataProvider;" rbms
        z        (inc (- ^long n ^long tao))
        union-bm (prefix-union-bm rbms z)]
    (candidate-array
      (dotimes [i (count tids)]
        (let [tid  (nth tids i)
              bm   (aget rbms i)
              bm'  (doto (bitmap-provider->roaring bm)
                     (.and ^RoaringBitmap bbm)
                     (.and ^RoaringBitmap union-bm)
                     (.andNot result))
              iter (.getIntIterator ^RoaringBitmap bm')]
          (when (.hasNext ^PeekableIntIterator iter)
            (.add lst (Candidate. tid (nth rsls i) (get score-groups tid)
                                  iter))))))))

(defn- next-candidates
  [did ^"[Ldatalevin.search.Candidate;" candidates]
  (let [did+1 (inc ^int did)]
    (candidate-array
      (dotimes [i (alength candidates)]
        (let [candidate (aget candidates i)]
          (skip-before candidate did+1)
          (when (has-next? candidate) (.add lst candidate)))))))

(defn- skip-candidates
  [pivot pivot-did ^"[Ldatalevin.search.Candidate;" candidates]
  (candidate-array
    (dotimes [i (alength candidates)]
      (let [candidate (aget candidates i)]
        (if (< i ^long pivot)
          (do (skip-before candidate pivot-did)
              (when (has-next? candidate) (.add lst candidate)))
          (.add lst candidate))))))

(defn- current-threshold
  [^PriorityQueue pq]
  (if (< (.size pq) (.maxSize pq))
    -0.1
    (nth (.top pq) 0)))

(declare search-view search* doc-ref->id stored-doc-entry remove-doc*
         add-doc* hydrate-query
         display-xf
         cached-search-results score-docs get-rawtext new-search-engine*
         restore-search-state!
         parse-query* parse-query get-pos-info hydrate-matching-query
         invalidate-cache!)

(defprotocol IPositions
  (cur-pos [this] "return the current position, or nil if there is no more")
  (go-next [this] "move cursor to the next position"))

(deftype Positions [^int tid
                    ^ints positions
                    ^:unsynchronized-mutable cur]
  IPositions
  (cur-pos [_] (when (< ^long cur (alength positions)) (aget positions cur)))
  (go-next [_] (set! cur (u/long-inc cur))))

(defn- get-positions
  [engine doc-id term-id]
  (when-let [pos-info (get-pos-info engine doc-id term-id)]
    (Positions. term-id (first pos-info) 0)))

(defprotocol ISpan
  (get-n [this] "return the number of terms in the span")
  (get-width [this max-dist] "return the width of the span")
  (add-term [this tid position] "add a term to the span")
  (find-term [this tid] "return the index of a term, or return nil")
  (get-ith-pos [this i] "return the ith position")
  (get-next-pos [this i] "return the i+1'th position")
  (split [this i] "split span into two after ith term"))

(deftype Span [^FastList hits]
  ISpan
  (get-n [_] (.size hits))
  (get-width [_ max-dist]
    (if (= 1 (.size hits))
      max-dist
      (inc (- ^long (peek (.getLast hits)) ^long (peek (.getFirst hits))))))
  (add-term [_ tid position] (.add hits [tid position]))
  (find-term [_ tid] (u/index-of #(= tid (first %)) hits))
  (get-ith-pos [_ i] (peek (.get hits i)))
  (get-next-pos [_ i] (peek (.get hits (inc ^long i))))
  (split [_ i] [(Span. (.take hits ^int i)) (Span. (.drop hits ^int i))]))

(defmethod print-method Span [^Span s, ^Writer w]
  (.write w "[")
  (.write w (str (with-out-str
                   (let [^FastList hits (.-hits s)]
                     (dotimes [i (.size hits)]
                       (print (.get hits i))
                       (print " "))))))
  (.write w "]"))

(defn- segment-doc
  [engine did tids max-dist group-tids]
  (let [max-dist (long max-dist)
        pos-lst  (FastList.)
        spans    (FastList.)]
    (doseq [tid tids]
      (when-let [poss (if-let [actual-tids (get group-tids tid)]
                        (let [positions (into (sorted-set)
                                              (mapcat
                                                (fn [actual-tid]
                                                  (when-let [info (get-pos-info
                                                                    engine did
                                                                    actual-tid)]
                                                    (first info))))
                                              actual-tids)]
                          (when (seq positions)
                            (Positions. tid (int-array positions) 0)))
                        (get-positions engine did tid))]
        (.add pos-lst poss)))
    (when (seq pos-lst)
      (loop [cur-poss (apply min-key cur-pos pos-lst)
             cur-span (Span. (FastList.))]
        (let [^long cpos (cur-pos cur-poss)
              ctid       (.-tid ^Positions cur-poss)]
          (add-term cur-span ctid cpos)
          (go-next cur-poss)
          (when-not (cur-pos cur-poss) (.remove pos-lst cur-poss))
          (if (.isEmpty pos-lst)
            (.add spans cur-span)
            (let [next-poss  (apply min-key cur-pos pos-lst)
                  ^long npos (cur-pos next-poss)
                  ntid       (.-tid ^Positions next-poss)
                  ndist      (- npos cpos)]
              (cond+
                (or (< max-dist ndist) (= ctid ntid))
                (let [next-span (Span. (FastList.))]
                  (.add spans cur-span)
                  (recur next-poss next-span))
                :let [found (find-term cur-span ntid)]
                found
                (let [[cur-span next-span]
                      (if (< ndist (- ^long (get-next-pos cur-span found)
                                      ^long (get-ith-pos cur-span found)))
                        (split cur-span found)
                        [cur-span (Span. (FastList.))])]
                  (.add spans cur-span)
                  (recur next-poss next-span))
                :else
                (recur next-poss cur-span)))))))
    spans))

(defn- proximity-score*
  [max-dist did spans ^IntDoubleHashMap wqs ^IntShortHashMap norms tid]
  (let [^double rc (reduce
                     (fn [^double score span]
                       (if (find-term span tid)
                         (+ score
                            (let [^long n (get-n span)
                                  ^long w (get-width span max-dist)]
                              (* (Math/pow (/ n w) 0.25)
                                 (Math/pow n 0.3))))
                         score))
                     0.0 spans)]
    (/ (* ^double (.get wqs tid) rc) (double (.get norms did)))))

(defn- proximity-score
  [engine max-dist tids did wqs norms group-tids]
  (when-let [spans (segment-doc engine did tids max-dist group-tids)]
    (transduce (map #(proximity-score* max-dist did spans wqs norms %))
               + 0.0 tids)))

(defn- matching-proximity-weights
  [tids did ^IntDoubleHashMap wqs score-groups]
  (let [result (IntDoubleHashMap.)]
    (doseq [tid tids
            :let [^objects alts (get score-groups tid)
                  boost
                  (loop [i     (int 0),
                         best  (double -1.0),
                         boost (double 0.0)]
                    (if (< i (alength alts))
                      (let [^objects entry (aget alts i)
                            tf             (sl/get (aget entry 0) did)
                            b              (double (aget entry 1))
                            score          (if tf (* b (double (tf* tf))) -1.0)]
                        (if (or (> score best) (and (= score best)
                                                    (> b boost)))
                          (recur (unchecked-inc-int i) score b)
                          (recur (unchecked-inc-int i) best boost)))
                      boost))]]
      (.put result (int tid) (* (.get wqs (int tid)) (double boost))))
    result))

(defn- proximity-scoring
  [engine max-dist tids wqs norms ^PriorityQueue pq0 ^PriorityQueue pq context]
  (dotimes [_ (.size pq0)]
    (let [[tscore did] (.pop pq0)
          weights      (if-let [groups (:score-groups context)]
                         (matching-proximity-weights tids did wqs groups)
                         wqs)]
      (if-let [pscore (proximity-score engine max-dist tids did weights norms
                                     (:score-group-tids context))]
        (.insertWithOverflow pq [pscore did])
        (.insertWithOverflow pq [tscore did])))))

(defn- tid-positions
  [engine did tid]
  (when tid
    (when-let [poss (get-positions engine did tid)]
      (.-positions ^Positions poss))))

(defn- match-phrase
  [did phrase engine tmid]
  (when-let [poss (reduce
                    (fn [coll token]
                      (if-let [ps (tid-positions engine did (tmid token))]
                        (conj coll ps)
                        (reduced nil)))
                    [] phrase)]
    (let [pos-count        (count poss)
          ^ints first-poss (nth poss 0)]
      (loop [i 0]
        (when (< i (alength first-poss))
          (let [fp (aget first-poss i)]
            (if (loop [offset 1]
                  (if (< offset pos-count)
                    (let [^ints positions (nth poss offset)]
                      (if (neg? (Arrays/binarySearch positions
                                                     (int (+ fp offset))))
                        false
                        (recur (unchecked-inc offset))))
                    true))
              true
              (recur (unchecked-inc i)))))))))

(defn- match-phrases*
  [did phrases engine tmid req?]
  (when did
    (let [match #(match-phrase did % engine tmid)]
      (if req?
        (when (every? match phrases) did)
        (when (not-any? match phrases) did)))))

(defn- match-phrases
  [{:keys [engine phrases tmid phrase-tmid]} did]
  (let [{:keys [req fbd]} phrases]
    (cond-> did
      req (match-phrases* req engine (or phrase-tmid tmid) true)
      fbd (match-phrases* fbd engine (or phrase-tmid tmid) false))))

(defn- score-term
  [{:keys [^IntDoubleHashMap mxs wqs phrases] :as context} ^Candidate candidate
   norms minimal-score pq]
  (let [no-phrases? (empty? phrases)
        tid         (.-tid candidate)]
    (when (< ^double minimal-score (.get mxs tid))
      (loop [did      (get-did candidate)
             minscore minimal-score]
        (let [score (candidate-score candidate did wqs norms)]
          (when (and (< ^double minscore ^double score)
                     (or no-phrases? (match-phrases context did)))
            (.insertWithOverflow ^PriorityQueue pq [score did])))
        (when (has-next? (advance candidate))
          (recur (get-did candidate) (current-threshold pq)))))))

(defn- tf-idf-scoring
  [{:keys [mxs wqs phrases] :as context} result tao n pq norms]
  (let [no-phrases? (empty? phrases)]
    (loop [^"[Ldatalevin.search.Candidate;" candidates
           (first-candidates context result tao n)]
      (let [nc (alength candidates)]
        (cond+
          (or (= nc 0) (< nc ^long tao)) :finish

          :let [minimal-score ^double (current-threshold pq)]

          (= nc 1)
          (score-term context (aget candidates 0) norms minimal-score pq)

          :do (Arrays/sort candidates candidate-comp)

          :else
          (let [[mxscore pivot did] (find-pivot mxs (dec ^long tao)
                                                minimal-score
                                                candidates)]
            (if (= ^int did ^int (get-did (aget candidates 0)))
              (let [score (score-pivot wqs mxs norms did minimal-score
                                       mxscore tao n candidates)]
                (when (and (not (identical? score :prune))
                           (or no-phrases? (match-phrases context did)))
                  (.insertWithOverflow ^PriorityQueue pq [score did]))
                (recur (next-candidates did candidates)))
              (recur (skip-candidates pivot did candidates)))))))))

(defn- to-tokens
  [query-analyzer s]
  (into []
        (comp (map first) (remove s/blank?))
        (query-analyzer s)))

(defn- parse-string
  [query-analyzer s]
  (when-not (s/blank? s)
    (let [tokens (to-tokens query-analyzer s)]
      (case (count tokens)
        0 nil
        1 (first tokens)
        (vec (cons :or tokens))))))

(def operators #{:or :and :not})

(defn- parse-vector
  [query-analyzer [op & exps]]
  (if (and (seq exps)
           (operators op))
    (let [es (into []
                   (comp
                     (map #(parse-query* query-analyzer %))
                     (remove nil?))
                   exps)]
      (when (seq es) (vec (cons op es))))
    (raise "Invalid search query" {:op op})))

(defn parse-query*
  [query-analyzer query]
  (cond
    (string? query)  (parse-string query-analyzer query)
    (vector? query)  (parse-vector query-analyzer query)
    (keyword? query) query
    :else            (raise "Invalid search query" {:query query})))

(defn- required-clause-product
  [clauses clauses2]
  (persistent!
    (reduce
      (fn [acc clause]
        (reduce (fn [acc clause2]
                  (conj! acc (set/union clause clause2)))
                acc clauses2))
      (transient [])
      clauses)))

(defn- collect-required-clauses
  [expr pos? tokens]
  (cond
    (string? expr)
    (do
      (conj! tokens expr)
      (if pos? [#{expr}] [#{}]))

    (keyword? expr) [#{}]

    :else
    (let [[op & args] expr]
      (case op
        :not (collect-required-clauses (first args) (not pos?) tokens)
        :and (if pos?
               (reduce (fn [clauses arg]
                         (required-clause-product
                           clauses
                           (collect-required-clauses arg true tokens)))
                       [#{}]
                       args)
               (persistent!
                 (reduce (fn [acc arg]
                           (reduce conj! acc
                                   (collect-required-clauses arg false
                                                             tokens)))
                         (transient [])
                         args)))
        :or  (if pos?
               (persistent!
                 (reduce (fn [acc arg]
                           (reduce conj! acc
                                   (collect-required-clauses arg true tokens)))
                         (transient [])
                         args))
               (reduce (fn [clauses arg]
                         (required-clause-product
                           clauses
                           (collect-required-clauses arg false tokens)))
                       [#{}]
                       args))))))

(defn required-terms
  "Given a boolean expression of terms, select terms that are required.
   Do not compute excluded terms, as it is complicated and expensive,
   opt to remove thoses docs with bitmap ops"
  [{:keys [query phrases] :as context}]
  (let [tokens      (transient [])
        req-clauses (collect-required-clauses query true tokens)
        req         (reduce set/union #{} req-clauses)
        tokens      (reduce (fn [acc phrase]
                              (reduce conj! acc phrase))
                            tokens
                            (:fbd phrases))]
    (assoc context
           :req req
           :tokens (persistent! tokens))))

(defn- term-bm
  [tmid bms term]
  (if-let [tid (tmid term)]
    (bms tid)
    (RoaringBitmap.)))

(defn- boolean-bm
  [tmid bms ^AtomicInteger max-doc query]
  (cond
    (string? query)
    (bitmap-provider->roaring (term-bm tmid bms query))

    (identical? query :empty)
    (RoaringBitmap.)

    :else
    (let [op        (nth query 0)
          first-arg (nth query 1)]
      (case op
        :not
        (RoaringBitmap/flip ^RoaringBitmap (boolean-bm tmid bms max-doc
                                                       first-arg)
                            0 (u/long-inc (.get max-doc)))

        :and
        (let [^RoaringBitmap acc (boolean-bm tmid bms max-doc first-arg)
              cnt                (count query)]
          (loop [i 2]
            (if (< i cnt)
              (let [^RoaringBitmap bm (boolean-bm tmid bms max-doc
                                                  (nth query i))]
                (.and acc bm)
                (recur (unchecked-inc-int i)))
              acc)))

        :or
        (let [^RoaringBitmap acc (boolean-bm tmid bms max-doc first-arg)
              cnt                (count query)]
          (loop [i 2]
            (if (< i cnt)
              (let [^RoaringBitmap bm (boolean-bm tmid bms max-doc
                                                  (nth query i))]
                (.or acc bm)
                (recur (unchecked-inc-int i)))
              acc)))))))

(defn- setup-env
  [{:keys [qterms req max-doc query] :as context}]
  (let [wqs (IntDoubleHashMap.)
        mxs (IntDoubleHashMap.)]
    (loop [qterms qterms
           rtids  (transient [])
           rbms   (transient [])
           rsls   (transient [])
           tmid   (transient {})
           bms    (transient {})
           tms    (transient {})]
      (if-let [{:keys [id mw sl tm wq bm]} (first qterms)]
        (let [bm        (or bm (.-indices ^SparseIntArrayList sl))
              required? (req tm)]
          (.put wqs id wq)
          (.put mxs id (* ^double wq ^double mw))
          (recur (next qterms)
                 (if required? (conj! rtids id) rtids)
                 (if required? (conj! rbms bm) rbms)
                 (if required? (conj! rsls sl) rsls)
                 (assoc! tmid tm id)
                 (assoc! bms id bm)
                 (assoc! tms id tm)))
        (let [tmid (persistent! tmid)
              bms  (persistent! bms)]
          (assoc context
                 :wqs wqs
                 :tmid tmid
                 :tids (persistent! rtids)
                 :rbms (into-array ImmutableBitmapDataProvider
                                   (persistent! rbms))
                 :rsls (persistent! rsls)
                 :bms bms
                 :tms (or (:matched-terms context) (persistent! tms))
                 :mxs mxs
                 :bbm (boolean-bm tmid bms max-doc query)))))))

(defn- all-docs
  [{:keys [bbm phrases engine live-docs matching-groups] :as context} top]
  (let [no-phrases? (empty? phrases)]
    (into []
          (comp
            (map (fn [did]
                   (when (and (or (nil? matching-groups)
                                  (= did (first (stored-doc-entry
                                                  engine (live-docs did)))))
                              (or no-phrases? (match-phrases context did)))
                     [0.1 did])))
            (remove nil?)
            (take top))
          bbm)))

(defn- tiered-scoring
  [top scoring this proximity-expansion proximity-max-dist result n]
  (persistent!
    (unreduced
      (reduce
        (fn [coll tao]
          (let [to-get (- ^long top (count coll))]
            (if (< 0 to-get)
              (let [^PriorityQueue pq (priority-queue to-get)]
                (scoring this pq tao to-get proximity-expansion
                         proximity-max-dist)
                (pouring coll pq result))
              (reduced coll))))
        (transient [])
        (range n 0 -1)))))

(def default-search-opts {:display             c/default-display
                          :top                 c/default-top
                          :offset              0
                          :paging-cache-pages
                            c/default-search-paging-cache-pages
                          :proximity-expansion c/default-proximity-expansion
                          :proximity-max-dist  c/default-proximity-max-dist
                          :doc-filter          c/default-doc-filter})

(defn- search-page-value
  [k v]
  (when-not (integer? v)
    (raise "Search pagination option must be an integer"
             {:option k :value v}))
  (let [v (long v)]
    (when-not (<= 0 v Integer/MAX_VALUE)
      (raise "Search pagination option must be a non-negative integer"
               {:option k :value v}))
    v))

(defn- search-option
  [opts search-opts k default]
  (cond
    (contains? opts k)        (get opts k)
    (contains? search-opts k) (get search-opts k)
    :else                    default))

(defn ^:no-doc search-page
  "Resolve the ranked window returned by one search invocation. Exposed for
  query access planning so physical cursors can retain the search function's
  own offset and result-count semantics."
  [opts search-opts]
  (let [opts        (or opts {})
        search-opts (or search-opts {})
        limit?      (or (contains? opts :limit)
                        (contains? search-opts :limit))
        offset      (search-page-value
                      :offset
                      (search-option opts search-opts :offset
                                     (:offset default-search-opts)))
        limit       (search-page-value
                      (if limit? :limit :top)
                      (if limit?
                        (search-option opts search-opts :limit
                                       (:top default-search-opts))
                        (search-option opts search-opts :top
                                       (:top default-search-opts))))
        cache-pages (search-page-value
                      :paging-cache-pages
                      (search-option
                        opts search-opts :paging-cache-pages
                        (:paging-cache-pages default-search-opts)))
        page-end    (+ ^long offset ^long limit)
        cache-top   (if limit?
                      (* ^long limit ^long cache-pages)
                      page-end)
        top         (max ^long page-end ^long cache-top)]
    (when (< Integer/MAX_VALUE ^long top)
      (raise "Search pagination window exceeds maximum"
               {:offset              offset
                :limit               limit
                :paging-cache-pages  cache-pages
                :top                 top
                :max                 Integer/MAX_VALUE}))
    {:offset offset
     :limit  limit
     :top    top}))

(def ^:dynamic ^:no-doc *document-write-observer*
  "Optional local phase observer for contention tests: (phase lmdb documents)."
  nil)

(defmacro ^:private with-document-write-lock
  [lmdb documents state & body]
  `(let [lmdb#      ~lmdb
         documents# ~documents
         state#     ~state
         observer#  *document-write-observer*]
     (l/assert-writable! lmdb#)
     (when observer# (observer# :before-lmdb-lock lmdb# documents#))
     ;; Secondary-job completion and snapshot capture already own this monitor.
     ;; Direct mutations must acquire it before the shared document state too.
     (let [write-txn# (l/write-txn lmdb#)]
       (locking write-txn#
         (when observer# (observer# :lmdb-locked lmdb# documents#))
         (locking documents#
           (when observer# (observer# :documents-locked lmdb# documents#))
           (let [rtx# @write-txn#]
             (when rtx# (l/enlist-transaction-state! rtx# documents# state#))
             (try ~@body
                  (catch Throwable t#
                    ;; A standalone mutation can fail before/after its one-shot
                    ;; write; an enclosing writer restores on native cleanup.
                    (when-not rtx#
                      (try (l/restore-transaction-state! state# lmdb#)
                           (catch Throwable cleanup#
                             (.addSuppressed t# cleanup#))))
                    (throw t#)))))))))

(deftype SearchEngine [lmdb
                       analyzer
                       query-analyzer
                       terms-dbi
                       docs-dbi
                       positions-dbi
                       rawtext-dbi
                       ^SpillableMap terms       ; term-id -> term
                       ^TermDictionary dictionary
                       ^SpillableMap docs        ; doc-id -> doc-ref
                       ^IntShortHashMap norms    ; doc-id -> norm
                       cache
                       ^AtomicInteger max-doc
                       ^AtomicInteger max-term
                       index-position?
                       include-text?
                       sync?
                       search-opts]
  l/ITransactionState
  (restore-transaction-state! [this committed-db]
    (restore-search-state! this committed-db))

  ISearchEngine
  (add-doc [this doc-ref doc-text check-exist?]
    (with-document-write-lock lmdb docs this
      (when-not (s/blank? doc-text)
        (when check-exist?
          (when-let [[doc-id stored-ref] (stored-doc-entry this doc-ref)]
            (remove-doc* this doc-id stored-ref)))
        (add-doc* this doc-ref doc-text))))
  (add-doc [this doc-ref doc-text]
    (.add-doc this doc-ref doc-text true))

  (remove-doc [this doc-ref]
    (with-document-write-lock lmdb docs this
      (if-let [[doc-id stored-ref] (stored-doc-entry this doc-ref)]
        (remove-doc* this doc-id stored-ref)
        (raise "Document does not exist." {:doc-ref doc-ref}))))

  (clear-docs [this]
    (with-document-write-lock lmdb docs this
      (.empty docs)
      (.empty terms)
      (.clear dictionary)
      (.clear norms)
      (invalidate-cache! this)
      (clear-dbi lmdb terms-dbi)
      (clear-dbi lmdb docs-dbi)
      (clear-dbi lmdb positions-dbi)
      (clear-dbi lmdb rawtext-dbi)))

  (doc-indexed? [this doc-ref] (some-> (stored-doc-entry this doc-ref) first))

  (doc-count [_]
    (if (and sync?
             (l/read-scope lmdb))
      (if/entries lmdb docs-dbi)
      (count docs)))

  (search [this query]
    (.search this query {}))
  (search [this query opts]
    (if-let [scope (and sync?
                        (l/read-scope lmdb))]
      (search-view this scope query opts)
      (search* this query opts)))

  IAdmin
  (re-index [this opts]
    (with-document-write-lock lmdb docs this
      (if include-text?
        (try
          (let [dfname (str (env-dir lmdb) u/+separator+ "search.dump")
                dos    (DataOutputStream. (FileOutputStream. ^String dfname))]
            (nippy/freeze-to-out!
              dos (for [[doc-id doc-ref] docs]
                    [doc-ref (get-rawtext this doc-id)]))
            (.flush dos)
            (.close dos)
            (.clear-docs this)
            (let [new (or (new-search-engine* lmdb opts
                                              (nil? @(l/write-txn lmdb)))
                          (raise "Re-index cannot create search DBIs inside "
                                 "an open transaction" {}))
                  dis (DataInputStream. (FileInputStream. ^String dfname))]
              (doseq [[doc-ref rawtext] (nippy/thaw-from-in! dis)]
                (if/add-doc new doc-ref rawtext))
              (.close dis)
              (u/delete-files dfname)
              new))
          (catch Exception e
            (raise "Unable to re-index search. " e {:dir (env-dir lmdb)})))
        (raise "Can only re-index search when :include-text? is true" {})))))

(defn- phrase-stats-empty
  [query]
  {:query query
   :all #{}
   :possible #{}
   :always #{}})

(defn- merge-phrase-stats
  [children always-op]
  (if-let [child (first children)]
    (loop [children (next children)
           all      (:all child)
           possible (:possible child)
           always   (:always child)]
      (if-let [child (first children)]
        (recur (next children)
               (set/union all (:all child))
               (set/union possible (:possible child))
               (always-op always (:always child)))
        {:all all
         :possible possible
         :always always}))
    {:all #{}
     :possible #{}
     :always #{}}))

(defn- phrase-tokens
  [query-analyzer ^HashMap cache ^String phrase]
  (or (.get cache phrase)
      (let [tokens (to-tokens query-analyzer phrase)]
        (.put cache phrase tokens)
        tokens)))

(defn- analyze-phrase-query
  [query-analyzer ^HashMap phrase-cache pos? query protected?]
  (cond
    (string? query)  (phrase-stats-empty query)
    (keyword? query) (phrase-stats-empty query)
    (map? query)
    (cond
      (:phrase query)
      (let [tokens (phrase-tokens query-analyzer phrase-cache (:phrase query))
            match  #{tokens}
            empty  #{}]
        {:query    (if pos?
                     (into [:and] (if protected?
                                    (map #(hash-map ::sq/exact-token %) tokens)
                                    tokens))
                     :empty)
         :all      match
         :possible (if pos? match empty)
         :always   (if pos? match empty)})

      (:term query)
      (phrase-stats-empty (if protected? query (:term query)))

      (and protected?
           (or (contains? query :fuzzy) (contains? query :prefix)))
      (phrase-stats-empty query)

      :else
      (raise "Invalid search query" {:map query}))

    (vector? query)
    (let [[op & args] query]
      (if (and (seq args)
               (operators op))
        (let [child-pos? (if (= op :not) (not pos?) pos?)
              children   (mapv #(analyze-phrase-query query-analyzer
                                                      phrase-cache
                                                      child-pos?
                                                      % protected?)
                               args)
              rewritten  (vec (cons op (mapv :query children)))]
          (case op
            :not
            (let [stats       (merge-phrase-stats children set/union)
                  first-child (first children)]
              {:query    rewritten
               :all      (:all stats)
               :possible (:possible first-child)
               :always   (:always first-child)})

            :and
            (assoc (merge-phrase-stats children (if pos? set/union
                                                    set/intersection))
                   :query rewritten)

            :or
            (assoc (merge-phrase-stats children (if pos? set/intersection
                                                    set/union))
                   :query rewritten)))
        (raise "Invalid search query" {:op op})))

    :else
    (raise "Invalid search query" {:query query})))

(defn- handle-maps
  [position? phrases analyzer query protected?]
  (let [{:keys [query all possible always]}
        (analyze-phrase-query analyzer (HashMap.) true query protected?)]
    (if (seq all)
      (if (not position?)
        (raise "Phrase search requires :index-position? true" {})
        (let [fbd (set/difference all possible)]
          (when (seq always) (vswap! phrases assoc :req always))
          (when (seq fbd) (vswap! phrases assoc :fbd fbd))
          query))
      query)))

(defn- parse-query
  [{:keys [engine fuzzy prefix] :as context} query-analyzer query]
  (let [position? (.-index-position? ^SearchEngine engine)
        phrases   (volatile! {})
        expanded? (sq/expanded? query fuzzy prefix)
        prepared  (handle-maps position? phrases query-analyzer query
                               expanded?)]
    (if expanded?
      (when-let [parsed (sq/parse-groups query-analyzer prepared fuzzy prefix)]
        (merge context parsed {:phrases @phrases}))
      (when-let [q (parse-query* query-analyzer prepared)]
        (assoc context :query q :phrases @phrases)))))

(defmacro wrap-cache
  [engine k v]
  ;; An enclosing reader can predate the shared cache generation.
  `(let [^LRUCache c# (.-cache ~engine)
         local?#      (l/read-scope (.-lmdb ~engine))
         k#           ~k
         generation#  (.generation c#)]
     (or (when-not local?# (.get c# k#))
         (let [v# ~v]
           (when-not local?# (.putIfGeneration c# k# v# generation#))
           v#))))

(defn ^:no-doc invalidate-cache!
  "Discard the committed view's postings and reject in-flight publications."
  [^SearchEngine engine]
  (let [^LRUCache cache (.-cache engine)]
    (locking cache
      (.beginInvalidation cache (.target cache))
      (.clear cache))))

(defn- get-pos-info
  [^SearchEngine engine doc-id term-id]
  (wrap-cache
    engine [:get-pos-info doc-id term-id]
    (get-value (.-lmdb engine) (.-positions-dbi engine)
               [doc-id term-id] :int-int :pos-info)))

(defn- get-offsets
  [engine doc-id term-id]
  (peek (get-pos-info engine doc-id term-id)))

(defn- score-docs
  [{:keys [tids wqs] :as context} n norms result]
  (fn [engine pq tao to-get expansion max-dist]
    (if (.-index-position? ^SearchEngine engine)
      (let [pq0 (priority-queue (* ^long to-get ^long expansion))]
        (tf-idf-scoring context result tao n pq0 norms)
        (proximity-scoring engine max-dist tids wqs norms pq0 pq context))
      (tf-idf-scoring context result tao n pq norms))))

(defn- raw-search-results
  [^SearchEngine engine {:keys [req] :as context} top proximity-expansion
   proximity-max-dist]
  (let [n (count req)]
    (if (zero? n)
      (all-docs context top)
      (let [result  (RoaringBitmap.)
            scoring (score-docs context n (.-norms engine) result)]
        (tiered-scoring top scoring engine proximity-expansion
                        proximity-max-dist result n)))))

(defn- cached-search-results
  [^SearchEngine engine {:keys [query phrases matching-groups] :as context} top
   proximity-expansion proximity-max-dist]
  (wrap-cache
    engine [:search-results query phrases matching-groups top
            proximity-expansion
            proximity-max-dist]
    (raw-search-results engine context top proximity-expansion
                        proximity-max-dist)))

(defn- get-term-info
  [^SearchEngine engine term]
  (wrap-cache
    engine [:get-term-info term]
    (get-value (.-lmdb engine) (.-terms-dbi engine) term
               :string :term-info)))

(defn- query-term-info
  [^SearchEngine engine term]
  (wrap-cache
    engine [:query-term-info term]
    (get-value (.-lmdb engine) (.-terms-dbi engine) term
               :string :query-term-info)))

(defn- term-id->term-info
  [^SearchEngine engine term-id]
  (when-let [term ((.-terms engine) term-id)]
    [term (get-term-info engine term)]))

(defn- doc-ref->id
  [^SearchEngine engine doc-ref]
  (wrap-cache
    engine [:doc-ref->id doc-ref]
    (get-value (.-lmdb engine) (.-docs-dbi engine)
               doc-ref :data :int)))

(defn- legacy-giant-doc-ref
  [doc-ref]
  (when (and (vector? doc-ref)
             (identical? :g (first doc-ref))
             (< 3 (count doc-ref)))
    [:g (second doc-ref)]))

(defn- stored-doc-entry
  [^SearchEngine engine doc-ref]
  (if-let [doc-id (doc-ref->id engine doc-ref)]
    [doc-id doc-ref]
    (when-let [legacy-ref (legacy-giant-doc-ref doc-ref)]
      (when-let [doc-id (doc-ref->id engine legacy-ref)]
        [doc-id legacy-ref]))))

(defn- term-ids-via-positions-dbi
  [^SearchEngine engine doc-ref]
  (let [doc-id (doc-ref->id engine doc-ref)
        lst    (IntArrayList.)
        load   (fn [kv]
                 (let [[_ tid] (b/read-buffer (l/k kv) :int-int)]
                   (.add lst tid)))]
    (visit (.-lmdb engine) (.-positions-dbi engine) load
           [:closed [doc-id 1]
            [doc-id (.get ^AtomicInteger (.-max-term engine))]]
           :int-int)
    (.toArray lst)))

(defn- doc-ref->term-ids
  [^SearchEngine engine doc-ref]
  (wrap-cache
    engine [:doc-ref->term-ids doc-ref]
    (let [ar (peek (get-value (.-lmdb engine)
                              (.-docs-dbi engine)
                              doc-ref :data :doc-info))]
      (if (< 0 (alength ^ints ar))
        ar
        (term-ids-via-positions-dbi engine doc-ref)))))

(defn- remove-doc*
  [^SearchEngine engine doc-id doc-ref]
  (let [txs             (FastList.)
        norms           ^IntShortHashMap (.-norms engine)
        norm            (.get norms doc-id)
        terms-dbi       (.-terms-dbi engine)
        positions-dbi   (.-positions-dbi engine)
        rawtext-dbi     (.-rawtext-dbi engine)
        ^LRUCache cache (.-cache engine)]
    (.add txs (l/kv-tx :del rawtext-dbi doc-id :int))
    (doseq [term-id (doc-ref->term-ids engine doc-ref)]
      (let [[term [_ mw sl]] (term-id->term-info engine term-id)]
        (when-let [tf (sl/get sl doc-id)]
          (.add txs (l/kv-tx :put terms-dbi term
                             [term-id
                              (del-max-weight sl norms doc-id mw tf norm)
                              (sl/remove sl doc-id)]
                             :string :term-info))
          (.remove cache [:get-term-info term])
          (.remove cache [:query-term-info term])
          (.remove cache [:get-pos-info doc-id term-id])))
      (.add txs (l/kv-tx :del positions-dbi [doc-id term-id] :int-int)))
    (.add txs (l/kv-tx :del (.-docs-dbi engine) doc-ref :data))
    (.remove ^SpillableMap (.-docs engine) doc-id)
    (.remove norms doc-id)
    (transact-kv (.-lmdb engine) txs)
    (.remove cache [:doc-ref->id doc-ref])
    (.remove cache [:doc-ref->term-ids doc-ref])
    (invalidate-cache! engine))
  :doc-removed)

(defn- add-doc*
  [^SearchEngine engine doc-ref doc-text]
  (let [terms-dbi        (.-terms-dbi engine)
        positions-dbi    (.-positions-dbi engine)
        terms            ^SpillableMap (.-terms engine)
        max-term         (.-max-term engine)
        index-position?  (.-index-position? engine)
        include-text?    (.-include-text? engine)
        result           ((.-analyzer engine) doc-text)
        new-terms        ^HashMap (collect-terms result)
        unique           (.size new-terms)
        doc-id           (.incrementAndGet ^AtomicInteger (.-max-doc engine))
        term-set         (IntHashSet.)
        dictionary-terms ^ArrayList (ArrayList.)
        ^LRUCache cache  (.-cache engine)
        txs              (FastList.)]
    (when include-text? (.add txs (l/kv-tx :put (.-rawtext-dbi engine) doc-id
                                           doc-text :int :string)))
    (.put ^SpillableMap (.-docs engine) doc-id doc-ref)
    (.put ^IntShortHashMap (.-norms engine) doc-id unique)
    (doseq [^Map$Entry kv (.entrySet new-terms)]
      (let [term                                            (.getKey kv)
            [^IntArrayList positions ^IntArrayList offsets] (.getValue kv)
            tf                                              (.size positions)

            [tid mw sl]
            (or (get-term-info engine term)
                [(let [new-tid (.incrementAndGet ^AtomicInteger max-term)]
                   (.put terms new-tid term)
                   (.add dictionary-terms [term new-tid])
                   new-tid)
                 0.0
                 (sl/sparse-arraylist)])

            term-info
            [tid (add-max-weight mw tf unique) (sl/set sl doc-id tf)]]
        (.remove cache [:query-term-info term])
        (.add txs (l/kv-tx :put terms-dbi term term-info :string :term-info))
        (if index-position?
          (let [pos-info [(.toArray positions) (.toArray offsets)]]
            (.add txs (l/kv-tx :put positions-dbi [doc-id tid]
                               pos-info :int-int :pos-info)))
          (.add ^IntHashSet term-set (int tid)))))
    (let [term-ar  (.toArray ^IntHashSet term-set)
          doc-info [doc-id unique term-ar]]
      (.add txs (l/kv-tx :put (.-docs-dbi engine) doc-ref doc-info
                         :data :doc-info))
      (transact-kv (.-lmdb engine) txs)
      (doseq [[term tid] dictionary-terms]
        (.put ^TermDictionary (.-dictionary engine) term (int tid)))
      (invalidate-cache! engine)))
  :doc-added)

(deftype ^:private PendingTerm [^int id
                                ^doubles max-weight
                                ^SparseIntArrayList postings
                                ^boolean fresh
                                ^booleans recompute])

(defn- pending-term!
  [^SearchEngine engine ^HashMap pending-terms term create?]
  (or (.get pending-terms term)
      (when-let [pending
                 (if-let [[tid mw postings] (get-term-info engine term)]
                   (PendingTerm. tid (double-array [mw]) postings false
                                 (boolean-array 1))
                   (when create?
                     (PendingTerm.
                       (.incrementAndGet ^AtomicInteger (.-max-term engine))
                       (double-array 1)
                       (sl/sparse-arraylist)
                       true
                       (boolean-array 1))))]
        (.put pending-terms term pending)
        pending)))

(defn- pending-max-weight
  [^PendingTerm pending ^IntShortHashMap norms
  ^IntShortHashMap added-norms]
  (if (aget ^booleans (.-recompute pending) 0)
    (let [^SparseIntArrayList postings (.-postings pending)
          indices
          ^ImmutableBitmapDataProvider (.-indices postings)
          items                        ^GrowingIntArray (.-items postings)
          ^PeekableIntIterator iter    (.getIntIterator indices)]
      (loop [max-weight 0.0
             item-idx   0]
        (if (.hasNext iter)
          (let [doc-id (.next iter)
                norm   (if (.containsKey added-norms doc-id)
                         (.get added-norms doc-id)
                         (.get norms doc-id))
                weight (/ ^double (tf* (.get items item-idx))
                          (double ^short norm))]
            (recur (if (< max-weight weight) weight max-weight)
                   (unchecked-inc-int item-idx)))
          max-weight)))
    (aget ^doubles (.-max-weight pending) 0)))

(defn ^:no-doc add-docs
  "Add a batch of unchecked `[doc-ref doc-text]` object arrays in one LMDB
  transaction. Intended for synchronous secondary indexing."
  [^SearchEngine engine ^List docs]
  (with-document-write-lock (.-lmdb engine) (.-docs engine) engine
    (let [terms-dbi       (.-terms-dbi engine)
          positions-dbi   (.-positions-dbi engine)
          terms           ^SpillableMap (.-terms engine)
          docs-map        ^SpillableMap (.-docs engine)
          norms           ^IntShortHashMap (.-norms engine)
          index-position? (.-index-position? engine)
          include-text?   (.-include-text? engine)
          pending-terms   (HashMap.)
          new-docs        (FastList.)
          txs             (FastList.)]
      (try
        (dotimes [doc-idx (.size docs)]
          (let [^objects entry (.get docs doc-idx)
                doc-ref        (aget entry 0)
                doc-text       (aget entry 1)]
            (when-not (s/blank? doc-text)
              (let [result    ((.-analyzer engine) doc-text)
                    doc-terms ^HashMap (collect-terms result)
                    unique    (.size doc-terms)
                    doc-id    (.incrementAndGet
                                ^AtomicInteger (.-max-doc engine))
                    term-set  (IntHashSet.)]
                (when include-text?
                  (.add txs (l/kv-tx :put (.-rawtext-dbi engine) doc-id
                                     doc-text :int :string)))
                (doseq [^Map$Entry kv (.entrySet doc-terms)]
                  (let [term (.getKey kv)
                        [^IntArrayList positions ^IntArrayList offsets]
                        (.getValue kv)
                        tf   (.size positions)
                        ^PendingTerm pending
                        (pending-term! engine pending-terms term true)
                        tid  (.-id pending)]
                    (let [^doubles max-weight (.-max-weight pending)]
                      (aset-double max-weight 0
                                   (add-max-weight (aget max-weight 0)
                                                   tf unique)))
                    (sl/set (.-postings pending) doc-id tf)
                    (if index-position?
                      (let [pos-info [(.toArray positions) (.toArray offsets)]]
                        (.add txs (l/kv-tx :put positions-dbi [doc-id tid]
                                           pos-info :int-int :pos-info)))
                      (.add term-set tid))))
                (let [doc-info [doc-id unique (.toArray term-set)]]
                  (.add txs (l/kv-tx :put (.-docs-dbi engine) doc-ref doc-info
                                     :data :doc-info))
                  (.add new-docs [doc-id doc-ref unique]))))))
        (doseq [^Map$Entry kv (.entrySet pending-terms)]
          (let [term                 (.getKey kv)
                ^PendingTerm pending (.getValue kv)]
            (.add txs (l/kv-tx :put terms-dbi term
                               [(.-id pending)
                                (aget ^doubles (.-max-weight pending) 0)
                                (.-postings pending)]
                               :string :term-info))))
        (when-not (.isEmpty txs)
          (transact-kv (.-lmdb engine) txs)
          (doseq [^Map$Entry kv (.entrySet pending-terms)]
            (let [^PendingTerm pending (.getValue kv)]
              (when (.-fresh pending)
                (.put terms (.-id pending) (.getKey kv))
                (.put ^TermDictionary (.-dictionary engine) (.getKey kv)
                      (.-id pending)))))
          (doseq [[doc-id doc-ref unique] new-docs]
            (.put docs-map doc-id doc-ref)
            (.put norms doc-id unique)))
        :docs-added
        (finally
          (invalidate-cache! engine))))))

(defn ^:no-doc transact-docs
  "Apply ordered `[:add|:delete doc-ref doc-text]` object arrays in one LMDB
  transaction. Intended for synchronous secondary indexing."
  [^SearchEngine engine ^List ops]
  (with-document-write-lock (.-lmdb engine) (.-docs engine) engine
    (let [terms-dbi         (.-terms-dbi engine)
          positions-dbi     (.-positions-dbi engine)
          rawtext-dbi       (.-rawtext-dbi engine)
          terms             ^SpillableMap (.-terms engine)
          docs-map          ^SpillableMap (.-docs engine)
          norms             ^IntShortHashMap (.-norms engine)
          index-position?   (.-index-position? engine)
          include-text?     (.-include-text? engine)
          pending-terms     (HashMap.)
          pending-doc-ids   (HashMap.)
          pending-doc-terms (HashMap.)
          deleted-refs      (HashSet.)
          added-norms       (IntShortHashMap.)
          state-actions     (FastList.)
          txs               (FastList.)]
      (try
        (letfn [(remove-term! [term doc-id]
                  (when-let [^PendingTerm pending
                             (pending-term! engine pending-terms term false)]
                    (let [term-id  (.-id pending)
                          postings (.-postings pending)]
                      (when (sl/get postings doc-id)
                        (sl/remove postings doc-id)
                        (aset-boolean ^booleans (.-recompute pending) 0 true))
                      (.add txs (l/kv-tx :del positions-dbi
                                         [doc-id term-id] :int-int)))))]
          (dotimes [op-idx (.size ops)]
            (let [^objects entry (.get ops op-idx)
                  kind           (aget entry 0)
                  doc-ref        (aget entry 1)]
              (if (identical? kind :add)
                (let [doc-text (aget entry 2)]
                  (when-not (s/blank? doc-text)
                    (let [result    ((.-analyzer engine) doc-text)
                          doc-terms ^HashMap (collect-terms result)
                          unique    (.size doc-terms)
                          doc-id    (.incrementAndGet
                                      ^AtomicInteger (.-max-doc engine))
                          term-set  (IntHashSet.)]
                      (when include-text?
                        (.add txs (l/kv-tx :put rawtext-dbi doc-id doc-text
                                           :int :string)))
                      (doseq [^Map$Entry kv (.entrySet doc-terms)]
                        (let [term    (.getKey kv)
                              [^IntArrayList positions ^IntArrayList offsets]
                              (.getValue kv)
                              tf      (.size positions)
                              ^PendingTerm pending
                              (pending-term! engine pending-terms term true)
                              term-id (.-id pending)]
                          (let [^doubles max-weight (.-max-weight pending)]
                            (aset-double
                              max-weight 0
                              (add-max-weight (aget max-weight 0) tf unique)))
                          (sl/set (.-postings pending) doc-id tf)
                          (if index-position?
                            (.add txs
                                  (l/kv-tx :put positions-dbi [doc-id term-id]
                                           [(.toArray positions)
                                            (.toArray offsets)]
                                           :int-int :pos-info))
                            (.add term-set term-id))))
                      (.add txs
                            (l/kv-tx :put (.-docs-dbi engine) doc-ref
                                     [doc-id unique (.toArray term-set)]
                                     :data :doc-info))
                      (.put pending-doc-ids doc-ref doc-id)
                      (.put pending-doc-terms doc-ref
                            (.toArray (.keySet doc-terms)))
                      (.remove deleted-refs doc-ref)
                      (.put added-norms doc-id unique)
                      (.add state-actions [:add doc-id doc-ref unique]))))
                (let [[doc-id stored-ref]
                      (when-not (.contains deleted-refs doc-ref)
                        (if-let [doc-id (.get pending-doc-ids doc-ref)]
                          [doc-id doc-ref]
                          (stored-doc-entry engine doc-ref)))]
                  (when-not stored-ref
                    (raise "Document does not exist." {:doc-ref doc-ref}))
                  (.add txs (l/kv-tx :del rawtext-dbi doc-id :int))
                  (if-let [^objects doc-terms
                           (.get pending-doc-terms stored-ref)]
                    (dotimes [term-idx (alength doc-terms)]
                      (remove-term! (aget doc-terms term-idx) doc-id))
                    (doseq [term-id (doc-ref->term-ids engine stored-ref)]
                      (when-let [term (terms term-id)]
                        (remove-term! term doc-id))))
                  (.add txs
                        (l/kv-tx :del (.-docs-dbi engine) stored-ref :data))
                  (.remove pending-doc-ids doc-ref)
                  (.remove pending-doc-ids stored-ref)
                  (.remove pending-doc-terms doc-ref)
                  (.remove pending-doc-terms stored-ref)
                  (.add deleted-refs doc-ref)
                  (.add deleted-refs stored-ref)
                  (.add state-actions [:delete doc-id]))))))
        (doseq [^Map$Entry kv (.entrySet pending-terms)]
          (let [term                 (.getKey kv)
                ^PendingTerm pending (.getValue kv)]
            (.add txs (l/kv-tx :put terms-dbi term
                               [(.-id pending)
                                (pending-max-weight pending norms added-norms)
                                (.-postings pending)]
                               :string :term-info))))
        (when-not (.isEmpty txs)
          (transact-kv (.-lmdb engine) txs)
          (doseq [^Map$Entry kv (.entrySet pending-terms)]
            (let [^PendingTerm pending (.getValue kv)]
              (when (.-fresh pending)
                (.put terms (.-id pending) (.getKey kv))
                (.put ^TermDictionary (.-dictionary engine) (.getKey kv)
                      (.-id pending)))))
          (doseq [action state-actions]
            (let [kind   (nth action 0)
                  doc-id (nth action 1)]
              (if (identical? kind :add)
                (do (.put docs-map doc-id (nth action 2))
                    (.put norms doc-id (nth action 3)))
                (do (.remove docs-map doc-id)
                    (.remove norms doc-id))))))
        :docs-transacted
        (finally
          (invalidate-cache! engine))))))

(defn- hydrate-query*
  [^SearchEngine engine ^long corpus-size tokens]
  (into []
        (comp
          (map (fn [[term freq]]
                 (when-let [[id mw ^SparseIntArrayList sl]
                            (query-term-info engine term)]
                   (let [df (sl/size sl)]
                     {:df df
                      :id id
                      :mw mw
                      :sl sl
                      :tm term
                      :wq (* ^double (tf* freq)
                             ^double (idf df corpus-size))}))))
          (filter map?))
        (frequencies tokens)))

(defn- hydrate-matching-query
  [{:keys [^SearchEngine engine corpus-size matching-groups tokens
           phrases req max-term-visits max-prefix-expansions] :as context}]
  (when-not (pos-int? max-term-visits)
    (raise ":max-term-visits must be a positive integer"
           {:max-term-visits max-term-visits}))
  (when (and (some? max-prefix-expansions)
             (not (and (pos-int? max-prefix-expansions)
                       (<= (long max-prefix-expansions) Integer/MAX_VALUE))))
    (raise ":max-prefix-expansions must be nil or an integer between 1 and 2"
           "147483647"
           {:max-prefix-expansions max-prefix-expansions}))
  (let [^TermDictionary dictionary
        (.-dictionary engine)
        terms       (.-terms engine)
        infos       (HashMap.)
        ^TermDictionary$Budget budget
        (TermDictionary$Budget.
          (long max-term-visits))
        freq        (frequencies tokens)
        info        (fn [tid]
                      (if (.containsKey infos tid)
                        (.get infos tid)
                        (let [term   (terms tid)
                              [id mw postings]
                              (when term
                                (query-term-info engine term))
                              df     (when postings (sl/size postings))
                              result (when (and df
                                                (pos? (long df)))
                                       {:id id :tm term :mw mw :sl postings
                                        :df df})]
                          (.put infos tid result)
                          result)))
        ^IntPredicate live
        (reify IntPredicate
  (test [_ tid] (boolean (info tid))))
        group-data
        (into []
              (keep-indexed
                (fn [idx [key {:keys [mode term max-edits transpositions?
                                      max-expansions]}]]
                  (let [members
                        (if (= mode :exact)
                          (when-let [[tid] (query-term-info engine term)]
                            (when-let [entry (info tid)]
                              [(assoc entry :boost 1.0)]))
                          (mapv
                            (fn [^TermDictionary$Match match]
                              (assoc (info (.-termId match))
                                     :boost
                                     (/ 1.0 (inc (long (.-distance match))))))
                            (case mode
                              :prefix (.prefix dictionary ^String term
                                               (int (or max-prefix-expansions
                                                        Integer/MAX_VALUE))
                                               budget live)
                              :fuzzy (.fuzzy dictionary ^String term
                                             (int max-edits)
                                             (boolean transpositions?)
                                             (int max-expansions)
                                             budget live))))]
                    (when (seq members)
                      (let [bm (RoaringBitmap.)
                            df (reduce max (map :df members))
                            mw (reduce max (map #(* (double (:boost %))
                                                    (double (:mw %))) members))
                            alts
                            (into-array Object
                                        (map #(object-array
                                               [(:sl %) (:boost %)])
                                             members))]
                        (doseq [{:keys [sl]} members]
                          (.or bm (bitmap-provider->roaring
                                    (.-indices ^SparseIntArrayList sl))))
                        {:id (inc (long idx)) :tm key :bm bm :sl nil :df df
                         :mw mw
                         :wq (* (double (tf* (long (get freq key 1))))
                                (double (idf df (long corpus-size))))
                         :alts alts :members members})))))
              matching-groups)
        phrase-terms
        (distinct (mapcat identity (concat (:req phrases) (:fbd phrases))))
        phrase-info (keep (fn [term]
                            (when-let [[tid] (query-term-info engine term)]
                              (info tid)))
                          phrase-terms)
        members     (concat (mapcat :members group-data) phrase-info)]
    (when (or (seq group-data) (empty? req))
      (assoc context
             :qterms (vec (sort-by :df group-data))
             :score-groups (into {} (map (juxt :id :alts)) group-data)
             :score-group-tids (into {} (map (fn [{:keys [id members]}]
                                               [id (mapv :id members)]))
                                     group-data)
             :matched-terms (into {} (map (juxt :id :tm)) members)
             :phrase-tmid (into {} (map (juxt :tm :id)) members)))))

(defn- hydrate-query
  [{:keys [engine corpus-size tokens] :as context}]
  (if (:matching-groups context)
    (hydrate-matching-query context)
    (let [qterms (->> (hydrate-query* engine corpus-size tokens)
                      (sort-by :df)
                      vec)]
      (when (seq qterms)
        (assoc context :qterms qterms)))))

(defn- get-doc-ref
  [^SearchEngine engine doc-filter [_ doc-id]]
  (when-let [doc-ref ((.-docs engine) doc-id)]
    (when (doc-filter doc-ref) doc-ref)))

(defn- add-score
  [^SearchEngine engine doc-filter [score :as result]]
  (when-let [doc-ref (get-doc-ref engine doc-filter result)]
    [doc-ref score]))

(defn- add-offsets
  [^SearchEngine engine doc-filter terms [_ doc-id :as result]]
  (when-let [doc-ref (get-doc-ref engine doc-filter result)]
    [doc-ref
     (sequence
       (comp (map (fn [tid]
                    (when-let [offsets (get-offsets engine doc-id tid)]
                      [(terms tid) (apply vector offsets)])))
             (remove nil?))
       (keys terms))]))

(defn- get-rawtext
  [^SearchEngine engine doc-id]
  (get-value (.-lmdb engine) (.-rawtext-dbi engine) doc-id
             :int :string))

(defn- add-rawtext
  [^SearchEngine engine doc-filter [_ doc-id :as result]]
  (when-let [doc-ref (get-doc-ref engine doc-filter result)]
    [doc-ref (get-rawtext engine doc-id)]))

(defn- add-text+offset
  [^SearchEngine engine doc-filter terms [_ doc-id :as result]]
  (when-let [doc-ref (get-doc-ref engine doc-filter result)]
    [doc-ref
     (get-value (.-lmdb engine) (.-rawtext-dbi engine)
                doc-id :int :string)
     (sequence
       (comp (map (fn [tid]
                 (when-let [offsets (get-offsets engine doc-id tid)]
                   [(terms tid) (apply vector offsets)])))
          (remove nil?))
       (keys terms))]))

(defn- display-xf
  [^SearchEngine engine doc-filter display tms]
  (case display
    :texts+offsets (comp (map #(add-text+offset engine doc-filter tms %))
                         (remove nil?))
    :texts         (comp (map #(add-rawtext engine doc-filter %))
                         (remove nil?))
    :offsets       (comp (map #(add-offsets engine doc-filter tms %))
                         (remove nil?))
    :refs+scores   (comp (map #(add-score engine doc-filter %))
                         (remove nil?))
    :refs          (comp (map #(get-doc-ref engine doc-filter %))
                         (remove nil?))))

(defn- open-dbis
  [lmdb terms-dbi docs-dbi positions-dbi rawtext-dbi]
  (assert (not (closed-kv? lmdb)) "LMDB env is closed.")

  ;; Reopening an existing DBI creates another native writer. Reuse the
  ;; environment's handles, including inside an explicit indexing transaction.
  (let [existing (set (if/list-dbis lmdb))]
    (doseq [[dbi key-size] [[terms-dbi c/+max-key-size+]
                           [docs-dbi c/+max-key-size+]
                           [positions-dbi (* 2 Integer/BYTES)]
                           [rawtext-dbi Integer/BYTES]]]
      (if (contains? existing dbi)
        (if/get-dbi lmdb dbi false)
        (open-dbi lmdb dbi {:key-size key-size})))))

(defn- init-terms
  ([lmdb terms-dbi]
   (init-terms lmdb terms-dbi (sp/new-spillable-map) (TermDictionary.)))
  ([lmdb terms-dbi ^SpillableMap terms ^TermDictionary dictionary]
   (let [max-id (volatile! 0)
         load   (fn [kv]
                  (let [term (b/read-buffer (l/k kv) :string)
                        id   (b/read-buffer (l/v kv) :int)]
                    (when (< ^int @max-id ^int id) (vreset! max-id id))
                    (.put terms id term)
                    (.put dictionary term id)))]
     (visit lmdb terms-dbi load [:all-back])
     [@max-id terms dictionary])))

(defn- init-docs
  ([lmdb docs-dbi]
   (init-docs lmdb docs-dbi (IntShortHashMap.) (sp/new-spillable-map)))
  ([lmdb docs-dbi ^IntShortHashMap norms ^SpillableMap docs]
   (let [max-id (volatile! 0)
         load   (fn [kv]
                  (let [ref  (b/read-buffer (l/k kv) :data)
                        vb   (l/v kv)
                        id   (b/read-buffer vb :int)
                        norm (b/read-buffer vb :short)]
                    (when (< ^int @max-id ^int id) (vreset! max-id id))
                    (.put docs id ref)
                    (.put norms id norm)))]
     (visit lmdb docs-dbi load [:all-back])
     [@max-id norms docs])))

(defn- load-engine
  [lmdb analyzer query-analyzer terms-dbi docs-dbi positions-dbi rawtext-dbi
   index-position? include-text? sync? search-opts]
  (let [[max-doc norms docs]        (init-docs lmdb docs-dbi)
        [max-term terms dictionary] (init-terms lmdb terms-dbi)]
    (->SearchEngine lmdb analyzer query-analyzer
                    terms-dbi docs-dbi positions-dbi rawtext-dbi
                    terms dictionary docs norms (LRUCache. 10000)
                    (AtomicInteger. max-doc) (AtomicInteger. max-term)
                    index-position? include-text? sync? search-opts)))

(defn- search*
  [^SearchEngine engine query opts]
  (let [search-opts     (.-search-opts engine)
        query-analyzer  (.-query-analyzer engine)
        {:keys [display proximity-expansion proximity-max-dist doc-filter]
         :or   {display (or (:display search-opts) c/default-display)
                proximity-expansion
                (or (:proximity-expansion search-opts)
                    c/default-proximity-expansion)
                proximity-max-dist
                (or (:proximity-max-dist search-opts)
                    c/default-proximity-max-dist)
                doc-filter (or (:doc-filter search-opts) c/default-doc-filter)}}
        opts
        fuzzy           (search-option opts search-opts :fuzzy nil)
        prefix          (search-option opts search-opts :prefix nil)
        max-term-visits (search-option opts search-opts :max-term-visits
                                       1000000)]
    (try
      (when-let [context (some-> {:engine engine
                                 ;; Deletions leave gaps in document IDs.
                                 :corpus-size (count (.-docs engine))
                                 :max-doc (.-max-doc engine)
                                 :live-docs (.-docs engine)
                                 :fuzzy fuzzy
                                 :prefix prefix
                                 :max-prefix-expansions
                                 (search-option opts search-opts
                                                :max-prefix-expansions nil)
                                 :max-term-visits max-term-visits}
                               (parse-query query-analyzer query)
                               required-terms
                               hydrate-query
                               setup-env)]
        (let [{:keys [tms]}              context
              {:keys [offset limit top]} (search-page opts search-opts)
              offset                     (long offset)
              limit                      (long limit)
              top                        (long top)]
          (sequence
            (comp (drop offset)
                  (take limit)
                  (display-xf engine doc-filter display tms))
            (if (zero? limit)
              []
              (cached-search-results engine context top proximity-expansion
                                     proximity-max-dist)))))
      (catch TermDictionary$WorkLimitException e
        (throw (ex-info (.getMessage e)
                        {:error :search/max-term-visits-exceeded
                         :query query :max-term-visits max-term-visits}
                        e))))))

(defn- search-view
  "Use the live metadata while it matches the reader. Otherwise rebuild
  once from the pinned DBIs, outside the bulk writer's registry."
  [^SearchEngine engine scope query opts]
  (let [lmdb (.-lmdb engine)
        docs (.-docs engine)
        ;; Never run a user analyzer or filter under the document lock.
        live (when (and (identical? a/en-analyzer (.-query-analyzer engine))
                        (identical? c/default-doc-filter
                                    (search-option opts (.-search-opts engine)
                                                   :doc-filter
                                                   c/default-doc-filter)))
               (locking docs
                 (when (and (nil? @(l/write-txn lmdb))
                            (cpp/thread-reader-current? (kv/raw-lmdb lmdb)))
                   ;; Finish decoding document IDs before releasing the lock.
                   [(doall (search* engine query opts))])))]
    (if live
      (first live)
      (let [view (l/read-index scope docs
                   #(load-engine
                      lmdb (.-analyzer engine) (.-query-analyzer engine)
                      (.-terms-dbi engine) (.-docs-dbi engine)
                      (.-positions-dbi engine) (.-rawtext-dbi engine)
                      (.-index-position? engine) (.-include-text? engine)
                      true (.-search-opts engine))
                   (fn [^SearchEngine view]
                     (.empty ^SpillableMap (.-docs view))
                     (.empty ^SpillableMap (.-terms view))))]
        (search* view query opts)))))

(defn- restore-search-state!
  "Reload shared search metadata after rollback, without analyzing text or
  rewriting index rows. Successful transactions never scan the index."
  [^SearchEngine engine committed-db]
  (locking (.-docs engine)
    (.empty ^SpillableMap (.-docs engine))
    (.empty ^SpillableMap (.-terms engine))
    (.clear ^TermDictionary (.-dictionary engine))
    (.clear ^IntShortHashMap (.-norms engine))
    (invalidate-cache! engine)
    (let [[max-doc]  (init-docs committed-db (.-docs-dbi engine)
                               (.-norms engine) (.-docs engine))
          [max-term] (init-terms committed-db (.-terms-dbi engine)
                                (.-terms engine) (.-dictionary engine))]
      (.set ^AtomicInteger (.-max-doc engine) (int max-doc))
      (.set ^AtomicInteger (.-max-term engine) (int max-term)))))

;; Bulk writers operate directly on DBIs. Keep weak registrations so a commit
;; can also publish into live engines without extending their lifetime.
(defonce ^:private ^WeakHashMap open-engines (WeakHashMap.))

(defn- register-engine
  [engine]
  (locking open-engines (.put open-engines engine true))
  engine)

(defn- publish-writer-state!
  [lmdb ^SearchEngine engine ^HashMap hit-terms ^List new-docs]
  ;; A registered view can outlive its transaction. Use the committing
  ;; handle's write monitor for the shared state.
  (with-document-write-lock lmdb (.-docs engine) engine
    (let [^SpillableMap terms        (.-terms engine)
          ^TermDictionary dictionary (.-dictionary engine)
          ^SpillableMap docs         (.-docs engine)
          ^IntShortHashMap norms     (.-norms engine)
          ^AtomicInteger max-term    (.-max-term engine)
          ^AtomicInteger max-doc     (.-max-doc engine)]
      (doseq [^Map$Entry entry (when hit-terms (.entrySet hit-terms))]
        (let [term (.getKey entry)
              tid  (int (first (.getValue entry)))]
          (.put terms tid term)
          (.put dictionary term tid)
          (.set max-term (max (.get max-term) tid))))
      (doseq [[id ref norm] new-docs]
        (.put docs id ref)
        (.put norms id norm)
        (.set max-doc (max (.get max-doc) (int id))))
      (when hit-terms
        (invalidate-cache! engine)))))

(defn- publish-writer-batch
  [lmdb terms-dbi hit-terms new-docs]
  (let [owner     (if/kv-info lmdb)
        engines   (locking open-engines (vec (.keySet open-engines)))
        published (when (< 1 (count engines)) (IdentityHashMap.))]
    (doseq [^SearchEngine engine engines
            :when (and (if owner
                         (identical? owner (if/kv-info (.-lmdb engine)))
                         (identical? lmdb (.-lmdb engine)))
                       (= terms-dbi (.-terms-dbi engine)))]
      ;; Transfer shares the metadata guarded by docs, including ID counters.
      ;; Every view owns a separate cache and must see the committed terms.
      (if (and published
               (.put published (.-docs engine) true))
        (when hit-terms (invalidate-cache! engine))
        (publish-writer-state! lmdb engine hit-terms new-docs)))))

(def default-opts {:analyzer        a/en-analyzer
                   :index-position? false
                   :include-text?   false
                   :search-opts     default-search-opts})

(def ^:private analyzer-udf-kinds
  {:analyzer       #{:analyzer}
   :query-analyzer #{:analyzer :query-analyzer}})

(defn- analyzer-udf-reference?
  [x]
  (or (udf/descriptor? x) (keyword? x)))

(defn- analyzer-token-int?
  [x]
  (and (integer? x)
       (<= 0 (long x) Integer/MAX_VALUE)))

(defn- analyzer-token
  [udf-desc token]
  (let [items (try
                (vec token)
                (catch Exception e
                  (raise "Analyzer UDF returned a non-sequential token"
                         e
                         {:descriptor udf-desc
                          :token      token})))]
    (when-not (= 3 (count items))
      (raise "Analyzer UDF token must be [term position offset]"
             {:descriptor udf-desc
              :token      token}))
    (let [[term position offset] items]
      (when-not (string? term)
        (raise "Analyzer UDF token term must be a string"
               {:descriptor udf-desc
                :token      token}))
      (when-not (analyzer-token-int? position)
        (raise "Analyzer UDF token position must be a non-negative integer"
               {:descriptor udf-desc
                :token      token}))
      (when-not (analyzer-token-int? offset)
        (raise "Analyzer UDF token offset must be a non-negative integer"
               {:descriptor udf-desc
                :token      token}))
      [term (int position) (int offset)])))

(defn- analyzer-result
  [udf-desc result]
  (mapv #(analyzer-token udf-desc %) (or result [])))

(defn- resolve-analyzer-udf
  [udf-registry domain k value]
  (let [udf-desc (udf/descriptor-or-registered udf-registry
                                                (analyzer-udf-kinds k)
                                                value)
        callable (udf/materialize udf-registry
                                  {:feature :fulltext-analyzer
                                   :domain  domain
                                   :kind    k}
                                  udf-desc)]
    (fn [text]
      (analyzer-result udf-desc (callable text)))))

(defn- resolve-analyzer-option
  [udf-registry domain k value]
  (if (analyzer-udf-reference? value)
    (resolve-analyzer-udf udf-registry domain k value)
    value))

(defn- resolve-analyzer-options
  [{:keys [domain udf-registry] :as opts}]
  (-> opts
      (cond-> (contains? opts :analyzer)
        (update :analyzer
                #(resolve-analyzer-option udf-registry domain :analyzer %)))
      (cond-> (contains? opts :query-analyzer)
        (update :query-analyzer
                #(resolve-analyzer-option udf-registry domain :query-analyzer
                                          %)))
      (dissoc :udf-registry)))

(defn new-search-engine*
  ([lmdb]
   (new-search-engine* lmdb nil))
  ([lmdb opts]
   (new-search-engine* lmdb opts true))
  ([lmdb {:keys [domain]
          :or   {domain c/default-domain}
          :as   opts} create?]
   (let [opts          (resolve-analyzer-options (assoc opts :domain domain))
         {:keys [analyzer query-analyzer index-position? include-text?
                 search-opts]
          :or   {analyzer        (default-opts :analyzer)
                 index-position? (default-opts :index-position?)
                 include-text?   (default-opts :include-text?)
                 search-opts     (default-opts :search-opts)}}
         opts
         terms-dbi     (str domain "/" c/terms)
         docs-dbi      (str domain "/" c/docs)
         positions-dbi (str domain "/" c/positions)
         rawtext-dbi   (str domain "/" c/rawtext)]
     (when (or create?
               (every? (set (if/list-dbis lmdb))
                       [terms-dbi docs-dbi positions-dbi rawtext-dbi]))
       (if create?
         (open-dbis lmdb terms-dbi docs-dbi positions-dbi rawtext-dbi)
         (doseq [dbi [terms-dbi docs-dbi positions-dbi rawtext-dbi]]
           (if/get-dbi lmdb dbi false)))
       (register-engine
         (load-engine lmdb analyzer (or query-analyzer analyzer)
                      terms-dbi docs-dbi positions-dbi rawtext-dbi
                      index-position? include-text? (si/sync-indexing? opts)
                      search-opts))))))

(defn ^:no-doc open-search-engine
  "Open existing search DBIs without creating them. Return nil when missing."
  [lmdb opts]
  (new-search-engine* lmdb opts false))

(defn new-search-engine
  ([lmdb]
   (new-search-engine lmdb {}))
  ([lmdb opts]
   (if (inl/implements-protocol? if/IRemoteKV lmdb)
     (if/remote-new-search-engine lmdb opts)
     (new-search-engine* lmdb opts))))

(defn transfer
  "transfer state of an existing engine to an new engine that has a
  different LMDB instance, e.g. result of `mark-write`"
  [^SearchEngine old lmdb]
  (register-engine
    (->SearchEngine lmdb
                    (.-analyzer old)
                    (.-query-analyzer old)
                    (.-terms-dbi old)
                    (.-docs-dbi old)
                    (.-positions-dbi old)
                    (.-rawtext-dbi old)
                    (.-terms old)
                    (.-dictionary old)
                    (.-docs old)
                    (.-norms old)
                    ;; A write view may have cached postings and result sets
                    ;; from an aborted transaction. Never carry across views.
                    (LRUCache. 10000)
                    (.-max-doc old)
                    (.-max-term old)
                    (.-index-position? old)
                    (.-include-text? old)
                    (.-sync? old)
                    (.-search-opts old))))

(defprotocol IIndexWriter
  (write [this doc-ref doc-text])
  (commit [this]))

(deftype IndexWriter [lmdb
                      analyzer
                      terms-dbi
                      docs-dbi
                      positions-dbi
                      rawtext-dbi
                      ^AtomicInteger max-doc
                      ^AtomicInteger max-term
                      index-position?
                      include-text?
                      ^FastList txs
                      ^HashMap hit-terms
                      ^FastList new-docs]
  IIndexWriter
  (write [_ doc-ref doc-text]
    (when-not (s/blank? doc-text)
      (let [result    (analyzer doc-text)
            new-terms ^HashMap (collect-terms result)
            unique    (.size new-terms)
            doc-id    (.incrementAndGet ^AtomicInteger max-doc)
            term-set  (IntHashSet.)
            batch     (if index-position?
                        c/*index-writer-batch-size-pos*
                        c/*index-writer-batch-size*)]
        (when include-text?
          (.add txs (l/kv-tx :put rawtext-dbi doc-id doc-text :int :string
                             [:append])))
        (doseq [^Map$Entry kv (.entrySet new-terms)]
          (let [term                                            (.getKey kv)
                [^IntArrayList positions ^IntArrayList offsets] (.getValue kv)
                tf                                              (.size
                                                                  positions)

                [tid mw sl]
                (or (.get hit-terms term)
                    (get-value lmdb terms-dbi term :string :term-info)
                    [(.incrementAndGet ^AtomicInteger max-term)
                     0.0
                     (sl/sparse-arraylist)])]
            (.put hit-terms term
                  [tid (add-max-weight mw tf unique) (sl/set sl doc-id tf)])
            (if index-position?
              (.add txs (l/kv-tx :put positions-dbi [doc-id tid]
                                 [(.toArray positions) (.toArray offsets)]
                                 :int-int :pos-info))
              (.add ^IntHashSet term-set (int tid)))))
        (.add txs (l/kv-tx :put docs-dbi doc-ref
                           [doc-id unique (.toArray ^IntHashSet term-set)]
                           :data :doc-info))
        ;; Publish metadata at batch boundaries to bound writer memory and
        ;; avoid rescanning the documents DBI when the import commits.
        (.add new-docs [doc-id doc-ref unique])
        (when (< ^long batch (.size txs))
          (transact-kv lmdb txs)
          (publish-writer-batch lmdb terms-dbi nil new-docs)
          (.clear txs)
          (.clear new-docs)))))

  (commit [_]
    (transact-kv lmdb txs)
    (publish-writer-batch lmdb terms-dbi nil new-docs)
    (.clear txs)
    (.clear new-docs)
    (doseq [^Map$Entry kv (.entrySet hit-terms)]
      (.add txs (l/kv-tx :put terms-dbi (.getKey kv)
                         (.getValue kv) :string :term-info)))
    (let [result (transact-kv lmdb txs)]
      (.clear txs)
      (publish-writer-batch lmdb terms-dbi hit-terms nil)
      (.clear hit-terms)
      result)))

(defn- init-max-id [lmdb dbi]
  (let [max-id (volatile! 0)
        load   (fn [kv]
                 (let [id (b/read-buffer (l/v kv) :int)]
                   (when (< ^int @max-id ^int id) (vreset! max-id id))))]
    (visit lmdb dbi load [:all-back])
    @max-id))

(defn search-index-writer
  ([lmdb]
   (search-index-writer lmdb nil))
  ([lmdb {:keys [domain analyzer index-position? include-text?]
          :or   {domain          c/default-domain
                 analyzer        a/en-analyzer
                 index-position? false
                 include-text?   false}
          :as   opts}]
   (let [opts          (resolve-analyzer-options (assoc opts :domain domain))
         {:keys [analyzer index-position? include-text?]
          :or   {analyzer        a/en-analyzer
                 index-position? false
                 include-text?   false}}
         opts
         terms-dbi     (str domain "/" c/terms)
         docs-dbi      (str domain "/" c/docs)
         positions-dbi (str domain "/" c/positions)
         rawtext-dbi   (str domain "/" c/rawtext)]
     (open-dbis lmdb terms-dbi docs-dbi positions-dbi rawtext-dbi)
     (->IndexWriter lmdb
                    analyzer
                    terms-dbi
                    docs-dbi
                    positions-dbi
                    rawtext-dbi
                    (AtomicInteger. (init-max-id lmdb docs-dbi))
                    (AtomicInteger. (init-max-id lmdb terms-dbi))
                    index-position?
                    include-text?
                    (FastList.)
                    (HashMap.)
                    (FastList.)))))



(comment
  (def lmdb (time (if/open-kv "search-bench/data/wiki-datalevin-all")))
  (def engine (time (new-search-engine lmdb)))
  (doc-count engine)
  (search engine "debian linux")

  )
