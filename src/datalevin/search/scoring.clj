;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.search.scoring
  "Boolean filtering, candidate selection, phrase matching and ranking."
  (:require
   [datalevin.sparselist :as sl]
   [datalevin.util :as u :refer [cond+]])
  (:import
   [datalevin.sparselist SparseIntArrayList]
   [datalevin.utl GrowingIntArray PriorityQueue]
   [java.io Writer]
   [java.util ArrayList Arrays]
   [java.util.concurrent.atomic AtomicInteger]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive IntShortHashMap
    IntDoubleHashMap]
   [org.roaringbitmap ImmutableBitmapDataProvider PeekableIntIterator
    RoaringBitmap]
   [org.roaringbitmap.buffer ImmutableRoaringBitmap]))

(defprotocol IScoringSource
  (get-pos-info [engine doc-id term-id]
    "Read term positions and offsets from the current index view.")
  (stored-doc-entry [engine doc-ref]
    "Resolve a document reference to its current ID and stored reference."))

(defn idf
  "inverse document frequency of a term"
  [^long freq N]
  (if (zero? freq) 0 (Math/log10 (/ ^long N freq))))

(defn tf*
  "log-weighted term frequency"
  [freq]
  (if (zero? ^short freq) 0 (+ (Math/log10 ^short freq) 1)))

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
   ^"[Ldatalevin.search.scoring.Candidate;" candidates]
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
   ^"[Ldatalevin.search.scoring.Candidate;" candidates]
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

(defn- candidate-array
  [^FastList candidates]
  (.toArray candidates ^"[Ldatalevin.search.scoring.Candidate;"
            (make-array Candidate (.size candidates))))

(defn bitmap-provider->roaring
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
        union-bm (prefix-union-bm rbms z)
        lst      (FastList.)]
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
                                iter)))))
    (candidate-array lst)))

(defn- next-candidates
  [did ^"[Ldatalevin.search.scoring.Candidate;" candidates]
  (let [did+1 (inc ^int did)
        lst   (FastList.)]
    (dotimes [i (alength candidates)]
      (let [candidate (aget candidates i)]
        (skip-before candidate did+1)
        (when (has-next? candidate) (.add lst candidate))))
    (candidate-array lst)))

(defn- skip-candidates
  [pivot pivot-did ^"[Ldatalevin.search.scoring.Candidate;" candidates]
  (let [lst (FastList.)]
    (dotimes [i (alength candidates)]
      (let [candidate (aget candidates i)]
        (if (< i ^long pivot)
          (do (skip-before candidate pivot-did)
              (when (has-next? candidate) (.add lst candidate)))
          (.add lst candidate))))
    (candidate-array lst)))

(defn- current-threshold
  [^PriorityQueue pq]
  (if (< (.size pq) (.maxSize pq))
    -0.1
    (nth (.top pq) 0)))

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
    (loop [^"[Ldatalevin.search.scoring.Candidate;" candidates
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

(defn setup-env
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

(defn- score-docs
  [{:keys [tids wqs] :as context} n norms result position?]
  (fn [engine pq tao to-get expansion max-dist]
    (if position?
      (let [pq0 (priority-queue (* ^long to-get ^long expansion))]
        (tf-idf-scoring context result tao n pq0 norms)
        (proximity-scoring engine max-dist tids wqs norms pq0 pq context))
      (tf-idf-scoring context result tao n pq norms))))

(defn rank
  "Return the top scored document IDs before pagination and display."
  [{:keys [engine req] :as context} norms position? top proximity-expansion
   proximity-max-dist]
  (let [n (count req)]
    (if (zero? n)
      (all-docs context top)
      (let [result  (RoaringBitmap.)
            scoring (score-docs context n norms result position?)]
        (tiered-scoring top scoring engine proximity-expansion
                        proximity-max-dist result n)))))
