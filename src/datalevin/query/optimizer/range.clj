;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.range
  "Range and predicate pushdown helpers."
  (:require
   [clojure.set :as set]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.parser]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.requirements :as req]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.shape :as shape]
   [datalevin.util :as u])
  (:import
   [java.nio.charset StandardCharsets]
   [java.util Arrays]
   [datalevin.utl LikeFSM QueryKey]
   [datalevin.parser Predicate SrcVar]))

(defn- source-form?
  [form]
  (cond
    (instance? SrcVar form) true
    (shape/quoted-form? form)  false
    (shape/source? form)       true
    (map? form)             (some (fn [[k v]]
                                    (or (source-form? k)
                                        (source-form? v)))
                                  form)
    (coll? form)            (some source-form? form)
    :else                   false))

(defn- predicate-sites
  "Index value bindings and their equality links. Pushing restrictions changes
  their predicates and ranges, so these paths stay valid throughout the pass."
  [graph]
  (reduce-kv
    (fn [sites source nodes]
      (reduce-kv
        (fn [sites entity node]
          (reduce
            (fn [sites field]
              (reduce-kv
                (fn [sites i entry]
                  (if-let [v (:var entry)]
                    (update sites v u/conjv [source entity field i])
                    sites))
                sites (get node field)))
            sites [:free :links]))
        sites nodes))
    {} graph))

(defn- update-sites [graph paths f]
  (reduce (fn [g path]
            (update-in g path #(f (first path) %)))
          graph paths))

(defn- value-order ^long [x y]
  (cond
    (identical? x y) 0
    (or (= x c/v0) (= y c/vmax)) -1
    (or (= x c/vmax) (= y c/v0)) 1
    :else (compare x y)))

(defn- endpoint-order
  "Closed starts precede open starts. Open ends precede closed ends."
  ^long [[p x] [q y] first-edge]
  (let [order (value-order x y)]
    (cond
      (not (zero? order)) order
      (= p q)             0
      (= p first-edge)    -1
      :else               1)))

(defn- nonempty-span? [[left lo] [right hi]]
  (let [order (value-order lo hi)]
    (or (neg? order)
        (and (zero? order)
             (= :closed left right)))))

(defn combine-ranges
  "Normalize a union into sorted, disjoint intervals. Touching intervals
  can merge if at least one includes their shared endpoint."
  [ranges]
  (reduce
    (fn [out [[left lo :as start] end :as span]]
      (if (nonempty-span? start end)
        (if-let [[prev [right hi :as finish]] (peek out)]
          (let [order (value-order lo hi)]
            (if (or (pos? order)
                    (and (zero? order)
                         (= :open left right)))
              (conj out span)
              (if (pos? (endpoint-order end finish :open))
                (conj (pop out) [prev end])
                out)))
          [span])
        out))
    [] (sort-by first #(endpoint-order %1 %2 :closed) ranges)))

(defn- flip [c]
  (if (identical? c :open) :closed :open))

(defn flip-ranges
  ([ranges]
   (flip-ranges ranges c/v0 c/vmax))
  ([ranges v0 vmax]
   (let [vs (reduce
             (fn [vs [[cl l] [cr r]]]
               (-> vs
                   (assoc-in [(dec (count vs)) (count (peek vs))]
                             [(if (= l v0) cl (flip cl)) l])
                   (conj [[(if (= r vmax) cr (flip cr)) r]])))
             [[[:closed v0]]] ranges)]
     (assoc-in vs [(dec (count vs)) (count (peek vs))]
               [:closed vmax]))))

(defn- intersect-pair [left right]
  ;; Retain the longer span for the next overlap, even if this pair
  ;; missed. A range can cross any number of points in an IN predicate.
  (loop [xs  (seq left)
         ys  (seq right)
         out []]
    (if (and xs
             ys)
      (let [[a b] (first xs)
            [c d] (first ys)
            ends  (endpoint-order b d :open)
            start (if (neg? (endpoint-order a c :closed)) c a)
            end   (if (pos? ends) d b)]
        (recur (if (pos? ends) xs (next xs))
               (if (neg? ends) ys (next ys))
               (if (nonempty-span? start end) (conj out [start end]) out)))
      out)))

(defn intersect-ranges
  "Intersect unions independently. Only a point closed on both sides
  survives when the lower and upper bounds coincide."
  [& ranges]
  (when (seq ranges)
    (let [result (reduce intersect-pair (map combine-ranges ranges))]
      (when (seq result) result))))

(defn- add-range
  [m & rs]
  (let [old (:range m)]
    (if (= old :empty-range)
      m
      (let [ranges (if old (intersect-ranges old rs) (combine-ranges rs))]
        (assoc m :range (if (seq ranges) ranges :empty-range))))))

(defn- prefix-successor
  "An exclusive upper bound for a string prefix in both UTF-8 index order and
  UTF-16 predicate order. Carry past code points with no successor in both."
  [^String prefix]
  (loop [end (.length prefix)]
    (when (pos? end)
      (let [cp    (.codePointBefore prefix end)
            start (- end (Character/charCount cp))]
        ;; U+FFFF -> U+10000 reverses UTF-16 order. U+10FFFF has no
        ;; successor. A shorter prefix gives a safe, possibly wider bound.
        (if (or (= cp 0xFFFF) (= cp 0x10FFFF))
          (recur start)
          (str (.substring prefix 0 start)
               (String. (Character/toChars
                          (if (= cp 0xD7FF) 0xE000 (inc cp))))))))))

(defn- inline-string-bound?
  [^String s]
  ;; Giant keys truncate their value and append an allocated ID, so they
  ;; cannot serve as exact logical range endpoints.
  (< (alength (.getBytes s StandardCharsets/UTF_8)) c/+val-bytes-wo-hdr+))

(defn disjoint-scan-ranges?
  "Prove that native scans cannot visit a value twice. Compare encoded index
  keys, including sentinels and endpoint inclusion. Unknown encodings and giant
  bounds retain deduplication; a single scan needs no endpoint comparison."
  [value-type ranges]
  (if (<= (count ranges) 1)
    true
    (let [native-type (case value-type
                        (:string :db.type/string) :db.type/string
                        (:long :db.type/long)     :db.type/long
                        (:ref :db.type/ref)       :db.type/ref
                        nil)
          valid?
          (fn [value]
            (or (#{c/v0 c/vmax} value)
                (if (= native-type :db.type/string)
                  (and (string? value)
                       (.canEncode (.newEncoder StandardCharsets/UTF_8)
                                   ^String value)
                       (inline-string-bound? value))
                  (int? value))))
          cmp         (fn [^bytes a ^bytes b] (Arrays/compareUnsigned a b))]
      (boolean
        (when (and native-type
                   (every?
                     (fn [[[cl lo] [ch hi]]]
                       (and (#{:open :closed} cl)
                            (#{:open :closed} ch)
                            (valid? lo)
                            (valid? hi)))
                     ranges))
          (let [encoded (mapv
                          (fn [interval]
                            (mapv
                              (fn [[edge value]]
                                [edge (b/indexable-bytes
                                        (b/indexable nil 0 value
                                                     native-type c/gmax))])
                              interval))
                          ranges)]
            (and (every? (fn [[[cl lo] [ch hi]]]
                           (let [order (long (cmp lo hi))]
                             (or (neg? order)
                                 (and (zero? order)
                                      (= cl ch :closed)))))
                         encoded)
                 (every? (fn [[[_ [ch hi]] [[cl lo] _]]]
                           (let [order (long (cmp hi lo))]
                             (or (neg? order)
                                 (and (zero? order)
                                      (not= [ch cl] [:closed :closed])))))
                         (partition 2 1 (sort #(cmp (second (first %1))
                                                    (second (first %2)))
                                              encoded))))))))))

(defn- prefix-lower-bound
  "NUL suffixes can precede the bare prefix in AVE. Step back at the last
  nonzero code point, staying below the prefix in both UTF-8 and UTF-16."
  [^String prefix]
  (loop [end (.length prefix)]
    (if (zero? end)
      [:closed c/v0]
      (let [cp    (.codePointBefore prefix end)
            start (- end (Character/charCount cp))]
        (if (zero? cp)
          (recur start)
          (let [prev (case cp (0xE000 0x10000) 0xD7FF (dec cp))]
            [:open (str (.substring prefix 0 start)
                        (String. (Character/toChars (int prev))))]))))))

(defn- literal-prefix-range
  [^String prefix]
  (when (and (pos? (.length prefix))
             (.canEncode (.newEncoder StandardCharsets/UTF_8) prefix)
             (inline-string-bound? prefix))
    (let [upper (prefix-successor prefix)]
      (when (or (nil? upper) (inline-string-bound? upper))
        [(prefix-lower-bound prefix)
         (if upper [:open upper] [:closed c/vmax])]))))

(defn- like-convert-range
  "Restrict scans only where the literal pattern proves a safe bound.
  Escapes terminate the known prefix; the original matcher interprets them."
  [m ^String pattern escape]
  (let [escape (or escape \!)]
    (if (and (char? escape)
             (< (int escape) 128)
             (.canEncode (.newEncoder StandardCharsets/UTF_8) pattern))
      (let [end    (long
                     (reduce
                       min
                       (.length pattern)
                       (filter #(<= 0 ^long %)
                               [(.indexOf pattern (int \%))
                                (.indexOf pattern (int \_))
                                (.indexOf pattern (int escape))])))
            exact? (= end (.length pattern))
            prefix (.substring pattern 0 end)]
        (cond
          (not (inline-string-bound? prefix)) m

          exact?
          (add-range m [[:closed pattern] [:closed pattern]])

          (zero? end) m

          :else
          (if-let [range (literal-prefix-range prefix)]
            (add-range m range)
            m)))
      m)))

(defn activate-var-pred
  [{:keys [make-call resolve-pred prepare-call]} var clause]
  (when clause
    (if (fn? clause)
      clause
      (let [[f & args] clause
            idxs       (u/idxs-of #(= var %) args)
            ni         (count idxs)
            idxs-arr   (int-array idxs)
            args       (object-array args)
            resolved   (resolve-pred f nil)
            call       (if prepare-call
                         (prepare-call resolved args (set idxs))
                         (make-call resolved))
            factory
            (fn []
              (let [args-arr (aclone ^objects args)]
                (fn var-pred [x]
                  (dotimes [i ni]
                    (aset args-arr (aget idxs-arr i) x))
                  (call args-arr))))]
        (qpred/forkable-predicate factory)))))

(defn add-pred
  ([old-pred new-pred]
   (add-pred old-pred new-pred false))
  ([old-pred new-pred or?]
   (qpred/combine-predicates old-pred new-pred or?)))

(defn- push-residual
  "Describe the conjunction in evaluation order. Keep its form on the
  callable so the executable graph still has just one predicate field."
  [{old :pred :as clause} expression pred]
  (let [combined (add-pred old pred)
        forms    (::residuals (meta old))]
    (assoc clause :pred
           (if (or (nil? old) forms)
             (vary-meta combined assoc ::residuals
                        (conj (or forms []) expression))
             combined))))

(defn numeric-interval?
  "A bounded native range whose decoded values use the same numeric ordering."
  [value-type ranges]
  (when (and (vector? ranges)
             (= 1 (count ranges))
             (= 2 (count (first ranges))))
    (let [endpoint? (case value-type
                      :db.type/long #(instance? Long %)
                      :db.type/double #(and (instance? Double %)
                                            (Double/isFinite (double %)))
                      nil)]
      (and endpoint?
           (every? (fn [[edge value]] (and (#{:open :closed} edge)
                                           (endpoint? value)))
                   (first ranges))))))

(defn exact-inequality-range?
  "Whether AVE keys preserve the consumer's comparison across the domain.
  UTF-8 and UTF-16 disagree on supplementary characters. UUID words are
  unsigned in the index. Generic serialization and giant prefixes also
  cannot certify a range or an ordered page."
  [value-type]
  (case value-type
    (:db.type/long :db.type/ref :db.type/float :db.type/double
     :db.type/instant :db.type/boolean) true
    false))

(defn exact-inequality-bound?
  "An order-preserving index still needs a lossless endpoint. Coercing a
  fractional bound to long or rounding a double to float moves the cut.
  Keep mixed integer/floating comparisons on long keys in the predicate,
  since adjacent large integers can compare equal to the same double."
  [value-type x]
  (case value-type
    :db.type/long (int? x)
    :db.type/ref (and (int? x)
                      (not (neg? (long x))))
    (:db.type/float :db.type/double)
    (and (or (float? x)
             (and (int? x)
                  (<= -9007199254740992 (long x) 9007199254740992)))
         (Double/isFinite (double x))
         (or (= value-type :db.type/double)
             (== (double x) (double (unchecked-float x)))))
    :db.type/instant (= java.util.Date (class x))
    :db.type/boolean (boolean? x)
    false))

(defn- optimize-like
  [helpers source m pred [input pattern {:keys [escape]} :as args] v not?]
  ;; Validate constant patterns before choosing a range. An empty scan may
  ;; never invoke the residual matcher that would otherwise reject them.
  (when (and (= input v)
             (string? pattern))
    (LikeFSM/isValid ^String pattern (char (or escape \!))))
  (let [m' (push-residual m pred (activate-var-pred helpers v pred))]
    ;; A literal prefix is only a superset of LIKE matches. Complementing
    ;; it for NOT LIKE would discard valid rows before the predicate runs.
    ;; Keep negation as a residual filter, including alongside other ranges.
    (if (and (not not?)
             ;; The fourth argument to like can invert the matcher.
             (<= 2 (count args) 3)
             (= input v)
             (string? pattern)
             (:attr-value-type helpers)
             (#{:string :db.type/string}
              ((:attr-value-type helpers) source (:attr m))))
      (like-convert-range m' pattern escape)
      m')))

(defn- exact-inequality-shape?
  "Endpoints encode the whole comparison only for one bound or a pair of
  bounds with the variable between them."
  [v args]
  (let [[a b c] args]
    (case (count args)
      2 (or (and (= a v)
                 (not (shape/free-var? b)))
            (and (= b v)
                 (not (shape/free-var? a))))
      3 (and (= b v)
             (not (shape/free-var? a))
             (not (shape/free-var? c)))
      false)))

(defn- inequality->range
  [m f args v]
  (let [args (vec args)
        ac-1 (dec (count args))
        i    ^long (u/index-of #(= % v) args)
        fa   (first args)
        pa   (peek args)]
    (case f
      <  (cond
           (== 0 i)   (add-range m [[:closed c/v0] [:open pa]])
           (= i ac-1) (add-range m [[:open fa] [:closed c/vmax]])
           :else      (add-range m [[:open fa] [:open pa]]))
      <= (cond
           (== 0 i)   (add-range m [[:closed c/v0] [:closed pa]])
           (= i ac-1) (add-range m [[:closed fa] [:closed c/vmax]])
           :else      (add-range m [[:closed fa] [:closed pa]]))
      >  (cond
           (== 0 i)   (add-range m [[:open pa] [:closed c/vmax]])
           (= i ac-1) (add-range m [[:closed c/v0] [:open fa]])
           :else      (add-range m [[:open pa] [:open fa]]))
      >= (cond
           (== 0 i)   (add-range m [[:closed pa] [:closed c/vmax]])
           (= i ac-1) (add-range m [[:closed c/v0] [:closed fa]])
           :else      (add-range m [[:closed pa] [:closed fa]])))))

(defn range->inequalities
  "Return predicates whose conjunction preserves both range endpoints."
  [v [[so sc :as s] [eo ec :as e]]]
  (let [lower-op (if (identical? so :open) '< '<=)
        upper-op (if (identical? eo :open) '< '<=)]
    (cond
      (= s [:closed c/v0]) [(list upper-op v ec)]
      (= e [:closed c/vmax]) [(list lower-op sc v)]
      (= so eo) [(list lower-op sc v ec)]
      ;; A chained comparison can only represent matching endpoint kinds.
      :else [(list lower-op sc v) (list upper-op v ec)])))

(defn- equality-constant
  "A single point can replace only a binary variable/constant comparison."
  [v args]
  (when (= 2 (count args))
    (let [[left right] args
          value        (cond (= left v) right (= right v) left)]
      (when-not (or (shape/free-var? value) (QueryKey/containsBytes value))
        value))))

(defn ^:no-doc constant-predicate-ranges
  "Lower one admitted variable/constant predicate without metadata, reads or
  function resolution. The caller proves index eligibility and retains any
  logical residual required by its encoding."
  [operator variable constant variable-first?]
  (let [args (if variable-first? [variable constant] [constant variable])]
    (if (= '= operator)
      [[[:closed constant] [:closed constant]]]
      (:range (inequality->range {} operator args variable)))))

(defn- nested-pred
  [helpers f args v]
  (let [len      (count args)
        fn-preds (object-array len)
        args     (object-array args)
        call     ((:make-call helpers) ((:resolve-pred helpers) f nil))]
    (dotimes [i len]
      (let [arg (aget args i)]
        (cond
          (= arg v)
          (aset fn-preds i (qpred/shareable-predicate identity))

          (list? arg)
          (aset fn-preds i (if (some list? arg)
                             (nested-pred helpers (first arg) (rest arg) v)
                             (activate-var-pred helpers v arg))))))
    (let [factory
          (fn []
            (let [args-arr (aclone ^objects args)
                  fn-arr   (qpred/fork-predicates fn-preds)]
              (fn [x]
                (dotimes [i len]
                  (when-some [f (aget fn-arr i)]
                    (aset args-arr i (f x))))
                (call args-arr))))]
      (if (every? qpred/forkable-predicate? fn-preds)
        (qpred/forkable-predicate factory)
        (factory)))))

(defn- split-and-clauses
  "If pred is an (and ...) form where every arg is a predicate list,
  return a flat seq of those predicate lists; otherwise nil."
  [pred]
  (when (and (list? pred)
             (= 'and (first pred)))
    (let [args (rest pred)]
      (when (every? list? args)
        (mapcat (fn [arg]
                  (or (split-and-clauses arg) [arg]))
                args)))))

(defn- equality-union-values
  [form v]
  (when (seq? form)
    (let [[op & args] form]
      (case op
        = (when (= 2 (count args))
            (let [[left right] args
                  value        (cond (= left v) right (= right v) left)]
              (when (and (some? value)
                         (not (shape/free-var? value))
                         (not (coll? value))
                         (not (source-form? value)))
                [value])))
        or (when (seq args)
             (let [values (mapv #(equality-union-values % v) args)]
               (when (every? some? values) (into [] cat values))))
        nil))))

(defn- exact-equality-value?
  [value-type value]
  (case value-type
    (:db.type/long :db.type/ref) (exact-inequality-bound? value-type value)
    :db.type/string (and (string? value)
                         (inline-string-bound? value)
                         (.canEncode (.newEncoder StandardCharsets/UTF_8)
                                     ^String value))
    :db.type/keyword (and (keyword? value)
                          (not (#{c/v0 c/vmax} value))
                          (inline-string-bound? (str value)))
    :db.type/boolean (boolean? value)
    :db.type/uuid (uuid? value)
    :db.type/instant (= java.util.Date (class value))
    false))

(defn- point-ranges
  "Each point must preserve equality. Its complement also needs the same
  ordering in AVE and in the decoded comparisons used by a merge scan."
  [helpers source m values negate?]
  (if (empty? values)
    (if negate? m (assoc m :range :empty-range))
    (when-let [type-of (:attr-value-type helpers)]
      (let [vt (type-of source (:attr m))]
        (when (and (or (not negate?) (exact-inequality-range? vt))
                   (every? #(exact-equality-value? vt %) values))
          (let [xs     (distinct (seq values))
                points (map (fn [x] [[:closed x] [:closed x]])
                            (if negate? (sort xs) xs))]
            (apply add-range m (if negate? (flip-ranges points) points))))))))

(defn- guarded-prefix-range
  [^String prefix]
  [(prefix-lower-bound prefix) [:open (prefix-successor prefix)]])

(defn- contains-literal [v arm]
  (when (and (seq? arm)
             (= 3 (count arm))
             (= 'like (first arm))
             (= v (second arm))
             (string? (nth arm 2)))
    (when-let [[_ ^String s] (re-matches #"%([^!_%]{3,})%" (nth arm 2))]
      (when (every? #(<= 32 (int %) 126) s)
        (.getBytes s StandardCharsets/US_ASCII)))))

(defn- like-union-filter
  "Each arm must contain its literal. Never bypass an earlier residual
  that could raise an error or call user code."
  [{:keys [pred]} arms v]
  (when (and (<= 2 (count arms) 4)
             (or (nil? pred)
                 (when-let [forms (::residuals (meta pred))]
                   (every? #(and (seq? %)
                                 (= 3 (count %))
                                 (= 'not= (first %))
                                 (= v (second %))
                                 (string? (nth % 2)))
                           forms))))
    (let [literals (mapv #(contains-literal v %) arms)]
      (when (every? some? literals)
        (into-array (class (first literals)) literals)))))

(defn- like-union-ranges
  "An OR can restrict a string scan only if every arm supplies a bound."
  [helpers source m arms v]
  (when (and (seq arms)
             (:attr-value-type helpers)
             (#{:string :db.type/string} ((:attr-value-type helpers)
                                           source (:attr m))))
    (let [ranges
          (mapv (fn [arm]
                  (when (and (seq? arm)
                             (= 3 (count arm))
                             (= 'like (first arm))
                             (= v (second arm))
                             (string? (nth arm 2)))
                    (let [pattern (nth arm 2)
                          prefix  (re-find #"^[^%_!]+" pattern)]
                      (when (and prefix
                                 (inline-string-bound? prefix)
                                 (every? #(<= 32 (int %) 126) prefix))
                        (LikeFSM/isValid ^String pattern \!)
                        (guarded-prefix-range prefix)))))
                arms)]
      (when (every? some? ranges) (combine-ranges ranges)))))

(defn- string-interval
  "A short printable ASCII bound can restrict a scan without certifying
  the order within it. Widen lower bounds for NUL suffixes and retain the
  decoded comparison at both ends."
  [op args v]
  (when (every? #(or (= v %)
                     (and (string? %)
                          (<= 1 (count %) c/+val-bytes-trunc+)
                          (every? (fn [ch] (<= 32 (int ch) 126)) %)))
                args)
    (let [ranges (:range (inequality->range {} op args v))]
      (if (= :empty-range ranges)
        :empty-range
        (let [[lo hi] (first ranges)]
          [(if (= c/v0 (second lo)) lo (prefix-lower-bound (second lo)))
           hi])))))

(defn- apply-scan-predicate
  [helpers source v m pred]
  (let [[f & args] pred]
    (if (some list? pred)
      (or (when (= f 'or)
            (when-let [values (equality-union-values pred v)]
              (point-ranges helpers source m values false)))
          (let [scan (push-residual m pred (nested-pred helpers f args v))]
            (if (= f 'or)
              (if-let [ranges (like-union-ranges helpers source m args v)]
                (apply add-range scan ranges)
                (if-let [literals (like-union-filter m args v)]
                  (update scan :pred vary-meta assoc ::qpred/literals literals)
                  scan))
              scan)))
      (case f
        (< <= > >=)
        (let [vt (when (exact-inequality-shape? v args)
                   (when-let [type-of (:attr-value-type helpers)]
                     (type-of source (:attr m))))]
          (if (and vt
                   (every? #(or (= % v) (exact-inequality-bound? vt %)) args))
            (inequality->range m f args v)
            (let [test (activate-var-pred helpers v pred)
                  scan (push-residual m pred test)]
              (if-let [interval (when (= vt :db.type/string)
                                  (string-interval f args v))]
                (if (= :empty-range interval)
                  (assoc scan :range :empty-range)
                  (add-range scan interval))
                scan))))
        =
        (or (when-some [value (equality-constant v args)]
              (point-ranges helpers source m [value] false))
            (push-residual m pred (activate-var-pred helpers v pred)))
        like     (optimize-like helpers source m pred args v false)
        not-like (optimize-like helpers source m pred args v true)
        (in not-in)
        (let [[input values] args]
          (or (when (and (= 2 (count args))
                         (= input v)
                         (coll? values)
                         (not (map? values))
                         (not (sorted? values)))
                (point-ranges helpers source m values (= f 'not-in)))
              (push-residual m pred (activate-var-pred helpers v pred))))
        (push-residual m pred
                       (activate-var-pred helpers v pred))))))

(defn- add-pred-clause
  [graph helpers paths clause v]
  (let [pred  (first clause)
        preds (or (split-and-clauses pred) [pred])]
    (update-sites graph paths
                  (fn [source m]
                    (reduce #(apply-scan-predicate helpers source v %1 %2)
                            m preds)))))

(defn- implied-equalities
  "Project Boolean equality filters onto individual variables. Conjunctions
  retain every known restriction; disjunctions retain only variables restricted
  in every branch. Unknown expressions impose no restriction."
  [form]
  (when (list? form)
    (let [[op & args] form]
      (case op
        = (when (= 2 (count args))
            (let [[left right] args
                  [v value]    (if (shape/binding-var? left)
                                 [left right] [right left])]
              (when (and (shape/binding-var? v)
                         (not (shape/free-var? value))
                         (not (coll? value))
                         (not (source-form? value)))
                {v (list '= v value)})))
        and (reduce #(merge-with (fn [a b] (list 'and a b))
                                 %1 (implied-equalities %2))
                    {} args)
        or (when (seq args)
             (reduce
               (fn [known branch]
                 (let [other (implied-equalities branch)]
                   (reduce-kv
                     (fn [m v pred]
                       (if-let [other-pred (get other v)]
                         (assoc m v (list 'or pred other-pred))
                         m))
                     {} known)))
               (or (implied-equalities (first args)) {}) (next args)))
        nil))))

(defn- interval-arm
  "Recognize a bounded numeric interval conjoined with literal tests."
  [branch]
  (when (and (list? branch)
             (= 'and (first branch)))
    (let [bounds
          (reduce
            (fn [acc term]
              (let [[op v x] (when (list? term) term)]
                (if (and (shape/binding-var? v)
                         (= 3 (count term)))
                  (case op
                    (>= <=) (if (or (int? x)
                                    (and (double? x)
                                         (Double/isFinite x)))
                              (update-in acc [v op] (fnil conj []) x)
                              (reduced nil))
                    = (if (or (string? x) (keyword? x) (number? x)) acc
                          (reduced nil))
                    in (if (and (vector? x)
                                (every? string? x)) acc
                           (reduced nil))
                    (reduced nil))
                  (reduced nil))))
            {} (rest branch))]
      (when (= 1 (count bounds))
        (let [[v {lo '>= hi '<=}] (first bounds)]
          (when (and (seq lo)
                     (seq hi))
            [v (apply max lo) (apply min hi)
             (set (map class (concat lo hi)))]))))))

(defn- inferred-interval
  "Return a necessary scan bound shared by all arms of a correlated OR.
  Keep the original predicate to check gaps and each arm's other tests."
  [form]
  (when (and (list? form)
             (= 'or (first form))
             (next (next form)))
    (let [arms (mapv interval-arm (rest form))]
      (when (and (every? some? arms)
                 (apply = (map first arms)))
        (let [types (reduce into #{} (map peek arms))
              v     (ffirst arms)
              lo    (apply min (map second arms))
              hi    (apply max (map #(nth % 2) arms))]
          (cond
            (= types #{Long})
            (when (<= (long lo) (long hi))
              [v :db.type/long [[:closed lo] [:closed hi]]])

            (= types #{Double})
            (let [lo (double lo)
                  hi (double hi)]
              (when (<= lo hi)
                [v :db.type/double [[:closed (if (zero? lo) -0.0 lo)]
                                    [:closed (if (zero? hi) 0.0 hi)]]]))))))))

(defn- pushdown-implied-interval
  [context helpers sites form]
  (if-let [[v t bounds] (inferred-interval form)]
    (if-let [value-type (:attr-value-type helpers)]
      (update context :graph update-sites (get @sites v)
              (fn [source m]
                (if (= t (value-type source (:attr m)))
                  (add-range m bounds)
                  m)))
      context)
    context))

(defn- pushdown-implied-restrictions
  [context helpers clause sites]
  (reduce-kv
    (fn [context v pred]
      (if-let [paths (get @sites v)]
        ;; Keep equality as a residual predicate: serialized index ordering
        ;; need not implement logical equality (e.g. bytes or numeric types).
        (let [inferred [(list 'or pred)]]
          (-> context
              (update :opt-clauses conj inferred)
              (update :graph add-pred-clause helpers paths inferred v)))
        context))
    (pushdown-implied-interval context helpers sites (first clause))
    (implied-equalities (first clause))))

(defn- total-prefix-expression
  "Recognize a prefix that is total on strings. Plain subs can throw on short
  inputs and must not acquire a range that hides that exception."
  [form]
  (when (and (vector? form)
             (= 2 (count form)))
    (let [[call output] form]
      (when (and (list? call)
                 (= 'subs (first call))
                 (= 4 (count call))
                 (shape/binding-var? output))
        (let [[_ input start end] call]
          (when (and (= start 0)
                     (shape/binding-var? input)
                     (list? end)
                     (= 'min (first end))
                     (= 3 (count end)))
            (let [[_ a b]    end
                  [n length] (if (int? a) [a b] [b a])]
              (when (and (int? n)
                         (<= 0 (long n))
                         (= length (list 'count input)))
                {:input input :output output :length n}))))))))

(def ^:private ^:const max-prefix-alternatives 64)

(defn- string-domain
  "A necessary finite string domain. Every disjunct must constrain the output;
  a conjunct can supply a restriction while other conjuncts remain residual."
  ([form var] (string-domain form var false))
  ([form var complete?]
   (let [bounded #(when (and (some? %)
                             (<= (count %) max-prefix-alternatives))
                    %)]
     (when (list? form)
       (let [[op & args] form]
         (case op
           =   (when (= 2 (count args))
                 (let [[a b] args]
                   (cond
                     (and (= a var)
                          (string? b)) #{b}
                     (and (= b var)
                          (string? a)) #{a})))
           in  (when (and (= 2 (count args))
                          (= var (first args))
                          (coll? (second args))
                          (not (map? (second args)))
                          ;; A sorted set can use a different equality.
                          (not (sorted? (second args)))
                          (or (not complete?)
                              (vector? (second args)) (set? (second args)))
                          (<= (count (second args)) max-prefix-alternatives)
                          (every? string? (second args)))
                 (set (second args)))
           and (let [domains (mapv #(string-domain % var complete?) args)]
                 (when (and (seq domains)
                            (or (not complete?) (every? some? domains)))
                   (when-let [known (seq (keep identity domains))]
                     (reduce set/intersection known))))
           or  (let [domains (mapv #(string-domain % var complete?) args)]
                 (when (and (seq domains)
                            (every? some? domains))
                   (bounded (reduce set/union domains))))
           nil))))))

(defn- unsafe-prefix-order? [[_ value]]
  (and (string? value)
       (some #(or (zero? (int %)) (<= 0xD800 (int %))) value)))

(defn- prefix-output-ranges
  [^long length values]
  (loop [values (seq values)
         ranges []]
    (if-let [^String value (first values)]
      (let [n (.length value)]
        (cond
          ;; A truncated prefix cannot equal a longer constant.
          (< length n)
          (recur (next values) ranges)
          (not (and (.canEncode (.newEncoder StandardCharsets/UTF_8) value)
                    (inline-string-bound? value)))
          nil
          ;; A shorter output means the complete input is that string.
          (< n length)
          (recur (next values)
                 (conj ranges [[:closed value] [:closed value]]))
          (zero? n)
          nil ; length zero produces "" for every string
          :else
          (when-let [range (literal-prefix-range value)]
            (recur (next values) (conj ranges range)))))
      (cond
        (empty? ranges) :empty-range
        ;; A point inside a JVM interval may lie outside its AVE span
        ;; across the surrogate boundary or at a NUL suffix.
        (and (< 1 (count ranges))
             (some #(some unsafe-prefix-order? %) ranges)) nil
        :else (combine-ranges ranges)))))

(defn- ascii-prefix-domain?
  [^long length values]
  (and (pos? length)
       (every? (fn [^String value]
                 (and (<= (.length value) length)
                      (inline-string-bound? value)
                      (every? #(<= 32 (int %) 126) value)))
               values)))

(defn- exact-prefix-predicate?
  [form output length]
  (when-let [values (string-domain form output true)]
    (ascii-prefix-domain? length values)))

(defn- guarded-prefix-ranges
  [^long length values]
  (if (seq values)
    (combine-ranges
      (mapv
        (fn [^String value]
          (if (< (.length value) length)
            [[:closed value] [:closed value]]
            (guarded-prefix-range value)))
        values))
    :empty-range))

(defn- prefix-domain-predicate
  [^long length values]
  (let [prefixes (vec (sort values))
        n        (count prefixes)]
    (qpred/shareable-predicate
      (fn [^String value]
        (loop [i 0]
          (if (< i n)
            (let [^String prefix (nth prefixes i)]
              (if (if (= (.length prefix) length)
                    (.startsWith value prefix)
                    (.equals value prefix))
                true
                (recur (inc i))))
            false))))))

(defn- remove-proven-prefix-work
  [{:keys [parsed-q late-clauses] :as context} producer predicates]
  (let [{:keys [output length]} (total-prefix-expression producer)
        proven
        (into #{}
              (comp (filter #(exact-prefix-predicate? % output length))
                 (map vector)) predicates)
        remaining
        (into [] (remove proven) late-clauses)
        ;; Ignore the predicates just proved, while retaining all other uses,
        ;; including scoped clauses, find/with, inputs and function bindings.
        used?
        (or (contains? (shape/collect-vars
                         [(dissoc parsed-q :qwhere :qorig-where)
                          (:rels context)]) output)
            (some #(contains? (shape/collect-vars %) output)
                  (remove (conj proven producer)
                          (:qorig-where parsed-q))))]
    (if (empty? proven)
      context
      (cond-> (assoc context :late-clauses remaining)
        (not used?) (update :late-clauses #(into [] (remove #{producer}) %))
        used?       (update :range-proven-prefixes (fnil conj #{}) producer)))))

(defn defer-prefix-projections
  "Compute a proven total string projection after adjacent absence filters
  that do not mention its output. Keep scoped negation dependencies intact,
  and never move a binding that also filters an already-bound output."
  [clauses proven initial-bound]
  (loop [todo   (seq clauses)
         bound  initial-bound
         result []]
    (if-let [clause (first todo)]
      (let [{:keys [input output]}
            (when (contains? proven clause)
              (total-prefix-expression clause))
            [filters tail]
            (when (and input
                       (contains? bound input)
                       (not (contains? bound output)))
              (split-with #(and (seq? %) (#{'not 'not-join} (first %))
                                (not (contains? (shape/collect-vars %) output)))
                          (next todo)))]
        (if (seq filters)
          (recur tail (conj bound output)
                 (conj (into result filters) clause))
          (recur (next todo) (into bound (shape/collect-vars clause))
                 (conj result clause))))
      result)))

(defn- pushdown-prefix-expressions
  [{:keys [parsed-q] :as context} helpers sites]
  (let [forms (:qorig-where parsed-q)
        producers
        (keep #(when-let [expression (total-prefix-expression %)]
                 (assoc expression :form %))
              forms)]
    (if (seq producers)
      (let [predicates (into []
                             (keep (fn [[parsed form]]
                                     (when (instance? Predicate parsed)
                                       (first form))))
                             (map vector (:qwhere parsed-q) forms))]
        (reduce
          (fn [context {:keys [input output length form]}]
            (if-let [domains (seq (keep #(string-domain % output)
                                        predicates))]
              (let [values   (reduce set/intersection domains)
                    guarded? (some #(exact-prefix-predicate? % output length)
                                   predicates)
                    guard    (when guarded?
                               (prefix-domain-predicate length values))]
                (if-let [ranges (if (ascii-prefix-domain? length values)
                                  (guarded-prefix-ranges length values)
                                  (prefix-output-ranges length values))]
                  (let [restricted? (volatile! false)
                        context
                        (update context :graph update-sites (get @sites input)
                                (fn [source m]
                                  (if (#{:string :db.type/string}
                                       (when-let [value-type (:attr-value-type
                                                               helpers)]
                                         (value-type source (:attr m))))
                                    (do
                                      (vreset! restricted? true)
                                      (if (= ranges :empty-range)
                                        (assoc m :range :empty-range)
                                        (cond-> (apply add-range m ranges)
                                          guard (push-residual
                                                  [::prefix-domain length
                                                   values]
                                                  guard))))
                                    m)))]
                    (if @restricted?
                      (remove-proven-prefix-work context form predicates)
                      context))
                  context))
              context))
          context producers))
      context)))

(defn- total-scan-test?
  "Prove each arm safe on its own scan. A nested expression or invalid
  escape must still wait for its guard before reporting an error."
  [graph sites type-of form]
  (when (seq? form)
    (let [[op v arg] form
          typed? (fn [accept?]
                   (and (= 3 (count form))
                        (shape/binding-var? v)
                        type-of
                        (seq (get @sites v))
                        (every? #(accept? (type-of (first %)
                                                  (:attr (get-in graph %))))
                                (get @sites v))))]
      (case op
        (and or) (and (next form)
                      (every? #(total-scan-test? graph sites type-of %)
                              (rest form)))
        (= < <= > >=)
        (typed? #(case %
                   :db.type/string (string? arg)
                   :db.type/long   (int? arg)
                   :db.type/double (and (double? arg)
                                        (Double/isFinite (double arg)))
                   false))
        (in not-in like not-like)
        (and (typed? #{:string :db.type/string})
             (if (#{'in 'not-in} op)
               (and (or (vector? arg) (set? arg))
                    (not (sorted? arg))
                    (every? string? arg))
               (and (string? arg)
                    (try (LikeFSM/isValid ^String arg \!)
                         (catch IllegalStateException _ false)))))
        false))))

(defn- safe-offset-comparison?
  "A checked long offset can precede an independent scan filter if no
  indexed value can overflow. Leave the comparison itself in place."
  [{:keys [graph sources]} sites type-of [op lhs rhs :as form]]
  (when (and (#{'< '<= '> '>= '=} op)
             (= 3 (count form))
             (seq? rhs)
             (= 3 (count rhs))
             (#{'+ '-} (first rhs))
             (int? (last rhs))
             type-of)
    (let [[f v n] rhs
          path    (fn [x]
                    (let [[p & more] (get @sites x)]
                      (when (and p
                                 (nil? more)
                                 (= :free (nth p 2))
                                 (= :db.type/long
                                    (type-of (first p)
                                             (:attr (get-in graph p)))))
                        p)))
          p       (path v)]
      (when (and p
                 (path lhs)
                 (not= n Long/MIN_VALUE))
        (let [delta (if (= f '+) (long n) (- (long n)))
              attr  (:attr (get-in graph p))
              db    (get sources (first p))]
          (cond
            (pos? delta)
            (evidence/empty-span? db attr (inc (- Long/MAX_VALUE delta))
                                  Long/MAX_VALUE)
            (neg? delta)
            (evidence/empty-span? db attr Long/MIN_VALUE
                                  (dec (- Long/MIN_VALUE delta)))
            :else true))))))

(defn- independent-prefix
  "Prove the prefix once. A later filter must not suppress an error
  from an earlier call, even when the later filter is itself total."
  [{:keys [graph] :as context} sites helpers forms]
  (let [type-of (:attr-value-type helpers)]
    (count
      (take-while
        #(or (let [p (shape/pattern-form %)]
               (and (vector? p)
                    (<= 2 (count p) 3)
                    (keyword? (second p))))
             (shape/scalar-comparison-predicate? %)
             (and (shape/predicate-clause? %)
                  (or (total-scan-test? graph sites type-of (first %))
                      (safe-offset-comparison? context sites type-of
                                               (first %)))))
        forms))))

(defn pushdown-predicates
  "Push unary predicates and implied scalar restrictions into value scans.
  Multi-variable predicates remain late to enforce correlations between vars."
  [{:keys [parsed-q graph] :as context} helpers]
  (let [sites   (delay (predicate-sites graph))
        forms   (:qorig-where parsed-q)
        prefix  (delay (independent-prefix context sites helpers forms))
        context (pushdown-prefix-expressions context helpers sites)]
    (u/reduce-indexed
      (fn [c where i]
        (if (and (instance? Predicate where)
                 (not (source-form? (:args where)))
                 (or (not (req/guarded-predicate? c i))
                     (< (long i) (long @prefix))))
          (let [vars   (shape/collect-vars (:args where))
                clause (nth forms i)]
            (case (count vars)
              0 c
              1 (let [v (first vars)]
                  ;; Reverse links can bypass the value scan entirely.
                  ;; Keep entity predicates on the bound tuple.
                  (if-let [paths (when-not (some #(contains? % v) (vals graph))
                                   (get @sites v))]
                    (-> c
                        (update :late-clauses #(remove #{clause} %))
                        (update :opt-clauses conj clause)
                        (update :graph add-pred-clause helpers paths clause v))
                    c))
              (pushdown-implied-restrictions c helpers clause sites)))
          c))
      context (:qwhere parsed-q))))
