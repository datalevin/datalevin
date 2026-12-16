;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.rules.scalar
  "Lower deterministic integer recurrences to a typed loop. Each branch
   consumes one row and must read the next entity before producing a row."
  (:require
   [datalevin.constants :as c]
   [datalevin.custom-data :as custom]
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]
   [datalevin.rules.clause :as clause]
   [datalevin.rules.relation :as rel]
   [datalevin.storage :as storage]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [datalevin.db DB]
   [datalevin.storage Store]
   [java.util Arrays BitSet List]
   [java.util.function BiPredicate]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- seed-value [form]
  (when (and (shape/function-clause? form)
             (= 2 (count form))
             (seq? (first form))
             (= 2 (count (first form)))
             (= 'ground (ffirst form))
             (instance? Long (second (first form))))
    [(second form) (second (first form))]))

(defn- seed [branch]
  (when (= 3 (count branch))
    (let [[[_ i s] a b] branch]
      (when-let [x (seed-value a)]
        (when-let [y (seed-value b)]
          (let [values (into {} [x y])]
            (when (= 0 (values i))
              (values s))))))))

(defn- instruction [form]
  (when (vector? form)
    (let [[a b c] form]
      (cond
        (and (= 3 (count form))
             (shape/binding-var? a)
             (keyword? b))
        [:read a b c]

        (and (= 2 (count form))
             (seq? a))
        (let [[op x y] a]
          (cond
            (and (= 'inc op)
                 (= 2 (count a))) ['+ x 1 b]
            (and (#{'+ '- '*} op)
                 (= 3 (count a))) [op x y b]))))))

(defn- schedule
  "Reject unbound inputs, cycles, rebinding and implicit equality filters."
  [inputs ops]
  (let [outputs (map last ops)]
    (when (and (every? shape/binding-var? outputs)
               (apply distinct? (concat inputs outputs)))
      (loop [bound   (set inputs)
             pending ops
             ordered []]
        (if (empty? pending)
          ordered
          (let [known? #(or (bound %) (instance? Long %))]
            (when-let [step (some (fn [[op x y :as step]]
                                    (when (and (known? x)
                                               (or (= op :read) (known? y)))
                                      step))
                                  pending)]
              (recur (conj bound (last step))
                     (remove #{step} pending)
                     (conj ordered step)))))))))

(defn- read-keys
  "Every step probes the next ID. Other keys may trail it only when
   the guard proves that they stay positive. Identify each read by
   attribute and distance from the next position."
  [ops position lower]
  (let [lags  (into {position 0}
                    (keep (fn [[op x k out]]
                            (when (and (= op '-)
                                       (= position x)
                                       (instance? Long k)
                                       (<= 0 k lower))
                              [out k])))
                    ops)
        reads (filter #(= :read (first %)) ops)]
    (when (and (some #(= position (second %)) reads)
               (every? #(contains? lags (second %)) reads))
      (into {} (map (fn [[_ id attr out]] [out [attr (lags id)]])) reads))))

(defn- transition [[head & body]]
  (let [[name position result] head
        calls                  (filter shape/list-clause? body)
        [rule i s :as call]    (first calls)
        guards                 (filter shape/predicate-clause? body)
        test                   (ffirst guards)
        [cmp arg cut]          (when (seq? test) test)]
    (when (and (= 1 (count calls))
               (= 3 (count call))
               (= rule name)
               (shape/binding-var? i)
               (shape/binding-var? s)
               (or (empty? guards)
                   (and (= 1 (count guards))
                        (= 3 (count test))
                        (#{'< '>=} cmp)
                        (= arg i)
                        (instance? Long cut)
                        (pos? (long cut)))))
      (let [forms (remove #(or (shape/list-clause? %)
                               (shape/predicate-clause? %)) body)
            ops   (mapv instruction forms)
            lower (if (= '>= cmp) cut 0)]
        (when (and (every? some? ops)
                   (some #{['+ i 1 position] ['+ 1 i position]} ops)
                   (some #(= result (last %)) ops))
          (when-let [reads (read-keys ops position lower)]
            (when-let [ordered (schedule [i s] ops)]
              {:inputs [i s] :outputs [position result] :reads reads
               :ops ordered :test cmp :cut cut})))))))

(defn plan
  "Prove a zero seed and either one step or two disjoint, exhaustive
   steps. Only the position advances unconditionally. The state can be
   any straight-line expression in the supported integer operations."
  [branches]
  (when-let [initial (some seed branches)]
    (let [[_ i s :as head] (ffirst branches)]
      (when (and (<= 2 (count branches) 3)
                 (= 3 (count head))
                 (shape/binding-var? i)
                 (shape/binding-var? s)
                 (not= i s)
                 (zero? (clause/required-count branches))
                 (every? #(and (= head (first %))
                               (<= (count %) 32)) branches))
        (let [steps (mapv transition (remove seed branches))
              [a b] (sort-by #(if (= '< (:test %)) 0 1) steps)]
          (when (and (= (count steps) (dec (count branches)))
                     (every? some? steps)
                     (if b
                       (and (= '< (:test a))
                            (= '>= (:test b))
                            (= (:cut a) (:cut b)))
                       (nil? (:test a))))
            {:initial [0 initial] :outputs [i s]
             :first a :second b
             :attrs (into [] (comp (mapcat :ops)
                                   (keep (fn [[op _ attr]]
                                           (when (= op :read) attr)))
                                   (distinct))
                          steps)}))))))

(def ^:dynamic *fuse?* true)
(def ^:dynamic *bulk-read?* true)
(def ^:dynamic *batch-read?* true)
(def ^:dynamic *batch-observer*
  "Optional callback receiving the first entity ID and probe count."
  nil)
(def ^:dynamic *project-input?* true)

(defn- fuse-step
  "Use the left step's position and reads. Rename all remaining right
   locals so that even identical rule-local names stay independent."
  [left right]
  (let [shared (into {} (map (fn [[v key]] [key v])) (:reads left))]
    (when (= (set (keys shared)) (set (vals (:reads right))))
      (let [[i s]    (:inputs right)
            [pos v]  (:outputs right)
            names    (into {i (first (:inputs left))
                            s ::state
                            pos (first (:outputs left))}
                           (map (fn [[out key]] [out (shared key)]))
                           (:reads right))
            rename   #(if (symbol? %) (get names % [::right %]) %)
            extra    (for [[op x y out] (:ops right)
                           :when (not (contains? names out))]
                       [op (rename x) (rename y) (rename out)])]
        (-> left
            (update :inputs conj ::state)
            (update :outputs conj (rename v))
            (update :ops into extra))))))

(defn- fuse [left right outputs]
  (when (= (get-in left [:first :cut]) (get-in right [:first :cut]))
    (when-let [a (fuse-step (:first left) (:first right))]
      (let [b (when (:second left)
                (fuse-step (:second left) (:second right)))]
        (when (or b (nil? (:second left)))
          {:first a :second b :attrs (:attrs left) :outputs outputs
           :initial (conj (:initial left) (last (:initial right)))})))))

;; Native images do not need the bytecode generator.
(def ^:private compiler
  (delay (requiring-resolve 'datalevin.rules.jvm/compile-loop)))

(defn- single-valued? [schema attr]
  (when-let [spec (schema attr)]
    (and (not= :db.cardinality/many (:db/cardinality spec))
         (not (:db/noindex spec)))))

(def ^:private ^:const projection-limit 16384)

(defn- pack-values
  "Pack just the prefix. A recurrence that reads every position cannot
   reach an ID greater than the number of rows in the entire attribute."
  [^List tuples ^long n]
  (let [values (object-array (inc n))]
    (dotimes [i (.size tuples)]
      (when (zero? (bit-and i 255)) (timeout/assert-time-left))
      (let [^objects tuple (.get tuples i)
            id             (long (aget tuple 0))]
        (when (<= 0 id n)
          (aset values (int id) (aget tuple 1)))))
    values))

(defn- dense-input
  "Pack a bounded, dense attribute by entity ID. The count is only a cost
   hint. Preserve holes and probe beyond the projection if necessary."
  [^DB source attr]
  (let [n (.-max-eid source)]
    (when (and (<= 64 n projection-limit)
               (not (db/pending-tx-cache? source))
               (contains? #{nil :db.type/long :db.type/ref}
                          (get-in (db/-schema source) [attr :db/valueType]))
               (= n (db/-count source [nil attr nil])))
      (pack-values (db/-search-tuples source [nil attr nil]) n))))

(defn- reader [source attrs]
  (if-let [^objects values (when (and *bulk-read?*
                                      (= 1 (count attrs)))
                             (dense-input source (first attrs)))]
    (fn [^long slot ^long id]
      (if (< id (alength values))
        (aget values (int id))
        (:v (db/-first source [id (attrs slot)]))))
    (fn [^long slot ^long id]
      (:v (db/-first source [id (attrs slot)])))))

(defn- completed? [^BiPredicate run lookup emit]
  (try (.test run lookup emit)
       (catch ArithmeticException _ false)))

(def ^:private ^:const batch-size 512)
(def ^:private ^:const point-prefix 64)

(defn- batch-source
  [^DB source {:keys [attrs second]}]
  (when (and *bulk-read?*
             *batch-read?*
             (= 1 (count attrs))
             (> (.-max-eid source) projection-limit)
             (every? (fn [[_ lag]] (<= (long lag) batch-size))
                     (vals (:reads second)))
             (not (.isVirtual (Thread/currentThread)))
             (not (db/pending-tx-cache? source))
             (contains? #{nil :db.type/long :db.type/ref}
                        (get-in (db/-schema source)
                                [(first attrs) :db/valueType])))
    (db/standalone-local-kv source)))

(defn- batch-reader
  "Grow from 64 probes to a full batch as the contiguous prefix grows.
   Keep the newest ID at the end of the buffer and retain enough previous
   slots for every admitted lag. Missing values must stay nil."
  [source attr schema]
  (let [attrs    [[attr {:skip? false :cache-eids? false}]]
        prepared (storage/prepare-eav-scan-v-list schema attrs)
        values   (object-array (* 2 batch-size))
        high     (long-array [point-prefix])
        ids      (FastList. (int batch-size))]
    (fn [^long _ ^long id]
      (let [end (aget high 0)]
        (when (> id end)
          (timeout/assert-time-left)
          (let [size (min batch-size end)
                base (- (alength values) size)]
            (System/arraycopy values size values 0 base)
            (Arrays/fill values (int base) (alength values) nil)
            (.clear ids)
            (dotimes [i size]
              (let [key (object-array 1)]
                (aset key 0 (Long/valueOf (+ id i)))
                (.add ids key)))
            (when *batch-observer* (*batch-observer* id size))
            (let [^List rows (db/-eav-scan-v-list source ids 0 attrs prepared)]
              (dotimes [i (.size rows)]
                (let [^objects row (.get rows i)
                      offset       (- (long (aget row 0)) id)]
                  (aset values (+ base offset) (aget row 1)))))
            (aset-long high 0 (+ end size))))
        (aget values (- (dec (alength values)) (- (aget high 0) id)))))))

(defn- run-batches
  "Pin one read snapshot for the schema and every batch of this loop."
  [run source lmdb attr emit]
  (let [rtx (i/get-rtx lmdb)]
    (try
      (let [schema (db/-schema source)
            spec   (custom/metadata-value-at lmdb rtx c/schema attr :attr)]
        (when (and (:db/aid spec)
                   (= spec (schema attr))
                   (single-valued? schema attr))
          (binding [storage/*parallel-list-scan?* false]
            (let [batch (delay (batch-reader source attr schema))
                  store (:store source)
                  read  (fn [^long slot ^long id]
                          (if (<= id point-prefix)
                            (i/ea-first-v store id attr)
                            (@batch slot id)))]
              (completed? run read emit)))))
      (finally (i/return-rtx lmdb rtx)))))

(defn execute
  "Run a compiled plan on this source. On a type miss or overflow, let the
   general evaluator decide the result, including any arithmetic error."
  [^BiPredicate run {:keys [attrs outputs] :as plan} source args]
  (timeout/assert-time-left)
  (let [rows   (FastList.)
        fused? (= 3 (count outputs))
        emit   (if fused?
                 (fn [^long i ^long s ^long t]
                   (timeout/assert-time-left)
                   (.add rows (object-array [i s t])))
                 (fn [^long i ^long s]
                   (timeout/assert-time-left)
                   (.add rows (object-array [i s]))))]
    (when (if-let [lmdb (batch-source source plan)]
            (run-batches run source lmdb (first attrs) emit)
            (completed? run (reader source attrs) emit))
      (let [result (r/relation! (zipmap outputs [0 1 2]) rows)]
        (if fused?
          (r/with-unique-key result [(first outputs)])
          (rel/map-rule-result result outputs args))))))

(defn- supported? [source attrs]
  (and (instance? DB source)
       (instance? Store (.-store ^DB source))
       (not (u/graal?))
       (every? (partial single-valued? (db/-schema source)) attrs)))

(defn- run-plan [{:keys [attrs] :as plan} args]
  (when (supported? qu/*implicit-source* attrs)
    (timeout/assert-time-left)
    (execute (@compiler plan) plan qu/*implicit-source* args)))

(defn evaluate [context branches args]
  (when (and (= 2 (count args))
             (<= 2 (count branches) 3)
             (nil? (:prepare-call context)))
    (when-let [p (plan branches)]
      (run-plan p args))))

(defn- independent-plan [context rule]
  (let [branches (get (:rules context) rule)]
    (when (and (<= 2 (count branches) 3)
               (not (get (:rule-rels context) rule))
               (not (::clause/rounds (meta branches)))
               (not (clause/aggregate-plan branches)))
      (plan branches))))

(defn- pair-plan
  "Two adjacent calls joined on position can advance together only if
   every branch has identical guards and missing-value conditions."
  [context a b]
  (when (and *fuse?*
             (seq (:rules context))
             (shape/list-clause? a)
             (shape/list-clause? b)
             (= 3 (count a) (count b))
             (= (second a) (second b))
             (not (shape/source? (first a)))
             (not (shape/source? (first b)))
             (nil? (:prepare-call context))
             (clause/rule-call? context a)
             (clause/rule-call? context b)
             (not-any? r/rel-empty (:rels context)))
    (let [[x i s] a
          [y _ t] b
          outputs [i s t]]
      (when (and (distinct? i s t)
                 (every? shape/binding-var? outputs))
        (when-let [left (independent-plan context x)]
          (when-let [right (independent-plan context y)]
            (fuse left right outputs)))))))

(defn evaluate-pair [context a b]
  (when-let [p (pair-plan context a b)]
    (run-plan p (:outputs p))))

(defn input-plan
  "Prove that the complete scan supplies every read of this recursive pair."
  [context source attr [position value]]
  (when (and *project-input?*
             *bulk-read?*
             (identical? source qu/*implicit-source*)
             (supported? source [attr])
             (not (db/pending-tx-cache? source)))
    (let [[a b] (:late-clauses context)]
      (when-let [{:keys [attrs outputs] :as p} (pair-plan context a b)]
        (when (and (= attrs [attr])
                   (= (first outputs) position)
                   (shape/binding-var? value)
                   (not-any? #{value} outputs))
          (assoc p :value value))))))

(defn project-input
  "Advance over all scanned values, even those rejected by an outer
   predicate. Only survivors of the original scan may contribute output,
   including position zero if the database actually contains that ID."
  [{:keys [outputs value] :as plan} ^List tuples ^List selected]
  (when (<= (.size tuples) projection-limit)
    (let [n               (.size tuples)
          ^objects values (pack-values tuples n)
          accepted        (BitSet. (inc n))
          rows            (FastList. (.size selected))
          lookup          (fn [^long _ ^long id]
                            (when (<= id n) (aget values (int id))))
          emit
          (fn [^long i ^long s ^long t]
            (timeout/assert-time-left)
            (when (.get accepted (int i))
              (let [row (object-array 4)]
                (aset row 0 (Long/valueOf i))
                (aset row 1 (Long/valueOf s))
                (aset row 2 (Long/valueOf t))
                (aset row 3 (aget values (int i)))
                (.add rows row))))]
      (dotimes [i (.size selected)]
        (when (zero? (bit-and i 255)) (timeout/assert-time-left))
        (let [id (long (aget ^objects (.get selected i) 0))]
          (when (<= 0 id n) (.set accepted (int id)))))
      (when (completed? (@compiler plan) lookup emit)
        (r/with-unique-key
          (r/relation! (zipmap (conj outputs value) [0 1 2 3]) rows)
          [(first outputs)])))))
