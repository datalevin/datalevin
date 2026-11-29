;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.plan
  "Shared query plan, step, and step-execution helpers."
  (:refer-clojure :exclude [update assoc])
  (:require
   [clojure.set :as set]
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.inline :refer [update assoc]]
   [datalevin.interface :as i]
   [datalevin.join :as j]
   [datalevin.lmdb :as l]
   [datalevin.pipe :as p]
   [datalevin.query.access :as qaccess]
   [datalevin.query.optimizer.range :as qor]
   [datalevin.query.predicate :as qpred]
   [datalevin.query.resolve :as qresolve]
   [datalevin.query.resolve.witness :as witness]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]
   [datalevin.storage :as storage]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.util AbstractCollection ArrayList Collection Collections List]
   [datalevin.utl QueryKey$KeyAccumulator]
   [java.util.concurrent Callable CompletableFuture ConcurrentHashMap
    ExecutorService Executors ForkJoinPool ForkJoinWorkerThread Future TimeUnit]
   [datalevin.db DB]
   [datalevin.storage Store]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *explain* nil)

(def ^:dynamic *intermediate-counts?* true)

(def ^:dynamic *start-time* nil)

(def ^:dynamic *sip-domains* nil)

(def ^:dynamic *access-batch-observer* nil)

(def ^:dynamic ^:no-doc *terminal-eav-composition?* true)

(defrecord Context [parsed-q rels sources rules opt-clauses late-clauses
                    optimizable-or-joins graph plan intermediates run?
                    result-set])

(defrecord Plan [steps cost size recency])

(defrecord AccessRootPlan
    [mode source residual-query demand work properties cost size fallback])

(defrecord ConventionalRootPlan
    [context properties cost size])

(defrecord PhysicalProperties
    [ordering resumable? complete? quality capabilities])

(defrecord PlanAlternative
    [kind logical-key properties plan cost size payload])

(defrecord PropertyMemo
    [logical-key demand alternatives selected subsets])

(defprotocol IStep
  (-type [step] "return the type of step as a keyword")
  (-execute [step db source] "execute query step and return tuples")
  (-execute-pipe [step db source sink] "execute as part of pipeline")
  (-sample [step db source] "sample the step, not all steps implement")
  (-explain [step context] "explain the query step"))

(defprotocol IStepFactory
  (-instantiate-step [factory input-cols]
    "Build an IStep for the selected tuple layout without reading any source.
     The factory declares :in dependencies and :cols exports; the concrete
     step also preserves carried input columns. Used by scoped access plans."))

(defprotocol IControlledStep
  (-execute-controlled [step db source policy]
    "Execute with explicit admission/decoding callbacks; never sample or cache."))

(defprotocol ITerminalDistinctSink
  (-add-distinct-batch! [sink tuples]
    "Add a batch already distinct in the terminal projection."))

(declare cols->attrs execute-steps hash-join-execute hash-join-execute-into
         normal-hash-join-execute-pipe reusable-sip-bitmap
         reusable-sip-hash-join-execute reusable-sip-hash-join-execute-pipe
         sip-execute-pipe sip-hash-join-execute index-semi-join-execute
         index-semi-join-execute-into batched-hash-target
         batched-hash-join-execute-into)

(defn- read-access-prefix
  ([path demand bounds work source]
   (read-access-prefix path demand bounds work source nil))
  ([path demand bounds work source bindings]
   (when-not (qaccess/planning-sample? path)
     (raise "Access path does not permit planning reads"
            {:error :query-source/unsupported :phase :planning}))
   (let [cursor (qaccess/open-access
                  path demand bounds work source bindings)]
     (try
       (qaccess/next-batch cursor)
       (finally
         (qaccess/close-cursor cursor))))))

(defn- read-access-all
  ([path demand bounds work source]
   (read-access-all path demand bounds work source nil))
  ([path demand bounds work source bindings]
   (let [cursor (qaccess/open-access
                  path demand bounds (assoc work :max-candidates nil)
                  source bindings)
         tuples (FastList.)]
    (try
      (loop []
        (let [{batch-tuples :tuples
               :keys        [exhausted?]
               :as          batch} (qaccess/next-batch cursor)]
          (when *access-batch-observer*
            (*access-batch-observer* batch))
          (.addAll tuples ^Collection batch-tuples)
          (if exhausted?
            tuples
            (recur))))
      (finally
        (qaccess/close-cursor cursor))))))

(defn- tuple-bindings
  [cols tuple]
  (let [get-value (if (u/array? tuple)
                    #(aget ^objects tuple (long %))
                    #(nth tuple %))]
    (persistent!
      (reduce-kv
        (fn [bindings i col]
          (assoc! bindings col (get-value i)))
        (transient {}) cols))))

(defn- merge-access-tuple
  [input-cols access-cols output-cols input-tuple access-tuple]
  (let [input-bindings  (tuple-bindings input-cols input-tuple)
        access-bindings (tuple-bindings access-cols access-tuple)
        shared          (set/intersection (set input-cols)
                                          (set access-cols))]
    (when (every? #(= (get input-bindings %)
                      (get access-bindings %))
                  shared)
      (let [bindings (merge input-bindings access-bindings)]
        (object-array (map bindings output-cols))))))

(defn- read-correlated-all
  [path demand bounds work db input-cols access-cols output-cols source]
  (let [tuples (FastList.)]
    (doseq [input-tuple source]
      (let [bindings   (tuple-bindings input-cols input-tuple)
            candidates (read-access-all
                         path demand bounds work db bindings)]
        (doseq [access-tuple candidates]
          (when-let [tuple
                     (merge-access-tuple input-cols access-cols output-cols
                                         input-tuple access-tuple)]
            (.add tuples tuple)))))
    tuples))

(defn- read-step-access
  [path demand bounds work db input-cols access-cols cols source]
  (if (and (= :query-source (:method path))
           (satisfies? qaccess/IBatchedAccessMethod (:implementation path)))
    (qaccess/-execute-batched-access
      (:implementation path) path demand bounds work
      db input-cols cols source)
    (if (seq input-cols)
      (read-correlated-all
        path demand bounds work db input-cols access-cols cols source)
      (read-access-all path demand bounds work db))))

(defrecord AccessStep
    [expr path demand bounds work in out cols input-cols access-cols
     access-source strata seen-or-joins result sample]

  IStep
  (-type [_] :access)

  (-execute [_ db source]
    (let [db (or access-source db)]
      (or result
          (read-step-access
            path demand bounds work db input-cols access-cols cols source))))

  (-execute-pipe [_ db source sink]
    (let [db (or access-source db)]
      (p/add-batch
        sink
        (or result
            (read-step-access
              path demand bounds work db input-cols access-cols cols source)))))

  (-sample [_ db _source]
    (or sample
        (:tuples
         (read-access-prefix
           path demand bounds
           (assoc work :sample-size (or (:sample-size work)
                                        (:batch-size work)))
           (or access-source db)))))

  (-explain [_ _]
    (str "Access " cols " by " (:method expr) "/" (:strategy path)
         (when-let [required-count (:required-count demand)]
           (str " for " required-count " candidates"))
         (when-let [source-limit (:limit bounds)]
           (str " within source limit " source-limit))
         (when-let [ordering (:ordering demand)]
           (str " ordered by " ordering))
         ".")))

(defn access-step
  ([expr path demand]
   (access-step expr path demand (qaccess/source-bounds)
                (qaccess/access-work) []))
  ([expr path demand work]
   (access-step expr path demand (qaccess/source-bounds) work []))
  ([expr path demand work input-cols]
   (access-step expr path demand (qaccess/source-bounds) work input-cols))
  ([expr path demand bounds work input-cols]
   (access-step expr path demand bounds work input-cols nil))
  ([expr path demand bounds work input-cols access-source]
   (let [access-cols (or
                       (:cols expr)
                       (raise "Access expression requires an output schema"
                                  {:expr expr}))
         input-cols  (vec input-cols)
         requires    (set (:requires expr))
         supplied    (set input-cols)]
     (when-not (set/subset? requires supplied)
       (raise "Access expression requirements are not bound"
                  {:requires requires :supplied supplied}))
     (let [cols (into input-cols (remove supplied) access-cols)
           out  (set cols)]
       (->AccessStep expr path demand bounds work supplied out cols
                     input-cols access-cols access-source
                     [out] #{} nil nil)))))

(defn access-sample-batch
  [step db]
  (or (:sample-batch step)
      (read-access-prefix
        (:path step) (:demand step) (:bounds step)
        (assoc (:work step)
               :sample-size (or (get-in step [:work :sample-size])
                                (get-in step [:work :batch-size])))
        (or (:access-source step) db))))

(defn- known-entity-clause-present?
  [db e attr val]
  (if (some? val)
    (db/-populated? db :eav e attr val)
    (db/-ea-populated? db e attr)))

(defrecord InitStep
    [attr pred val range vars in out know-e? cols strata seen-or-joins mcount
     result sample]

  IControlledStep
  (-execute-controlled [_ db _ policy]
    ;; Only a complete attribute initialization uses this boundary. Narrowed
    ;; ranges and known entities require their own controlled storage paths.
    (when (or result sample know-e? pred val range)
      ((:unsupported! policy)))
    ((:check! policy))
    (let [out (FastList.)]
      (db/-init-tuples-controlled db out attr (< 1 (count vars)) policy)
      out))

  IStep
  (-type [_] :init)

  (-execute [_ db _]
    (let [get-v? (< 1 (count vars))
          e      (first vars)]
      (if result
        result
        (cond
          know-e?
          (let [src (doto (FastList.) (.add (object-array [e])))]
            (if get-v?
              (db/-eav-scan-v-list
                db src 0 [[attr {:skip? false :pred pred}]])
              (if (known-entity-clause-present? db e attr val)
                src
                (FastList.))))
          (nil? val)
          (db/-init-tuples-list
            db attr (or range [[[:closed c/v0] [:closed c/vmax]]]) pred get-v?)
          :else
          (db/-init-tuples-list
            db attr [[[:closed val] [:closed val]]] nil false)))))

  (-execute-pipe [_ db _ sink]
    (let [get-v? (< 1 (count vars))
          e      (first vars)]
      (if result
        (p/add-batch sink result)
        (cond
          know-e?
          (if get-v?
            (let [pipe (if (and *explain* *intermediate-counts?*)
                         (p/counted-tuple-pipe)
                         (p/tuple-pipe))
                  src  (doto ^Collection pipe
                         (.add (object-array [e]))
                         (p/finish))]
              (db/-eav-scan-v
                db src sink 0 [[attr {:skip? false :pred pred}]]))
            (when (known-entity-clause-present? db e attr val)
              (.add ^Collection sink (object-array [e]))))
          (nil? val)
          (db/-init-tuples
            db sink attr
            (or range [[[:closed c/v0] [:closed c/vmax]]]) pred get-v?)
          :else
          (db/-init-tuples
            db sink attr [[[:closed val] [:closed val]]] nil false)))))

  (-sample [this db _]
    (let [get-v? (< 1 (count vars))]
      (cond
        know-e? (-execute this db nil)
        (some? val)
        (db/-sample-init-tuples-list
          db attr mcount [[[:closed val] [:closed val]]] nil false)
        range (db/-sample-init-tuples-list db attr mcount range pred get-v?)
        :else (cond-> (db/-e-sample db attr)
                get-v?
                (#(db/-eav-scan-v-list db % 0
                                       [[attr {:skip? false :pred pred}]]))
                (not get-v?)
                (#(db/-eav-scan-v-list db % 0
                                       [[attr {:skip? true :pred pred}]]))))))

  (-explain [_ _]
    (str "Initialize " vars " " (cond
                                  know-e? "by a known entity id."

                                  (nil? val)
                                  (if range
                                    (str "by range " range " on " attr ".")
                                    (str "by " attr "."))

                                  (some? val)
                                  (str "by " attr " = " val ".")))))

(defrecord MergeScanStep [index attrs-v vars in out cols strata seen-or-joins
                          result sample]

  IControlledStep
  (-execute-controlled [_ db entities policy]
    ;; A single attribute lookup over an already distinct entity-key spool.
    ;; Multi-attribute products and predicates need separate admission paths.
    (when (or result sample (not= 0 index) (not= 1 (count attrs-v))
              (some #(get (second (first attrs-v)) %) [:pred :fidx]))
      ((:unsupported! policy)))
    ((:check! policy))
    (let [[attr options] (first attrs-v) out (FastList.)]
      (db/-lookup-tuples-controlled
        db out attr entities (not (:skip? options)) policy)
      out))

  IStep
  (-type [_] :merge)

  (-execute [_ db source]
    (if result
      result
      (db/-eav-scan-v-list db source index attrs-v)))

  (-execute-pipe [_ db source sink]
    (if result
      (do (when source
            (loop []
              (when (p/produce source)
                (recur))))
          (p/add-batch sink result))
      (let [batch-size (long c/query-pipe-batch-size)]
        (if (zero? batch-size)
          (db/-eav-scan-v db source sink index attrs-v)
          (let [buffer (p/batch-buffer)]
            (loop []
              (if-let [tuple (p/produce source)]
                (do (.add buffer tuple)
                    (when (>= (.size buffer) batch-size)
                      (p/add-batch
                        sink (db/-eav-scan-v-list db buffer index attrs-v))
                      (.clear buffer))
                    (recur))
                (when (pos? (.size buffer))
                  (p/add-batch
                    sink (db/-eav-scan-v-list db buffer index attrs-v))))))))))

  (-sample [_ db tuples]
    (if (< 0 (.size ^List tuples))
      (db/-eav-scan-v-list db tuples index attrs-v)
      (FastList.)))

  (-explain [_ _]
    (if (seq vars)
      (str "Merge " (vec vars) " by scanning " (mapv first attrs-v) ".")
      (str "Filter by predicates on " (mapv first attrs-v) "."))))

(defrecord LinkStep [type index attr var fidx in out cols strata seen-or-joins]

  IControlledStep
  (-execute-controlled [_ db values policy]
    (when-not (and (= :val-eq type) (= 0 index) (nil? fidx))
      ((:unsupported! policy)))
    ((:check! policy))
    (let [out (FastList.)]
      (db/-value-tuples-controlled db out attr values policy)
      out))

  IStep
  (-type [_] :link)

  (-execute [_ db src]
    (cond
      (int? var) (db/-val-eq-scan-e-list db src index attr var)
      fidx       (db/-val-eq-filter-e-list db src index attr fidx)
      :else      (db/-val-eq-scan-e-list db src index attr)))

  (-execute-pipe [_ db src sink]
    (let [batch-size (long c/query-pipe-batch-size)]
      (if (zero? batch-size)
        (cond
          (int? var) (db/-val-eq-scan-e db src sink index attr var)
          fidx       (db/-val-eq-filter-e db src sink index attr fidx)
          :else      (db/-val-eq-scan-e db src sink index attr))
        (let [buffer (p/batch-buffer)]
          (loop []
            (if-let [tuple (p/produce src)]
              (do (.add buffer tuple)
                  (when (>= (.size buffer) batch-size)
                    (p/add-batch
                      sink
                      (cond
                        (int? var)
                        (db/-val-eq-scan-e-list db buffer index attr var)
                        fidx
                        (db/-val-eq-filter-e-list db buffer index attr fidx)
                        :else
                        (db/-val-eq-scan-e-list db buffer index attr)))
                    (.clear buffer))
                  (recur))
              (when (pos? (.size buffer))
                (p/add-batch
                  sink
                  (cond
                    (int? var)
                    (db/-val-eq-scan-e-list db buffer index attr var)
                    fidx
                    (db/-val-eq-filter-e-list db buffer index attr fidx)
                    :else
                    (db/-val-eq-scan-e-list db buffer index attr))))))))))

  (-explain [_ _]
    (str "Obtain " var " by "
         (if (identical? type :_ref) "reverse reference" "equal values")
         " of " attr ".")))

(defrecord IdentityStep [in out cols strata seen-or-joins]

  IStep
  (-type [_] :identity)

  (-execute [_ _ source]
    source)

  (-execute-pipe [_ _ source sink]
    (when source
      (loop []
        (when-let [tuple (p/produce source)]
          (.add ^Collection sink tuple)
          (recur)))))

  (-sample [_ _ source]
    source)

  (-explain [_ _]
    "Carry a linked entity without scanning properties."))

(defn- sip-domain-future
  ^CompletableFuture [domain-id]
  (when (and domain-id *sip-domains*)
    (let [domains ^ConcurrentHashMap *sip-domains*]
      (or (.get domains domain-id)
          (let [created (CompletableFuture.)]
            (or (.putIfAbsent domains domain-id created) created))))))

(defn- reusable-domain-capture
  [domain-id]
  (when-let [future (sip-domain-future domain-id)]
    (let [bitmap (b/bitmap64)]
      (fn
        ([] (.complete ^CompletableFuture future bitmap))
        ([v]
         (when (integer? v)
           (b/bitmap64-add bitmap (long v))))))))

(defn- late-sip?
  [link ^long in-size ^long tgt-size]
  (and (identical? (:type link) :_ref)
       (> tgt-size (* in-size (long c/sip-ratio-threshold)))))

(defrecord HashJoinStep [link link-e in out in-cols cols strata seen-or-joins
                         tgt-steps in-size tgt-size]

  IStep
  (-type [_] :hash-join)

  (-execute [this db src]
    (if-let [bitmap (reusable-sip-bitmap this)]
      (reusable-sip-hash-join-execute
        db (:sip-target-attr this) in-cols tgt-steps src bitmap)
      (if (late-sip? link (long in-size) (long tgt-size))
        (sip-hash-join-execute db link link-e in-cols tgt-steps src)
        (if-let [target (batched-hash-target db this)]
          (let [out (FastList.)]
            (batched-hash-join-execute-into db this target src out)
            out)
          (hash-join-execute db in-cols tgt-steps src)))))

  (-execute-pipe [this db src sink]
    (if-let [bitmap (reusable-sip-bitmap this)]
      (reusable-sip-hash-join-execute-pipe
        db (:sip-target-attr this) in-cols tgt-steps src sink bitmap)
      (if (late-sip? link (long in-size) (long tgt-size))
        (let [input (FastList.)]
          (when src
            (loop []
              (when-let [tuple (p/produce src)]
                (.add input tuple)
                (recur))))
          (when (pos? (.size input))
            (sip-execute-pipe db link link-e in-cols tgt-steps input sink)))
        (if-let [target (batched-hash-target db this)]
          (let [input (FastList.)]
            (when src
              (loop []
                (when-let [tuple (p/produce src)]
                  (.add input tuple)
                  (recur))))
            (batched-hash-join-execute-into db this target input sink))
          (normal-hash-join-execute-pipe db in-cols tgt-steps src sink)))))

  (-explain [this _]
    (str "Hash join to " (:tgt link) " by " (case (:type link)
                                              :_ref   "reverse reference"
                                              :val-eq "equal values"
                                              "link")
         (cond
           (:sip-domain-id this) " with reusable-domain SIP"
           (late-sip? link (long in-size) (long tgt-size)) " with SIP"
           :else nil)
         ".")))

(defrecord SemiJoinStep [in out in-cols cols strata seen-or-joins join-steps]

  IStep
  (-type [_] :semi-join)

  (-execute [this db src]
    (index-semi-join-execute db (or (:key-indices this) (range (count in-cols)))
                           join-steps src))

  (-execute-pipe [this db src sink]
    (let [input (FastList.)]
      (when src
        (loop []
          (when-let [tuple (p/produce src)]
            (.add input tuple)
            (recur))))
      (index-semi-join-execute-into
        db (or (:key-indices this) (range (count in-cols)))
        join-steps input sink)))

  (-explain [_ _]
    "Semi-join by indexed link scan."))

(defrecord OrJoinStep [clause bound-var bound-idx free-vars tgt tgt-attr
                       sources rules in out cols strata seen-or-joins]

  IStep
  (-type [_] :or-join)

  (-execute [this db tuples]
    (if-let [capture (reusable-domain-capture (:sip-domain-id this))]
      (try
        (qresolve/or-join-execute-link
          db sources rules tuples clause bound-var bound-idx free-vars
          tgt-attr capture)
        (finally
          (capture)))
      (qresolve/or-join-execute-link db sources rules tuples clause bound-var
                                     bound-idx free-vars tgt-attr)))

  (-execute-pipe [this db src sink]
    (let [input   (FastList.)
          capture (reusable-domain-capture (:sip-domain-id this))]
      (when src
        (loop []
          (when-let [tuple (p/produce src)]
            (.add input tuple)
            (recur))))
      (if capture
        (try
          (qresolve/or-join-execute-link-into
            db sources rules input clause bound-var bound-idx free-vars
            tgt-attr sink capture)
          (finally
            (capture)))
        (qresolve/or-join-execute-link-into
          db sources rules input clause bound-var bound-idx free-vars tgt-attr
          sink))))

  (-explain [this _]
    (str "Or-join from " bound-var " to " tgt " via " tgt-attr
         (when (:sip-domain-id this) " while capturing a reusable domain")
         ".")))

(defrecord TuplePredicateStep [clause in out cols strata seen-or-joins]
  IStep
  (-type [_] :tuple-predicate)
  (-execute [_ _ tuples]
    (let [[[f & args]] clause
          pred         (qresolve/-call-fn
                         {} (r/relation! (cols->attrs cols) tuples) f args)]
      (r/select-tuples pred tuples)))
  (-execute-pipe [_ _ src sink]
    (let [[[f & args]] clause
          pred         (qresolve/-call-fn
                         {} (r/relation! (cols->attrs cols) nil) f args)]
      (loop []
        (when-let [tuple (p/produce src)]
          (when (pred tuple) (.add ^Collection sink tuple))
          (recur)))))
  (-explain [_ _] (str "Filter by " (first clause) ".")))

(defrecord NotJoinStep [clause vars sources rules in out cols strata
                        seen-or-joins]

  IStep
  (-type [_] :not-join)

  (-execute [_ _ tuples]
    (if (and tuples (pos? (.size ^List tuples)))
      (let [context {:sources sources
                     :rules   rules
                     :rels    [(r/relation! (cols->attrs cols) tuples)]}
            result  (binding [qu/*implicit-source* (get sources '$)
                              witness/*explain*    *explain*]
                      (qresolve/resolve-clause context clause))
            rels    (:rels result)]
        (if (seq rels)
          (:tuples (if (< 1 (count rels))
                     (reduce j/hash-join rels)
                     (first rels)))
          (FastList.)))
      (FastList.)))

  (-execute-pipe [this db src sink]
    (let [input (FastList.)]
      (when src
        (loop []
          (when-let [tuple (p/produce src)]
            (.add input tuple)
            (recur))))
      (p/add-batch sink (-execute this db input))))

  (-explain [_ _]
    (str (if (and (= 3 (count clause))
                  (seq? (nth clause 2))
                  (= 'not-join (first (nth clause 2)))
                  (= (second clause) (second (nth clause 2))))
           "Semi-join by "
           "Anti-join by ")
         vars ".")))

(defrecord Node [links mpath mcount bound free])

(defrecord Link [type tgt var attrs attr])

(defn step-type [step]
  (-type step))

(defn step-execute [step db source]
  (timeout/assert-time-left)
  (let [result (-execute step db source)]
    (timeout/assert-time-left)
    result))

(defn step-execute-pipe [step db source sink]
  (timeout/assert-time-left)
  (let [result (-execute-pipe step db source sink)]
    (timeout/assert-time-left)
    result))

(defn step-sample [step db source]
  (timeout/assert-time-left)
  (let [result (-sample step db source)]
    (timeout/assert-time-left)
    result))

(defn step-explain [step context]
  (-explain step context))

(defn make-context
  [parsed-q run?]
  (Context. parsed-q [] {} {} [] nil nil nil nil (volatile! {}) run? nil))

(defn plan?
  [x]
  (instance? Plan x))

(defn cols->attrs
  [cols]
  (persistent!
    (reduce-kv
      (fn [m i col]
        (let [v (if (set? col)
                  (some #(when (symbol? %) %) col)
                  col)]
          (assoc! m v i)))
      (transient {}) cols)))

(defn hash-join-execute
  [db in-cols tgt-steps ^List tuples]
  (let [out (FastList. (.size tuples))]
    (hash-join-execute-into db in-cols tgt-steps tuples out)
    out))

(defn hash-join-execute-into
  ([db in-cols tgt-steps tuples sink]
   (when (and tuples (pos? (.size ^List tuples)))
     (let [tgt-rel (execute-steps nil db tgt-steps)]
       (hash-join-execute-into in-cols tgt-rel tuples sink))))
  ([in-cols tgt-rel tuples sink]
   (when (and tuples (pos? (.size ^List tuples)))
     (let [in-rel (r/relation! (cols->attrs in-cols) tuples)]
       (j/hash-join-into in-rel tgt-rel sink)))))

(defn normal-hash-join-execute-pipe
  [db in-cols tgt-steps src sink]
  (let [tgt-rel (execute-steps nil db tgt-steps)
        input   (FastList.)]
    (when src
      (loop []
        (when-let [tuple (p/produce src)]
          (.add input tuple)
          (recur))))
    (hash-join-execute-into in-cols tgt-rel input sink)))

(defn- sip-target-attr
  [link]
  (case (:type link)
    :val-eq ((:attrs link) (:tgt link))
    (:attr link)))

(defn- sip-input-var
  [link link-e]
  (if (identical? (:type link) :val-eq)
    (:var link)
    link-e))

(defn reusable-sip-bitmap
  [step]
  (when-let [future (sip-domain-future (:sip-domain-id step))]
    (timeout/assert-time-left)
    (let [bitmap      (.get ^CompletableFuture future)
          cardinality (b/bitmap64-cardinality bitmap)
          threshold   (double c/sip-ratio-threshold)
          in-size     (double (long (:in-size step)))
          tgt-size    (double (long (:tgt-size step)))
          useful?     (and (pos? cardinality)
                           (> in-size (* (double cardinality) threshold))
                           (> tgt-size (* (double cardinality) threshold)))]
      (timeout/assert-time-left)
      (when *explain*
        (locking *explain*
          (vswap! *explain* update :reusable-sip-domains (fnil conj [])
                  {:var (:sip-domain-var step)
                   :primary-var (get-in step [:link :var])
                   :target-attr (:sip-target-attr step)
                   :domain-size cardinality
                   :input-size (long (:in-size step))
                   :target-size (long (:tgt-size step))
                   :used? useful?})))
      (when useful? bitmap))))

(defn find-index
  "Return the first column matching an attribute or variable, including aliases."
  [a-or-v cols]
  (when a-or-v
    (let [n (count cols)]
      (loop [i 0]
        (when (< i n)
          (let [col (nth cols i)]
            (if (if (set? col) (contains? col a-or-v) (= col a-or-v))
              i
              (recur (inc i)))))))))

(defn batched-hash-target
  "Admit only native, unfiltered initializations with a bound integer key.
  Multi-key joins are the measured use case; existing SIP handles other cases."
  [database {:keys [in-cols tgt-steps tgt-size]}]
  (when (and c/hash-join-batched-probes?
             (instance? DB database)
             (instance? Store (.-store ^DB database))
             (>= (long tgt-size) (long c/hash-join-min-input-size)))
    (let [init       (first tgt-steps)
          attr       (:attr init)
          props      (get (db/-schema database) attr)
          input-vars (cols->attrs in-cols)
          init-vars  (:vars init)
          key-var    (second init-vars)
          index      (get input-vars key-var)]
      (when (and (instance? InitStep init)
                 (= 2 (count init-vars))
                 (every? symbol? init-vars)
                 (= (:cols init) [(first init-vars) #{attr key-var}])
                 (not= (first init-vars) key-var)
                 (some? index)
                 (not-any? #(some? (get init %)) [:val :range :pred :result])
                 (not (:know-e? init))
                 (pos? (long (or (:mcount init) 0)))
                 (not (:db/noindex props))
                 (#{:db.type/long :db.type/ref} (:db/valueType props))
                 (every? #(and (instance? MergeScanStep %)
                               (nil? (:result %)))
                         (rest tgt-steps))
                 (< 1 (count (set/intersection
                               (set (keys input-vars))
                               (set (keys (cols->attrs
                                            (:cols (peek tgt-steps)))))))))
        {:attr attr :index index :initial-rows (:mcount init)}))))

(defn- hash-probe-domain
  [^List input ^long index]
  (let [bitmap (b/bitmap64)
        limit  (long c/hash-join-max-probe-keys)]
    (loop [n 0]
      (if (< n (.size input))
        (let [_ (when (zero? (bit-and n 4095)) (timeout/assert-time-left))
              v (aget ^objects (.get input n) index)]
          ;; Do not truncate floating point, arbitrary precision or nil keys.
          ;; The full hash join retains their normal comparison semantics.
          (if (int? v)
            (do
              (b/bitmap64-add bitmap (long v))
              (if (<= (b/bitmap64-cardinality bitmap) limit)
                (recur (inc n))
                {:reason :domain-limit}))
            {:reason :unsupported-key}))
        {:keys (b/bitmap64->longs bitmap)
         :domain-size (b/bitmap64-cardinality bitmap)}))))

(defn- hash-probe-cost
  [database {:keys [attr initial-rows]} domain]
  (let [keys       (:keys domain)
        probe-cost (* (double (:domain-size domain))
                      (double c/magic-cost-link-probe))
        row-cost   (double c/magic-cost-link-retrieval)
        limit      (/ (* (double initial-rows) row-cost)
                      (double c/sip-ratio-threshold))]
    (loop [remaining (seq keys) rows 0]
      (let [cost (+ probe-cost (* (double rows) row-cost))]
        (cond
          (> cost limit) (assoc domain :reason :dense-domain
                               :candidate-rows rows :probe-cost cost)
          remaining
          (do
            (timeout/assert-time-left)
            ;; Counts decide which physical path to take, never which keys
            ;; exist. Every domain key is still probed if this path is used.
            (recur (next remaining)
                   (+ rows (long (i/av-size (.-store ^DB database)
                                           attr (first remaining))))))
          :else (assoc domain :candidate-rows rows :probe-cost cost))))))

(defn- probe-hash-target
  [database tgt-steps attr keys]
  (let [input (FastList.)]
    (doseq [key keys] (.add input (object-array [key])))
    (let [matches (db/-val-eq-scan-e-list database input 0 attr)
          tuples  (FastList. (.size ^List matches))]
      ;; The batched lookup emits [key entity]; InitStep emits [entity key].
      (doseq [^objects tuple matches]
        (.add tuples (object-array [(aget tuple 1) (aget tuple 0)])))
      (r/relation! (cols->attrs (:cols (peek tgt-steps)))
                   (reduce #(step-execute %2 database %1)
                           tuples (rest tgt-steps))))))

(defn batched-hash-join-execute-into
  "Restrict only the target initialization, then run the original projection
  and hash join with every shared key and its original multiplicity."
  [database {:keys [in-cols tgt-steps]} target ^List input sink]
  (when (and input (pos? (.size input)))
    (let [domain   (hash-probe-domain input (:index target))
          decision (if (:reason domain) domain
                       (hash-probe-cost database target domain))
          used?    (nil? (:reason decision))
          tgt-rel  (if used?
                     (probe-hash-target database tgt-steps (:attr target)
                                        (:keys decision))
                     (execute-steps nil database tgt-steps))]
      (when *explain*
        (locking *explain*
          (vswap! *explain* update :batched-hash-targets (fnil conj [])
                  (assoc (dissoc decision :keys)
                         :attr (:attr target) :used? used?
                         :initial-rows (:initial-rows target)
                         :target-rows (.size ^List (:tuples tgt-rel))))))
      (hash-join-execute-into in-cols tgt-rel input sink))))

(defn- build-sip-bitmap
  "Build a 64-bit bitmap from the values at col-idx in input tuples"
  [^List input ^long col-idx]
  (let [bm (b/bitmap64)]
    (dotimes [i (.size input)]
      (let [tuple ^objects (.get input i)
            v     (aget tuple col-idx)]
        (when (integer? v)
          (b/bitmap64-add bm (long v)))))
    bm))

(defn- values->ranges
  "Convert a collection of values to single-value ranges"
  [values]
  (mapv (fn [v] [[:closed v] [:closed v]]) values))

(defn- compose-pred
  "Compose a new predicate with an existing one"
  [existing-pred new-pred]
  (qpred/combine-predicates existing-pred new-pred false))

(defn- find-attr-in-attrs-v
  "Find the index of attr in attrs-v and return [index opts]"
  [attrs-v attr]
  (reduce-kv
    (fn [_ i [a opts]]
      (when (= a attr)
        (reduced [i opts])))
    nil attrs-v))

(defn- modify-init-step-for-sip
  "Modify InitStep with SIP optimization - either ranges or bitmap pred"
  [init-step bm]
  (let [cardinality (b/bitmap64-cardinality bm)]
    (if (<= cardinality ^long c/sip-range-threshold)
      (let [values     (b/bitmap64->longs bm)
            new-ranges (values->ranges values)
            old-range  (:range init-step)]
        (assoc init-step :range (if old-range
                                  (qor/intersect-ranges old-range new-ranges)
                                  new-ranges)))
      (let [min-v     (b/bitmap64-min bm)
            max-v     (b/bitmap64-max bm)
            new-range [[[:closed min-v] [:closed max-v]]]
            old-range (:range init-step)
            bm-pred   (qpred/shareable-predicate
                        (fn [v] (b/bitmap64-contains? bm v)))
            old-pred  (:pred init-step)]
        (assoc init-step
               :range (if old-range
                        (qor/intersect-ranges old-range new-range)
                        new-range)
               :pred (compose-pred old-pred bm-pred))))))

(defn- modify-merge-scan-step-for-sip
  "Modify MergeScanStep attrs-v to add bitmap predicate for join attr"
  [merge-step bm join-attr]
  (let [attrs-v (:attrs-v merge-step)
        bm-pred (qpred/shareable-predicate
                  (fn [v] (b/bitmap64-contains? bm v)))
        new-attrs-v
        (mapv (fn [[a opts :as entry]]
                (if (= a join-attr)
                  [a (-> opts
                         (update :pred #(compose-pred % bm-pred))
                         (dissoc :range-pred?))]
                  entry))
              attrs-v)]
    (assoc merge-step :attrs-v new-attrs-v)))

(defn- apply-sip-to-tgt-steps
  "Apply SIP optimization to the target step that scans the join attribute."
  [tgt-steps bm join-attr]
  (let [tgt-steps (vec tgt-steps)
        init-step (first tgt-steps)
        init-attr (:attr init-step)]
    (if (= init-attr join-attr)
      (assoc tgt-steps 0 (modify-init-step-for-sip init-step bm))
      (if-let [merge-index
               (first
                 (keep-indexed
                   (fn [i step]
                     (when (and (= :merge (-type step))
                                (find-attr-in-attrs-v
                                  (:attrs-v step) join-attr))
                       i))
                   tgt-steps))]
        (assoc tgt-steps merge-index
               (modify-merge-scan-step-for-sip
                 (tgt-steps merge-index) bm join-attr))
        tgt-steps))))

(defn sip-execute-pipe
  "Execute hash join with SIP (Sideways Information Passing) optimization.
   Called when SIP is determined to be beneficial."
  [db link link-e in-cols tgt-steps ^FastList input sink]
  (let [join-attr   (sip-target-attr link)
        col-idx     (find-index (sip-input-var link link-e) in-cols)
        bm          (build-sip-bitmap input col-idx)
        cardinality (b/bitmap64-cardinality bm)]
    (when (pos? cardinality)
      (let [modified-tgt-steps (apply-sip-to-tgt-steps tgt-steps bm join-attr)
            tgt-rel            (execute-steps nil db modified-tgt-steps)]
        (hash-join-execute-into in-cols tgt-rel input sink)))))

(defn sip-hash-join-execute
  "Execute hash join with SIP optimization (for -execute path)"
  [db link link-e in-cols tgt-steps input]
  (when (and input (pos? (.size ^List input)))
    (let [join-attr   (sip-target-attr link)
          col-idx     (find-index (sip-input-var link link-e) in-cols)
          bm          (build-sip-bitmap input col-idx)
          cardinality (b/bitmap64-cardinality bm)]
      (if (pos? cardinality)
        (let [modified-tgt-steps (apply-sip-to-tgt-steps tgt-steps bm join-attr)
              tgt-rel            (execute-steps nil db modified-tgt-steps)
              out                (FastList. cardinality)]
          (hash-join-execute-into in-cols tgt-rel input out)
          out)
        (FastList.)))))

(defn reusable-sip-hash-join-execute
  "Execute a hash join using a domain captured before input expansion."
  [db target-attr in-cols tgt-steps input bitmap]
  (if (and input (pos? (.size ^List input)))
    (let [modified-tgt-steps
          (apply-sip-to-tgt-steps tgt-steps bitmap target-attr)
          tgt-rel (execute-steps nil db modified-tgt-steps)
          out     (FastList. (.size ^List input))]
      (hash-join-execute-into in-cols tgt-rel input out)
      out)
    (FastList.)))

(defn reusable-sip-hash-join-execute-pipe
  "Push a captured domain into the target scan before draining expanded input."
  [db target-attr in-cols tgt-steps src sink bitmap]
  (let [modified-tgt-steps
        (apply-sip-to-tgt-steps tgt-steps bitmap target-attr)
        ;; The or-join publishes its domain before beginning the expanded AVE
        ;; scan. Starting the target here lets both storage scans overlap.
        tgt-rel (execute-steps nil db modified-tgt-steps)
        input   (FastList.)]
    (when src
      (loop []
        (when-let [tuple (p/produce src)]
          (.add input tuple)
          (recur))))
    (hash-join-execute-into in-cols tgt-rel input sink)))

(defonce ^:private pipe-thread-pool-atom (atom nil))

(defn- get-pipe-thread-pool
  []
  (locking pipe-thread-pool-atom
    (let [^ExecutorService pool @pipe-thread-pool-atom]
      (if (or (nil? pool) (.isShutdown pool))
        (let [pool (Executors/newCachedThreadPool)]
          (reset! pipe-thread-pool-atom pool)
          pool)
        pool))))

(defn ^:no-doc shutdown-pipe-thread-pool!
  []
  (locking pipe-thread-pool-atom
    (when-let [^ExecutorService pool @pipe-thread-pool-atom]
      (.shutdownNow pool)
      (.awaitTermination pool 100 TimeUnit/MILLISECONDS)
      (reset! pipe-thread-pool-atom nil)))
  nil)

(defn- save-intermediates
  [context steps ^objects sinks ^Collection tuples]
  (when-let [res (and *explain* *intermediate-counts?*
                      (:intermediates context))]
    (vswap! res merge
            (u/reduce-indexed
              (fn [m step i]
                (assoc m (:out step)
                       {:tuples-count
                        (let [sink (aget sinks i)]
                          (if (p/pipe? sink)
                            (p/total sink)
                            (.size ^Collection (p/remove-end-scan sink))))}))
              {(:out (peek steps)) {:tuples-count (.size tuples)}}
              (butlast steps)))))

(defn- writing?
  [db]
  (l/writing? (.-lmdb ^Store (.-store ^DB db))))

(defn- key-set-sink
  [indices]
  (let [indices (int-array indices)
        width (alength indices)
        ^QueryKey$KeyAccumulator keys (QueryKey$KeyAccumulator.)
        ^objects scratch (when (< 1 width) (object-array width))
        lookup (when scratch (r/array-lookup))
        add-key!
        (if (= width 1)
          (let [index (aget indices 0)]
            (fn [^objects tuple]
              (.add keys (aget tuple index))))
          (fn [^objects tuple]
            (dotimes [i width]
              (aset scratch i (aget tuple (aget indices i))))
            (r/reset-array-lookup! lookup scratch)
            (if (.contains keys lookup)
              false
              (.add keys (r/wrap-array (aclone scratch))))))
        contains-key?
        (if (= width 1)
          (let [index (aget indices 0)]
            (fn [^objects tuple]
              (.contains keys (aget tuple index))))
          (fn [^objects tuple]
            (dotimes [i width]
              (aset scratch i (aget tuple (aget indices i))))
            (r/reset-array-lookup! lookup scratch)
            (.contains keys lookup)))
        sink
        (proxy [AbstractCollection] []
          (iterator [] (.iterator (Collections/emptyList)))
          (size [] (.size keys))
          (add [tuple] (boolean (add-key! tuple))))]
    [sink contains-key?]))

(defn- execute-join-steps-into
  [db join-steps ^List tuples sink]
  (let [filters
        (take-while #(= :tuple-predicate (-type %)) (rseq (vec join-steps)))
        predicates
        (mapv (fn [{:keys [clause cols]}]
                (let [[[f & args]] clause]
                  (qresolve/-call-fn
                    {} (r/relation! (cols->attrs cols) nil) f args)))
              (reverse filters))
        pred (when (seq predicates)
               (if (= 1 (count predicates))
                 (first predicates)
                 (apply every-pred predicates)))
        sink (if (seq predicates)
               (proxy [AbstractCollection] []
                 (iterator [] (.iterator (Collections/emptyList)))
                 (size [] (.size ^Collection sink))
                 (add [tuple]
                   (boolean (and (pred tuple)
                                 (.add ^Collection sink tuple)))))
               sink)
        join-steps
        (subvec (vec join-steps) 0 (- (count join-steps) (count filters)))]
    (case (count join-steps)
      1
      (step-execute-pipe (first join-steps) db (p/list-tuple-pipe tuples) sink)

      2
      (if (or (writing? db) (not storage/*parallel-list-scan?*))
        (let [middle (step-execute (first join-steps) db tuples)]
          (step-execute-pipe (peek join-steps) db
                             (p/list-tuple-pipe middle) sink))
        (let [middle   (p/tuple-pipe)
              bindings (get-thread-bindings)
              tasks    [^Callable
                        #(with-bindings bindings
                           (try
                             (step-execute-pipe
                               (first join-steps) db
                               (p/list-tuple-pipe tuples) middle)
                             (finally (p/finish middle))))
                        ^Callable
                        #(with-bindings bindings
                           (step-execute-pipe (peek join-steps) db middle
                                              sink))]]
          (doseq [^Future f (.invokeAll ^ExecutorService
                                        (get-pipe-thread-pool) tasks)]
            (.get f))))

      (raise "Unsupported indexed semi-join step count"
             {:step-count (count join-steps)}))))

(defn index-semi-join-execute-into
  [db key-indices join-steps tuples sink]
  (when (and tuples (pos? (.size ^List tuples)))
    (let [[key-sink contains-key?] (key-set-sink key-indices)]
      (execute-join-steps-into db join-steps tuples key-sink)
      (dotimes [i (.size ^List tuples)]
        (let [tuple (.get ^List tuples i)]
          (when (contains-key? tuple)
            (.add ^Collection sink tuple))))))
  sink)

(defn index-semi-join-execute
  [db key-indices join-steps tuples]
  (index-semi-join-execute-into
    db key-indices join-steps tuples
    (FastList. (int (if tuples (.size ^List tuples) 0)))))

(defn- run-pipeline-into
  [db steps n sink]
  (let [n-1    (dec ^long n)
        pipes
        (object-array (repeatedly n-1 #(if (and *explain*
                                                *intermediate-counts?*)
                                         (p/counted-tuple-pipe)
                                         (p/tuple-pipe))))
        work   (fn [step ^long i]
                 (if (zero? i)
                   (step-execute-pipe step db nil (aget pipes 0))
                   (let [src (aget pipes (dec i))]
                     (if (= i n-1)
                       (step-execute-pipe step db src sink)
                       (step-execute-pipe step db src (aget pipes i))))))
        finish #(when (not= % n-1) (p/finish (aget pipes %)))]
    (if (writing? db)
      (dotimes [i n]
        (let [step (nth steps i)]
          (try
            (work step i)
            (finally (finish i)))))
      (let [bindings (get-thread-bindings)
            tasks    (mapv (fn [step i]
                             ^Callable
                             #(with-bindings bindings
                                (try
                                  (work step i)
                                  (finally
                                    (finish i)))))
                           steps (range))]
        (doseq [^Future f (.invokeAll ^ExecutorService
                                      (get-pipe-thread-pool) tasks)]
          (.get f))))
    pipes))

(defn- pipelining
  [context db attrs steps n]
  (let [tuples (FastList. (int c/init-exec-size-threshold))
        pipes  (run-pipeline-into db steps n tuples)]
    (p/remove-end-scan tuples)
    (save-intermediates context steps pipes tuples)
    (r/relation! attrs tuples)))

(defn- save-intermediate-counts
  [context steps counts]
  (when-let [res (and *explain* *intermediate-counts?*
                      (:intermediates context))]
    (vswap! res merge
            (into {}
                  (map (fn [step count]
                         [(:out step) {:tuples-count count}])
                       steps counts)))))

(defn- pipeline-span
  [db steps ^List source]
  (let [n (long (count steps))]
    (case n
      0 {:tuples (or source (FastList.)) :counts []}
      1 (let [tuples (or (step-execute (first steps) db source)
                         (FastList.))]
          {:tuples tuples
           :counts (when (and *explain* *intermediate-counts?*)
                     [(.size ^List tuples)])})
      (let [n-1       (dec n)
            input     (when source (p/list-tuple-pipe source))
            tuples    (FastList.
                        (int (if source
                               (.size source)
                               c/init-exec-size-threshold)))
            counting? (and *explain* *intermediate-counts?*)
            pipes     (object-array
                        (repeatedly n-1 #(if counting?
                                           (p/counted-tuple-pipe)
                                           (p/tuple-pipe))))
            work      (fn [step ^long i]
                        (let [src  (if (zero? i)
                                     input
                                     (aget pipes (dec i)))
                              sink (if (= i n-1)
                                     tuples
                                     (aget pipes i))]
                          (step-execute-pipe step db src sink)))
            finish    #(when (not= % n-1) (p/finish (aget pipes %)))]
        (if (writing? db)
          (dotimes [i n]
            (try
              (work (nth steps i) i)
              (finally (finish i))))
          (let [bindings (get-thread-bindings)
                tasks    (mapv (fn [step i]
                                 ^Callable
                                 #(with-bindings bindings
                                    (try
                                      (work step i)
                                      (finally
                                        (finish i)))))
                               steps (range n))]
            (doseq [^Future f (.invokeAll ^ExecutorService
                                          (get-pipe-thread-pool) tasks)]
              (.get f))))
        (p/remove-end-scan tuples)
        {:tuples tuples
         :counts (when counting?
                   (conj
                     (mapv (fn [^long i]
                             (p/total (aget pipes i)))
                           (range n-1))
                     (.size tuples)))}))))

(defn- partition-safe-step?
  [step]
  (case (-type step)
    :link true
    ;; Each execution compiles its own callable and argument scratch space.
    ;; The planner admits only pure comparisons into TuplePredicateStep.
    :tuple-predicate true
    :semi-join (every? partition-safe-step? (:join-steps step))
    :merge
    (and (nil? (:result step))
         (every? (fn [[_ opts]]
                   (qpred/forkable-predicate? (:pred opts)))
                 (:attrs-v step)))
    false))

(defn- partition-step-count
  ^long [steps]
  (reduce (fn [^long n step]
            (+ n (if (= :semi-join (-type step))
                   (partition-step-count (:join-steps step))
                   1)))
          0 steps))

(defn- next-partition-segment
  [steps start]
  (let [n       (long (count steps))
        minimum (long c/query-partition-min-step-count)]
    (loop [idx (long start)]
      (when (< idx n)
        (if (partition-safe-step? (nth steps idx))
          (let [end (long
                      (loop [end (u/long-inc idx)]
                        (if (and (< end n)
                                 (partition-safe-step? (nth steps end)))
                          (recur (u/long-inc end))
                          end)))]
            (if (<= minimum (partition-step-count (subvec steps idx end)))
              [idx end]
              (recur (long end))))
          (recur (u/long-inc idx)))))))

(defn- partition-plan?
  [context db steps]
  (let [minimum (long c/query-partition-min-step-count)]
    (and context
         c/query-partitioned-execution?
         (not (writing? db))
         (pos? (long c/query-partition-target-size))
         (pos? (long c/query-partition-min-input-size))
         (pos? minimum)
         (identical? :init (-type (first steps)))
         (some? (next-partition-segment steps 1)))))

(defn- partition-participant-capacity
  ^long [^long n ^long cpu-count ^long pool-slots ^long target-size]
  (let [cpu-capacity      (max 1 cpu-count)
        executor-capacity (inc (max 0 pool-slots))
        useful-work       (max 1 (quot (+ n (dec target-size)) target-size))]
    (long (min cpu-capacity executor-capacity useful-work))))

(defn- partition-participant-count
  ^long [^long n]
  (if (< n (long c/query-partition-min-input-size))
    1
    (let [^ForkJoinPool pool (ForkJoinPool/commonPool)
          ^Thread thread    (Thread/currentThread)
          parallelism      (long (.getParallelism pool))
          pool-slots       (if (and (instance? ForkJoinWorkerThread thread)
                                    (identical?
                                      pool
                                      (.getPool ^ForkJoinWorkerThread thread)))
                             (max 0 (dec parallelism))
                             parallelism)]
      (partition-participant-capacity
        n (.availableProcessors (Runtime/getRuntime)) pool-slots
        (long c/query-partition-target-size)))))

(defn- copy-tuple-partition
  ^FastList [^List tuples ^long start ^long end]
  (let [out (FastList. (int (- end start)))]
    (loop [i start]
      (when (< i end)
        (.add out (.get tuples (int i)))
        (recur (inc i))))
    out))

(defn- execute-step-partition
  [db steps ^List tuples]
  (binding [storage/*parallel-list-scan?* false]
    (loop [remaining steps
           tuples    tuples
           counts    []]
      (if-let [step (first remaining)]
        (if (zero? (.size tuples))
          {:tuples tuples
           :counts (into counts (repeat (count remaining) 0))}
          (let [result (or (step-execute step db tuples) (FastList.))]
            (recur (next remaining) result
                   (conj counts (.size ^List result)))))
        {:tuples tuples :counts counts}))))

(defn- execute-partitioned-steps
  [db steps ^List tuples ^long participants]
  (let [n                  (.size tuples)
        bindings           (get-thread-bindings)
        partitions
        (mapv (fn [^long i]
                (let [start (quot (* i n) participants)
                      end   (quot (* (inc i) n) participants)]
                  (copy-tuple-partition tuples start end)))
              (range participants))
        ^ForkJoinPool pool (ForkJoinPool/commonPool)
        futures            (ArrayList. (int (dec participants)))]
    (dotimes [offset (dec participants)]
      (let [i (inc offset)]
        (.add futures
              (.submit
                pool
                ^Callable
                (reify Callable
                  (call [_]
                    (with-bindings bindings
                      (execute-step-partition
                        db steps (nth partitions i)))))))))
    (try
      (let [results (ArrayList. (int participants))]
        (.add results (execute-step-partition db steps (first partitions)))
        (dotimes [i (.size futures)]
          (.add results (.get ^Future (.get futures i))))
        (let [total-count (reduce + 0
                                  (map (fn [result]
                                         (.size ^List (:tuples result)))
                                       results))
              out         (FastList. (int total-count))
              counts      (long-array (count steps))]
          (dotimes [i (.size results)]
            (let [{part-tuples :tuples part-counts :counts} (.get results i)]
              (.addAll out ^Collection part-tuples)
              (doseq [[idx count] (map-indexed vector part-counts)]
                (aset-long counts idx
                           (+ (aget counts idx) (long count))))))
          {:tuples out :counts (vec counts)}))
      (catch Throwable e
        (dotimes [i (.size futures)]
          (.cancel ^Future (.get futures i) true))
        (throw e)))))

(defn- execute-partition-segment
  [db steps segment-start segment-end ^List source]
  (let [segment-start (long segment-start)
        segment-end   (long segment-end)]
    (loop [idx    segment-start
           tuples source
           counts []]
      (let [remaining (- segment-end idx)]
        (cond
          (zero? remaining)
          {:tuples tuples :counts counts}

          (zero? (.size tuples))
          {:tuples tuples
           :counts (into counts (repeat remaining 0))}

          :else
          (let [tuple-count  (.size tuples)
                participants
                (if (>= (partition-step-count (subvec steps idx segment-end))
                        (long c/query-partition-min-step-count))
                  (partition-participant-count tuple-count)
                  1)]
            (if (< 1 participants)
              (let [segment (subvec steps idx segment-end)
                    result  (execute-partitioned-steps
                              db segment tuples participants)]
                (when *explain*
                  (vswap! *explain* update :partitioned-execution (fnil conj [])
                          {:mode :partitioned-segment
                           :segment-start-step-index segment-start
                           :split-step-index idx
                           :segment-end-step-index segment-end
                           :input-rows tuple-count
                           :partitions participants
                           :segment-step-count
                           (- segment-end segment-start)
                           :segment-step-types
                           (mapv -type
                                 (subvec steps segment-start segment-end))
                           :partitioned-step-count remaining
                           :partitioned-step-types (mapv -type segment)
                           :previous-step-type
                           (when (pos? segment-start)
                             (-type (nth steps (dec segment-start))))
                           :next-step-type
                           (when (< segment-end (count steps))
                             (-type (nth steps segment-end)))}))
                {:tuples (:tuples result)
                 :counts (into counts (:counts result))})
              (let [result (or (step-execute (nth steps idx) db tuples)
                               (FastList.))]
                (recur (inc idx) result
                       (conj counts (.size ^List result)))))))))))

(defn- segmented-execution
  [context db attrs steps]
  (let [n (count steps)]
    (loop [idx    0
           tuples nil
           counts []]
      (if-let [[segment-start segment-end]
               (next-partition-segment steps idx)]
        (let [prefix (pipeline-span db (subvec steps idx segment-start) tuples)
              segment
              (execute-partition-segment
                db steps segment-start segment-end (:tuples prefix))]
          (recur (long segment-end) (:tuples segment)
                 (into (into counts (:counts prefix)) (:counts segment))))
        (let [tail   (pipeline-span db (subvec steps idx n) tuples)
              tuples (:tuples tail)
              counts (into counts (:counts tail))]
          (save-intermediate-counts context steps counts)
          (r/relation! attrs tuples))))))

(defn- entity-scan-key
  "Prove one row per entity for a cardinality-one initialization followed only
  by cardinality-one lookups on that same entity. Other plans need deduping."
  [db steps]
  (when (instance? DB db)
    (let [init       (first steps)
          entity     (first (:vars init))
          schema     (db/-schema db)
          single?    (fn [attr]
                       (when-let [props (get schema attr)]
                         (not= :db.cardinality/many (:db/cardinality props))))
          entity-idx (get (cols->attrs (:cols init)) entity)]
      (when (and (instance? InitStep init)
                 (qu/binding-var? entity)
                 (= entity (first (:cols init)))
                 (some? entity-idx)
                 (single? (:attr init))
                 (every? (fn [step]
                           (and (instance? MergeScanStep step)
                                (= entity-idx (:index step))
                                (= entity-idx
                                   (get (cols->attrs (:cols step)) entity))
                                (every? #(single? (first %)) (:attrs-v step))))
                         (next steps))
                 (qor/disjoint-scan-ranges?
                   (get-in schema [(:attr init) :db/valueType]) (:range init)))
        [entity]))))

(defn execute-steps
  "Execute all steps of a component's plan to obtain a relation."
  [context db steps]
  (binding [*sip-domains* (or *sip-domains* (ConcurrentHashMap.))]
    (let [steps (into [] (remove #(identical? :identity (-type %))) steps)
          n     (count steps)
          attrs (cols->attrs (:cols (peek steps)))
          key   (entity-scan-key db steps)
          rel   (case n
                  1 (let [tuples (step-execute (first steps) db nil)]
                      (save-intermediates context steps nil tuples)
                      (r/relation! attrs tuples))
                  2 (let [src    (step-execute (first steps) db nil)
                          tuples (step-execute (peek steps) db src)]
                      (save-intermediates context steps (object-array [src]) tuples)
                      (r/relation! attrs tuples))
                  (if (partition-plan? context db steps)
                    (segmented-execution context db attrs steps)
                    (pipelining context db attrs steps n)))]
      (if key (r/with-unique-key rel key) rel))))

(def ^:private ^:const terminal-composition-min-candidates 65536)
(def ^:private ^:const terminal-composition-min-fanout 4.0)
(def ^:private ^:const terminal-composition-full-scan-ratio 4.0)

(defn- tuple-list-size
  ^long [tuples]
  (if (instance? List tuples)
    (.size ^List tuples)
    0))

(defn- terminal-composition-estimated-pairs
  [db input-step merge-step ^List source attr]
  (let [sample-input    (or (:sample input-step) (:result input-step))
        sample-output   (or (:sample merge-step) (:result merge-step))
        observed-input  (tuple-list-size sample-input)
        observed-output (tuple-list-size sample-output)
        input-size      (long (if (pos? observed-input)
                                observed-input
                                (or (:sample-size input-step) 0)))
        output-size     (long (if (pos? observed-output)
                                observed-output
                                (or (:sample-size merge-step) 0)))
        source-size     (.size source)
        sampled-fanout  (when (and (pos? input-size) (pos? output-size))
                           (/ (double output-size) (double input-size)))
        ;; Cached plans retain bounded sample cardinalities. If none are
        ;; available, the analyzed AVE value-frequency ratio is a cheap
        ;; admission estimate; the dense operator still performs exact
        ;; costing after materializing the target side.
        fanout          (or sampled-fanout
                            (double (db/-default-ratio db attr)))]
    (when (pos? source-size)
      (let [fanout    (double fanout)
            estimate (* (double source-size) fanout)]
        (when (and (>= fanout terminal-composition-min-fanout)
                   (>= estimate
                       (double terminal-composition-min-candidates)))
          (long (Math/ceil (min estimate (double Long/MAX_VALUE)))))))))

(defn- terminal-composition-shape
  [db steps ^List source terminal-symbols]
  (when (and *terminal-eav-composition?*
             (= 2 (count steps))
             (= 2 (count terminal-symbols))
             (= 2 (count (distinct terminal-symbols))))
    (let [input-step (first steps)
          merge-step (peek steps)
          attrs-v    (:attrs-v merge-step)]
      (when (and (identical? :merge (-type merge-step))
                 (nil? (:result merge-step))
                 (= 1 (count attrs-v))
                 (= 1 (count (:vars merge-step))))
        (let [[attr opts] (first attrs-v)
              input-attrs (cols->attrs (:cols input-step))
              index       (long (:index merge-step))
              join-var    (some-> (:cols input-step) (nth index)
                                  (#(if (set? %)
                                      (some (fn [x]
                                              (when (symbol? x) x)) %)
                                      %)))
              value-var   (first (:vars merge-step))
              target-attrs {join-var 0, value-var 1}
              source-only (filterv #(and (contains? input-attrs %)
                                         (not (contains? target-attrs %)))
                                   terminal-symbols)
              target-only (filterv #(and (contains? target-attrs %)
                                         (not (contains? input-attrs %)))
                                   terminal-symbols)]
          (when (and join-var
                     (keyword? attr)
                     (not (:skip? opts))
                     (nil? (:fidx opts))
                     (= 1 (count source-only))
                     (= 1 (count target-only))
                     ;; A target value already present in the input is a
                     ;; tuple-dependent equality, even if an unusual plan did
                     ;; not retain an explicit fidx.
                     (not (contains? input-attrs value-var)))
            (when-let [estimated-pairs
                       (terminal-composition-estimated-pairs
                         db input-step merge-step source attr)]
              {:attr            attr
               :estimated-pairs estimated-pairs
               :index           index
               :input-attrs     input-attrs
               :join-var        join-var
               :merge-options   opts
               :target-attrs    target-attrs
               :value-var       value-var})))))))

(defn- distinct-entity-input
  [^List source ^long index]
  (let [seen   (QueryKey$KeyAccumulator.)
        tuples (FastList.)]
    (dotimes [i (.size source)]
      (let [entity (aget ^objects (.get source i) index)]
        (when (.add seen entity)
          (.add tuples (object-array [entity])))))
    tuples))

(defn- composition-target
  [db ^List source {:keys [attr index join-var merge-options target-attrs]}]
  (let [source-size  (.size source)
        target-count (long (db/-count db [nil attr nil]))
        full-scan?   (<= (double target-count)
                         (* terminal-composition-full-scan-ratio
                            (double source-size)))
        [scan-mode distinct-keys tuples]
        (if full-scan?
          [:full-ave nil
           (db/-init-tuples-list
             db attr [[[:closed c/v0] [:closed c/vmax]]]
             (:pred merge-options) true)]
          (let [^List entities (distinct-entity-input source index)]
            [:distinct-bound-eav (.size entities)
             (db/-eav-scan-v-list
               db entities 0 [[attr merge-options]])]))]
    {:relation      (r/relation! target-attrs (or tuples (FastList.)))
     :scan-mode     scan-mode
     :target-count  target-count
     :target-tuples (tuple-list-size tuples)
     :distinct-keys distinct-keys
     :join-var      join-var}))

(defn- terminal-eav-composition
  [db steps ^List source terminal-symbols]
  (when-let [{:keys [input-attrs estimated-pairs] :as shape}
             (terminal-composition-shape db steps source terminal-symbols)]
    (let [{:keys [relation scan-mode target-count target-tuples distinct-keys]}
          (composition-target db source shape)
          composed (j/dense-binary-composition
                     (r/relation! input-attrs source)
                     relation terminal-symbols)]
      (when composed
        (let [stats (::j/dense-composition (meta composed))]
          {:relation composed
           :operator :dense-eav-composition
           :bitmap (:bitmap stats)
           :target-scan scan-mode
           :source-tuples (.size source)
           :target-attribute-tuples target-count
           :target-tuples target-tuples
           :distinct-join-keys distinct-keys
           :estimated-candidate-pairs estimated-pairs
           :candidate-pairs (:candidate-pairs stats)
           :anchor-count (:anchor-count stats)
           :domain-size (:domain-size stats)
           :memory-upper-bound (:memory-upper-bound stats)})))))

(defn execute-steps-into
  "Execute one component directly into `sink`. Return a physical-operator map
   when direct execution was used, or nil when partitioned materialization must
   use `execute-steps` instead. `terminal-symbols` enables safe final-operator
   specializations for sinks that accept already-distinct projected batches."
  ([context db steps sink]
   (execute-steps-into context db steps sink nil))
  ([context db steps ^Collection sink terminal-symbols]
   (binding [*sip-domains* (or *sip-domains* (ConcurrentHashMap.))]
     (let [steps (into [] (remove #(identical? :identity (-type %))) steps)
           n     (count steps)]
       (when (zero? n)
         (raise "Cannot execute an empty query plan" {}))
       (when-not (and (< 2 n) (partition-plan? context db steps))
         (if-let [key (when (and terminal-symbols
                                 (= (count terminal-symbols)
                                    (count (distinct terminal-symbols)))
                                 (satisfies? ITerminalDistinctSink sink))
                        (when-let [key (entity-scan-key db steps)]
                          (when (every? (set terminal-symbols) key) key)))]
           (let [relation (r/project-distinct
                            (execute-steps context db steps) terminal-symbols)]
             ;; Transfer a fresh list: a materialized plan step may retain its
             ;; own tuple container, while the terminal sink clears its list.
             (-add-distinct-batch!
               sink (FastList. ^Collection (:tuples relation)))
             {:operator :unique-projection :key key})
           (case n
             1
             (do
               (step-execute-pipe (first steps) db nil sink)
               (save-intermediates context steps (object-array 0) sink)
               {:operator :pipeline})

             2
             (let [src (or (step-execute (first steps) db nil) (FastList.))]
               (if-some [{:keys [relation] :as composition}
                         (when (and terminal-symbols
                                    (satisfies? ITerminalDistinctSink sink))
                           (terminal-eav-composition
                             db steps src terminal-symbols))]
                 (do
                   (-add-distinct-batch! sink (:tuples relation))
                   (save-intermediates
                     context steps (object-array [src]) sink)
                   (dissoc composition :relation))
                 (do
                   (step-execute-pipe
                     (peek steps) db (p/list-tuple-pipe src) sink)
                   (save-intermediates
                     context steps (object-array [src]) sink)
                   {:operator :pipeline})))

             (let [pipes (run-pipeline-into db steps n sink)]
               (save-intermediates context steps pipes sink)
               {:operator :pipeline}))))))))

(defn count-steps
  "Execute a component plan and count its output without retaining the final
  tuples. This is intended for offline exact-cardinality measurements."
  [db steps]
  (let [steps    (into [] (remove #(identical? :identity (-type %))) steps)
        n        (count steps)
        pipes    (object-array
                   (mapv (fn [i]
                           (if (= i (dec n))
                             (p/counted-tuple-pipe)
                             (p/tuple-pipe)))
                         (range n)))
        bindings (get-thread-bindings)
        workers
        (mapv
          (fn [step ^long i]
            ^Callable
            #(with-bindings bindings
               (try
                 (step-execute-pipe
                   step db
                   (when (pos? i) (aget pipes (dec i)))
                   (aget pipes i))
                 (finally
                   (p/finish (aget pipes i))))))
          steps (range))
        output   (aget pipes (dec n))
        drain    ^Callable
        #(with-bindings bindings
           (loop []
             (when (p/produce output)
               (recur))))]
    (when (zero? n)
      (raise "Cannot count an empty query plan" {}))
    (when (writing? db)
      (raise "Exact plan counting requires a read-only database" {}))
    (doseq [^Future f (.invokeAll ^ExecutorService (get-pipe-thread-pool)
                                  (conj workers drain))]
      (.get f))
    (p/total output)))

(defn step-attrs
  "Return the relation attributes produced by the final step in `steps`."
  [steps]
  (let [steps (vec steps)]
    (when (empty? steps)
      (raise "Cannot inspect an empty query plan" {}))
    (cols->attrs (:cols (peek steps)))))

(defn reduce-step-batches
  "Execute a component plan and reduce bounded batches of its output. The
  reducing function receives the accumulator and a `FastList` of tuples. This
  is intended for offline measurements that must apply post-plan clauses
  without retaining the complete intermediate relation."
  [db steps batch-size rf init]
  (let [steps      (vec steps)
        n          (count steps)
        batch-size (long batch-size)
        pipes      (object-array (repeatedly n p/tuple-pipe))
        bindings   (get-thread-bindings)
        workers
        (mapv
          (fn [step ^long i]
            ^Callable
            #(with-bindings bindings
               (try
                 (step-execute-pipe
                   step db
                   (when (pos? i) (aget pipes (dec i)))
                   (aget pipes i))
                 (finally
                   (p/finish (aget pipes i))))))
          steps (range))
        output     (aget pipes (dec n))
        drain      ^Callable
        #(with-bindings bindings
           (loop [acc   init
                  batch (FastList. (int batch-size))]
             (if-some [tuple (p/produce output)]
               (do
                 (.add batch tuple)
                 (if (>= (.size batch) batch-size)
                   (recur (rf acc batch) (FastList. (int batch-size)))
                   (recur acc batch)))
               (if (pos? (.size batch)) (rf acc batch) acc))))]
    (when (zero? n)
      (raise "Cannot reduce an empty query plan" {}))
    (when-not (pos? batch-size)
      (raise "Plan reduction batch size must be positive"
               {:batch-size batch-size}))
    (when (writing? db)
      (raise "Exact plan reduction requires a read-only database" {}))
    (let [^java.util.List futures
          (.invokeAll ^ExecutorService (get-pipe-thread-pool)
                      (conj workers drain))]
      (doseq [^Future f (butlast futures)]
        (.get f))
      (.get ^Future (.get futures (unchecked-dec-int (.size futures)))))))
