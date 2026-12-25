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
  (:refer-clojure :exclude [assoc])
  (:require
   [clojure.set :as set]
   [datalevin.constants :as c]
   [datalevin.db :as db]
   [datalevin.inline :as inl :refer [assoc]]
   [datalevin.join :as j]
   [datalevin.pipe :as p]
   [datalevin.query.access :as qaccess]
   [datalevin.query.optimizer.count :as count-optimizer]
   [datalevin.query.optimizer.range :as qor]
   [datalevin.query.optimizer.tuple-pipeline :as tuple-opt]
   [datalevin.query.plan.columns :as cols]
   [datalevin.query.plan.count :as plan-count]
   [datalevin.query.plan.hash-join :as hash-join]
   [datalevin.query.plan.index-ir :as index]
   [datalevin.query.plan.partition :as partition]
   [datalevin.query.plan.pipeline :as pipeline]
   [datalevin.query.plan.scan :as scan]
   [datalevin.query.plan.semi-join :as semi-join]
   [datalevin.query.plan.terminal :as terminal]
   [datalevin.query.plan.tuples :as tuples]
   [datalevin.query.resolve :as qresolve]
   [datalevin.query.resolve.witness :as witness]
   [datalevin.query.shape :as shape]
   [datalevin.query-util :as qu]
   [datalevin.relation :as r]
   [datalevin.timeout :as timeout]
   [datalevin.util :refer [raise]])
  (:import
   [java.util Collection List]
   [java.util.concurrent ConcurrentHashMap]
   [datalevin.db DB]
   [datalevin.storage Store]
   [datalevin.utl MinimumTuples]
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
    "Execute with explicit admission/decoding callbacks; never sample or
  cache."))

(defprotocol ITerminalDistinctSink
  (-bind-projection! [sink slots]
    "Bind physical output positions before the first row arrives.")
  (-add-distinct-batch! [sink tuples]
    "Add a batch already distinct in the terminal projection."))

(declare execute-steps)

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

(defn index-program
  "Describe a complete tuple program for a single planned stage."
  [steps]
  (tuples/describe steps -type))

(defn make-context
  [parsed-q run?]
  (Context. parsed-q [] {} {} [] nil nil nil nil (volatile! {}) run? nil))

(defn plan?
  [x]
  (instance? Plan x))


(defn cols->attrs
  [cols]
  (cols/cols->attrs cols))

(defn find-index
  "Return the first column matching an attribute or variable, including
  aliases."
  [a-or-v cols]
  (cols/find-index a-or-v cols))

(defrecord AccessStep
    [expr path demand bounds work in out cols input-cols access-cols
     access-source strata seen-or-joins result sample]

  IStep
  (-type [_] :access)

  (-execute [_ db source]
    (let [db (or access-source db)]
      (or result
          (scan/read-step-access
            path demand bounds work db input-cols access-cols cols source
            *access-batch-observer*))))

  (-execute-pipe [_ db source sink]
    (let [db (or access-source db)]
      (p/add-batch
        sink
        (or result
            (scan/read-step-access
              path demand bounds work db input-cols access-cols cols source
              *access-batch-observer*)))))

  (-sample [_ db _source]
    (or sample
        (:tuples
         (scan/read-access-prefix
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
      (scan/read-access-prefix
        (:path step) (:demand step) (:bounds step)
        (assoc (:work step)
               :sample-size (or (get-in step [:work :sample-size])
                                (get-in step [:work :batch-size])))
        (or (:access-source step) db))))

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

  (-execute [this db _]
    (scan/init-execute db this nil false (index/initial this)))

  (-execute-pipe [this db _ sink]
    (scan/init-execute db this sink (and *explain*
                                         *intermediate-counts?*)
                       (index/initial this)))

  (-sample [this db _]
    (if know-e?
      (-execute this db nil)
      (scan/init-sample db attr pred val range vars mcount)))

  (-explain [this _]
    (str "Initialize " vars " " (cond
                                  know-e? "by a known entity id."
                                  (:value-scan-keys this)
                                  (str "by filtering distinct values of " attr
                                       " before reading postings.")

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
    (let [[attr options] (first attrs-v)
          out            (FastList.)]
      (db/-lookup-tuples-controlled
        db out attr entities (not (:skip? options)) policy)
      out))

  IStep
  (-type [_] :merge)

  (-execute [this db source]
    (scan/merge-execute db source nil this (index/merge-lookup this)))

  (-execute-pipe [this db source sink]
    (scan/merge-execute db source sink this (index/merge-lookup this)))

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
    (when-not (and (= :val-eq type)
                   (= 0 index)
                   (nil? fidx))
      ((:unsupported! policy)))
    ((:check! policy))
    (let [out (FastList.)]
      (db/-value-tuples-controlled db out attr values policy)
      out))

  IStep
  (-type [_] :link)

  (-execute [this db src]
    (scan/link-execute db src nil this (index/value-lookup this)))

  (-execute-pipe [this db src sink]
    (scan/link-execute db src sink this (index/value-lookup this)))

  (-explain [this _]
    (str (when-let [guard (:posting-guard this)]
           (str "Check for postings of " guard
                (when-let [i (:posting-guard-index this)]
                  (str " at column " i))
                " before expansion. "))
         "Obtain " var " by "
         (if (identical? type :_ref) "reverse reference" "equal values")
         " of " attr ".")))

(defrecord ProjectDistinctStep [in out in-cols cols variables]
  IStep
  (-type [_] :project-distinct)
  (-execute [_ _ input]
    (tuples/distinct-rows (cols->attrs in-cols) variables input nil))
  (-execute-pipe [_ _ source sink]
    (tuples/distinct-rows (cols->attrs in-cols) variables source sink))
  (-explain [_ _] (str "Project distinct " variables
                       " before indexed lookup.")))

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


(defn reusable-sip-bitmap
  [step]
  (hash-join/reusable-sip-bitmap step *sip-domains* *explain*))

(defn projected-init-key
  "Return the value variable of a native [entity value] scan with no residual
  predicate."
  [init]
  (when (and (instance? InitStep init)
             (not (:know-e? init))
             (nil? (:val init))
             (nil? (:pred init))
             (nil? (:result init))
             (pos? (long (or (:mcount init) 0))))
    (let [[entity key :as vars] (:vars init)]
      (when (and (= 2 (count vars))
                 (symbol? entity)
                 (symbol? key)
                 (not= entity key)
                 (= (:cols init) [entity #{(:attr init) key}]))
        key))))

(defn probe-init-key
  "Return the bound value variable of a full [entity value] initialization."
  [init]
  (when-not (:range init) (projected-init-key init)))

(defn- full-merge? [init step]
  (and (instance? MergeScanStep step)
       (= 0 (:index step))
       (nil? (:result step))
       (seq (:attrs-v step))
       (= (count (:attrs-v step)) (count (:vars step)))
       (every? (fn [[_ {:keys [skip? pred fidx]}]]
                 (not (or skip? pred fidx)))
               (:attrs-v step))
       (= (:cols step)
          (into (:cols init)
                (map (fn [[attr _] v] #{attr v})
                     (:attrs-v step) (:vars step))))))

(defn column-hash-target
  "An ordinary hash join can borrow an unfiltered scalar scan. A merge
  sorts by entity. A lone AVE scan needs a unique build key to make its
  different input order unobservable."
  [database in-cols steps]
  (when (and (<= 1 (count steps) 2)
             (instance? DB database)
             (instance? Store (.-store ^DB database)))
    (let [store ^Store (.-store ^DB database)
          pool  (.-column-pool store)
          init  (first steps)
          step  (second steps)]
      (when (and (seq (:entries @pool))
                 (probe-init-key init)
                 (or (nil? step) (full-merge? init step))
                 (not (db/pending-tx-cache? database))
                 (not (db/writing? database)))
        (let [left   (cols->attrs in-cols)
              right  (cols->attrs (:cols (or step init)))
              attrs  (into [(:attr init)] (map first (:attrs-v step)))
              [key & others] (filter left (keys right))]
          (when (and key
                     (empty? others)
                     (or step (zero? (long (right key))))
                     (= (count left) (count in-cols))
                     (= (count right) (inc (count attrs)))
                     (every? symbol? (keys right))
                     (every? keyword? attrs)
                     (apply distinct? attrs))
            {:database database :store store :attrs attrs :width (count left)
             :left-key (left key) :right-key (right key)
             :explain *explain*}))))))

(defn hash-join-execute
  [db in-cols tgt-steps ^List tuples]
  (hash-join/hash-join-execute db in-cols tgt-steps tuples execute-steps
                               (column-hash-target db in-cols tgt-steps)))

(defn hash-join-execute-into
  ([db in-cols tgt-steps tuples sink]
   (hash-join/hash-join-execute-into
     db in-cols tgt-steps tuples sink execute-steps
     (column-hash-target db in-cols tgt-steps)))
  ([in-cols tgt-rel tuples sink]
   (hash-join/hash-join-execute-into in-cols tgt-rel tuples sink)))

(defn normal-hash-join-execute-pipe
  [db in-cols tgt-steps src sink]
  (hash-join/normal-hash-join-execute-pipe
    db in-cols tgt-steps src sink execute-steps
    (column-hash-target db in-cols tgt-steps)))

(defn- multi-key-probe-index [in-cols target-cols key]
  (let [input-vars (cols->attrs in-cols)]
    (when-let [index (get input-vars key)]
      (loop [cols        (seq target-cols)
             first-match nil]
        (when cols
          (let [match (get input-vars (cols/column-var (first cols)))]
            (if (and match
                     first-match
                     (not= match first-match))
              index
              (recur (next cols) (or first-match match)))))))))

(defn- indexed-probe-attr? [database attr]
  (let [props (get (db/-schema database) attr)]
    (and (not (:db/noindex props))
         (#{:db.type/long :db.type/ref}
           (:db/valueType props)))))

(defn batched-hash-target
  "Choose an indexed initialization for an already selected hash join."
  [database {:keys [in-cols tgt-steps tgt-size posting-target]}]
  (when (and c/hash-join-batched-probes?
             (instance? DB database)
             (instance? Store (.-store ^DB database))
             (not (db/pending-tx-cache? database)))
    (if posting-target
      posting-target
      (when (and (>= (long tgt-size) (long c/hash-join-min-input-size))
                 (< 1 (count in-cols)))
        (let [init (first tgt-steps)]
          (when-let [key (probe-init-key init)]
            (let [attr        (:attr init)
                  target-cols (:cols (peek tgt-steps))]
              (when (and (< 1 (count target-cols))
                         (every? #(and (instance? MergeScanStep %)
                                       (nil? (:result %)))
                                 (next tgt-steps))
                         (indexed-probe-attr? database attr))
                (when-some [index (multi-key-probe-index in-cols target-cols
                                                         key)]
                  {:attr attr :index index
                   :initial-rows (:mcount init)})))))))))

(defn batched-hash-join-execute-into
  "Restrict only the target initialization, then run the original projection
  and hash join with every shared key and its original multiplicity."
  ([db step target input sink]
   (batched-hash-join-execute-into db step target input nil sink))
  ([db {:keys [in-cols tgt-steps]} target input src sink]
   (hash-join/batched-hash-join-execute-into
     db in-cols tgt-steps target input src sink step-execute execute-steps
     *explain*)))

(defn sip-execute-pipe
  "Execute hash join with SIP (Sideways Information Passing) optimization.
   Called when SIP is determined to be beneficial."
  [db link link-e in-cols tgt-steps ^FastList input sink]
  (hash-join/sip-execute-pipe
    db link link-e in-cols tgt-steps input sink -type execute-steps
    (column-hash-target db in-cols tgt-steps)))

(defn sip-hash-join-execute
  "Execute hash join with SIP optimization (for -execute path)"
  [db link link-e in-cols tgt-steps input]
  (hash-join/sip-hash-join-execute
    db link link-e in-cols tgt-steps input -type execute-steps
    (column-hash-target db in-cols tgt-steps)))

(defn reusable-sip-hash-join-execute
  "Execute a hash join using a domain captured before input expansion."
  [db target-attr in-cols tgt-steps input bitmap]
  (hash-join/reusable-sip-hash-join-execute
    db target-attr in-cols tgt-steps input bitmap -type execute-steps
    (column-hash-target db in-cols tgt-steps)))

(defn reusable-sip-hash-join-execute-pipe
  "Push a captured domain into the target scan before draining expanded input."
  [db target-attr in-cols tgt-steps src sink bitmap]
  (hash-join/reusable-sip-hash-join-execute-pipe
    db target-attr in-cols tgt-steps src sink bitmap -type execute-steps
    (column-hash-target db in-cols tgt-steps)))

(defn index-semi-join-execute-into
  [db key-indices join-steps tuples sink]
  (semi-join/index-semi-join-execute-into
    db key-indices join-steps tuples sink -type step-execute step-execute-pipe))

(defn index-semi-join-execute
  [db key-indices join-steps tuples]
  (semi-join/index-semi-join-execute
    db key-indices join-steps tuples -type step-execute step-execute-pipe))

(defrecord HashJoinStep [link link-e in out in-cols cols strata seen-or-joins
                         tgt-steps in-size tgt-size]

  IStep
  (-type [_] :hash-join)

  (-execute [this db src]
    (if-let [bitmap (reusable-sip-bitmap this)]
      (reusable-sip-hash-join-execute
        db (:sip-target-attr this) in-cols tgt-steps src bitmap)
      (if (hash-join/late-sip? link (long in-size) (long tgt-size))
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
      (if (hash-join/late-sip? link (long in-size) (long tgt-size))
        (let [input (p/materialize src)]
          (when (pos? (.size input))
            (sip-execute-pipe db link link-e in-cols tgt-steps input sink)))
        (if-let [target (batched-hash-target db this)]
          (batched-hash-join-execute-into db this target (FastList.) src sink)
          (normal-hash-join-execute-pipe db in-cols tgt-steps src sink)))))

  (-explain [this _]
    (str "Hash join to " (:tgt link) " by " (case (:type link)
                                              :_ref   "reverse reference"
                                              :val-eq "equal values"
                                              "link")
         (cond
           (:sip-domain-id this) " with reusable-domain SIP"
           (:sip-lookup (first tgt-steps)) " with SIP (costed reverse postings)"
           (:posting-target this) (str " with costed postings on "
                                       (:attr (:posting-target this)))
           (hash-join/late-sip? link (long in-size) (long tgt-size)) " with SIP"
           :else nil)
         ".")))

(defrecord SemiJoinStep [in out in-cols cols strata seen-or-joins join-steps]

  IStep
  (-type [_] :semi-join)

  (-execute [this db src]
    (if-let [target (:scan-key-index this)]
      (semi-join/scan-semi-join-execute-into
        db join-steps (first (:key-indices this)) target
        (when src (p/list-tuple-pipe src)) (FastList.) step-execute-pipe
        (:column-refs this) *explain*)
      (index-semi-join-execute db (or (:key-indices this)
                                      (range (count in-cols)))
                              join-steps src)))

  (-execute-pipe [this db src sink]
    (if-let [target (:scan-key-index this)]
      (semi-join/scan-semi-join-execute-into
        db join-steps (first (:key-indices this)) target
        src sink step-execute-pipe (:column-refs this) *explain*)
      (index-semi-join-execute-into
        db (or (:key-indices this) (range (count in-cols)))
        join-steps (p/materialize src) sink)))

  (-explain [this _]
    (if (:scan-key-index this)
      "Semi-join by filtered scan and hash membership."
      "Semi-join by indexed link scan.")))

(defrecord OrJoinStep [clause bound-var bound-idx free-vars tgt tgt-attr
                       sources rules in out cols strata seen-or-joins]

  IStep
  (-type [_] :or-join)

  (-execute [this db tuples]
    (if-let [capture (hash-join/reusable-domain-capture *sip-domains*
                                                        (:sip-domain-id this))]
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
          capture (hash-join/reusable-domain-capture *sip-domains*
                                                     (:sip-domain-id this))]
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
    (let [[[f & args]] clause]
      (tuples/filter-rows (cols->attrs cols) f args tuples nil)))
  (-execute-pipe [_ _ src sink]
    (let [[[f & args]] clause]
      (tuples/filter-rows (cols->attrs cols) f args src sink)))
  (-explain [_ _] (str "Filter by " (first clause) ".")))

(defrecord ReferenceMembershipStep [steps access in out cols strata
                                    seen-or-joins]
  IStep
  (-type [_] :reference-membership)
  (-execute [_ db source]
    (if (and source
             (pos? (.size ^List source)))
      (let [[[f & args]] (:clause (second steps))]
        (or (scan/reference-membership
              db source access
              #(qresolve/-call-fn {} (r/relation! (cols->attrs cols) nil) f
                                  args))
            (reduce (fn [tuples step] (step-execute step db tuples)) source
                    steps)))
      (FastList.)))
  (-execute-pipe [this db source sink]
    (let [input (FastList.)]
      (when source (p/drain-to source input))
      (p/add-batch sink (-execute this db input))))
  (-explain [_ _] "Filter projected references by indexed value membership."))

(defrecord NotJoinStep [clause vars sources rules in out cols strata
                        seen-or-joins]

  IStep
  (-type [_] :not-join)

  (-execute [_ _ tuples]
    (if (and tuples
             (pos? (.size ^List tuples)))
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

(defn ^:no-doc shutdown-pipe-thread-pool!
  []
  (pipeline/shutdown-pipe-thread-pool!))

(def ^:no-doc get-pipe-thread-pool pipeline/get-pipe-thread-pool)
(def ^:no-doc partition-participant-capacity
  partition/partition-participant-capacity)
(def ^:no-doc partition-participant-count
  partition/partition-participant-count)

(defrecord ^:private BoundTupleStep [inst params tail out attrs-v result]
  IStep
  (-type [_] (-type params))
  (-execute [_ db source]
    (tuples/execute inst params tail db source nil false step-execute-pipe))
  (-execute-pipe [_ db source sink]
    (tuples/execute inst params tail db source sink
                    (and *explain* *intermediate-counts?*) step-execute-pipe)))

(defn- bind-instruction
  ([inst step] (bind-instruction inst step nil))
  ([inst step tail]
   (let [step (if-let [slots (:retained inst)]
                (assoc step :in-cols (mapv (:in-cols step) slots))
                step)]
     (if (and (nil? tail)
              (#{:hash-join :semi-join} (:op inst)))
       step
       (->BoundTupleStep inst step tail
                         (:out (if tail (second (peek tail)) step))
                         (:attrs-v step) (:result step))))))

(defn- prepare-pipeline [db steps sink target]
  (let [trace    (when *explain* (volatile! []))
        options  {:database db :trace trace :bind bind-instruction
                  :explain *explain*
                  :fuse? (not (and *explain* *intermediate-counts?*))
                  :bind-sink!
                  (when (and target
                             (inl/implements-protocol? ITerminalDistinctSink
                                                       target))
                    #(-bind-projection! target %))}
        schedule (tuples/prepare steps -type sink options)]
    (if (and trace (seq @trace))
      (with-meta schedule {::programs @trace})
      schedule)))

(defn- report-pipelines! [steps]
  (when *explain*
    (when-let [programs (::programs (meta steps))]
      (locking *explain*
        (vswap! *explain* update :tuple-pipelines (fnil into []) programs)))))

(defn- save-intermediates
  [context steps sinks tuples]
  (report-pipelines! steps)
  (pipeline/save-intermediates
    (when (and *explain*
               *intermediate-counts?*) (:intermediates context))
    steps sinks tuples))

(defn- run-pipeline-into
  [db steps n sink]
  (pipeline/execute-into
    db steps n sink (and *explain*
                         *intermediate-counts?*) step-execute-pipe))

(defn- executable-steps
  [steps]
  (into [] (remove #(identical? :identity (-type %))) steps))

(defn- local-minimum-finisher
  [db variables attrs step]
  (when (and (seq variables)
             (every? #(contains? attrs %) variables))
    (let [indices (int-array (map attrs variables))]
      (fn [tuples counts]
        (let [sink (MinimumTuples. indices)]
          (step-execute-pipe step db (p/list-tuple-pipe tuples) sink)
          {:tuples (.rows sink) :counts (conj counts (.inputCount sink))})))))

(defn- segmented-execution
  [context db attrs steps first-segment sink]
  (let [{:keys [tuples counts]}
        (partition/execute
          db steps -type step-execute
          (fn [span source]
            (pipeline/execute-span
              db span source (and *explain*
                                  *intermediate-counts?*)
              step-execute step-execute-pipe))
          *explain* first-segment
          (when-not sink
            (local-minimum-finisher db (:local-minimum-vars context) attrs
                                    (peek steps)))
          (when sink
            {:sink sink
             :finish-span #(pipeline/finish-span db %1 %2 sink
                                                 step-execute-pipe)}))]
    (report-pipelines! steps)
    (pipeline/save-intermediate-counts
      (when (and *explain*
                 *intermediate-counts?*) (:intermediates context))
      steps counts)
    (if sink {:operator :pipeline} (r/relation! attrs tuples))))

(defn- pipelining
  [context db attrs steps n]
  (let [tuples (FastList. (int c/init-exec-size-threshold))
        pipes  (run-pipeline-into db steps n tuples)]
    (p/remove-end-scan tuples)
    (save-intermediates context steps pipes tuples)
    (r/relation! attrs tuples)))

(defn- entity-scan-key
  "Prove one row per entity through cardinality-one lookups on that
  entity and filters that can only remove rows."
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
                 (shape/binding-var? entity)
                 (= entity (first (:cols init)))
                 (some? entity-idx)
                 (single? (:attr init))
                 (every? (fn [step]
                           (and (= entity-idx
                                   (get (cols->attrs (:cols step)) entity))
                                (or (instance? NotJoinStep step)
                                    (instance? SemiJoinStep step)
                                    (and (instance? MergeScanStep step)
                                         (= entity-idx (:index step))
                                         (every? #(single? (first %))
                                                 (:attrs-v step))))))
                         (next steps))
                 (qor/disjoint-scan-ranges?
                   (get-in schema [(:attr init) :db/valueType]) (:range init)))
        [entity]))))

(defn execute-steps
  "Execute all steps of a component's plan to obtain a relation."
  [context db steps]
  (binding [*sip-domains* (or *sip-domains* (ConcurrentHashMap.))]
    (let [steps (executable-steps steps)
          attrs (cols->attrs (:cols (peek steps)))
          key   (entity-scan-key db steps)
          pipe? (< 2 (count steps))
          batch? (and pipe?
                      key
                      (<= 1 (long (or (:mcount (first steps)) 0))
                          (* 2 (long c/query-pipe-batch-size))))
          steps (prepare-pipeline db steps {:op :tuples} nil)
          segment
          (when pipe? (partition/first-plan-segment context db steps -type))
          n     (count steps)
          rel   (cond
                  segment
                  (segmented-execution context db attrs steps segment nil)
                  (= 1 n)
                  (let [tuples (step-execute (first steps) db nil)]
                    (save-intermediates context steps nil tuples)
                    (r/relation! attrs tuples))
                  batch?
                  ;; A non-expanding chain fits in a few batches. Avoid
                  ;; worker handoffs and repeated per-batch sorts.
                  (let [counts (when (and *explain* *intermediate-counts?*)
                                 (:intermediates context))
                        run    (fn [rows step]
                                 (let [out (step-execute step db rows)]
                                   (when counts
                                     (vswap! counts assoc (:out step)
                                             {:tuples-count (count out)}))
                                   out))]
                    (report-pipelines! steps)
                    (r/relation! attrs (reduce run nil steps)))
                  pipe? (pipelining context db attrs steps n)
                  :else
                  (let [src    (step-execute (first steps) db nil)
                        tuples (step-execute (peek steps) db src)]
                    (save-intermediates context steps (object-array [src])
                                        tuples)
                    (r/relation! attrs tuples)))]
      (if key (r/with-unique-key rel key) rel))))

(defn execute-steps-into
  "Execute one component directly into `sink`. Return a physical-operator map
   when direct execution was used, or nil when partitioned materialization must
   use `execute-steps` instead. `terminal-symbols` enables safe final-operator
   specializations for sinks that accept already-distinct projected batches."
  ([context db steps sink]
   (execute-steps-into context db steps sink nil))
  ([context db steps sink terminal-symbols]
   (execute-steps-into context db steps sink terminal-symbols {:op :tuples}))
  ([context db steps ^Collection sink terminal-symbols sink-ir]
   (binding [*sip-domains* (or *sip-domains* (ConcurrentHashMap.))]
     (let [steps   (executable-steps steps)
           n       (count steps)
           segment (when (< 2 n)
                     (partition/first-plan-segment context db steps -type))]
       (when (zero? n)
         (raise "Cannot execute an empty query plan" {}))
       (when (or (nil? segment)
                 (and tuples/*enabled?*
                      tuple-opt/*enabled?*
                      (= :project-distinct (:op sink-ir))
                      (not (and *explain* *intermediate-counts?*))
                      (inl/implements-protocol? ITerminalDistinctSink sink)))
         (if-let [key (when (and (nil? segment)
                                 terminal-symbols
                                 (= (count terminal-symbols)
                                    (count (distinct terminal-symbols)))
                                 (inl/implements-protocol? ITerminalDistinctSink
                                                           sink))
                        (when-let [key (entity-scan-key db steps)]
                          (when (every? (set terminal-symbols) key) key)))]
           (let [relation (r/project-distinct
                            (execute-steps context db steps) terminal-symbols)]
             ;; Transfer a fresh list: a materialized plan step may retain its
             ;; own tuple container, while the terminal sink clears its list.
             (-add-distinct-batch!
               sink (FastList. ^Collection (:tuples relation)))
             {:operator :unique-projection :key key})
           (let [raw     steps
                 steps   (prepare-pipeline db raw sink-ir sink)
                 segment (when segment
                           (partition/first-plan-segment
                             context db steps -type))
                 n       (count steps)]
             (cond
               segment
               (segmented-execution context db nil steps segment sink)

               (= 1 n)
               (do
                 (step-execute-pipe (first steps) db nil sink)
                 (save-intermediates context steps (object-array 0) sink)
                 {:operator :pipeline})

               ;; Keep streaming when fusion leaves two scheduled producers.
               (and (= 2 n)
                    (<= (count raw) n))
               (let [src (or (step-execute (first steps) db nil) (FastList.))]
                 (if-some [{:keys [relation] :as composition}
                           (when (and terminal-symbols
                                      (inl/implements-protocol?
                                        ITerminalDistinctSink sink)
                                      *terminal-eav-composition?*)
                             (terminal/eav-composition
                               db raw src terminal-symbols -type))]
                   (do
                     (-add-distinct-batch! sink (:tuples relation))
                     (save-intermediates
                       context raw (object-array [src]) sink)
                     (dissoc composition :relation))
                   (do
                     (step-execute-pipe
                       (peek steps) db (p/list-tuple-pipe src) sink)
                     (save-intermediates
                       context steps (object-array [src]) sink)
                     {:operator :pipeline})))

               :else
               (let [pipes (run-pipeline-into db steps n sink)]
                 (save-intermediates context steps pipes sink)
                 {:operator :pipeline})))))))))

(defn- ordinary-count [db steps]
  (if-let [{:keys [prefix] :as posting-plan}
           (terminal/posting-count-plan db steps -type)]
    (pipeline/reduce-step-batches
      db prefix c/query-pipe-batch-size
      (fn [total rows]
        (terminal/count-posting-batch db posting-plan total rows))
      0 step-execute-pipe)
    (let [n (count steps)]
      (if (and (< 1 n)
               (instance? HashJoinStep (peek steps))
               (not (db/writing? db)))
        (let [total (volatile! 0)]
          (pipeline/execute-into
            db steps n (hash-join/->HashJoinCountSink total) false
            step-execute-pipe)
          @total)
        (pipeline/count-steps db steps step-execute-pipe)))))

(defn count-suffix
  "Decline a stale hash build before consuming the first prefix batch."
  [db {:keys [hash-steps] :as choice}]
  (if hash-steps
    (db/with-read-view
      db
      #(if (count-optimizer/current-hash-target? db choice)
         (plan-count/execute db choice execute-steps step-execute-pipe)
         (ordinary-count db hash-steps)))
    (plan-count/execute db choice execute-steps step-execute-pipe)))

(defn count-steps
  "Execute a component plan and count its output without retaining the final
  tuples. This is intended for offline exact-cardinality measurements."
  ([db steps] (count-steps db steps nil))
  ([db steps estimates]
   (let [steps (executable-steps steps)]
     (if (and estimates
              (not (db/writing? db)))
       (db/with-read-view
         db
         #(if-let [choice (count-optimizer/choose-plan
                            db steps estimates -type)]
            (plan-count/execute db choice execute-steps step-execute-pipe)
            (ordinary-count db steps)))
       (ordinary-count db steps)))))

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
  (pipeline/reduce-step-batches db steps batch-size rf init step-execute-pipe))
