(ns datalevin.tx-execute-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.datom :as datom]
   [datalevin.db.tx.common :as common]
   [datalevin.db.tx.compile :as compile]
   [datalevin.db.tx.plan :as plan]
   [datalevin.db.tx.execute :as execute]
   [datalevin.db.tx.dynamic :as dynamic]
   [datalevin.db.tx.prepare :as txprep]
   [datalevin.db.tx.bind :as binder]
   [datalevin.interface :as i]
   [datalevin.prepare :as prepare]))

(deftest
  instant-index-ordering-matches-storage-without-changing-query-comparison
  (let [date           (java.util.Date. 1000)
        timestamp      (doto (java.sql.Timestamp. 1000) (.setNanos 123456))
        timestamp-zero (java.sql.Timestamp. 1000)]
    (doseq [[left right] [[date timestamp] [timestamp date]
                         [timestamp timestamp-zero] [timestamp-zero timestamp]]]
      (is (zero? (long (datom/compare-index-values left right)))))
    (is (neg? (long (datom/compare-index-values timestamp
                                                (java.util.Date. 1001)))))
    (is (pos? (long (datom/compare-with-type timestamp timestamp-zero))))))

(deftest pending-unique-keys-use-the-same-instant-and-decimal-equivalence
  (doseq [[value lookup] [[(java.sql.Timestamp. 1000) (java.util.Date. 1000)]
                         [1.00M 1.0M]
                         [[(doto (java.sql.Timestamp. 1000) (.setNanos 123456))
                           "a"]
                          [(java.util.Date. 1000) "a"]]
                         [[1.00M "a"] [1.0M "a"]]]]
    (let
      [pending
       (org.eclipse.collections.impl.map.mutable.primitive.LongObjectHashMap.)

       unique   (java.util.HashMap.)
       context  (reify
                  common/ScalarPendingIndex
                  (pending-scalar-index [_] pending)
                  (pending-unique-index [_] unique)
                  (retain-pending-index? [_] false)
                  (prepare-pending-index! [_ _])
                  (materialize-scalar-pending! [_ _])
                  (discard-scalar-pending! [_]))
       database {:store
                 (reify
                   i/IStore
                   (av-first-e [_ _ _]
                     (throw
                       (AssertionError.
                         "Missed pending owner"))))}
       addition (datom/datom 1 :unique value 7)]
      (is (zero? (long (datom/compare-index-values value lookup))))
      (is (zero? (long (datom/compare-index-values lookup value))))
      (binding [common/*batch-prepare* context]
        (common/stage-batch-datom!
          database
          addition
          {:db/unique :db.unique/identity})
        (is
          (identical?
            addition
            (.get unique (plan/unique-av-key [:unique lookup]))))
        (is (= 1 (common/av-first-e database :unique lookup)))
        (is (= 1 (common/av-first-e database :unique lookup nil)))
        (common/stage-batch-datom!
          database
          (datom/datom 1 :unique lookup 7 false)
          {:db/unique :db.unique/identity})
        (is (nil? (common/av-first-e database :unique value)))))))

(deftest blind-owner-scan-reuses-the-pending-view
  (let [pending
        (org.eclipse.collections.impl.map.mutable.primitive.LongObjectHashMap.)
        unique   (java.util.HashMap.)
        reads    (java.util.concurrent.atomic.AtomicInteger.)
        preparation
        (reify common/ScalarPendingIndex
          (pending-scalar-index [_] (.incrementAndGet reads)
                                pending)
          (pending-unique-index [_] unique))
        database {:store (reify i/IStore
                           (av-first-e [_ _ _]
                             (throw (AssertionError. "Missed pending owner"))))}
        props    {:db/unique :db.unique/identity}]
    (common/stage-batch-datom! database (datom/datom 1 :unique "gone" 7 false)
                              props preparation)
    (common/stage-batch-datom! database (datom/datom 2 :unique "kept" 7)
                              props preparation)
    (binding [common/*batch-prepare* preparation]
      (.set reads 0)
      (is (some? (execute/first-blind-owner
                   database [[:unique "gone"] [:unique "kept"]])))
      (is (= 1 (.get reads))))))

(deftest scalar-region-reads-the-pending-view-once
  (let [pending
        (org.eclipse.collections.impl.map.mutable.primitive.LongObjectHashMap.)
        reads    (java.util.concurrent.atomic.AtomicInteger.)
        preparation
        (reify common/ScalarPendingIndex
          (pending-scalar-index [_] (.incrementAndGet reads) pending))
        database {:store (reify i/IStore
                           (ea-first-datom [_ _ _]
                             (throw (AssertionError. "Missed pending value"))))}
        entries  [[1 :value 11] [2 :value 21]]]
    (.put pending 1 (doto (java.util.HashMap.)
                      (.put :value (datom/datom 1 :value 10 7))))
    (.put pending 2 (doto (java.util.HashMap.)
                      (.put :value (datom/datom 2 :value 20 7 false))))
    (binding [common/*batch-prepare* preparation]
      (doseq [specialize? [false true]]
        (.set reads 0)
        (let [datoms (execute/execute-scalar-region database entries nil 8
                                                    specialize?)]
          (is (= 1 (.get reads)))
          (is (= [[1 10 false] [1 11 true] [2 21 true]]
                 (mapv (juxt :e :v datom/datom-added) datoms))))))))

(deftest compiled-scalar-transitions-preserve-value-and-stamp-semantics
  (let [stored {:bytes (byte-array [1 2]) :count (int 9) :zero -0.0
                :flag false :name "old" :text (String. "same")}
        db     {:store (reify i/IStore (ea-first-v [_ _ a] (stored a)))}
        rows   [[1 :bytes (byte-array [1 2])] [1 :count 9] [1 :zero 0.0]
                [1 :flag true] [1 :text "same"] [1 :name "new"] [1 :new false]]
        values (juxt :a :v :tx datom/datom-added meta)]
    (doseq [specialize? [true false]]
      (let [entries (if specialize? rows
                      (assoc rows 5 [1 :name "new" 19 {:source :test}]))
            tx      (if specialize? 12 19)
            data    (execute/execute-scalar-region db entries nil 12
                                                   specialize?)]
        (is (= [[:flag false 12 false nil] [:flag true 12 true nil]
                [:name "old" tx false nil]
                [:name "new" tx true (when-not specialize? {:source :test})]
                [:new false 12 true nil]]
               (mapv values data)))))))

(deftest generic-instant-index-values-preserve-nanoseconds-and-full-range
  (let [a    (java.time.Instant/ofEpochSecond 1 1)
        b    (java.time.Instant/ofEpochSecond 1 2)
        date (java.util.Date. 1000)]
    (doseq [wrap [identity vector]]
      (is (neg? (long (datom/compare-index-values (wrap a) (wrap b)))))
      (is (neg? (long (datom/compare-index-values
                        (wrap java.time.Instant/MIN)
                        (wrap java.time.Instant/MAX)))))
      (is
        (not (zero? (long (datom/compare-index-values (wrap a) (wrap date))))))
      (is (not= (plan/unique-av-key [:value (wrap a)])
                (plan/unique-av-key [:value (wrap b)])))
      (is (not= (plan/unique-av-key [:value (wrap a)])
                (plan/unique-av-key [:value (wrap date)]))))))

(deftest tuple-index-keys-share-recursive-instant-and-decimal-equivalence
  (let [date      (java.util.Date. 1000)
        timestamp (doto (java.sql.Timestamp. 1000) (.setNanos 123456))
        left      [timestamp [1.00M timestamp] "a"]
        right     (list date (list 1.0M date) "a")
        left-key  (plan/unique-av-key [:pair left])
        right-key (plan/unique-av-key [:pair right])]
    (is (= left-key right-key))
    (is (= (.hashCode ^Object left-key) (.hashCode ^Object right-key)))
    (is (= (hash left-key) (hash right-key)))
    (is (zero? (long (datom/compare-index-values left right))))
    (is (zero? (long (datom/compare-index-values right left))))
    (is (identical? timestamp (first left)))
    (is (= 2 (.scale ^java.math.BigDecimal (first (second left)))))
    ;; Millisecond precision must preserve instant versus numeric type identity.
    (is (not= (plan/unique-av-key [:pair [date]])
              (plan/unique-av-key [:pair [1000]])))
    (is (not (zero? (long (datom/compare-index-values [date] [1000])))))
    (let [mutable (java.util.Date. 1000)
          key     (plan/unique-av-key [:pair [mutable]])]
      (.setTime mutable 2000)
      (is (= key (plan/unique-av-key [:pair [date]]))))
    (doseq [comparator [datom/cmp-datoms-eavt datom/cmp-datoms-avet]]
      (let [rows (java.util.TreeSet. ^java.util.Comparator comparator)]
        (.add rows (datom/datom 1 :pair left 7))
        (.add rows (datom/datom 1 :pair right 7))
        (is (= 1 (.size rows)))
        (is (.contains rows (datom/datom 1 :pair right 7)))
        (is (.remove rows (datom/datom 1 :pair right 7)))
        (is (.isEmpty rows))))))

(deftest
  patch-worker-consumes-owned-operands-without-publication-or-early-demand
  (let [events (atom [])
        ctx    (prepare/->PrepareCtx {:doc {:db/valueType :db.type/idoc}} {} {})
        operations
        (lazy-seq
          (swap! events conj :head)
          (cons [:set [:n] 2]
                (lazy-seq (swap! events conj :tail) nil)))
        source [:db.fn/patchIdoc 1 :doc operations]
        plan   (plan/patch-plan ctx source 1 :doc operations)
        before {:n 1 :kept [1 2]}
        store  (reify i/IStore
                 (opts [_] (swap! events conj :options) {})
                 (ea-first-datom [_ _ _]
                                 (throw (AssertionError. "Document reread"))))]
    (is (nil? (compile/compile-patch-region ctx source 1 :doc operations)))
    (is (empty? @events))
    (let [addition (execute/prepare-patch-addition ctx (first (:entries plan))
                                                   before 91 store)]
      (is (= [:head :tail :options] @events))
      (is (= [1 :doc {:n 2 :kept [1 2]} 91 true]
             ((juxt :e :a :v :tx datom/datom-added) addition)))
      (is (= {:idoc/patch {:paths [[:n]]}} (meta addition)))
      (is (= {:n 1 :kept [1 2]} before))
      (is (identical? operations (nth (first (:entries plan)) 2))))))

(deftest
  caller-patch-binding-uses-compiler-eligibility-without-forcing-operations
  (doseq [[props opts accepted?]
          [[{:db/valueType :db.type/idoc} {} true]
           [{:db/valueType :db.type/string} {} false]
           [{:db/valueType :db.type/idoc :db/cardinality :db.cardinality/many}
            {} false]
           [{:db/valueType :db.type/idoc :db/unique :db.unique/value} {} false]
           [{:db/valueType :db.type/idoc :db.attr/preds ['valid-doc?]} {} false]
           [{:db/valueType :db.type/idoc} {:auto-entity-time? true} false]]]
    (let [ctx        (prepare/->PrepareCtx {:doc props} {} opts)
          operations [[:set [:n] 2]]
          source     (list :db.fn/patchIdoc (int 1) :doc operations)
          compiled   (compile/compile-patch-region ctx source 1 :doc operations)
          bound      (binder/prepare-patch-operands ctx (list source))]
      (is (= accepted? (some? compiled)))
      (is (= accepted? (some? bound)))
      (when accepted?
        (is (= :patch (:strategy bound)))
        (is (instance? Long (ffirst (:entries bound))))
        (is (identical? operations (nth (first (:entries bound)) 2)))
        (is (identical? source (nth (first (:entries bound)) 3)))))))

(deftest transition-emission-shares-equality-and-order-across-output-carriers
  (doseq [[old value expected]
          [[nil false [[false true]]]
           [false true [[false false] [true true]]]
           [0 1 [[0 false] [1 true]]]
           [1 (int 1) []]
           [1 1N []]
           [1.00M 1.0M []]
           [-0.0 0.0 []]
           [(byte-array [1 2]) (byte-array [1 2]) []]
           [{:nested [(byte-array [1 2])]} {:nested [(byte-array [1 2])]} []]
           [(byte-array [1]) (byte-array [2]) [[(byte-array [1]) false]
                                             [(byte-array [2]) true]]]]
          transient? [false true]]
    (let [prefix (datom/datom 9 :prefix "retained" 6)
          out    (cond-> [prefix] transient? transient)
          result (common/emit-transition (if transient? conj! conj) out 1 :value
                                         old value 7)
          _      (when (empty? expected) (is (identical? out result)))
          result (cond-> result transient? persistent!)
          emitted
          (subvec result 1)]
      (is (identical? prefix (first result)))
      (is (= (count expected) (count emitted)))
      (is (= (mapv second expected) (mapv datom/datom-added emitted)))
      (is (every? #(= [1 :value 7 nil] ((juxt :e :a :tx meta) %)) emitted))
      (doseq [[[value _] actual] (map vector expected emitted)]
        (is (datom/value-equal? value (:v actual)))))))

(deftest transition-emission-retains-the-supplied-addition
  (let [annotations {:source :application :user/nested ["opaque"]}
        addition    (with-meta (datom/datom 1 :value 2 91) annotations)]
    (doseq [old [nil 0]]
      (let [result (persistent! (common/emit-transition conj! (transient []) old
                                                        addition))]
        (is (identical? addition (peek result)))
        (is (identical? annotations (meta (peek result))))
        (is (= (if (nil? old) [[2 91 true]] [[0 91 false] [2 91 true]])
               (mapv (juxt :v :tx datom/datom-added) result)))
        (when (some? old) (is (nil? (meta (first result)))))))
    (let [out []]
      (is (identical? out (common/emit-transition conj out 2 addition))))
    (let [result (common/emit-transition conj [] 1 :value 0 2 91 annotations)]
      (is (= [[0 91 false] [2 91 true]]
             (mapv (juxt :v :tx datom/datom-added) result)))
      (is (nil? (meta (first result))))
      (is (identical? annotations (meta (peek result)))))
    ;; No-op equality precedes addition construction and metadata application.
    (is (= [] (common/emit-transition conj [] 1 :value 2 2 91 annotations)))))

(deftest blind-preparation-normalizes-with-only-captured-context
  (let [calls    (atom [])
        host     (proxy [Object] [] (toString [] (swap! calls conj :correct)
                                              "normalized"))
        ctx      (prepare/->PrepareCtx
                   {:text {:db/aid 1 :db/valueType :db.type/string}
                    :numbers {:db/aid 2 :db/valueType :db.type/long
                              :db/cardinality :db.cardinality/many}}
                   {} {:validate-data? false})
        forms    [(array-map :db/id -1 :text host :numbers [1.2 1.8 2.9])]
        kinds    (binder/blind-entity-kinds forms nil)
        template (compile/compile-blind-template
                   ctx forms {:caller-bound? true :allow-small-unique? true})
        compilation-events
        @calls
        parts    (binder/bind-blind-operands template true)
        entity   (first (:entries parts))]
    (is (= 1 kinds))
    (is (empty? compilation-events))
    (is (not (instance? datalevin.db.tx.plan.TxPlan template)))
    (is (= -1 (.-tempid ^datalevin.db.tx.plan.BlindEntity entity)))
    (is (= [:text "normalized" :numbers 1 :numbers 2]
           (vec (.-attrs ^datalevin.db.tx.plan.BlindEntity entity))))
    (is (true? (:has-many? parts)))
    (is (false? (:has-unique? parts)))
    (is (identical? ctx (:ctx parts)))
    (is (instance? datalevin.db.tx.plan.TxPlan parts))
    (is (= [:correct] @calls))
    (is (identical? host (:text (first forms))))
    (is (= [1.2 1.8 2.9] (:numbers (first forms))))))

(deftest blind-id-proof-precedes-normalization-and-retains-classified-input
  (let [input (lazy-seq
                (throw (AssertionError. "Demand after classified proof")))]
    (is (= 0 (binder/blind-entity-kinds input 0)))
    (is (= 1 (binder/blind-entity-kinds input 1))))
  (is (false? (binder/blind-entity-kinds [{:db/id nil :value 1}] nil)))
  (is (false? (binder/blind-entity-kinds [{:value 1} {:db/id 1 :value 2}]
                                         nil))))

(deftest
  blind-templates-defer-nested-demand-until-binding-and-reject-late-metadata
  (let [events   (atom [])
        host     (proxy [Object] [] (toString [] (swap! events conj :correct)
                                              "normalized"))
        values   (lazy-seq (swap! events conj :values) (list 1.2 1.8 2.9))
        ctx      (prepare/->PrepareCtx
                   {:text {:db/aid 1 :db/valueType :db.type/string}
                    :numbers {:db/aid 2 :db/valueType :db.type/long
                              :db/cardinality :db.cardinality/many}}
                   {} {:validate-data? false})
        forms    [(array-map :text host :numbers values)]
        template (compile/compile-blind-template ctx forms
                                                 {:caller-bound? true})]
    (is (empty? @events))
    (is (nil? (compile/compile-blind-template ctx (conj forms {:unknown 1})
                                              {:caller-bound? true})))
    (is (empty? @events))
    (let [prepared (binder/bind-blind-operands template true)
          entity   (first (:entries prepared))]
      (is (= [:correct :values] @events))
      (is (= [:text "normalized" :numbers 1 :numbers 2]
             (vec (.-attrs ^datalevin.db.tx.plan.BlindEntity entity)))))
    (is (identical? host (:text (first forms))))
    (is (identical? values (:numbers (first forms))))))

(deftest scalar-correction-retains-user-keywords-and-nil-results
  (let [ctx      (prepare/->PrepareCtx
                   {:token {:db/aid 1 :db/valueType :db.type/keyword}
                    :number {:db/aid 2 :db/valueType :db.type/long}}
                   {} {:validate-data? false})
        database {:max-eid 1}]
    (doseq [[raw expected] [[:datalevin.db.tx.compile/decline
                             :datalevin.db.tx.compile/decline]
                          [(Object.) nil]]]
      (is (= [[1 :token expected] [1 :number 2]]
             (binder/prepare-scalar-operands
               database ctx [[:db/add 1 :token raw] [:db/add 1 :number 2.9]]
               false))))))

(deftest blind-binding-reuses-compiled-metadata-for-identity-and-read-layouts
  (let [binding? (atom false)
        reads    (atom [])
        attrs    (mapv #(keyword (str "field" %)) (range 8))
        schema   (into {:key {:db/aid 1 :db/valueType :db.type/string
                              :db/unique :db.unique/identity}}
                       (map-indexed
                         (fn [i attr] [attr {:db/aid (+ i 2) :db/valueType
                                               :db.type/long}]) attrs))
        ctx
        (prepare/->PrepareCtx
          (fn [attr]
            (when @binding?
              (throw (AssertionError. "Metadata reread during binding")))
            (swap! reads conj attr)
            (schema attr))
          {} {:validate-data? false})
        form     (into {:db/id -1 :key "one"} (map #(vector % 1.2) attrs))
        template (compile/compile-blind-template
                   ctx [form] {:caller-bound? true :allow-small-unique? true})]
    (is (= (zipmap (keys schema) (repeat 1)) (frequencies @reads)))
    (reset! binding? true)
    (let [prepared (binder/bind-blind-operands template true)]
      (is (= [:key "one"] (:identity-upsert-av prepared)))
      (is (some? (:identity-upsert-read prepared)))
      (is (= (assoc (zipmap attrs (repeat 1)) :key "one")
             (apply hash-map (.-attrs ^datalevin.db.tx.plan.BlindEntity
                                      (first (:entries prepared)))))))))

(deftest scalar-preparation-owns-correction-and-accepts-associative-views
  (let [calls    (atom [])
        host     (proxy [Object] []
                   (hashCode [] (swap! calls conj :hash) 0)
                   (toString [] (swap! calls conj :correct) "normalized"))
        context  (prepare/->PrepareCtx
                   {:text {:db/aid 1 :db/valueType :db.type/string}
                    :value {:db/aid 2 :db/valueType :db.type/long}}
                   {} {:validate-data? false})
        database {:max-eid 2 :store (reify i/IStore
                                     (ea-first-v [_ _ _]
                                       (throw (AssertionError.
                                                (clojure.core/str
                                                  "Preparation read old "
                                                  "values")))))}
        forms    [{:db/id (int 1) :text host} [:db/add 2 :value 1.9]]
        entries  (binder/prepare-scalar-operands database context forms false)]
    (is (= [[1 :text "normalized"] [2 :value 1]] entries))
    (is (every? #(instance? Long (first %)) entries))
    (is (= [:correct] @calls))
    (is (identical? host (:text (first forms))))
    (is (instance? Integer (:db/id (first forms))))
    (is (= 1.9 (nth (second forms) 3)))
    (doseq [head [[:db/add 1 :text host 123] [:db/retract 1 :text "old"]]]
      (let [input (lazy-seq
                    (cons head
                          (lazy-seq (throw (AssertionError.
                                             "Demand after invalid form")))))]
        (is (nil? (binder/prepare-scalar-operands database context input
                                                  false)))))
    (is (= [:correct] @calls))
    (is (nil? (binder/prepare-scalar-operands
                database (assoc-in context [:opts :auto-entity-time?] true)
                (lazy-seq
                  (throw (AssertionError.
                           "Input demand after context decline"))) false)))))

(deftest scalar-report-worker-preserves-the-adapter-attempt-and-both-layouts
  (doseq [offset [0 1] specialize? [false true]]
    (let [reads    (atom [])
          store    (reify i/IStore
                     (ea-first-v [_ e a] (swap! reads conj [e a])
                                 (if (= e 1) 0 2)))
          database {:store store :max-eid 2 :max-tx 6}
          initial  {:db-before database :db-after database :tx-data []
                    :tempids {}
                    :tx-meta {:source :scalar} :retained :adapter-owned}
          entries  (if (zero? offset) [[1 :value 7] [2 :other 8]]
                       [[:db/add 1 :value 7] [:db/add 2 :other 8]])
          result   (execute/execute-scalar-report initial entries nil 7
                                                  specialize? offset)]
      (is (identical? database (:db-before result)))
      (is (= {:source :scalar} (:tx-meta result)))
      (is (= :adapter-owned (:retained result)))
      (is (= {:db/current-tx 7} (:tempids result)))
      (is (= 7 (:max-tx (:db-after result))))
      (is (= 2 (:max-eid (:db-after result))))
      (is (= [[1 :value] [2 :other]] @reads))
      (is (= [[1 :value 0 7 false] [1 :value 7 7 true]
              [2 :other 2 7 false] [2 :other 8 7 true]]
             (mapv (juxt :e :a :v :tx datom/datom-added) (:tx-data result)))))))

(deftest scalar-report-worker-declines-prefixes-before-demand-or-reads
  (let [reads   (atom [])
        database
        {:max-tx 6 :max-eid 2
         :store (reify i/IStore
                  (ea-first-v [_ _ _] (swap! reads conj :old) 0))}
        initial {:db-before database :db-after database :tx-data [] :tempids {}}
        entries (lazy-seq
                  (throw (AssertionError. "Operand demand after prefix")))]
    (doseq [prefix [(assoc initial :tx-data [(datom/datom 1 :value 1 6)])
                    (assoc initial :tempids {"prefix" 2})]]
      (is (nil? (execute/execute-scalar-report prefix entries nil 7 true))))
    (is (empty? @reads))
    (is (= 6 (:max-tx database)))))

(deftest wide-instruction-reads-share-a-projection-and-retain-operand-slots
  (let [attrs     (mapv #(keyword (str "a" %)) (range 10))
        schema    (zipmap attrs (map #(hash-map :db/aid %) (range)))
        entries   (vec (mapcat (fn [a b c] [[3 a 1] [1 b 2] [2 c 3]])
                               (take 8 attrs) (reverse (take 8 attrs))
                               (drop 2 attrs)))
        layouts   (compile/scalar-update-entity-reads schema entries)
        reads     (atom [])
        read-rows (fn [ids ^datalevin.db.tx.plan.ScalarEntityRead layout]
                    (swap! reads conj [(set ids) (vec (.-names layout))])
                    (vec ids))
        rows      (#'execute/reduce-projected-rows read-rows layouts
                                                   #'execute/layout-attributes
                    identity (fn [out eid _ value] (assoc out eid value)) {})]
    (is (= {1 1 2 2 3 3} rows))
    (is (= #{[#{1 3} (vec (take 8 attrs))] [#{2} (vec (drop 2 attrs))]}
           (set @reads)))
    (is (= 2 (count @reads)))
    (doseq [[eid ^datalevin.db.tx.plan.ScalarEntityRead layout] layouts]
      (is (= (mapv (fn [a] [eid a]) (.-names layout))
             (mapv #(subvec (nth entries %) 0 2) (.-operand-slots layout)))))))

(deftest pending-columns-share-residual-projections-and-skip-fully-covered-rows
  (let [attrs    (mapv #(keyword (str "a" %)) (range 8))
        schema   (zipmap attrs (map #(hash-map :db/aid %) (range)))
        layout   (compile/prepare-scalar-entity-read schema attrs)
        full     (zipmap attrs (repeat false))
        partials {(attrs 0) false (attrs 2) nil}
        pending  {1 partials 2 partials 4 full}
        reads    (atom [])
        stored   (fn [ids ^datalevin.db.tx.plan.ScalarEntityRead layout]
                   (let [names (vec (.-names layout))]
                     (swap! reads conj [(vec ids) names])
                     (is (= (mapv #(:db/aid (schema %)) names)
                            (vec (.-aids layout))))
                     (mapv #(zipmap names (repeat %)) ids)))
        result   (#'execute/read-overlay-rows stored [2 4 nil 3 1] layout
                   (fn [eid _] (get pending eid)))]
    (is (= #{[[2 1] (into [] (remove (set (keys partials))) attrs)] [[3] attrs]}
           (set @reads)))
    (is (= 2 (count @reads)))
    (is (= [(merge (zipmap attrs (repeat 2)) partials) full nil
            (zipmap attrs (repeat 3)) (merge (zipmap attrs (repeat 1))
                                             partials)]
           result))))

(defn- counting-resolver-index [comparator probes]
  (proxy [org.eclipse.collections.impl.set.sorted.mutable.TreeSortedSet]
      [^java.util.Comparator comparator]
    (subSet [lo hi]
      (swap! probes inc)
      (proxy-super subSet lo hi))))

(deftest ordinary-existing-entities-read-old-values-without-overlay-probes
  (let [probes (atom 0)
        reads  (atom [])
        props  {:value {:db/valueType :db.type/long}
                :tags {:db/valueType :db.type/long
                       :db/cardinality :db.cardinality/many}}
        db     {:max-eid 3 :max-tx 1
                :store (reify i/IStore
                         (schema [_] props)
                         (rschema [_] {:db.cardinality/many #{:tags}})
                         (opts [_] {})
                         (init-max-eid [_] 3)
                         (ea-first-datom [_ e a]
                           (swap! reads conj [e a]) (datom/datom e a 4))
                         (fetch [_ d] (swap! reads conj [(:e d) (:a d)]) [d]))
                :eavt (counting-resolver-index datom/cmp-datoms-eavt probes)
                :avet (counting-resolver-index datom/cmp-datoms-avet probes)}
        report (dynamic/execute-tx-loop
                 {:db-before db :db-after db :tx-data [] :tempids {}}
                 [[:db/add 1 :value 5] [:db/add 2 :tags 7] [:db/add 4 :value 8]]
                 0)]
    (is (= [[1 :value] [2 :tags]] @reads))
    (is (zero? @probes))
    (is (= [[1 4 false] [1 5 true] [4 8 true]]
           (mapv (juxt :e :v datom/datom-added) (:tx-data report))))))

(deftest lookup-ref-probes-the-active-index-once-and-defers-native-reads
  (let [probes (atom 0)
        reads  (atom 0)
        db     {:max-tx 1
                :store (reify i/IStore
                         (rschema [_] {:db/unique #{:db/ident}})
                         (max-tx [_] 1)
                         (av-first-e [_ _ _] (swap! reads inc) 2))
                :eavt (counting-resolver-index datom/cmp-datoms-eavt (atom 0))
                :avet (counting-resolver-index datom/cmp-datoms-avet probes)}]
    (common/with-lookup-ref-cache db
      (binding [common/*resolver-index* (:eavt db)]
        (doseq [eid [:x [:db/ident :x]]]
          (is (= 2 (common/entid db eid))))
        (is (= [2 1] [@probes @reads]))
        (common/stage-batch-datom! db (datom/datom 3 :db/ident :y) {})
        (is (= 3 (common/entid db :y)))
        (is (= [3 1] [@probes @reads]))
        (common/stage-batch-datom! db (datom/datom 2 :db/ident :x 1 false) {})
        (is (nil? (common/entid db :x)))
        (is (= [4 1] [@probes @reads])))
      ;; The same tree is now a committed cache and cannot shadow storage.
      (is (= 2 (common/entid db :y)))
      (is (= [4 2] [@probes @reads])))))

(deftest general-upserts-expand-from-one-source-map-walk
  (let [props {:db/unique :db.unique/identity :db/valueType :db.type/string}
        ctx
        (prepare/->PrepareCtx {:key props} {:db.unique/identity #{:key}} {})
        db    {:store (reify i/IStore (av-first-e [_ _ value]
                                                  (when (= "known" value) 7)))}
        scans (atom 0)]
    (doseq [[key owner] [["known" 7] ["new" nil]]]
      (reset! scans 0)
      (let [input  (proxy [clojure.lang.PersistentArrayMap]
                       [(object-array [:db/id "t" :before 1 :key key :after
                                       false])]
                     (kvreduce [f init] (swap! scans inc)
                               (proxy-super kvreduce f init)))
            [fields eid]
            (txprep/prepare-upsert-expansion db input ctx)
            target (or eid 9)]
        (is (= owner eid))
        (is (false? (txprep/contains-nested-map? db fields nil ctx)))
        (is (= (cond-> [[:db/add target :before 1]]
                 (nil? owner) (conj [:db/add target :key key])
                 true (conj [:db/add target :after false]))
               (vec (txprep/explode db fields nil ctx target))))
        (is (= 1 @scans))
        (when-not owner
          (is (identical? input
                          (first (txprep/resolve-upserts db input ctx)))))))))

(deftest general-upsert-expansion-uses-schema-after-identity-coercion
  (let [attrs   (atom {:key {:db/unique :db.unique/identity
                             :db/valueType :db.type/string}})
        db      {:store (reify i/IStore
                          (av-first-e [_ _ v] (when (= v "existing") 7))
                          (schema [_] @attrs)
                          (rschema [_] (cond-> {:db.unique/identity #{:key}}
                                         (:link @attrs)
                                         (assoc :db.type/ref #{:link})))
                          (opts [_] {}))
                 :max-eid 10}
        context (volatile! (prepare/make-prepare-ctx db))
        key     (proxy [Object] []
                  (toString [] (swap! attrs assoc :link
                                      {:db/valueType :db.type/ref})
                    "existing"))
        entity  (array-map :db/id "parent" :link {:db/id 8} :key key)
        report  {:db-before db :db-after db :tx-data [] :tempids {}}
        [result ops]
        (#'dynamic/handle-map-entity
          report report db entity [] [entity] 0 nil context)]
    (is (= 7 (get (:tempids result) "parent")))
    (is (= [{:db/id 8 :_link 7}] (vec ops)))))

(deftest wide-ordered-upsert-maps-preserve-report-field-order
  (let [ctx      (prepare/->PrepareCtx {:key {:db/unique :db.unique/identity
                                              :db/valueType :db.type/string}}
                                       {:db.unique/identity #{:key}} {})
        db       {:store (reify i/IStore (av-first-e [_ _ _] 11))}
        input    (array-map :db/id "t" :z 1 :b 2 :h 3 :key "known" :e 4 :f 5
                            :c 6 :a 7 :d 8 :i 9)
        [fields eid]
        (txprep/prepare-upsert-expansion db input ctx)
        retained (into {} (remove #(= :key (key %))) input)]
    (is (= (mapv (fn [[a v]] [:db/add 11 a v]) (dissoc retained :db/id))
           (vec (txprep/explode db fields nil ctx eid))))))
