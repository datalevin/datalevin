(ns datalevin.tx-compiler-route-test
  (:require
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is use-fixtures]]
   [datalevin.conn :as conn]
   [datalevin.core :as d]
   [datalevin.datom :as datom]
   [datalevin.db :as db]
   [datalevin.db.tx.compile :as compile]
   [datalevin.db.tx.execute :as execute]
   [datalevin.interface :as i]
   [datalevin.prepare :as prepare]
   [datalevin.test.core :refer [db-fixture]]
   [datalevin.util :as u]))

(use-fixtures :each db-fixture)

(deftest blind-insert-checks-the-plan-epoch-before-probing-its-owner
  (let [schema  {:key {:db/aid 3 :db/valueType :db.type/string
                       :db/unique :db.unique/identity}}
        options {:validate-data? false}
        current (atom options)
        events  (atom [])
        store   (reify i/IStore
                  (schema [_] (swap! events conj :schema) schema)
                  (opts [_] (swap! events conj :opts) @current)
                  (av-first-e [_ _ _] (swap! events conj :owner) nil))
        view    (db/map->DB {:store store :max-eid 0 :max-tx 0})
        initial (db/->TxReport view view [] {} nil)
        plan    (compile/compile-blind-region
                  (prepare/->PrepareCtx schema {} options) [{:key "new"}]
                  {:allow-small-unique? true})
        stamp   #(#'db/execute-request-plan initial plan {:owned-max-eid 0})]
    (is (= [:key "new"] (:identity-upsert-av plan)))
    (is (= :blind-insert (db/compiled-request-route (stamp))))
    (is (= [:schema :opts :owner] @events))
    (reset! events [])
    (reset! current (with-meta options {:epoch :new}))
    (is (nil? (stamp)))
    (is (= [:schema :opts] @events))))

(deftest declined-request-shapes-preserve-callback-order-and-writer-state
  (doseq [wal? [false true]]
    (with-open [cn (d/create-conn nil {:value {:db/valueType :db.type/long}}
                    {:wal? wal? :background-sampling? false
                     :snapshot-scheduler? false})]
      (d/transact! cn [{:db/id 1 :value 0}])
      (let [callbacks (atom [])
            forms     [[:db/add 1 :value 1]
                       [:db.fn/call (fn [database]
                                      (swap! callbacks conj
                                             (:value (d/entity database 1)))
                                      [[:db/add 1 :value 2]])]]
            events    (atom [])
            report    (binding [db/*tx-compiler-observer*
                                (fn [event _] (swap! events conj event))]
                        (d/transact! cn forms))]
        (is (= [1] @callbacks))
        (is (= [0 1 1 2] (mapv :v (:tx-data report))))
        (is (= [:execute-dynamic] (filterv #{:execute-dynamic} @events)))
        (is (= 2 (:value (d/entity @cn 1))))))))

(deftest classified-blind-fastlists-retain-fresh-snapshot-compilation
  (with-open [cn (d/create-conn nil {:value {:db/valueType :db.type/long}}
                  {:wal? false :background-sampling? false
                   :snapshot-scheduler? false})]
    (let [forms (doto (org.eclipse.collections.impl.list.mutable.FastList.)
                  (.add {:value 7}))
          plan  (db/prepare-classified-blind-request @cn forms {})]
      (is (= :blind (:strategy plan)))
      (is (not (::db/bound-operands? plan))))))

(deftest direct-non-wal-reuses-blind-operands-with-multiple-identities
  (let [schema {:key {:db/valueType :db.type/string
                      :db/unique :db.unique/identity}
                :other-key {:db/valueType :db.type/string
                            :db/unique :db.unique/identity}
                :value {:db/valueType :db.type/string}}]
    (doseq [transact! [#'conn/-transact! d/transact!]]
      (with-open [^java.lang.AutoCloseable cn
                  (d/create-conn nil schema
                    {:wal? false :validate-data? false
                     :background-sampling? false :snapshot-scheduler? false})]
        (let [corrections (atom 0)
              value       (proxy [Object] []
                            (toString [] (swap! corrections inc) "inserted"))
              forms
              [{:db/id "new" :key "key" :other-key "other" :value value}]
              paths       (atom [])
              tx-meta     {:source :direct-blind}
              report      (binding [conn/*local-wal-tx-path-observer*
                                    #(swap! paths conj %)]
                            (transact! cn forms tx-meta))
              eid         (get (:tempids report) "new")]
          (is (= [:blind-insert] @paths))
          (is (= 1 @corrections))
          (is (= tx-meta (:tx-meta report)))
          (is (= #{eid} (set (map :e (:tx-data report)))))
          (is (= "inserted" (:value (d/entity @cn [:key "key"]))))
          (d/transact! cn [{:key "key" :other-key "other" :value "updated"}])
          (is (= {:db/id eid :value "updated"}
                 (d/pull @cn [:db/id :value] [:other-key "other"]))))))))

(deftest automatic-scalar-maps-check-each-batch-against-the-current-writer-floor
  (with-open [cn (d/create-conn nil {:value {:db/valueType :db.type/long}}
                  {:wal? false :background-sampling? false})]
    (d/transact! cn [[:db/add 1 :value 0] [:db/add 2 :value 0]])
    (doseq [[ids value route floor] [[[2 1] 1 :execute-scalar 2]
                                     [[1 3 2] 2 :execute-dynamic 3]
                                     [[1 3 2] 3 :execute-scalar 3]]]
      (let [events (atom [])
            report (binding [db/*tx-compiler-observer*
                             #(swap! events conj [%1 (:strategy %2)])]
                     (d/transact! cn (mapv #(array-map :db/id % :value value)
                                           ids)))]
        (is (some #{[:prepared :scalar-map]} @events))
        (is (= [route] (filterv #{:execute-dynamic :execute-scalar}
                                (map first @events))))
        (is (= floor (:max-eid (:db-after report))))
        (is (= ids (mapv :e (filter datom/datom-added (:tx-data report)))))))))

(deftest automatic-wide-scalar-map-updates-preserve-transition-order
  (let [attrs  (mapv #(keyword (str "value" %)) (range 10))
        schema (zipmap attrs (repeat {:db/valueType :db.type/long}))
        row    (fn [eid value]
                 (apply array-map :db/id eid
                        (mapcat #(vector % value) attrs)))]
    (doseq [wal? [false true]]
      (with-open [cn (d/create-conn nil schema
                      {:wal? wal? :background-sampling? false
                       :snapshot-scheduler? false})]
        (d/transact! cn [(row 1 0) (row 2 0)])
        (let [events   (atom [])
              report   (binding [db/*tx-compiler-observer*
                                 #(swap! events conj [%1 (:strategy %2)])]
                         (d/transact! cn [(row 2 7) (row 1 8)]))
              expected (for [[eid value] [[2 7] [1 8]]
                             attr attrs
                             [v added?] [[0 false] [value true]]]
                         [eid attr v added?])]
          (is (some #{[:execute-scalar :scalar-map]} @events))
          (is (= expected (mapv (juxt :e :a :v datom/datom-added)
                                (:tx-data report)))))))))

(deftest scalar-map-fields-follow-input-order-across-sparse-projections
  (let [attrs  (mapv #(keyword (str "field" %)) (range 9))
        schema (zipmap attrs (repeat {:db/valueType :db.type/long}))]
    (with-open [cn (d/create-conn nil schema {:background-sampling? false})]
      (let [physical (sort-by #(:db/aid ((i/schema (:store @cn)) %)) attrs)
            fields   (vec (reverse physical))
            row      (fn [e start]
                       (apply array-map :db/id e
                              (mapcat (fn [i a] [a (+ start i)])
                                      (range) fields)))
            seed     (select-keys (row 1 100) [:db/id (fields 0) (fields 7)])]
        (d/transact! cn [seed (row 2 200)])
        (let [input  [(assoc (row 1 300) (fields 7) 107) (row 2 200)]
              report (d/transact! cn input)]
          (is (= (concat [[1 (fields 0) 100 false]]
                         (for [i (range 9) :when (not= 7 i)]
                           [1 (fields i) (+ 300 i) true]))
                 (mapv (juxt :e :a :v datom/datom-added) (:tx-data report))))
          (is (empty? (:tx-data (d/transact! cn input)))))))))

(deftest repeated-wide-map-rows-forward-pending-and-redundant-values
  (let [attrs  (mapv #(keyword (str "field" %)) (range 8))
        schema (zipmap attrs (repeat {:db/valueType :db.type/string}))
        row    (fn [eid value]
                 (apply array-map :db/id eid (mapcat #(vector % value)
                                                     (reverse attrs))))
        giant  (apply str (repeat 1500 "x"))]
    (with-open [cn (d/create-conn nil schema
                                  {:wal? true :background-sampling? false})]
      (d/transact! cn [(row 1 giant) (row 2 "stored")])
      (d/with-transaction [tx cn]
        (d/transact! tx [[:db/add 2 (first attrs) "pending"]])
        (let [rows
              [(row 1 giant) (row 2 "next") (row 1 "last") (row 2 "last")]
              events   (atom [])
              report   (binding [db/*tx-compiler-observer*
                                 #(swap! events conj [%1 (:strategy %2)])]
                         (d/transact! tx rows))
              expected (for [[eid old new] [[2 "stored" "next"] [1 giant "last"]
                                             [2 "next" "last"]]
                             attr (reverse attrs)
                             [v added?]
                             [[(if (and (= old "stored")
                                        (= attr (first attrs)))
                                 "pending" old) false] [new true]]]
                         [eid attr v added?])]
          (is (some #{[:execute-scalar-sequence :scalar-map-sequence]} @events))
          (is (= expected (mapv (juxt :e :a :v datom/datom-added)
                                (:tx-data report))))))
      (is (= ["last" "last"] (mapv #(get (d/entity @cn %) (first attrs))
                                   [1 2])))
      (let [report (d/transact! cn [(row 4 "first") (row 4 "next")])]
        (is (= 4 (:max-eid (:db-after report))))
        (is (= [["first" true] ["first" false] ["next" true]]
               (mapv (juxt :v datom/datom-added)
                     (filter #(= (first attrs) (:a %)) (:tx-data report)))))))))

(deftest
  automatic-scalar-binding-keeps-the-prefix-through-correction-and-dependency
  (doseq [wal? [false true]
          [row strategy] [[(fn [e v] {:db/id e :value v}) :scalar-map-sequence]
                          [(fn [e v] [:db/add e :value v]) :scalar-sequence]]]
    (with-open [cn (d/create-conn nil {:value {:db/valueType :db.type/long}}
                    {:wal? wal? :background-sampling? false
                     :snapshot-scheduler? false})]
      (d/transact! cn [(row 1 0) (row 2 0)])
      (let [events (atom [])
            report (binding [db/*tx-compiler-observer*
                             #(swap! events conj [%1 (:strategy %2)])]
                     (d/transact! cn [(row 1 10) (row 2 (int 20))
                                      (row 1 (short 30))]))]
        (is (some #{[:execute-scalar-sequence strategy]} @events))
        (is (= [[1 0 false] [1 10 true] [2 0 false] [2 20 true]
                [1 10 false] [1 30 true]]
               (mapv (juxt :e :v datom/datom-added) (:tx-data report))))
        (is (every? #(instance? Long (:v %)) (:tx-data report)))))))

(deftest compiler-is-the-only-production-request-planner
  (is (nil? (io/resource "datalevin/db/tx/engine.clj")))
  (doseq [wal? [false true]]
    (with-open [cn (d/create-conn nil {:value {:db/valueType :db.type/long}}
                    {:wal? wal? :background-sampling? false
                     :snapshot-scheduler? false})]
      (d/transact! cn [{:db/id 1 :value 0}])
      (let [events (atom [])
            report (binding [db/*tx-compiler-observer*
                             (fn [event _] (swap! events conj event))]
                     (d/transact! cn [[:db/add 1 :value 7]]))]
        (is (= 7 (:value (d/entity @cn 1))))
        (is (= [0 7] (mapv :v (:tx-data report))))
        (is (some #{:execute-scalar} @events)))
      (let [events (atom [])
            calls  (atom 0)]
        (binding [db/*tx-compiler-observer* (fn [event _]
                                              (swap! events conj event))]
          (d/transact! cn [[:db.fn/call (fn [_] (swap! calls inc)
                                        [[:db/cas 1 :value 7 9]])]]))
        (is (= 1 @calls))
        (is (= 9 (:value (d/entity @cn 1))))
        (is (some #{:execute-dynamic} @events))))))

(deftest caller-bound-operands-enter-the-owned-compiler-hook
  (with-open [cn (d/create-conn nil {:value {:db/valueType :db.type/double}}
                  {:validate-data? true :background-sampling? false
                   :snapshot-scheduler? false})]
    (d/transact! cn [{:db/id 1 :value 0.0}])
    (d/with-transaction [tx cn]
      (let [forms  [[:db/add 1 :value 7]]
            plan   (db/prepare-admitted-request @tx forms {:strategy :scalar})
            events (atom [])
            report (binding [db/*tx-compiler-observer*
                             (fn [event _] (swap! events conj event))]
                     (db/prepare-local-tx-data @tx forms nil 0 plan))]
        (is (:datalevin.db/bound-operands? plan))
        (is (= [0.0 7.0] (mapv :v (:tx-data report))))
        (is (= [:execute-scalar] @events))))))

(deftest
  caller-bound-blind-operands-retain-correction-tempids-and-report-metadata
  (doseq [wal? [false true]]
    (with-open [cn (d/create-conn nil {:value {:db/valueType :db.type/double}
                                     :name {:db/valueType :db.type/string}}
                    {:wal? wal? :validate-data? false
                     :background-sampling? false :snapshot-scheduler? false})]
      (d/with-transaction [tx cn]
        (let [corrections
              (atom 0)
              value  (proxy [Object] [] (toString [] (swap! corrections inc)
                                                  "bound"))
              forms  (list {:db/id "new" :value 7 :name value})
              plan   (db/prepare-admitted-request @tx forms {:strategy :blind})
              events (atom [])
              metadata
              {:source :bound-blind}
              report (binding [db/*tx-compiler-observer* #(swap! events conj
                                                                 [%1 %2])]
                       (db/prepare-local-tx-data @tx forms metadata 0 plan))
              eid    (get (:tempids report) "new")]
          (is (true? (::db/bound-operands? plan)))
          (is (= 1 @corrections))
          (is (= [:execute-blind] (mapv first @events)))
          (is (identical? plan (second (first @events))))
          (is (= {:value 7.0 :name "bound"}
                 (into {} (map (juxt :a :v)) (:tx-data report))))
          (is (every? datom/datom-added (:tx-data report)))
          (is (pos-int? eid))
          (is (= #{eid} (set (map :e (:tx-data report)))))
          (is (= eid (:max-eid (:db-after report))))
          (is (identical? @tx (:db-before report)))
          (is (= metadata (:tx-meta report))))))))

(deftest caller-bound-patches-use-the-patch-route-and-match-dynamic-execution
  (doseq [wal? [false true]
          [operations values] [[[] []] [[[:set [:n] 1]] []]
                               [[[:set [:n] 2]] [{:n 1} {:n 2}]]]]
    (with-open [cn (d/create-conn nil {:doc {:db/valueType :db.type/idoc}}
                    {:wal? wal? :background-sampling? false
                     :snapshot-scheduler? false})]
      (d/transact! cn [{:db/id 1 :doc {:n 1}}])
      (d/with-transaction [tx cn]
        (let [forms   [[:db.fn/patchIdoc 1 :doc operations]]
              plan    (db/prepare-admitted-request @tx forms {:strategy :patch})
              events  (atom [])
              dynamic-events
              (atom [])
              metadata
              {:source :bound-patch}
              options {:stage? false :route? true :owned-max-eid (:max-eid @tx)}
              initial (assoc (db/->TxReport @tx @tx [] {} metadata)
                             ::execute/max-eid-before (:max-eid @tx))
              report  (binding [db/*tx-compiler-observer* #(swap! events conj
                                                                  [%1 %2])]
                        (db/prepare-local-tx-data @tx forms metadata 0 plan
                                                  initial options))
              dynamic-report
              (binding [db/*tx-compiler-observer*
                        (fn [event _] (swap! dynamic-events conj event))]
                (db/prepare-local-tx-data @tx forms metadata 0
                  (compile/compile-program (:ctx plan) forms) nil options))
              datoms  #(mapv (juxt :e :a :v datom/datom-tx datom/datom-added
                                   meta)
                             (:tx-data %))]
          (is (true? (::db/bound-operands? plan)))
          (is (= [:execute-patch] (mapv first @events)))
          (is (identical? plan (second (first @events))))
          (is (= :patch-idoc (db/compiled-request-route report)))
          (is (not (contains? report ::execute/max-eid-before)))
          (is (= (:max-eid @tx) (::execute/max-eid-before initial)))
          (is (= [:execute-dynamic] @dynamic-events))
          (is (= :compiled-dynamic (db/compiled-request-route dynamic-report)))
          (is (= (datoms dynamic-report) (datoms report)))
          (is (= (select-keys dynamic-report [:tempids :tx-meta])
                 (select-keys report [:tempids :tx-meta])))
          (is (= (select-keys (:db-after dynamic-report) [:max-eid :max-tx])
                 (select-keys (:db-after report) [:max-eid :max-tx])))
          (is (= values (mapv :v (:tx-data report))))
          (when (seq values)
            (is (= [false true] (mapv datom/datom-added (:tx-data report))))
            (is (= {:idoc/patch {:paths [[:n]]}}
                   (meta (last (:tx-data report))))))
          (is (identical? @tx (:db-before report)))
          (is (= metadata (:tx-meta report)))
          (is (= (inc (:max-tx @tx)) (:max-tx (:db-after report))))
          (is (= {:n 1} (:doc (d/entity @tx 1)))))))))

(deftest direct-patch-refreshes-the-writer-tx-after-a-peer-commit
  (let [dir  (u/tmp-dir (str "direct-patch-writer-" (random-uuid)))
        opts {:wal? true :background-sampling? false
              :snapshot-scheduler? false}]
    (try
      (with-open [peer (d/create-conn dir {:doc {:db/valueType :db.type/idoc}
                                         :value {:db/valueType :db.type/long}}
                        opts)]
        (d/transact! peer [{:db/id 1 :doc {:n 1} :value 0}])
        (with-open [connection (d/create-conn dir nil opts)]
          (let [peer-tx  (:max-tx (:db-after
                                    (d/transact! peer [[:db/add 1 :value 1]])))
                stale-tx (:max-tx @connection)
                paths    (atom [])
                forms    [[:db.fn/patchIdoc 1 :doc [[:set [:n] 2]]]]
                report   (binding [conn/*local-wal-tx-path-observer*
                                   #(swap! paths conj %)]
                           (#'conn/-transact! connection forms nil))]
            (is (< stale-tx peer-tx))
            (is (= [:patch-idoc] @paths))
            (is (= peer-tx (:max-tx (:db-before report))))
            (is (= (inc (long peer-tx)) (get (:tempids report) :db/current-tx)))
            (is (identical? @connection (:db-after report)))
            (is (= {:n 2} (:doc (d/entity @connection 1)))))))
      (finally (u/delete-files dir)))))

(deftest normalized-patch-operands-drive-owned-execution
  (with-open [cn (d/create-conn nil {:doc {:db/valueType :db.type/idoc}
                                   :other-doc {:db/valueType :db.type/idoc}}
                  {:background-sampling? false :snapshot-scheduler? false})]
    (d/transact! cn [{:db/id 1 :doc {:n 1}} {:db/id 2 :other-doc {:n 10}}])
    (d/with-transaction [tx cn]
      (let [source    [:db.fn/patchIdoc 1 :doc [[:set [:n] 2]]]
            forms     [source]
            plan      (db/prepare-admitted-request @tx forms {:strategy :patch})
            rewritten (assoc plan :entries
                             [[2 :other-doc [[:set [:n] 3]] source]])
            report    (db/prepare-local-tx-data @tx forms nil 0 rewritten)]
        (is (= [[2 :other-doc {:n 10} false] [2 :other-doc {:n 3} true]]
               (mapv (juxt :e :a :v datom/datom-added) (:tx-data report))))
        (is (identical? source (nth (first (:entries rewritten)) 3)))
        (is (= {:idoc/patch {:paths [[:n]]}} (meta (last (:tx-data report)))))
        (is (= {:n 1} (:doc (d/entity @tx 1))))))))

(deftest
  bound-plan-routing-rejects-unsupported-strategies-and-mismatched-provenance
  (with-open [cn (d/create-conn nil {:value {:db/valueType :db.type/long}}
                  {:background-sampling? false :snapshot-scheduler? false})]
    (d/transact! cn [{:db/id 1 :value 0}])
    (let [forms   [[:db/add 1 :value 7]]
          plan    (db/prepare-admitted-request @cn forms {:strategy :scalar})
          initial (db/->TxReport @cn @cn [] {} nil)
          events  (atom [])]
      (binding [db/*tx-compiler-observer* (fn [event _]
                                            (swap! events conj event))]
        (doseq [strategy [:scalar-operations :scalar-aliases :blind-insert
                          :mixed :ordered :dynamic]]
          (is (thrown-with-msg? IllegalArgumentException
                                #"Unsupported caller-bound transaction strategy"
                (db/prepare-local-tx-data @cn forms nil 0
                                          (assoc plan :strategy strategy))))))
      (is (empty? @events))
      (is (thrown-with-msg? AssertionError
                            #"Expected caller-bound transaction operands"
            (#'db/execute-bound-request initial
                                        (dissoc plan ::db/bound-operands?) {})))
      (is (thrown-with-msg? AssertionError
                            #"Caller-bound plan cannot enter the compiler route"
            (#'db/execute-compiled-request initial plan {})))
      (is (= 0 (:value (d/entity @cn 1)))))))

(deftest compiler-requests-preserve-resolver-overlays-on-success-and-failure
  (doseq [wal? [false true]]
    (with-open [cn (d/create-conn nil {:value {:db/valueType :db.type/long}
                                     :token {:db/valueType :db.type/string
                                             :db/unique :db.unique/value}}
                    {:wal? wal? :background-sampling? false
                     :snapshot-scheduler? false})]
      (d/transact! cn [{:db/id 1 :value 0 :token "taken"}])
      (d/with-transaction [tx cn]
        (d/transact! tx [[:db.fn/call (fn [_] [[:db/add 1 :value 1]])]])
        (let [before  @tx
              indexes (vec (:eavt before))]
          (d/transact! tx [[:db/add 1 :value 2] [:db/add 1 :value 3]])
          (is (= indexes (vec (:eavt before))))
          (is (= 3 (:value (d/entity @tx 1)))))
        (is (thrown? Exception
                     (d/transact! tx [{:token "free"} {:token "taken"}])))
        (is (nil? (d/entid @tx [:token "free"])))
        (d/abort-transact tx))
      (is (= 0 (:value (d/entity @cn 1)))))))
