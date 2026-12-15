(ns datalevin.tx-auto-template-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.db.tx.execute :as execute]
   [datalevin.db.tx.template :as template]
   [datalevin.prepare :as prepare]
   [datalevin.prepared :as prepared])
  (:import
   [datalevin.db.tx.plan BlindEntity ScalarEntityRead ScalarMapRows
    TxParam]
   [org.eclipse.collections.impl.list.mutable FastList]))

(def context
  (prepare/->PrepareCtx
    {:value {:db/aid 3 :db/valueType :db.type/long}
     :text {:db/aid 4 :db/valueType :db.type/string}
     :key {:db/aid 5 :db/valueType :db.type/string
           :db/unique :db.unique/identity}}
    {} {:validate-data? true}))

(defn select-plan [registry context forms]
  (template/automatic-plan registry context forms
                           (template/automatic-key forms)))

(deftest automatic-blind-templates-reuse-one-layout-without-retaining-values
  (let [registry    (prepared/handle-cache)
        events      (atom [])
        first-input [(array-map :key "first" :value 1)]
        next-input  (FastList. ^java.util.Collection
                              [(array-map :key "second" :value 2)
                               (array-map :key "third" :value 3)])]
    (binding [template/*automatic-observer* #(swap! events conj [%1 %2])]
      (let [one      (select-plan registry context first-input)
            two      (select-plan registry context next-input)
            compiled (second (first @events))]
        (is (= :blind (:strategy one) (:strategy two)))
        (is (= [:compiled :hit] (mapv first @events)))
        (is (identical? compiled (second (second @events))))
        (is (every? #(instance? TxParam %)
                    (vals (:source (first (:operations compiled))))))
        (is (= [[:key "first" :value 1]]
               (mapv #(vec (.-attrs ^BlindEntity %)) (:entries one))))
        (is (= [[:key "second" :value 2] [:key "third" :value 3]]
               (mapv #(vec (.-attrs ^BlindEntity %)) (:entries two))))))))

(deftest typed-inserts-check-unique-values-and-correct-each-binding
  (let [registry (prepared/handle-cache)
        row      (array-map :key "first" :value 1 :text "a")
        other    (array-map :key "next" :value (int 2) :text "b")
        bind     #(select-plan registry context [row %])
        plan     (bind other)
        values   (.-attrs ^BlindEntity (second (:entries plan)))]
    (is (= :blind (:strategy plan)))
    (is (= [[:key "first"] [:key "next"]] (vec (:unique-avs plan))))
    (is (= [:key "next" :value 2 :text "b"] (vec values)))
    (is (instance? Long (.get ^FastList values 3)))
    (is (nil? (bind (assoc other :key "first"))))
    (is (nil? (bind (assoc other :key (apply str (repeat 101 "x"))))))
    (is (nil? (bind (assoc other :value "bad"))))
    (is (= :blind (:strategy (bind other))))))

(deftest prepared-insert-operations-bind-their-own-fields-in-order
  (let [ctx  (update context :schema assoc
                     :flag {:db/aid 6 :db/valueType :db.type/boolean}
                     :rate {:db/aid 7 :db/valueType :db.type/double})
        p    template/parameter
        tx   (template/prepare-template
               ctx [(array-map :text (p :label) :value (p :n))
                    (array-map :flag false :rate (p :factor))]
               {:batch? true})
        row  {:label "a" :n (int 4) :factor 2.5}
        plan (template/bind-template tx [row (assoc row :label "b")])]
    (is (= :blind (:strategy plan)))
    (is (= [[:text "a" :value 4] [:flag false :rate 2.5]
            [:text "b" :value 4] [:flag false :rate 2.5]]
           (mapv #(vec (.-attrs ^BlindEntity %)) (:entries plan))))
    (is (nil? (template/bind-template tx [row (assoc row :factor ##Inf)])))))

(deftest automatic-scalar-maps-retain-owned-rows-and-detect-dependencies
  (let [registry                (prepared/handle-cache)
        forms                   [(array-map :text "two" :db/id 2 :value 8)
                                 (array-map :text "one" :db/id 1 :value 7)]
        mutable                 (FastList. ^java.util.Collection forms)
        plan                    (select-plan registry context forms)
        mutable-plan            (select-plan registry context mutable)
        ^ScalarMapRows operands (:entries plan)]
    (is (= :scalar-map (:strategy plan) (:strategy mutable-plan)))
    (is (identical? forms (.-rows operands)))
    (is (= [2 1] (vec (.-eids operands))))
    (is (= 2 (.-max-eid operands)))
    (.set mutable 0 (assoc (first forms) :value 99))
    (is (= forms (.-rows ^ScalarMapRows (:entries mutable-plan))))
    (is (= 1 (.size registry)))
    (is (= :scalar-map-sequence (:strategy (select-plan registry context
                                         [(first forms)
                                          (assoc (second forms) :db/id 2)]))))
    (doseq [row [(assoc (second forms) :db/id (int 1))
                 (assoc (second forms) :value nil)
                 (array-map :db/id 1 :text "one" :value 7)
                 (with-meta (second forms) {:source :annotation})]]
      (is (nil? (select-plan registry context [(first forms) row]))))))

(deftest automatic-scalar-map-read-layout-is-shared-across-entity-ids
  (doseq [width [7 8 10]]
    (let [attrs
          (mapv #(keyword (str "field" %)) (range width))
          aids                       (range 3 (+ 3 width))
          schema
          (zipmap attrs (map #(hash-map :db/aid % :db/valueType
                                        :db.type/long) aids))
          ctx                        (assoc context :schema schema)
          registry                   (prepared/handle-cache)
          row
          (apply array-map :db/id 1 (mapcat #(vector % 0) (reverse attrs)))
          bind
          (fn [ids]
            (:entries (select-plan registry ctx
                                   (mapv #(assoc row :db/id %) ids))))
          ^ScalarMapRows first-batch (bind [1 2])
          ^ScalarMapRows next-batch  (bind [9 8 7])
          ^ScalarMapRows repeated    (bind [9 8 9 8 7])
          ^ScalarEntityRead layout   (.-read-layout first-batch)]
      (is (identical? layout (.-read-layout next-batch)))
      (is (identical? layout (.-read-layout repeated)))
      (if (= width 7)
        (is (nil? (or layout (.-read-ids repeated))))
        (do
          (is (identical? (.-eids first-batch) (.-read-ids first-batch)))
          (is (= [9 8 nil nil 7] (vec (.-read-ids repeated))))
          (is (= attrs (vec (.-names layout))))
          (is (= (reverse (range width)) (vec (.-operand-slots layout))))
          (is (= aids (vec (.-aids layout)))))))))

(deftest repeated-rows-retain-their-layout-and-invocation-local-dependencies
  (let [registry   (prepared/handle-cache)
        row        (fn [e v] (array-map :text (str v) :db/id e :value v))
        rows       [(row 7 1) (row 2 2) (row 7 3) (row 3 4) (row 2 5)]
        bound      (select-plan registry context rows)
        layout     (.get registry (template/automatic-key rows))
        ^ScalarMapRows operands
        (:entries bound)
        next-bound (select-plan registry context [(row 2 6) (row 2 7)])]
    (is (identical? layout (.get registry (template/automatic-key rows))))
    (is (= [:text :value] (mapv first (:fields layout))))
    (is (= 2 (:field-count layout)))
    (is (= 7 ((:entity layout) (first rows))))
    (is (= :scalar-map-sequence (:strategy bound) (:strategy next-bound)))
    (is (identical? rows (.-rows operands)))
    (is (= [:text :value] (vec (.-attributes operands))))
    (is (= [1 3 1 0 3] (vec (.-slot-bases operands))))
    (is (= 4 (.-slot-count operands)))
    (is (= 7 (.-max-eid operands)))
    (is (= 2 (.-max-eid ^ScalarMapRows (:entries next-bound))))
    (is (nil? (execute/execute-scalar-map-report
                {:db-after {:max-eid 6}} operands 100)))))

(deftest automatic-plans-refresh-options-and-handle-repeated-operands
  (let [registry (prepared/handle-cache)
        forms    [{:key "same"}]
        one      (select-plan registry context forms)
        changed  (assoc context :opts {:validate-data? false})
        two      (select-plan registry changed forms)]
    (is (some? one))
    (is (identical? changed (:ctx two)))
    (is (nil? (select-plan registry changed [{:key "same"} {:key "same"}])))
    (is (nil? (select-plan registry context
                           [{:db/id -1 :value 1} {:db/id -1 :value 2}])))
    (is (= :scalar-sequence (:strategy (select-plan registry context
                                         [[:db/add 1 :value 1]
                                          [:db/add 1 :value 2]]))))))

(deftest automatic-structural-declines-follow-schema-and-options
  (let [registry  (prepared/handle-cache)
        forms     [{:db/id 1 :value 2}]
        key       (template/automatic-key forms)
        ref-ctx   (assoc-in context [:schema :value :db/valueType] :db.type/ref)
        timed-ctx (assoc-in context [:opts :auto-entity-time?] true)]
    (is (nil? (select-plan registry ref-ctx forms)))
    (let [entry (.get registry key)]
      (is (some? entry))
      (is (nil? (select-plan registry ref-ctx [{:db/id 3 :value 4}])))
      (is (identical? entry (.get registry key))))
    (is (= :scalar-map (:strategy (select-plan registry context forms))))
    (is (nil? (select-plan registry timed-ctx forms)))
    (is (identical? timed-ctx (:ctx (.get registry key))))
    (is (= :scalar-map (:strategy (select-plan registry context forms))))
    (let [template (.get registry key)]
      (is (nil? (select-plan registry context
                             (conj forms {:db/id 3 :value nil}))))
      (is (identical? template (.get registry key)))
      (is (= :scalar-map (:strategy (select-plan registry context forms)))))))

(deftest automatic-matching-preserves-demand-and-rejection-boundaries
  (let [registry   (prepared/handle-cache)
        effects    (atom [])
        host       (proxy [Object clojure.lang.IMeta] []
                     (hashCode [] (swap! effects conj :hash) 0)
                     (toString [] (swap! effects conj :string) "host")
                     (meta [] (swap! effects conj :meta) nil))
        lazy-input (lazy-seq (swap! effects conj :lazy) (list {:value 1}))
        custom     (proxy [FastList] []
                     (iterator [] (swap! effects conj :iterator)
                               (throw (Exception.))))]
    (select-plan registry context [{:text "canonical"}])
    (doseq [forms [[{:text host}] [{:text "canonical"} {:value 2}]
                   [{:text "canonical"} [:db.fn/call host]]
                   [(with-meta {:text "canonical"} {:source :annotation})]
                   [[:db/add 1 :text host]] lazy-input custom]]
      (is (nil? (select-plan registry context forms))))
    (is (empty? @effects))
    ;; Valid programs may be retained even when a particular binding declines.
    (is (= 2 (.size registry)))))

(deftest late-correction-leaves-host-values-and-lazy-input-undemanded
  (let [calls      (atom [])
        host       (proxy [Object] []
                     (hashCode [] (swap! calls conj :hash) 0)
                     (toString [] (swap! calls conj :string) "opaque"))
        lazy-value (lazy-seq (swap! calls conj :lazy) (list 1))
        ctx        (assoc context :opts {:validate-data? false})
        registry   (prepared/handle-cache)]
    (doseq [blind? [false true]
            :let [p          (template/parameter :v)
                  definition (if blind? [{:text p}]
                               [[:db/add (template/parameter :e) :text p]])
                  program    (template/prepare-template ctx definition
                                                        {:batch? true})]
            opaque [host lazy-value]
            :let [rows  [{:e 1 :v "prefix"} {:e 2 :v 7} {:e 3 :v opaque}]
                  forms (template/materialize program rows)]]
      (is (nil? (template/bind-template program rows)))
      (is (nil? (select-plan registry ctx forms)))
      (when-not blind?
        (is (nil? (select-plan registry ctx (mapv #(hash-map :db/id (:e %) :text
                                                             (:v %)) rows))))))
    (is (nil? (select-plan registry ctx
                [(array-map :db/id 1 :value 0 :text "prefix")
                 (array-map :db/id 2 :value (int 7) host "mismatched key")])))
    (is (empty? @calls))))

(deftest automatic-blind-rows-bind-late-pure-corrections
  (let [registry (prepared/handle-cache)
        forms    [{:value 1} {:value (int 2)}]
        plan     (select-plan registry context forms)
        values   (mapv #(second (.-attrs ^BlindEntity %)) (:entries plan))]
    (is (= :blind (:strategy plan)))
    (is (= [1 2] values))
    (is (every? #(instance? Long %) values))
    (is (instance? Integer (:value (peek forms))))))

(deftest automatic-cache-has-the-shared-handle-bound
  (let [registry    (prepared/handle-cache)
        unsupported [{:db/id 1 :unknown 2}]
        attrs       (mapv #(keyword (str "field" %))
                          (range (inc prepared/max-handles)))
        context     (assoc context :schema (into {} (map-indexed
                                                     (fn [i attr]
                                                       [attr
                                                        {:db/aid (+ i 3)
                                                         :db/valueType
                                                           :db.type/long}])
                                                     attrs)))]
    (is (nil? (select-plan registry context unsupported)))
    (is (.containsKey registry (template/automatic-key unsupported)))
    (doseq [attr attrs] (is (some? (select-plan registry context [{attr 1}]))))
    (is (= prepared/max-handles (.size registry)))
    (is (not (.containsKey registry (template/automatic-key unsupported))))
    (is (not (.containsKey registry
                           (template/automatic-key [{(first attrs) 2}]))))))

(deftest automatic-blind-layout-preserves-wide-array-map-order
  (let [attrs   (mapv #(keyword (str "field" %)) (range 16))
        context (assoc context :schema (into {} (map-indexed
                                                 (fn [i attr]
                                                   [attr
                                                    {:db/aid (+ i 3)
                                                     :db/valueType
                                                       :db.type/long}])
                                                 attrs)))
        row     (apply array-map (mapcat #(vector % 1) attrs))
        plan    (select-plan (prepared/handle-cache) context [row])]
    (is (= :blind (:strategy plan)))
    (is (= (vec (mapcat #(vector % 1) attrs))
           (vec (.-attrs ^BlindEntity (first (:entries plan))))))))

(deftest
  automatic-scalar-operations-reuse-immutable-rows-and-snapshot-mutable-batches
  (let [registry     (prepared/handle-cache)
        rows         [[:db/add 1 :value 7] [:db/add 2 :value 8]]
        vector-plan  (select-plan registry context rows)
        mutable      (FastList. ^java.util.Collection rows)
        mutable-plan (select-plan registry context mutable)]
    (is (= :scalar-operations (:strategy vector-plan) (:strategy mutable-plan)))
    (is (identical? rows (:entries vector-plan)))
    (.set mutable 0 [:db/add 1 :value 99])
    (is (= rows (:entries mutable-plan)))
    (is (nil? (template/automatic-key [[:db/add 1 :value 1]
                                       {:text "different"}])))))
