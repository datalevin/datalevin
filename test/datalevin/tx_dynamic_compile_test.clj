(ns datalevin.tx-dynamic-compile-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.db.tx.compile :as compile]
   [datalevin.prepare :as prepare]))

(def context (prepare/->PrepareCtx {:doc {:db/valueType :db.type/idoc}} {} {}))

(deftest opaque-program-compilation-does-not-demand-input-or-values
  (let [effects (atom [])
        input   (reify clojure.lang.Sequential clojure.lang.Seqable
                  (seq [_] (swap! effects conj :seq)
                       (throw (AssertionError. "speculative demand"))))
        program (compile/compile-tx context input {:dynamic? true})]
    (is (= :dynamic (:strategy program)))
    (is (identical? input (:entries program)))
    (is (identical? context (:ctx program)))
    (is (empty? @effects))))

(deftest dynamic-programs-carry-only-proven-ordinary-declines
  (let [ctx
        (prepare/->PrepareCtx {:n {:db/aid 1 :db/valueType :db.type/long}}
                              {} {})
        prefix       (mapv #(vector :db/add 1 :n %) (range 32))
        compile-plan #(compile/compile-tx ctx % {:dynamic? true})
        marked?      (fn [forms]
                       (let [plan (compile-plan forms)]
                         (is (= :dynamic (:strategy plan)))
                         (is (identical? forms (:entries plan)))
                         (:ordinary-preflight-declined? plan)))
        late-call    (conj prefix [:db.fn/call identity])
        effects      (atom [])
        opaque       (proxy [Object clojure.lang.IMeta] []
                       (meta [] (swap! effects conj :meta) nil))]
    (is (marked? late-call))
    (let [forms (conj prefix [:db/add [:key "one"] :unknown [1 2]])]
      (is (marked? forms))
      (doseq [input [forms (org.eclipse.collections.impl.list.mutable.FastList.
                             ^java.util.Collection forms)]]
        (let [admitted (compile/compile-tx ctx input {:scalar-admission? true})
              fallback (:fallback admitted)]
          (is (= :dynamic (:strategy fallback)))
          (is (identical? input (:entries fallback)))
          (is (= (identical? input forms)
                 (boolean (:ordinary-preflight-declined? fallback)))))))
    (let [value (lazy-seq (swap! effects conj :value) [1])]
      (is (marked? (conj prefix [:db/add 1 :n value])))
      (is (marked? (conj prefix {:db/id 1 :n value}))))
    ;; The explicit-additions preflight already rejected the annotated tail,
    ;; even though the untyped, ordinary prefix stops the ordered rule first.
    (is (marked? [[:db/add 1 :unknown 1 7] (with-meta [:db/add 2 :n 2]
                                                      {:app/x 1})]))
    (is (not (marked? [[:db/add 0 :unknown 7]])))
    (is (not (marked? [{:db/id 0 :unknown 7}])))
    (is (not (marked? (with-meta prefix {:caller true}))))
    (is (not (marked? (conj prefix opaque [:db.fn/call identity]))))
    (is (not (marked? (lazy-seq (swap! effects conj :root) late-call))))
    (let [mutable (org.eclipse.collections.impl.list.mutable.FastList.
                    ^java.util.Collection late-call)]
      (is (not (marked? mutable))))
    (is (empty? @effects))))

(deftest request-shapes-never-bind-opaque-ids
  (let [effects (atom [])
        host    (proxy [Number] []
                  (longValue [] (swap! effects conj :long) 1)
                  (intValue [] 1) (doubleValue [] 1.0) (floatValue [] 1.0))]
    (is (nil? (compile/literal-request-shape [{:db/id host :value 1}])))
    (is (nil? (compile/literal-request-shape
                [{:db/id 9223372036854775808N :value 1}])))
    (is (= :blind (compile/literal-request-shape [{:value host}])))
    (is (= :blind (compile/literal-request-shape [{:db/id "new" :value host}])))
    (is (= :scalar-operations (compile/literal-request-shape
                                [[:db/add 1 :value host]])))
    (is (empty? @effects))))

(deftest patch-plans-retain-inert-operations-without-document-reads
  (let [effects    (atom [])
        operations [[:set [:n] 2]]
        source     [:db.fn/patchIdoc 1 :doc operations]
        program
        (compile/compile-patch-region context source 1 :doc operations)
        operation  (first (:entries program))]
    (is (= :patch (:strategy program)))
    (is (= :patch (compile/literal-request-shape [source])))
    (is (= :patch (:strategy (compile/compile-tx context [source]))))
    (is (nil? (compile/compile-tx context
                [[:db.fn/patchIdoc 1 :doc {:n 1} operations]]
                {:request-shape :patch :ordered? false})))
    (is (identical? source (nth operation 3)))
    (is (identical? operations (nth operation 2)))
    (is (nil? (compile/compile-patch-region
                (assoc-in context [:schema :doc :db.attr/preds] 'user/pred?)
                source 1 :doc operations)))
    (is (empty? @effects))))

(deftest patch-shape-hints-validate-only-patch-syntax-without-binding-or-demand
  (let [effects    (atom [])
        operations [[:set [:n] 2]]
        host       (proxy [Number] []
                     (longValue [] (swap! effects conj :id) 1)
                     (intValue [] 1) (doubleValue [] 1.0) (floatValue [] 1.0))]
    (doseq [options [{} {:request-shape :patch} {:literal-shape :patch}]
            eid [1 (int 1) 1N]]
      (let [source [:db.fn/patchIdoc eid :doc operations]
            plan   (compile/compile-tx context [source] options)]
        (is (= :patch (:strategy plan)))
        (is (instance? Long (ffirst (:entries plan))))
        (is (identical? source (nth (first (:entries plan)) 3)))
        (is (identical? operations (nth (first (:entries plan)) 2)))))
    (doseq [options [{:request-shape :patch} {:literal-shape :patch}]
            input [[[:db.fn/patchIdoc 1 :doc {:n 1} operations]]
                   [[:db.fn/patchIdoc 1 :doc operations]
                    [:db.fn/patchIdoc 2 :doc operations]]
                   [[:db/add 1 :doc operations]]
                   [[:db.fn/patchIdoc host :doc operations]]
                   (lazy-seq (swap! effects conj :forms)
                             (list [:db.fn/patchIdoc 1 :doc operations]))]]
      (is (nil? (compile/compile-tx context input
                                    (assoc options :ordered? false)))))
    (is (empty? @effects))))

(deftest lazy-patches-decline-before-demand-or-schema-authorization
  (let [calls  (atom [])
        ops    (lazy-seq (swap! calls conj :demand) (list [:set [:n] 2]))
        source [:db.fn/patchIdoc 1 :doc ops]]
    (is (= :patch (compile/literal-request-shape [source])))
    (is (nil? (compile/compile-patch-region context source 1 :doc ops)))
    (doseq [hint [{} {:request-shape :patch} {:literal-shape :patch}]]
      (is (nil? (compile/compile-tx context [source] hint))))
    (is (empty? @calls))))
