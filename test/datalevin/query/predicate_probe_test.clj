(ns datalevin.query.predicate-probe-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.pipe :as pipe]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.plan :as p]
   [datalevin.query.plan.hash-join :as hj])
  (:import
   [org.eclipse.collections.impl.list.mutable FastList]))

(def ^:dynamic *database* nil)

(def ^:private long-label (apply str (repeat 600 "λ")))

(use-fixtures :once
  (fn [run]
    (let [schema   {:target/key {:db/valueType :db.type/ref}
                    :target/keys {:db/valueType :db.type/ref
                                  :db/cardinality :db.cardinality/many}
                    :target/value {:db/valueType :db.type/long}
                    :target/category {:db/valueType :db.type/ref}
                    :target/price {:db/valueType :db.type/double}
                    :target/label {:db/valueType :db.type/string}}
          data     (concat (for [i (range 10 510)]
                             (d/datom i :target/key (if (< (long i) 12) 1 2)))
                           ;; One target with the right reference lacks the init
                           ;; value.
                           (for [i (range 11 510)] (d/datom i :target/value 7))
                           (for [i (range 10 510)]
                             (d/datom i :target/label "writer"))
                           (for [i (range 10 510)]
                             (d/datom i :target/category (if (= i 10) 30 40)))
                           (for [i (range 600 605)] (d/datom i :target/key 3))
                           (for [i (range 3)
                                 [attr value] [[:target/key 4]
                                               [:target/value
                                                (+ 9007199254740992 i)]]]
                             (d/datom (+ 700 i) attr value))
                           [(d/datom 600 :target/value -7)
                            (d/datom 600 :target/price -0.0)
                            (d/datom 601 :target/price 1.5)
                            (d/datom 602 :target/price 3.0)
                            (d/datom 603 :target/price 4.0)
                            (d/datom 600 :target/label "writer")
                            (d/datom 601 :target/label "writer")
                            (d/datom 602 :target/label long-label)
                            (d/datom 603 :target/label "producer")])
          database (d/init-db data nil schema {:background-sampling? false})]
      (try (binding [*database* database] (run))
           (finally (d/close-db database))))))

(defn- hash-step
  ([attr] (hash-step attr :target/value))
  ([attr value-attr]
   (let [value-col #{value-attr '?v}
         target    [(p/map->InitStep {:attr value-attr :vars '[?t ?v]
                                      :cols ['?t value-col] :mcount 499})
                    (p/map->MergeScanStep
                      {:index 0 :attrs-v [[attr {:skip? false}]]
                       :cols ['?t value-col #{attr '?k}]})]]
     (p/map->HashJoinStep {:link {:type :_ref :attr attr :tgt '?t}
                           :link-e '?k :in-cols '[?k ?v] :in-size 30000
                           :tgt-size 1000000 :tgt-steps target}))))

(defn- planned [step]
  (get-in (join/annotate-sip-targets *database* [{:steps [step]}])
          [0 :steps 0]))

(deftest indexed-sip-eligibility
  (let [step    (hash-step :target/key)
        marked? #(get-in (planned %) [:tgt-steps 0 :sip-lookup])]
    (is (marked? step))
    (doseq [ineligible [(hash-step :target/keys)
                        (assoc step :tgt-size 1000)
                        (assoc-in step [:tgt-steps 0 :pred] pos?)
                        (assoc-in step [:tgt-steps 0 :result] [])
                        (assoc-in step [:tgt-steps 1 :result] [])
                        (assoc-in step [:tgt-steps 1 :index] 1)]]
      (is (not (marked? ineligible))))))

(defn- execute [database step rows pipeline?]
  (let [input (FastList. ^java.util.Collection (mapv object-array rows))
        out   (if pipeline?
                (let [sink (FastList.)]
                  (p/step-execute-pipe step database
                                       (pipe/list-tuple-pipe input) sink)
                  sink)
                (p/step-execute step database input))]
    (frequencies (map vec out))))

(defn- indexed-init-used? [database step rows]
  (let [input (FastList. ^java.util.Collection (mapv object-array rows))
        used? (volatile! false)]
    (hj/sip-hash-join-execute
      database (:link step) (:link-e step) (:in-cols step) (:tgt-steps step)
      input p/step-type
      (fn [context db steps]
        (vreset! used? (some? (:result (first steps))))
        (p/execute-steps context db steps)))
    @used?))

(deftest indexed-sip-preserves-the-join
  (let [plain   (hash-step :target/key)
        indexed (planned plain)]
    (doseq [[rows expected used?] [[[[1 7] [1 7] [1 9] [999 7]] 2 true]
                                   [[[2 7]] 498 false]
                                   [[[999 7]] 0 true]
                                   [[] 0 false]]]
      (is (= used? (indexed-init-used? *database* indexed rows)))
      (doseq [pipeline? [false true]]
        (let [reference (execute *database* plain rows pipeline?)]
          (is (= expected (reduce + (vals reference))))
          (is (= reference (execute *database* indexed rows pipeline?))))))
    (testing "the actual domain controls a cached plan after expansion"
      (binding [c/hash-join-max-probe-keys 1]
        (is (not (indexed-init-used? *database* indexed [[1 7] [999 7]]))))
      (binding [c/hash-join-min-input-size 2]
        (is (indexed-init-used? *database* indexed [[1 7] [1 7]]))
        (is (not (indexed-init-used? *database* indexed [[2 7] [2 7]])))))
    (testing "the indexed initialization retains predicates on the reference"
      (let [reject (assoc-in plain [:tgt-steps 1 :attrs-v 0 1 :pred] even?)]
        (is (empty? (execute *database* (planned reject) [[1 7]] false)))))
    (testing "a cached target with pending datoms uses the ordinary SIP scan"
      (let [view (:db-after (d/tx-data->simulated-report
                              *database* [{:target/key 999 :target/value 7}]))]
        (is (not (indexed-init-used? view indexed [[999 7]])))
        (is (= (execute view plain [[999 7]] false)
               (execute view indexed [[999 7]] false)))))))

(deftest materialized-key-domain
  (let [plain   (assoc-in (hash-step :target/key)
                          [:tgt-steps 0 :mcount] 20000)
        indexed (planned plain)
        rows    (into (vec (repeat 20000 [1 7]))
                      (map #(vector % 7)) (range 1000 2100))
        dense   (conj rows [2 7])]
    (testing "keys across a native batch and a short tail retain all rows"
      (is (indexed-init-used? *database* indexed rows))
      (doseq [pipe? [true false]]
        (is (= (execute *database* plain rows pipe?)
               (execute *database* indexed rows pipe?)
               {[1 7 11] 20000}))))
    (testing "a high-degree key can change the decision"
      (let [step (assoc-in indexed [:tgt-steps 0 :mcount] 12000)]
        (is (indexed-init-used? *database* step rows))
        (is (not (indexed-init-used? *database* step dense)))
        (is (= (execute *database* plain dense false)
               (execute *database* step dense false)))))))

(deftest captured-key-domain
  (let [source (p/map->OrJoinStep {:free-vars '[?k]})
        target (assoc (hash-step :target/key)
                      :link {:type :val-eq :var '?v :tgt '?t
                             :attrs {'?t :target/value}})
        marked (get-in (join/annotate-sip-targets
                         *database* [{:steps [source target]}])
                       [0 :steps 1])
        rows   (FastList. ^java.util.Collection
                          (mapv object-array [[1 7] [1 9] [1 7]]))
        domain (bits/bitmap64 [1 999])
        used?  (volatile! false)
        run    (fn [ctx db steps]
                 (vreset! used? (some? (:result (first steps))))
                 (p/execute-steps ctx db steps))]
    (is (= :target/key (:sip-target-attr marked)))
    (is (get-in marked [:tgt-steps 0 :sip-lookup]))
    (doseq [pipe? [true false]]
      (vreset! used? false)
      (let [out (if pipe?
                  (let [sink (FastList.)]
                    (hj/reusable-sip-hash-join-execute-pipe
                      *database* :target/key (:in-cols marked)
                      (:tgt-steps marked) (pipe/list-tuple-pipe rows)
                      sink domain p/step-type run)
                    sink)
                  (hj/reusable-sip-hash-join-execute
                    *database* :target/key (:in-cols marked)
                    (:tgt-steps marked) rows domain p/step-type run))]
        (is @used?)
        (is (= {[1 7 11] 2} (frequencies (map vec out))))))))

(defn- point-ranges [values]
  (mapv (fn [v] [[:closed v] [:closed v]]) values))

(deftest filtered-indexed-sip
  (let [step    (hash-step :target/key :target/label)
        plain   (assoc-in step [:tgt-steps 0 :range]
                          (point-ranges ["writer" long-label]))
        indexed (planned plain)
        ;; Two writer entities match each duplicate input. The giant string
        ;; matches once. A present but disallowed value and a missing key do
        ;; not.
        rows    [[3 "writer"] [3 "writer"] [3 long-label] [3 "producer"]
                 [999 "writer"]]]
    (is (indexed-init-used? *database* indexed rows))
    (doseq [pipeline? [false true]]
      (let [reference (execute *database* plain rows pipeline?)]
        (is (= 5 (reduce + (vals reference))))
        (is (= reference (execute *database* indexed rows pipeline?)))))
    (testing "the crossover uses the filtered scan's cardinality"
      (let [selective (-> step
                          (assoc-in [:tgt-steps 0 :range]
                                    (point-ranges ["producer"]))
                          (assoc-in [:tgt-steps 0 :mcount] 1))
            marked    (planned selective)]
        (is (get-in marked [:tgt-steps 0 :sip-lookup]))
        (is (not (indexed-init-used? *database* marked rows)))
        (is (= 1 (count (execute *database* marked rows false))))))
    (testing (clojure.core/str
               "only distinct closed point ranges with exact native "
               "equality are admitted")
      (doseq [ranges [[[[:closed "w"] [:open "z"]]]
                      (point-ranges ["writer" "writer"])
                      (point-ranges [(str (char 0xD800))])
                      :empty-range]]
        (is (nil? (get-in (planned (assoc-in step [:tgt-steps 0 :range] ranges))
                          [:tgt-steps 0 :sip-lookup])))))
    (testing "a reference-valued point filter keeps only its allowed entity IDs"
      (let [plain   (assoc-in (hash-step :target/key :target/category)
                              [:tgt-steps 0 :range]
                              (point-ranges [40 50]))
            indexed (planned plain)
            rows    [[1 30] [1 40] [1 40]]]
        (is (indexed-init-used? *database* indexed rows))
        (doseq [pipeline? [false true]]
          (let [reference (execute *database* plain rows pipeline?)]
            (is (= 2 (reduce + (vals reference))))
            (is (= reference (execute *database* indexed rows pipeline?)))))))
    (testing "an empty intersection produces no rows on either execution path"
      (let [numeric (planned (assoc-in (hash-step :target/key)
                                       [:tgt-steps 0 :range]
                                       (point-ranges [8 9])))]
        (is (indexed-init-used? *database* numeric [[1 7]]))
        (doseq [pipeline? [true false]]
          (is (empty? (execute *database* numeric [[1 7]] pipeline?))))))))

(deftest numeric-interval-on-a-secondary-posting-target
  (binding [c/hash-join-min-input-size 10]
    (let [target (assoc (hash-step :target/key :target/price) :tgt-size 499
                        :link {:type :val-eq :tgt '?t :attrs {'?t :target/key}
                               :var '?k})
          input  [[3 0.0] [3 1.5] [3 1.5] [3 3.0] [3 4.0]]]
      (doseq [[lo hi n] [[:closed :closed 4] [:open :closed 3]
                         [:closed :open 3] [:open :open 2]]
              pipeline? [false true]]
        (let [plain     (assoc-in target [:tgt-steps 0 :range]
                                  [[[lo 0.0] [hi 3.0]]])
              reference (execute *database* plain input pipeline?)]
          (binding [p/*explain* (volatile! {})]
            (is (= n (reduce + (vals reference))))
            (is (= reference (execute *database* (planned plain) input
                                      pipeline?)))
            (is
              (true? (:used? (first (:batched-hash-targets @p/*explain*))))))))
      (doseq [ranges [(point-ranges [1.5 3.0]) [[[:closed 0] [:closed 3]]]]]
        (is
          (nil? (:posting-target (planned (assoc-in target [:tgt-steps 0 :range]
                                                    ranges)))))))
    (testing
      "long bounds retain precision above the exact integer range of a double"
      (let [lo     9007199254740992
            hi     (+ lo 2)
            target (-> (hash-step :target/key)
                       (assoc :tgt-size 499 :link {:type :val-eq :tgt '?t
                                                   :attrs {'?t :target/key}
                                                   :var '?k})
                       (assoc-in [:tgt-steps 0 :range]
                                 [[[:open lo] [:open hi]]]))
            rows   (mapv #(vector 4 %) (range lo (inc hi)))]
        (is (:posting-target (planned target)))
        (doseq [pipeline? [false true]]
          (let [reference (execute *database* target rows pipeline?)]
            (is (= 1 (reduce + (vals reference))))
            (is (= reference (execute *database* (planned target) rows
                                      pipeline?)))))))))

(deftest non-sip-hash-target-with-known-keys
  (binding [c/hash-join-min-input-size 10]
    (let [plain   (-> (hash-step :target/key :target/label)
                      (assoc :tgt-size 499 :link {:type :val-eq :tgt '?t
                                                  :attrs {'?t :target/key}
                                                  :var '?k})
                      (assoc-in [:tgt-steps 0 :range]
                                (point-ranges ["writer" long-label])))
          indexed (planned plain)
          sparse  [[3 "writer"] [3 "writer"] [3 long-label] [3 "producer"]]]
      (is (= :target/key (get-in indexed [:posting-target :attr])))
      (doseq [[rows expected reason]
              [[sparse 5 nil]
               [[[2 "writer"]] 498 :dense-domain]
               [(vec (repeat 4096 [3 "writer"])) 8192 :input-limit]
               [(vec (repeat 4099 [3 "writer"])) 8198 :input-limit]
               [[[1.5 "writer"]] 0 :unsupported-key]]
              pipeline? [true false]]
        (let [reference (execute *database* plain rows pipeline?)]
          (is (= expected (reduce + (vals reference))))
          (binding [p/*explain*              (volatile! {})
                    p/*intermediate-counts?* false]
            (is (= reference (execute *database* indexed rows pipeline?)))
            (let [decision (first (:batched-hash-targets @p/*explain*))]
              (is (= reason (:reason decision)))
              (is (= (nil? reason) (:used? decision)))))))
      (testing "a signed integer value join can drive the filtered scan"
        (let [step (-> plain
                       (assoc-in [:link :attrs '?t] :target/value)
                       (assoc-in [:tgt-steps 1 :attrs-v 0 0] :target/value)
                       (assoc-in [:tgt-steps 1 :cols 2] #{:target/value '?k}))
              rows [[-7 "writer"] [-7 "writer"] [123 "writer"]]]
          (doseq [pipeline? [true false]]
            (binding [p/*explain* (volatile! {})]
              (let [result (execute *database* (planned step) rows pipeline?)]
                (is
                  (true? (:used? (first (:batched-hash-targets @p/*explain*)))))
                (is (= 2 (reduce + (vals result))))
                (is (= result (execute *database* step rows pipeline?))))))))
      (is (nil? (:posting-target (planned (assoc-in plain [:tgt-steps 0 :range]
                                                    nil)))))
      (is (nil? (:posting-target (planned (assoc-in plain [:link :var] '?v)))))
      (is (nil? (:posting-target (planned (assoc-in plain [:link :attrs '?t]
                                                    :target/keys)))))
      (let [pending (:db-after (d/tx-data->simulated-report
                                 *database*
                                 [{:target/key 3 :target/label "writer"}]))]
        (is (nil? (p/batched-hash-target pending indexed)))
        (is (= (execute pending plain sparse false)
               (execute pending indexed sparse false)))))))
