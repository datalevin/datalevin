(ns datalevin.query.predicate-probe-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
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
    (testing (clojure.core/str
               "an eligible cached plan still respects the current domain "
               "and input limits")
      (binding [c/hash-join-max-probe-keys 1]
        (is (not (indexed-init-used? *database* indexed [[1 7] [999 7]]))))
      (binding [c/hash-join-min-input-size 2]
        (is (not (indexed-init-used? *database* indexed [[1 7] [1 7]])))))
    (testing "the indexed initialization retains predicates on the reference"
      (let [reject (assoc-in plain [:tgt-steps 1 :attrs-v 0 1 :pred] even?)]
        (is (empty? (execute *database* (planned reject) [[1 7]] false)))))
    (testing "a cached target with pending datoms uses the ordinary SIP scan"
      (let [view (:db-after (d/tx-data->simulated-report
                              *database* [{:target/key 999 :target/value 7}]))]
        (is (not (indexed-init-used? view indexed [[999 7]])))
        (is (= (execute view plain [[999 7]] false)
               (execute view indexed [[999 7]] false)))))))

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
