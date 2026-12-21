(ns datalevin.query.optimizer.posting-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.core :as d]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.execute.posting :as posting]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-acquisition :as acquisition]
   [datalevin.query.optimizer.posting :as optimizer]
   [datalevin.query.optimizer.pricing :as pricing]
   [datalevin.query.plan.physical-ir :as physical]
   [datalevin.query.plan.root-ir :as root]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(deftest observable-signal-and-disjoint-progress
  (let [short {:indexed 200 :hash 500}
        run   (fn [long-cost progress cost]
                (acquisition/signal-decision
                  short (assoc short :indexed long-cost) 0.9 progress
                  {:method :trial :cost cost}))
        value #(get-in % [:offers 0 :expected-saving] 0.0)
        skip  (run 200 nil 120)
        count (run 1000 nil 120)
        reuse (run 1000 #(- (double %) 40) 120)]
    (is (= [0.0 110.0 130.0] (mapv value [skip count reuse])))
    (is (= [:execute :execute :trial] (mapv :action [skip count reuse])))
    (is (= :execute (:action (run 1000 nil 110))))
    (is (= :trial (:action (run 1000 nil 109))))
    (is (= :execute (:action (run 1000 #(- (double %) 40) 130))))))

(def ^:private model
  {:short {:visits 1 :first-hit 1 :matches 1}
   :long-state {:visits 4 :first-hit 1 :matches 4}
   :accuracy 0.9 :positions 2 :budget 32})

(def ^:private rates
  {:unit 1 :cursor [0 2.5] :scalar [0 2.5] :batch [0 1 1]
   :posting 1 :ranks 2 :plan 1 :flat 1})

(defn- run [settings f]
  (pricing/call-with-prices
    (assoc rates :posting-trial (merge model (dissoc settings :arm)))
    (:arm settings :shared) f))

(def ^:private schema
  (zipmap [:lang :unused]
          (repeat {:db/valueType :db.type/long
                   :db/cardinality :db.cardinality/many})))

(def ^:private queries
  (mapv #(into (into [:find] %)
               '[:in $ [[?row ?p]] :where [?p :lang ?l] [(> ?l 0)]])
        '[[?row ?p] [?row ?p (count ?p) :with ?l] [?row ?p ?l]
          [?row ?p :with ?l] [?row ?p (count ?l)]]))

(def ^:private input (mapv #(vector % %) (range 1 257)))

(defn- compare-results [database query rows options]
  (let [expected (frequencies (d/q query database rows))]
    (run options
         (fn []
           (let [reader (d/prepare-q database query)
                 info   (d/explain {:run? true :evidence? true}
                                   query database rows)]
             (let [trace (atom {:work {} :observations [] :omitted 0})
                   got   (binding [evidence/*trace* trace]
                           (d/q query database rows))
                   event (some #(when (= :posting-trial (:quantity %)) %)
                               (:observations @trace))]
               (is (= expected (frequencies got)))
               (is (some? event))
               (is (= (:action event)
                      (get-in info [:posting-acquisition :action]))))
             (is (= expected (frequencies (reader [rows]))))
             (is (= expected (frequencies (:result info))))
             (:posting-acquisition info))))))

(deftest consumer-controls-purchase
  (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
    (binding [q/*cache?* false
              cache/*cache?* false]
      (d/transact! conn (mapv (fn [[id]] {:db/id id :lang [1 2 3 4]}) input))
      (d/with-read-transaction [db conn]
        (let [results (mapv #(compare-results db % input {}) queries)
              firsts (first results)]
          (is (= :execute (:action firsts)))
          (is (= 256 (:execution-visits firsts)))
          (is (= :indexed (:winner firsts)))
          (is (every? #(= :posting-trial (:action %)) (rest results)))
          (is (every? #(= :hash (:winner %)) (rest results)))
          (is (= :posting-trial
                 (:action (compare-results db (first queries) input
                                           {:expansion? true})))))
        (testing "progress changes the purchase, hash consumes no prefix"
          (let [q    (second queries)
                skip (compare-results db q input {:positions 8})
                buy  (compare-results db q input {:positions 8 :reuse? true})]
            (is (= :execute (:action skip)))
            (is (= :posting-trial (:action buy)))
            (is (= :hash (:winner buy)))
            (is (zero? (:reused-positions buy)))
            (is (zero? (:credit buy)))
            (doseq [limit [{:retain-limit 0} {:budget 0} {:budget 3}]]
              (let [opts   (merge {:positions 8 :reuse? true} limit)
                    result (compare-results db q input opts)]
                (is (= :execute (:action result)))
                (is (nil? (:trial result)))
                (is (zero? (:credit result)))))))
        (testing "only an exact required-branch zero proves emptiness"
          (let [query (assoc-in (first queries) [7 1] :unused)]
            (is (= :empty (:winner (compare-results db query input {}))))))
        (testing "an oversized expansion discards the partial segment"
          ;; Only the short outcome fits. A free read still buys it.
          (let [result (compare-results db (second queries) input
                                        {:reuse? true :budget 3 :arm :free})]
            (is (= 1 (get-in result [:offers 0 :evaluations])))
            (is (< 11.60 (double (get-in result [:offers 0 :expected-saving]))
                   11.62))
            (is (= :budget (get-in result [:trial :reason])))
            (is (= 3 (get-in result [:trial :visits])))
            (is (zero? (:reused-positions result)))
            (is (= 1024 (:execution-visits result))))))
      (d/transact! conn
        [[:db/retract 1 :lang 2] [:db/retract 1 :lang 3]
         [:db/retract 1 :lang 4]])
      (testing "duplicates and equal keys straddling the segment"
        (let [rows (into [[1 1] [1 1] [2 1] [3 1]] (subvec input 3))]
          (doseq [query (rest queries)]
            (let [keep (compare-results @conn query rows {:reuse? true})
                  drop (compare-results @conn query rows
                                        {:reuse? true :retain-limit 0})]
              (is (= :indexed (:winner keep) (:winner drop)))
              (is (= 2 (:reused-positions keep)))
              (is (pos? (:credit keep)))
              (is (= :retention-limit (:fallback drop)))
              (is (= 0 (:reused-positions drop)))
              (is (= 2 (- (long (:execution-visits drop))
                          (long (:execution-visits keep)))))))))
      (testing "missing sampled keys cannot discharge the suffix"
        (let [rows   (into [[1 300] [2 301]] (subvec input 2))
              result (compare-results @conn (second queries) rows
                                      {:reuse? true})]
          (is (= :indexed (:winner result)))
          (is (= 0 (get-in result [:trial :visits])))
          (is (= 2 (:reused-positions result)))
          (is (= 1016 (:execution-visits result))))))))

(deftest price-only-uncovered-positions
  (with-open [conn (d/create-conn nil schema {:cache-limit 0})]
    (let [query (second queries)
          rows  (mapv (fn [[i]] [i 1]) input)]
      (d/transact! conn [{:db/id 1 :lang [1]}])
      (d/with-read-transaction [db conn]
        (let [done (compare-results db query rows
                                    {:positions 256 :budget 256
                                     :reuse? true :arm :free})]
          (is (= :indexed (:winner done)))
          (is (zero? (get-in done [:prices :indexed])))
          (is (= 256 (:reused-positions done)))
          (is (zero? (:execution-visits done)))))
      (d/transact! conn [{:db/id 1 :lang (vec (range 1 1001))}
                         {:db/id 3 :lang (vec (range 1 101))}])
      (d/with-read-transaction [db conn]
        (let [opts {:budget 1000}
              full (compare-results db query input opts)
              part (compare-results db query input (assoc opts :reuse? true))
              cost (double (get-in full [:prices :indexed]))]
          (is (= 1000 (get-in part [:trial :visits])))
          (is (== (* 254 (/ cost 256)) (get-in part [:prices :indexed])))
          (is (= :hash (:winner part)))
          (is (zero? (:credit part))))))))

(deftest measured-posting-replay
  (with-open [conn (d/create-conn nil schema {:cache-limit 0})]
    (d/transact! conn [{:db/id 1 :lang [1 2 3 4]}])
    (d/with-read-transaction [db conn]
      (let [profile (assoc rates :posting-trial model :replay-id :fixture)
            explain (fn [arm settings query rows]
                      (pricing/call-with-prices
                        settings arm
                        #(:posting-acquisition (d/explain {} query db rows))))
            query   (second queries)
            shared  (explain :shared profile query input)
            key     (get-in shared [:offers 0 :measurement-key])
            priced  (assoc profile :measured {key 42})
            replay  #(explain :measured priced %1 %2)]
        (is (some? key))
        (is (= 42.0 (get-in (replay query input) [:offers 0 :q])))
        (doseq [[form rows] [[(first queries) input]
                             [(conj (pop query) '[(> ?l 1)]) input]
                             [query (assoc-in input [0 0] 99)]
                             [query (vec (reverse input))]]]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo
                                #"Missing measured acquisition"
                                (replay form rows))))))))

(deftest prefix-validation
  (with-open [^Closeable conn (d/create-conn nil schema)]
    (d/transact! conn [{:db/id 1 :lang [-2 -1 1 2]}])
    (let [spec   {:attr :lang :need :multiplicity :key-slot 1 :test ['> 0]}
          rows   [[1 1] [2 1]]
          resume (d/with-read-transaction [db conn]
                   (let [trial  (posting/trial db spec rows 8)
                         resume (:resume trial)]
                     (is (= [[1 1 2] [2 1 2]] (:rows (resume db spec rows))))
                     (is (nil? (resume db spec [[2 1] [1 1]])))
                     (is (nil? (resume db spec [[1 1]])))
                     (testing "retention is per output row across the prefix"
                       (let [ids  (assoc spec :need :bindings)
                             over (posting/trial db ids rows 8 3)
                             fit  (posting/trial db ids rows 8 4)]
                         (is (= :retention-limit (:fallback over)))
                         (is (= 8 (:visits over)))
                         (is (nil? (:resume over)))
                         (is (= 4 (count (:rows ((:resume fit) db ids rows)))))
                         (is (some? (:resume
                                      (posting/trial db spec rows 8 2))))))
                     (doseq [change [{:need :existence} {:key-slot 0}
                                     {:attr :unused} {:test ['> 1]}]]
                       (is (nil? (resume db (merge spec change) rows))))
                     resume))]
      (d/transact! conn [[:db/add 1 :lang 3]])
      (d/with-read-transaction [db conn]
        (is (nil? (resume db spec rows)))
        (let [result (posting/execute
                       {:sources {'$ db}}
                       {:method :indexed :input rows :spec spec
                        :decision {:credit 40.0} :resume resume})]
          (is (= [[1 1 3] [2 1 3]]
                 (get-in result [:fused-aggregation :rows]))))))))

(deftest posting-layout-must-bind-the-actual-branch
  (let [spec    {:attr :lang :need :existence :columns '[?row ?p]
                 :hidden #{} :key-slot 1 :value '?l :test ['> 0]}
        program (root/posting :indexed spec)
        bind    (fn [ir]
                  (#'optimizer/bind-posting
                    {:spec spec :method :indexed :physical-ir ir}
                    (physical/analyze ir)))]
    (is (some? (bind program)))
    (is (nil? (bind (assoc-in program [:operators 0 :attribute] :other))))
    (is (nil? (bind (assoc-in program [:operators 0 :key-slot] 0))))
    (is (nil? (bind (assoc-in program [:sink :op] :bindings))))))

(deftest presence-pays-for-actual-first-hit-work
  (with-open [^Closeable conn (d/create-conn nil schema)]
    (d/transact! conn [{:db/id 1 :lang [-2 -1 1 2]}
                       {:db/id 2 :lang [-3 -2 -1]}])
    (d/with-read-transaction [db conn]
      (let [spec {:attr :lang :need :existence :key-slot 0 :test ['> 0]}
            rows [[1] [2] [3]]
            full (posting/indexed db spec rows nil)
            paid (posting/trial db spec rows 7)]
        (is (= [[1]] (:rows full)))
        (is (= 6 (:visits full) (:required-visits paid)))
        (is (= 7 (:visits paid)))
        (is (= [[1]] (:rows ((:resume paid) db spec rows))))))))
