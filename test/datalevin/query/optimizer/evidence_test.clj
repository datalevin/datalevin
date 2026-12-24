(ns datalevin.query.optimizer.evidence-test
  (:require
   [clojure.edn :as edn]
   [clojure.test :refer [deftest is testing use-fixtures]]
   [datalevin.binding.cpp.cardinality :as card]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.pipe :as pipe]
   [datalevin.query :as q]
   [datalevin.query.cache :as cache]
   [datalevin.query.optimizer.acquisition :as acq]
   [datalevin.query.optimizer.allowance :as allowance]
   [datalevin.query.optimizer.count-anchor :as anchor]
   [datalevin.query.optimizer.evidence :as ev]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-build.scan :as scan]
   [datalevin.query.optimizer.population :as pop]
   [datalevin.query.optimizer.range :as ranges]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.pipeline :as pipeline]
   [datalevin.storage.scan :as scans]
   [datalevin.test.core :refer [db-fixture]])
  (:import
   [java.io Closeable]))

(use-fixtures :each db-fixture)

(def schema
  {:score {:db/valueType :db.type/long}
   :rank  {:db/valueType :db.type/long}
   :owner {:db/valueType :db.type/ref}})

(defn- database []
  (d/create-conn nil schema {:wal? false :cache-limit 0}))

(deftest known-entity-evidence-counts-only-the-requested-attribute
  (let [schema (assoc schema
                      :missing {:db/valueType :db.type/long}
                      :tags    {:db/valueType   :db.type/string
                                :db/cardinality :db.cardinality/many})]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :rank 7 :score 10 :owner 2 :x 1 :y 2}
                         {:db/id 2 :rank 9 :tags ["a" "b" "c"] :x 3}])
      (let [db       @conn
            fact     (fn [db e attr cap]
                       (ev/scan-evidence db e {:attr attr} cap))
            summary  (juxt :kind :value)
            explain  (fn [query attr]
                       (let [plan (d/explain {:evidence? true} query db)]
                         (first (filter #(= attr (:attr %))
                                        (get-in plan
                                                [:evidence :observations])))))]
        (testing "other attributes and other entities contribute no entries"
          (is (= [:exact 1] (summary (fact db 1 :rank 1))))
          (is (= [:exact 0] (summary (fact db 1 :missing 10))))
          (is (ev/proven-empty? (fact db 1 :tags 10)))
          (is (ev/proven-empty? (fact db 1 :unknown 10)))
          (is (= [:exact 3] (summary (fact db 2 :tags 10))))
          (is (= [:lower-bound 2] (summary (fact db 2 :tags 2)))))
        (testing "explain reports the same entity-attribute scope"
          (let [present '[:find ?r ?s :where [1 :rank ?r] [1 :score ?s]]
                absent  '[:find ?r ?s :where [1 :missing ?r] [1 :score ?s]]
                fields  (juxt :entity :scope :kind :value)]
            ;; A direct projection needs no counts. Ordering still asks
            ;; the general planner to compare the two attribute scans.
            (doseq [[form attr n] [[present :rank 1] [absent :missing 0]]]
              (let [plan (d/explain {:evidence? true} form db)
                    path [:selected-plan-alternative :physical-ir :input :op]]
                (is (= :bound-projection (get-in plan path)))
                (is (empty? (get-in plan [:evidence :observations]))))
              (is (= [1 :entity-attribute :exact n]
                     (fields (explain (into form '[:order-by [?r :asc]])
                                      attr)))))
            (is (= #{[7 10]} (d/q present db)))
            (is (empty? (d/q absent db)))))
        (testing "simulated additions and retractions stay in their view"
          (let [view (:db-after
                       (d/tx-data->simulated-report
                         db [[:db/retract 1 :rank 7]
                             [:db/add 1 :missing 42]
                             [:db/add 1 :new-attr 33]
                             [:db/retract 2 :tags "a"]]))]
            (is (ev/proven-empty? (fact view 1 :rank 10)))
            (is (= [:exact 1] (summary (fact view 1 :missing 10))))
            (is (= [:exact 1] (summary (fact view 1 :new-attr 10))))
            (is (ev/proven-empty? (fact db 1 :new-attr 10)))
            (is (= [:exact 2] (summary (fact view 2 :tags 10))))
            (is (= [:lower-bound 1] (summary (fact view 2 :tags 1))))
            (is (= [:exact 3] (summary (fact db 2 :tags 10))))))))))

(deftest scan-scope-and-certainty
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :score 1}
                       {:db/id 2 :score 2}
                       {:db/id 3 :score 3}])
    (let [db     @conn
          clause {:attr :score :range [[[:open 1] [:open 3]]]}
          read!  (fn [cap] (ev/scan-evidence db '?e clause cap))]
      (testing "inclusive span counts are independent of residual tests"
        (is (= {:inclusive-spans [[1 3]]} (:scope (read! 4))))
        (is (= [:exact 3] ((juxt :kind :value) (read! 4))))
        (is (= [:lower-bound 2] ((juxt :kind :value) (read! 2))))
        (is (= [:lower-bound 1] ((juxt :kind :value) (read! 1))))
        (is (= :entity-attribute
               (:scope (ev/scan-evidence db 1 clause 4)))))
      (testing "reaching the cap leaves the second interval unopened"
        (let [query {:attr :score :range [[[:closed 1] [:closed 1]]
                                          [[:closed 3] [:closed 3]]]}
              seen  (atom nil)
              view  (ev/with-acquisition-policy
                      db :observe #(do (reset! seen (:native-quote %)) :count))
              read! #(ev/scan-evidence view '?e query %)]
          (is (= {:method :range-count :work {:range-requests 2}}
                 (:quote (read! 1)) @seen))
          (is (= 1 (get-in (read! 1) [:work :range-requests])))
          (is (= 2 (get-in (read! 4) [:work :range-requests])))))
      (testing "only the live view can prove absence"
        (let [view (ev/with-estimator db :stale (constantly 400))
              fact (ev/scan-evidence view '?e {:attr :score :val 4} 10)]
          (is (ev/proven-empty? fact))
          (is (= :existence-probe (:source fact)))
          (is (not (ev/proven-empty? (assoc fact :kind :estimate))))
          (is (not (ev/proven-empty? (assoc fact :kind :unknown))))
          (is (not (ev/proven-empty? (assoc fact :quantity :star-rows)))))
        (is (ev/proven-empty?
              (ev/scan-evidence db '?e {:attr :score :range :empty-range} 1))))
      (testing "a simulated transaction has its own index contents"
        (let [view (:db-after (d/tx-data->simulated-report
                                db [[:db/add 1 :score 4]]))
              fact (fn [n]
                     (ev/scan-evidence view '?e {:attr :score :val n} 10))]
          (is (= 1 (:value (fact 4))))
          (is (ev/proven-empty? (fact 1)))
          (is (= 2 (:value (ev/scan-evidence view '?e clause 4))))
          (is (= 3 (:value (read! 4)))))))))

(deftest point-probes-match-complete-giant-values
  (let [schema  {:text {:db/valueType :db.type/string}}
        prefix  (.repeat "shared" 200)
        a       (str prefix "a")
        b       (str prefix "b")
        missing (str prefix "missing")
        fact    (fn [db v]
                  (ev/scan-evidence db '?e {:attr :text :val v} 10))]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :text a}
                         {:db/id 2 :text b}
                         {:db/id 3 :text b}])
      (let [db      @conn
            view    (ev/with-estimator db :stale (constantly 9))
            summary (juxt :kind :value)]
        (testing "an absent value can share a prefix with stored giants"
          (is (ev/proven-empty?
                (ev/population view '?e {:attr :text :val missing})))
          (doseq [source [db view]]
            (let [absent (fact source missing)]
              (is (ev/proven-empty? absent))
              (is (= :existence-probe (:source absent))))))
        (testing "a match after the first colliding value is still present"
          (is (= [:exact 2] (summary (fact db b))))
          (is (= [:estimate 9] (summary (fact view b)))))
        (testing "simulated writes can add attributes and replace values"
          (let [tx      [[:db/add 1 :text missing] [:db/add 1 :new-text b]]
                overlay (:db-after (d/tx-data->simulated-report db tx))
                priced  (ev/with-estimator overlay :stale (constantly 9))
                clause  {:attr :new-text :val b}]
            (is (ev/proven-empty? (fact priced a)))
            (is (= [:estimate 9] (summary (fact priced missing))))
            (is (= [:exact 1]
                   (summary (ev/scan-evidence overlay '?e clause 10))))
            (is (= [:estimate 9]
                   (summary (ev/scan-evidence priced '?e clause 10))))
            (is (ev/proven-empty? (ev/scan-evidence view '?e clause 10)))
            (is (= [:exact 1] (summary (fact db a))))))))))

(deftest scan-eligibility-precedes-estimation
  (let [schema {:body {:db/valueType :db.type/string :db/noindex true}}
        point  {:attr :body :val "stored"}
        calls  (atom 0)
        error  (fn [f]
                 (try (f) nil
                      (catch clojure.lang.ExceptionInfo ex
                        (:error (ex-data ex)))))]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :body "stored"}])
      (let [db   @conn
            view (ev/with-estimator db :prior (fn [_] (swap! calls inc)))]
        (doseq [source [db view]]
          (doseq [clause [point
                          {:attr :body}
                          {:attr :body :range :empty-range}]]
            (is (= :query/unindexed-attribute
                   (error #(ev/scan-evidence source '?e clause 10)))))
          (is (= :query/unindexed-attribute
                 (error #(ev/index-count source nil point 10))))
          (is (= :query/unindexed-attribute
                 (error #(ev/population source '?e point))))
          (is (= [:entity-attribute :exact 1]
                 ((juxt :scope :kind :value)
                  (ev/scan-evidence source 1 point 10)))))
        (is (zero? @calls))))))

(deftest scan-price-and-population
  (with-open [^Closeable conn (database)]
    (let [n (inc (long c/init-exec-size-threshold))]
      (d/transact! conn (mapv (fn [i] {:score i}) (range n)))
      (let [view  (ev/with-estimator
                    @conn :low
                    (fn [{:keys [quantity]}]
                      (case quantity :scan-entries 0 :star-rows 23 nil)))
            nodes (scan/update-nodes
                    view '{?e {:free [{:attr :score :var ?v}] :bound []}})
            plan  (scan/base-plan view nodes '?e)
            init  (first (:steps plan))]
        (is (= 1 (get-in nodes ['?e :mcount])))
        (is (not (scan/within-scan-limit? view nodes (dec n))))
        (is (scan/within-scan-limit? view nodes n))
        (is (= n (:mcount init)))
        (is (nil? (:result init)))
        (is (seq (:sample init)))
        (is (= 23 (:size plan)))))))

(deftest whole-attribute-evidence-needs-an-unrestricted-live-count
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 1 :score 10}
                       {:db/id 2 :rank 2 :score 20}
                       {:db/id 3 :rank 2 :score 30}])
    (let [db      @conn
          graph   '{?e {:bound [{:attr :rank :val 1}]
                        :free  [{:attr :score :var ?s}]}}
          price   #(scan/update-nodes % graph)
          model   (ev/with-estimator
                    db :high #(when (= :score (:attr %)) 100))
          catalog (ev/with-provider
                    db :catalog
                    #(when (= :score (:attr %)) {:kind :exact :value 100}))
          probe   (ev/with-acquisition-policy
                    db :probe #(when (= :score (:attr %)) :probe))
          priced  (price model)]
      (testing "a losing scan's live count survives an advisory price"
        (is (= 100 (get-in priced '[?e :free 0 :count])))
        (is (= {:score 3} (scan/attribute-rows priced)
               (scan/attribute-rows (price db)))))
      (testing "a supplied price or a presence probe cannot supply rows"
        (is (empty? (scan/attribute-rows (price catalog))))
        (is (empty? (scan/attribute-rows (price probe))))
        (is (empty? (scan/attribute-rows (scan/update-nodes catalog priced)))))
      (testing "entity, point, residual and capped range scopes"
        (let [span    [[[:closed 0] [:closed 40]]]
              bounded (scan/update-nodes
                        db (assoc-in graph '[?e :free 0 :range] span))
              entity  (scan/update-nodes db {1 (graph '?e)})
              checked (scan/update-nodes
                        db (assoc-in graph '[?e :free 0 :pred] pos?))]
          (is (= :lower-bound (get-in bounded ['?e :free 0 ::scan/count-kind])))
          (is (every? (comp empty? scan/attribute-rows)
                      [bounded entity checked]))))
      (testing "recounting replaces the previous proof"
        (d/transact! conn [{:score 40}])
        (is (= {:score 4} (scan/attribute-rows
                            (scan/update-nodes @conn priced))))
        (d/transact! conn [[:db/retract 1 :rank 1]])
        (let [empty-node (scan/update-nodes @conn priced)]
          (is (empty? (scan/attribute-rows empty-node)))
          (is (nil? (scan/exact-root-count (empty-node '?e))))
          (is (not (scan/within-scan-limit? @conn empty-node 4))))))))

(deftest projection-sampling-needs-live-counts
  (with-open [^Closeable conn (database)]
    (let [n     (+ 11 (long c/init-exec-size-threshold))
          rows  (mapcat (fn [^long i]
                          [{:db/id i :score i}
                           {:db/id (+ n i) :rank 8 :owner i}])
                        (range 1 (inc n)))
          query (fn [r attr]
                  [:find '?e '?s :where ['?e :rank r]
                   '[?e :owner ?o] ['?o attr '?s]])]
      (d/transact! conn (into [{:db/id 1 :rare 11}
                               {:db/id (inc (* 2 n)) :rank 9 :owner 1}]
                              rows))
      (let [db      @conn
            predict (fn [a value]
                      (ev/with-estimator
                        db :prior
                        (fn [{:keys [quantity attr]}]
                          (when (and (= quantity :scan-entries)
                                     (= attr a))
                            value))))
            explain (fn [q view] (d/explain {:evidence? true} q view))
            facts   #(get-in % [:evidence :observations])
            star    (fn [report e]
                      (some #(when (and (= :star-rows (:quantity %))
                                        (= e (:entity %))
                                        (not= :unknown (:kind %))) %)
                            (facts report)))
            broad   (query 8 :score)
            narrow  (query 9 :score)
            native  (explain broad db)
            sample  #(get-in (star % '?o) [:work :sample-rows])]
        (testing "a scan price of one cannot suppress the other sample"
          (is (= c/init-exec-size-threshold (sample native)))
          (is (= n (:value (star native '?e))))
          (is (nil? (:derived-from (star native '?e))))
          (doseq [value [0 1]]
            (let [view   (predict :rank value)
                  report (explain broad view)
                  anchor (star report '?e)
                  origin {:quantity :scan-entries :source :prior :entity '?e
                          :attr :rank :value value :price 1}]
              (is (nil? (:deferred-base-samples report)))
              (is (= :sampled (:acquisition (star report '?o))))
              (is (= (sample native) (sample report)))
              (is (= [:native :estimate 1]
                     ((juxt :source :kind :value) anchor)))
              (is (= origin (:derived-from anchor)))
              (is (some #(and (= :join-rows (:quantity %))
                              (= :native (:source %))
                              (= origin (:derived-from %)))
                        (facts report)))
              (is (= 1 (count (filter #(and (= :rank (:attr %))
                                            (= :exact (:kind %))
                                            (= n (:value %)))
                                      (facts report)))))
              (is (= (d/q broad db) (d/q broad view))))))
        (testing "a real singleton can still defer a large projection"
          (doseq [view [db (predict :rank 0) (predict :rank 10)
                        (predict :score 1)]]
            (let [report (explain narrow view)
                  anchor (star report '?e)]
              ;; A selective lookup can supersede this candidate.
              (is (= :deferred (:acquisition (star report '?o))))
              (is (= [:execution :exact 1 nil]
                     ((juxt :source :kind :value :derived-from) anchor)))
              (is (= #{[(inc (* 2 n)) 1]} (d/q narrow view))))))
        (testing "a high projection price cannot suppress eager execution"
          (let [report (explain (query 9 :rare) (predict :rare n))]
            (is (nil? (:deferred-base-samples report)))
            (is (= :execution (:source (star report '?o))))))
        (testing "a direct star estimate still reports its acquired sample"
          (let [view   (ev/with-estimator
                         db :catalog
                         (fn [{:keys [quantity]}]
                           (when (= :star-rows quantity) 44)))
                report (explain broad view)]
            (is (= (sample native) (sample report)))
            (is (= :catalog (:source (star report '?o))))
            (is (some #(and (= :join-rows (:quantity %))
                            (= :catalog (get-in % [:derived-from :source]))
                            (= :star-rows (get-in % [:derived-from :quantity])))
                      (facts report)))))))))

(deftest native-join-traces-the-advisory-prefix-price
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :owner 2}
                       {:db/id 2 :owner 3}
                       {:db/id 3 :rank 8}])
    (let [query '[:find ?a ?b ?c
                  :where [?a :owner ?b] [?b :owner ?c] [?c :rank ?r]]
          view  (ev/with-estimator
                  @conn :prior
                  (fn [{:keys [quantity producer]}]
                    (when (and (= :join-rows quantity)
                               (= 1 (count (:stars producer))))
                      {:visits 3 :rows 2})))
          facts (get-in (d/explain {:evidence? true} query view)
                        [:evidence :observations])]
      (is (= #{[1 2 3]} (d/q query view)))
      (is (some #(and (= :join-rows (:quantity %))
                      (= :native (:source %))
                      (= 2 (:input-rows %))
                      (= :join-rows (get-in % [:derived-from :quantity]))
                      (= :prior (get-in % [:derived-from :source])))
                facts)))))

(def query
  '[:find ?e ?score ?r
    :where [?e :score ?score] [?e :rank ?r]])

(deftest replaceable-estimator
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :score 20 :rank 10}
                       {:db/id 2 :score 30 :rank 20}
                       {:db/id 3 :score 40}])
    (let [db       @conn
          calls    (atom [])
          favor    (fn [attr]
                     (ev/with-estimator
                       db :prior
                       (fn [request]
                         (swap! calls conj request)
                         (when (= :scan-entries (:quantity request))
                           (if (= attr (:attr request)) 0 100)))))
          score    (favor :score)
          rank     (favor :rank)
          expected #{[1 20 10] [2 30 20]}]
      (testing "replacing a catalog invalidates even a same-name plan"
        (binding [q/*cache?* false]
          (is (= expected (d/q query score)))
          (is (seq @calls))
          (reset! calls [])
          (is (= expected (d/q query rank)))
          (is (seq @calls))
          (is (every? (comp int? :revision) @calls))
          (is (= expected (d/q query db)))))
      (testing "advisory estimates can change the chosen scan"
        (let [explain #(d/explain {:evidence? true} query %)
              left    (explain score)
              right   (explain rank)
              facts   (get-in left [:evidence :observations])]
          (is (not= (:plan left) (:plan right)))
          (is (some #(= :prior (:source %)) facts))
          (is (some #(and (= :estimate (:kind %))
                          (zero? (long (:value %))))
                    facts))
          (is (some #(= :index (:source %)) facts))
          (is (every? (comp int? :revision) facts))
          (is (nil? (:evidence (d/explain {} query db))))))
      (testing "unknown estimates fall back and malformed ones fail closed"
        (let [view (ev/with-estimator db :none (constantly nil))
              fact (fn [db]
                     (ev/scan-evidence db '?e {:attr :score} 10))]
          (is (= (fact db) (fact view)))
          (doseq [bad [-1 ##NaN ##Inf {:kind :exact :value 0}]]
            (is (thrown? clojure.lang.ExceptionInfo
                         (fact (ev/with-estimator db :bad
                                                  (constantly bad)))))))))))

(deftest join-work-and-output
  (with-open [^Closeable conn (database)]
    (let [view   (ev/with-estimator @conn :catalog
                                    (constantly {:visits 9 :rows 3}))
          prev   {:size 10 :fanout-count-floors {:owner 12}}
          prices (fn [type]
                   (join/estimate-join-size
                     view nil nil '?e {:type type :attr :owner}
                     nil nil prev 0 {:size 7}))]
      (is (= [nil 3] (prices :ref)))
      (is (= [12 3] (prices :_ref)))
      (is (= [9 3] (prices :val-eq)))
      (is (nil? (ev/join-sizes view '?e {:type :or-join} 10 7))))))

(deftest scan-caps-follow-observations
  (with-open [^Closeable conn (database)]
    (d/transact! conn (mapv #(hash-map :rank 8 :score %) (range 10)))
    (let [node '{?e {:bound [{:attr :rank :val 8}]
                     :free  [{:attr :score :var ?s
                              :range [[[:closed 0] [:closed 8]]]}]}}
          caps (fn [price]
                 (let [seen (atom [])
                       view (ev/with-estimator
                              @conn :prior
                              (fn [{:keys [attr cap observations]}]
                                (swap! seen conj
                                       [attr cap (:value (first observations))])
                                (when (= attr :rank) price)))]
                   (scan/update-nodes view node)
                   @seen))]
      (is (= [[:rank Long/MAX_VALUE 10] [:score 11 9]]
             (caps nil) (caps 0) (caps 100))))))

(deftest existence-probes-do-not-cap-later-scans
  (with-open [^Closeable conn (database)]
    (d/transact! conn (mapv (fn [^long i]
                              (cond-> {:score i}
                                (< i 3000) (assoc :owner 1)
                                (< i 2000) (assoc :rank 8)))
                            (range 4000)))
    (let [db       @conn
          nodes    '{?e {:bound [{:attr :rank :val 8}]
                         :free  [{:attr :score :var ?s
                                  :range [[[:closed 0] [:closed 3999]]]}]}}
          provider (ev/with-provider
                     db :accurate
                     (fn [{:keys [attr]}]
                       (when (= attr :rank) {:kind :exact :value 2000})))
          probe    (ev/with-acquisition-policy
                     db :cheap #(when (= :rank (:attr %)) :probe))
          plan     (fn [view nodes]
                     (binding [ev/*trace* (atom {:observations [] :omitted 0})]
                       (let [node  (get (scan/update-nodes view nodes) '?e)
                             facts (:observations @ev/*trace*)
                             score (first (filter #(= :score (:attr %)) facts))]
                         [(:cap score) (:attr (get-in node (:mpath node)))
                          (scan/exact-root-count node)])))]
      (is (= [2001 :rank 2000] (plan db nodes)))
      (is (= [Long/MAX_VALUE :rank 2000] (plan provider nodes)))
      (is (= [Long/MAX_VALUE :rank 2000] (plan probe nodes)))
      (testing "a probe preserves the earlier live count"
        (let [bound [{:attr :owner :val 1} {:attr :rank :val 8}]]
          (is (= [3001 :rank 2000]
                 (plan provider (assoc-in nodes ['?e :bound] bound)))))))))

(deftest scalar-degree-totals-stay-on-the-pinned-reader
  (let [schema {:tag {:db/valueType :db.type/string}}
        rows   (mapv #(object-array [%]) (repeat 2048 "tag"))
        total  #(acq/complete-total (acq/join-context {}) % nil rows :tag 0)]
    (with-open [^Closeable conn (d/create-conn nil schema {:cache-limit 0})]
      (d/transact! conn [{:tag "tag"}])
      (d/with-read-transaction [db conn]
        (is (= 2048 (total db)))
        (let [writer (future (d/transact! conn [{:tag "tag"}]) :committed)]
          (is (= :committed (deref writer 10000 :timeout))))
        (is (= 2048 (total db))))
      (is (= 4096 (total @conn))))))

(deftest degree-allowance-charges-only-admitted-reads
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:rank 8}])
    (let [db   @conn
          skip (ev/with-acquisition-policy db :skip (constantly :skip))
          rows [(object-array [8])]]
      (doseq [trace? [false true]]
        (binding [allowance/*limits* {:positions 1}]
          (binding [allowance/*account* (allowance/account trace?)]
            (let [cache (java.util.IdentityHashMap.)
                  ctx   (acq/join-context {})
                  live  (when trace? ctx)
                  read! #(acq/sample-degrees live db cache % :rank 0 nil)]
              (is (nil? (acq/sample-degrees ctx skip cache rows :rank 0 nil)))
              (is (nil? (acq/complete-total ctx skip cache rows :rank 0)))
              (is (nil? (acq/coverage ctx skip cache rows :rank :tgt :result)))
              (is (= 1 (get-in (allowance/report) [:remaining :positions])))
              (is (= 1 (:hits (read! rows))))
              (is (= 0 (get-in (allowance/report) [:remaining :positions])))
              (is (= 1 (:hits (read! rows))))
              (is (= 1 (:hits (acq/coverage live db cache rows :rank
                                            :tgt :sample))))
              (is (zero? (:declines (allowance/report))))
              (is (nil? (read! [(object-array [8])])))
              (is (= 1 (:declines (allowance/report))))
              (when trace?
                (is (= :budget (:source (peek (:observations @ctx)))))))))))))

(deftest measured-degree-work
  (let [schema (assoc schema :key {:db/valueType :db.type/long
                                   :db/unique    :db.unique/value})]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :key 8} {:db/id 2 :key 9 :owner 1}])
      (let [db    @conn
            cache (java.util.IdentityHashMap.)
            rows  (mapv #(object-array [%]) (repeat 64 8))
            read! (fn [database]
                    (let [ctx (acq/join-context {})]
                      (acq/sample-degrees ctx database cache rows :key 0 1.0)
                      (first (:observations @ctx))))
            upper (read! db)
            reuse (read! db)
            full  (read! (ev/with-acquisition-policy db :all
                                                     (constantly :full)))]
        (is (= [:upper-bound 1] ((juxt :kind :max-degree) upper)
               ((juxt :kind :max-degree) reuse)))
        (is (nil? (:sum upper)))
        (is (= 1 (get-in reuse [:work :summary-reuses])))
        (let [view (ev/with-provider db :trial (constantly nil))
              fact (read! view)]
          (is (= {:provider-reads 1 :summary-reuses 1} (:work fact)))
          (is (= :reuse (:method fact))))
        (is (= [:sample 64 64.0] ((juxt :kind :n :sum) full)))
        (is (= (if (= :cursor (:method full)) 1 64)
               (get-in full [:work :degree-lookups])))
        (testing "whole-input evidence respects the transaction overlay"
          (let [view  (:db-after (d/tx-data->simulated-report
                                   db [[:db/add 3 :owner 1]]))
                total (fn [source]
                        (let [ctx (acq/join-context {})]
                          (acq/complete-total
                            ctx source cache [(object-array [1])] :owner 0)
                          (get-in @ctx [:observations 0 :sum])))]
            (is (= 1 (total db)))
            (is (= 2 (total view)))))
        (testing "an invalid provider response cannot enter the cost model"
          (doseq [bad [[1] (vec (repeat 64 -1))]]
            (is (thrown? clojure.lang.ExceptionInfo
                         (read! (ev/with-provider db :bad
                                                  (constantly bad)))))))))))

(deftest independent-count-policy-and-provider
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8} {:db/id 2 :rank 8}])
    (let [point    {:attr :rank :val 8}
          calls    (atom [])
          observed (atom [])
          provider (ev/with-provider
                     @conn :synopsis
                     (fn [req]
                       (swap! calls conj req)
                       {:kind :upper-bound :value 50}))
          view     (ev/with-estimator
                     provider :model
                     (fn [req]
                       (reset! observed (:observations req))
                       0))
          read!    #(ev/scan-evidence % '?e point 10)
          scan     (read! view)
          probe    (ev/with-acquisition-policy view :cheap (constantly :probe))]
      (is (= [:estimate :model 0 1]
             ((juxt :kind :source :value :price) scan)))
      (is (= [[:lower-bound :existence-probe 1] [:upper-bound :synopsis 50]]
             (mapv (juxt :kind :source :value) @observed)))
      (is (= (:scope scan) (:scope (first @calls))))
      (is (= 2 (:value (ev/population view '?e point))))
      (is (= 1 (ev/scan-size (read! probe))))
      (is (= [:existence-probe] (mapv :source @observed)))
      (is (= 1 (count @calls)))
      (is (ev/proven-empty?
            (ev/scan-evidence view '?e {:attr :rank :val 99} 10)))
      (let [zero (ev/with-provider @conn :stale
                                   (constantly {:kind :exact :value 0}))]
        (is (not (ev/proven-empty? (read! zero))))
        (is (= #{[1] [2]} (d/q '[:find ?e :where [?e :rank 8]] zero))))
      (doseq [bad [{:kind :estimate :value 4} {:kind :exact :value -1}]]
        (is (thrown? clojure.lang.ExceptionInfo
                     (read! (ev/with-provider @conn :bad (constantly bad))))))
      (is (thrown? clojure.lang.ExceptionInfo
                   (read! (ev/with-acquisition-policy
                            @conn :bad (constantly :skip))))))))

(deftest degree-acquisition-and-estimator-are-independent
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8}
                       {:db/id 2 :rank 9}
                       {:db/id 3 :owner 1 :score 12}
                       {:db/id 4 :owner 1 :score 14}])
    (let [query '[:find ?e ?s :where
                  [?o :rank 8] [?e :owner ?o] [?e :score ?s]]
          read! (fn [view]
                  (let [report (d/explain {:evidence? true} query view)]
                    (some #(when (and (= :join-rows (:quantity %))
                                      (= :_ref (get-in % [:scope :type]))
                                      (= :estimate (:kind %))) %)
                          (get-in report [:evidence :observations]))))
          calls (atom [])
          seen  (atom [])
          model (fn [request]
                  (when (and (= :join-rows (:quantity request))
                             (= :_ref (get-in request [:link :type])))
                    (let [facts (:observations request)
                          n     (or (:sum (first facts)) 7)]
                      (reset! seen facts)
                      {:visits n :rows n})))
          view  (ev/with-estimator @conn :model model)
          given (ev/with-provider
                  view :degree-table
                  (fn [request]
                    (when (= :degrees (:quantity request))
                      (swap! calls conj request)
                      [11])))
          skip  (ev/with-acquisition-policy
                  given :no-degrees
                  #(when (= :degrees (:quantity %)) :skip))
          live  (read! @conn)
          model (read! view)]
      (is (= 1 (get-in live [:work :degree-lookups])))
      (is (= (:observations live) (:observations model) @seen))
      (is (= 1 (get-in model [:work :degree-lookups])))
      (is (= [:degrees :exact 1 2]
             ((juxt :quantity :kind :n :sum) (first @seen))))
      (is (= [:model 11] ((juxt :source :value) (read! given))))
      (is (= :degree-table (:source (first @seen))))
      (is (= [1] (:keys (first @calls))))
      (is (= (get-in live [:producer :stars])
             (get-in (first @calls) [:producer :stars])))
      (reset! calls [])
      (let [skipped (read! skip)]
        (is (= 7 (:value skipped)))
        (is (= 0 (get-in skipped [:work :degree-lookups])))
        (is (= :unknown (:kind (first @seen))))
        (is (empty? @calls)))
      (is (= #{[3 12] [4 14]} (d/q query skip) (d/q query given)))
      (is (= @calls (edn/read-string (pr-str @calls)))))))

(deftest supplied-degree-totals
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8}
                       {:db/id 2 :rank 8}
                       {:db/id 3 :owner 1 :score 12}
                       {:db/id 4 :owner 2 :score 14}])
    (let [query '[:find ?e ?s :where
                  [?o :rank 8] [?e :owner ?o] [?e :score ?s]]
          view  (fn [values]
                  (ev/with-provider
                    @conn :catalog
                    #(when (= :degrees (:quantity %)) values)))
          fact  (fn [db]
                  (let [plan (d/explain {:evidence? true} query db)]
                    (some #(when (= :degrees (:quantity %)) %)
                          (mapcat :observations
                                  (get-in plan [:evidence :observations])))))]
      (testing "the largest representable total is still exact"
        (is (= [:exact Long/MAX_VALUE]
               ((juxt :kind :sum) (fact (view [(dec Long/MAX_VALUE) 1]))))))
      (testing "an overflowing total leaves pricing to the fallback"
        (doseq [values [[Long/MAX_VALUE 1] [Long/MAX_VALUE Long/MAX_VALUE]]]
          (let [db (view values)]
            (is (= #{[3 12] [4 14]} (d/q query db)))
            (is (= [:catalog :unknown :overflow nil]
                   ((juxt :source :kind :reason :sum) (fact db))))))))))

(deftest degree-work-distinguishes-reuse
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8}
                       {:db/id 2 :owner 1} {:db/id 3 :owner 1}])
    (let [ratios (java.util.concurrent.ConcurrentHashMap.)
          cache  (java.util.IdentityHashMap.)
          link   {:type :_ref :attr :owner :tgt '?e}
          rows   (mapv #(object-array [%]) [1 1 9 1])
          step   (plan/map->InitStep {:cols '[?o] :vars '[?o] :sample rows})
          base   {:size 40 :steps [step]}
          trace  (fn [plan]
                   (binding [ev/*trace* (atom {:observations [] :omitted 0})]
                     (join/estimate-join-size
                       @conn nil nil '?o link ratios cache plan 0
                       {:size 2 :steps []})
                     (first (:observations @ev/*trace*))))
          first  (trace base)
          second (trace base)
          reuse  (trace (assoc-in base [:steps 0 :sample] nil))
          fact   (fn [r q] (some #(when (= q (:quantity %)) %)
                                 (:observations r)))]
      (is (= [:estimate :native 2.0]
             ((juxt :kind :source :value) (fact first :fanout-ratio))))
      (is (= 1 (get-in first [:work :default-ratios])))
      (is (= 4 (get-in first [:work :degree-lookups])))
      (is (= [:sample 4 3 6.0]
             ((juxt :kind :n :hits :sum) (fact first :degrees))))
      (is (= 0 (get-in second [:work :degree-lookups])))
      (is (= 1 (get-in second [:work :summary-reuses])))
      (is (nil? (get-in second [:work :default-ratios])))
      (is (= [:reuse :attribute 2.0]
             ((juxt :source :scope :value) (fact second :fanout-ratio))))
      (is (= 0 (get-in reuse [:work :degree-lookups])))
      (is (= 1 (get-in reuse [:work :ratio-reuses])))
      (is (= (:value first) (:value second) (:value reuse))))))

(deftest or-join-observations-and-prices
  (let [schema (assoc schema :x (:score schema) :y (:score schema))
        query  '[:find ?o ?e :where [?o :rank 8]
                 (or-join [?o ?k] [?o :x ?k] [?o :y ?k])
                 [?e :score ?k]]]
    (with-open [^Closeable conn (d/create-conn nil schema {:wal? false})]
      (d/transact! conn [{:db/id 1 :rank 8 :x 20 :y 30}
                         {:db/id 2 :rank 8 :y 20}
                         {:db/id 3 :score 20} {:db/id 4 :score 30}
                         {:db/id 5 :score 20}])
      (let [calls (atom [])
            read! (fn [view]
                    (let [plan (d/explain {:evidence? true} query view)]
                      (some #(when (and (= :join-rows (:quantity %))
                                        (= :or-join (get-in % [:scope :type]))
                                        (= :estimate (:kind %))) %)
                            (get-in plan [:evidence :observations]))))
            given (ev/with-provider
                    @conn :catalog
                    (fn [{:keys [keys scope] :as request}]
                      (when (= :or-join (:via scope))
                        (swap! calls conj request)
                        (mapv {20 7 30 3} keys))))
            model (ev/with-estimator
                    given :model
                    (fn [{:keys [quantity link observations]}]
                      (when (and (= quantity :join-rows)
                                 (= :or-join (:type link)))
                        {:visits (:sum (first observations)) :rows 2})))
            skip  (ev/with-acquisition-policy
                    given :cheap
                    #(when (= :or-join (get-in % [:scope :via])) :skip))
            live  (read! @conn)
            price (read! model)
            fact  (first (:observations price))]
        (is (= 2 (get-in live [:work :degree-lookups])))
        (is (= 5 (get-in live [:observations 0 :sum])))
        (let [view (ev/with-provider @conn :trial (constantly nil))
              fact (first (:observations (read! view)))]
          (is (= 1 (get-in fact [:work :provider-reads])))
          (is (= 2 (get-in fact [:work :degree-lookups])))
          (is (= :index (:source fact))))
        (is (= #{20 30} (set (:keys (first @calls)))))
        (is (= '{:var ?k :producer #{[:or-join ?o]}
                 :target #{[:value ?e :score]}}
               (:join-key (first @calls))))
        (is (= :advisory (:authority fact)))
        (is (= {:provider-reads 1 :degree-values 2 :or-builds 1}
               (:work fact)))
        (is (= 0 (get-in price [:work :degree-lookups])))
        (is (= [:model 17 2] ((juxt :source :visits :value) price)))
        (is (= @calls (edn/read-string (pr-str @calls))))
        (testing "a repeated key can overflow a representable vector sum"
          (let [view (ev/with-provider
                       @conn :large
                       (fn [{:keys [keys scope]}]
                         (when (= :or-join (:via scope))
                           (mapv {20 Long/MAX_VALUE 30 0} keys))))
                fact (first (:observations (read! view)))]
            (is (= [:large :unknown :overflow nil]
                   ((juxt :source :kind :reason :sum) fact)))
            (is (= (d/q query @conn) (d/q query view)))))
        (reset! calls [])
        (let [skipped (read! skip)]
          (is (= :unknown (get-in skipped [:observations 0 :kind])))
          (is (nil? (get-in skipped [:work :or-builds])))
          (is (= 0 (get-in skipped [:work :degree-lookups])))
          (is (= 20 (:value skipped)))
          (is (empty? @calls)))
        (is (= #{[1 3] [1 4] [1 5] [2 3] [2 5]}
               (d/q query @conn) (d/q query model) (d/q query skip)))))))

(deftest distinct-domain-prices
  (with-open [^Closeable conn (database)]
    (d/transact! conn (mapv #(hash-map :rank % :score 7) (range 4)))
    (let [db       @conn
          link     '{:type :val-eq :var ?k :tgt ?e}
          input    '{:size 10 :steps [{:cols [?o ?k ?r]}]}
          target   '{:size 4 :steps [{:cols [?e #{:score ?k} #{:rank ?r}]}]}
          seen     (atom nil)
          result   (fn [view]
                     (let [model (ev/with-estimator
                                   view :model
                                   (fn [req]
                                     (when (= :join-rows (:quantity req))
                                       (reset! seen req)
                                       {:visits 90 :rows 90})))]
                       (join/estimate-join-size
                         model nil nil '?o link nil nil input 0 target)))
          calls    (atom [])
          supplied (ev/with-provider
                     db :catalog
                     (fn [request]
                       (swap! calls conj request)
                       {:kind :exact :value 9}))
          skip     (ev/with-acquisition-policy supplied :cheap
                                               (constantly :skip))]
      (is (= [90 45] (result db)))
      (is (= 1 (get-in @seen [:work :cardinalities])))
      (binding [ev/*trace* (atom {:observations [] :omitted 0})]
        (result db)
        (is (= 2 (get-in @ev/*trace* [:observations 0 :work :predictions]))))
      (is (= [90 30] (result supplied)))
      (is (= [:distinct-values :rank '?r :additional-key :stored-ave-keys]
             ((juxt :quantity :attr :var :purpose :scope) (first @calls))))
      (is (= :advisory (get-in @seen [:observations 0 :authority])))
      (is (= 3.0 (:additional-key-divisor @seen)))
      (is (= [90 90] (result skip)))
      (is (= :unknown (get-in @seen [:observations 0 :kind])))
      (is (= 1 (count @calls)))
      (let [access (fn [view]
                     (anchor/key-access
                       view schema '{?e {:free [{:attr :rank :var ?r}]}}
                       '?e '?r))
            no-domain
            (ev/with-acquisition-policy
              supplied :no-domain
              #(when (= :distinct-values (:quantity %)) :skip))
            priced (ev/with-estimator
                     supplied :model
                     #(when (= :distinct-values (:quantity %)) 2))]
        (is (= [4 9] ((juxt :rows :domain) (access supplied))))
        (is (= [4 2] ((juxt :rows :domain) (access priced))))
        (is (= [4 4] ((juxt :rows :domain) (access no-domain))))
        (is (nil? (access skip))))
      (let [bad (ev/with-provider db :bad
                                 (constantly {:kind :exact :value -1}))]
        (is (thrown? clojure.lang.ExceptionInfo (result bad))))
      (testing "a price cannot determine eligibility for reverse sampling"
        (let [model (ev/with-estimator db :zero (constantly 0))]
          (is (= 1 (ev/distinct-values model :rank :value-scan)))
          (is (= 4 (ev/distinct-values model :rank :reverse-sample))))))))

(deftest optional-domain-does-not-enumerate-a-legacy-index
  (with-open [^Closeable conn (database)]
    (d/transact! conn (mapv (fn [n] {:rank n}) (range 300)))
    (let [db      @conn
          kv      (d/datalog-kv conn)
          aid     (get-in (i/schema (:store db)) [:rank :db/aid])
          ledger  (acq/join-context {})
          request (atom nil)
          view    (ev/with-provider db :observer
                                    (fn [r] (reset! request r) nil))]
      (is (= 300 (ev/distinct-values db :rank :reverse-sample)))
      (i/transact-kv kv [[:del c/meta (card/count-key aid) :int-int]])
      (is (nil? (ev/distinct-values db :rank :reverse-sample)))
      (is (nil? (ev/distinct-values view ledger :rank '?key)))
      (is (= :counter-only (:budget @request)))
      (is (= {:method :counter :work {:cardinalities 1}}
             (:native-quote @request)
             (get-in @ledger [:observations 0 :quote])))
      (is (= 1 (get-in @ledger [:work :cardinalities])))
      (is (= [:unknown :no-counter nil]
             ((juxt :kind :reason :value) (first (:observations @ledger)))))
      (is (= 300 (d/cardinality db :rank)))
      (is (= 300 (count (d/q '[:find ?r :where [_ :rank ?r]] db)))))))

(defn- position-account [limit]
  (binding [allowance/*limits* {:positions limit}]
    (allowance/account true)))

(deftest legacy-fanout-reserves-every-posting-read
  (with-open [^Closeable conn (database)]
    (d/transact! conn (mapv (fn [n] {:rank (quot (long n) 2)}) (range 600)))
    (let [db      @conn
          kv      (d/datalog-kv conn)
          schema  (i/schema (:store db))
          aid     (get-in schema [:rank :db/aid])
          reads   (atom {:keys 0 :samples 0 :lengths 0})
          counted (fn [kind visit]
                    (fn [entry]
                      (swap! reads update kind inc)
                      (visit entry)))
          reader  (reify
                    i/ILMDB
                    (visit-key-range [_ table visit span kt raw?]
                      (i/visit-key-range kv table (counted :keys visit)
                                         span kt raw?))
                    i/IList
                    (visit-list-sample [_ table ranks visit span kt vt raw?]
                      (i/visit-list-sample
                        kv table ranks (counted :samples visit)
                        span kt vt raw?))
                    (list-count [_ table key kt]
                      (swap! reads update :lengths inc)
                      (i/list-count kv table key kt)))]
      (i/transact-kv kv [[:del c/meta (card/count-key aid) :int-int]])
      (is (= 2.0 (scans/legacy-fanout reader schema :rank 600)))
      (is (= {:keys 257 :samples 256 :lengths 256} @reads))
      ;; The store also checks the counter and reads the row count.
      (is (= 771 (+ 2 (long (reduce + (vals @reads))))
             allowance/prior-positions))
      (doseq [detailed? [false true]]
        (let [ratios (java.util.HashMap.)
              ledger (when detailed? (acq/join-context {}))
              prior  #(ev/fanout-prior db ledger :rank ratios)]
          (binding [allowance/*account* (position-account 770)]
            (is (= c/magic-link-ratio (prior)))
            (is (.isEmpty ratios))
            (is (= 770 (get-in (allowance/report) [:remaining :positions]))))
          (binding [allowance/*account* (position-account 771)]
            (is (= 2.0 (prior)))
            (is (= 0 (get-in (allowance/report) [:remaining :positions])))
            (is (= 2.0 (prior)))
            (is (= 0 (:declines (allowance/report))))))))))

(deftest legacy-string-scan-prices-distinct-keys-with-bounded-work
  (let [schema {:label {:db/valueType :db.type/string}
                :code  {:db/valueType :db.type/string}}
        query  '[:find ?e ?v :where [?e :label ?v] [(like ?v "%-17")]]
        rows   4608
        opts   {:wal? false :cache-limit 0}]
    (with-open [^Closeable conn (d/create-conn nil schema opts)]
      (d/transact! conn (mapv (fn [id]
                                {:db/id id :label (str "label-" (mod id 288))
                                 :code (str "code-" id)})
                              (range 1 (inc rows))))
      (let [db       @conn
            kv       (d/datalog-kv conn)
            expected (set (for [id (range 17 rows 288)] [id "label-17"]))
            explain  #(d/explain {:run? true :evidence? true} query %)
            facts    #(filterv (fn [o] (= :value-scan (:purpose o)))
                               (get-in % [:evidence :observations]))
            skip     (ev/with-acquisition-policy
                       db :counter-only
                       (fn [{:keys [purpose budget]}]
                         (when (and (= :value-scan purpose)
                                    (= :bounded-sample budget))
                           :skip)))]
        (is (= [:exact] (mapv :kind (facts (explain db)))))
        (doseq [attr [:label :code]]
          (let [aid (get-in (i/schema (:store db)) [attr :db/aid])]
            (i/transact-kv kv [[:del c/meta (card/count-key aid) :int-int]])))
        (testing "uniform postings give the same estimate at every rank"
          (is (= 288 (ev/value-scan-domain db :label rows)))
          (is (= rows (ev/value-scan-domain db :code rows)))
          (is (nil? (ev/distinct-values db :label :reverse-sample)))
          (is (= expected (d/q query db)))
          (let [plan          (explain db)
                [miss sample] (facts plan)]
            (is (= expected (set (:result plan))))
            (is (re-find #"filtering distinct values" (pr-str (:plan plan))))
            (is (= :no-counter (:reason miss)))
            (is (= 771 (get-in sample [:quote :positions])))
            (is (= (* 771 (double c/magic-cost-link-probe))
                   (get-in sample [:quote :cost])))
            (is (= [:estimate :advisory 288 {:default-ratios 1}]
                   ((juxt :kind :authority :value :work) sample)))))
        (testing "a scan prediction cannot shrink the sampled population"
          (let [request (atom nil)
                view    (ev/with-estimator
                          db :tiny
                          (fn [{:keys [quantity purpose] :as r}]
                            (when (= purpose :value-scan)
                              (reset! request r))
                            (when (= quantity :scan-entries) 1)))]
            (is (= expected (set (:result (explain view)))))
            (is (= rows (:population @request)))
            (is (= [:unknown :estimate]
                   (mapv :kind (:observations @request))))))
        (testing "compound tests and mostly unique keys keep ordinary scans"
          (doseq [[q result kinds]
                  [[(conj query '[(not-like ?v "%omit%")]) expected [:unknown]]
                   ['[:find ?e ?v :where [?e :code ?v] [(like ?v "%-17")]]
                    #{[17 "code-17"]} [:unknown :estimate]]]]
            (let [plan (d/explain {:run? true :evidence? true} q db)]
              (is (= result (set (:result plan))))
              (is (not (re-find #"filtering distinct values"
                                (pr-str (:plan plan)))))
              (is (= kinds (mapv :kind (facts plan)))))))
        (testing "cost, policy and allowance can each refuse the sample"
          ;; The old 514-position quote would buy at this price.
          (binding [c/magic-cost-link-probe 50.0]
            (is (nil? (ev/value-scan-domain db :label rows))))
          (let [plan (explain skip)]
            (is (= expected (set (:result plan))))
            (is (not (re-find #"filtering distinct values"
                              (pr-str (:plan plan)))))
            (is (= :policy (:source (last (facts plan))))))
          (doseq [trace? [false true]]
            (binding [ev/*trace* (when trace?
                                   (atom {:observations [] :work {}}))]
              (binding [allowance/*account* (position-account 771)]
                (is (nil? (ev/value-scan-domain db :label rows)))
                (is (= 1 (:declines (allowance/report))))
                (is (= 770 (get-in (allowance/report)
                                   [:remaining :positions]))))
              (binding [allowance/*account* (position-account 772)]
                (is (= 288 (ev/value-scan-domain db :label rows)))
                (is (= 0 (get-in (allowance/report)
                                 [:remaining :positions])))))))
        (testing "a supplied domain needs no native sample"
          (let [view (ev/with-provider
                       db :catalog
                       #(when (= :value-scan (:purpose %))
                          {:kind :exact :value 288}))]
            (is (= [:catalog] (mapv :source (facts (explain view)))))))))))

(deftest string-scan-priors-require-a-whole-attribute
  (let [schema {:label {:db/valueType :db.type/string}
                :flag  {:db/valueType :db.type/boolean}}
        pred   (with-meta #(= "hit" %)
                 {::ranges/residuals '[(like ?v "%hit")]})
        free   {:attr :label :var '?v :pred pred :count 4608}
        point  (assoc free :val "hit" :count 4096)
        span   (assoc free :range [[[:closed "hit"] [:closed "hit"]]]
                      :count 4096)
        flag   {:attr :flag :val true}]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? false :cache-limit 0})]
      (d/transact! conn (mapv (fn [n]
                                {:label (if (< (long n) 4096) "hit" "miss")
                                 :flag true})
                              (range 4608)))
      (let [calls (atom [])
            db    (ev/with-provider @conn :observer
                                    (fn [r] (swap! calls conj r) nil))
            aid   (get-in (i/schema (:store db)) [:label :db/aid])
            start (fn [kind clause bound]
                    (let [node (assoc {:mpath [kind 0] :mcount (:count clause)
                                       :bound bound}
                                      kind [clause])]
                      (first (:steps (scan/base-plan db {'?e node} '?e true)))))
            rival (fn [clause bound]
                    (#'scan/string-scan db '?e {:bound bound :mcount 4096}
                                        [[:free 0 clause]] 0))]
        (is (= 2 (:value-scan-keys (start :free free [flag]))))
        (i/transact-kv (d/datalog-kv conn)
                       [[:del c/meta (card/count-key aid) :int-int]])
        (reset! calls [])
        (testing "restricted scans and unknown counts never request a domain"
          (doseq [[kind clause] [[:bound point] [:free point] [:free span]
                                 [:free (assoc free :count Long/MAX_VALUE)]
                                 [:free (assoc point :value-scan-keys 2)]]]
            (is (nil? (:value-scan-keys (start kind clause [])))))
          (is (nil? (rival point [])))
          (is (nil? (rival span [])))
          (is (empty? @calls)))
        (testing "additional bound clauses permit only stored counters"
          (is (nil? (:value-scan-keys (start :free free [flag]))))
          (is (nil? (rival free [flag])))
          (is (= [:counter-only :counter-only] (mapv :budget @calls))))
        (testing "a compound scan needs enough matches to price the join"
          (let [joined
                (fn [suffix]
                  (let [forms [(list 'like '?v "h%") (list 'like '?v suffix)]
                        pred  (with-meta #(= suffix %)
                                {::ranges/residuals forms})
                        node  {:mpath [:free 0] :mcount 4608
                               :links [{:type :val-eq :var '?flag}]
                               :free  [(assoc free :pred pred)
                                       {:attr :flag :var '?flag}]}]
                    (-> (scan/base-plan db {'?e node} '?e)
                        :steps first :value-scan-keys)))]
            (is (some? (joined "hit")))
            (is (nil? (joined "hidden")))))
        (testing "both unrestricted paths normalize by all rows"
          (reset! calls [])
          (is (= 2 (:value-scan-keys (start :free free []))))
          (is (= 2 (get-in (rival free []) [:clause :value-scan-keys])))
          (is (= [4608 4608] (mapv :population
                                    (filter #(= :fanout-ratio (:quantity %))
                                            @calls)))))))))

(deftest domain-estimates-require-a-usable-population-and-mean
  (let [estimate #'ev/domain-from-ratio]
    (doseq [ratio [nil 0.0 -1.0 0.5 ##NaN ##Inf ##-Inf Double/MIN_VALUE
                   Double/MAX_VALUE 4609.0]]
      (is (nil? (estimate 4608 ratio)) (str ratio)))
    (doseq [rows [nil 0 -1 ##NaN ##Inf (dec Long/MAX_VALUE) Long/MAX_VALUE]]
      (is (nil? (estimate rows 1.0)) (str rows)))
    (is (= 4608 (estimate 4608 1.0)))
    (is (= 1 (estimate 4608 4608.0)))
    (is (= 1843 (estimate 4608 2.5)))))

(deftest sampled-domain-preserves-candidate-conditioning
  (let [schema {:label {:db/valueType :db.type/string}}
        rows   4608]
    (with-open [^Closeable conn
                (d/create-conn nil schema {:wal? false :cache-limit 0})]
      (d/transact! conn (mapv (fn [_] {:label "hit"}) (range rows)))
      (let [db       @conn
            aid      (get-in (i/schema (:store db)) [:label :db/aid])
            requests (atom [])
            model    (fn [request] (swap! requests conj request) nil)
            provider (fn [{:keys [quantity producer]}]
                       (when (= :fanout-ratio quantity)
                         (case producer
                           :left 4.0
                           :right 8.0
                           Double/MAX_VALUE)))
            view     (-> db
                         (ev/with-provider :catalog provider)
                         (ev/with-estimator :model model))]
        (i/transact-kv (d/datalog-kv conn)
                       [[:del c/meta (card/count-key aid) :int-int]])
        (testing "an unknown population cannot buy a sample"
          (doseq [source [db view]]
            (binding [allowance/*account* (position-account 1)]
              (is (nil? (ev/value-scan-domain source :label Long/MAX_VALUE)))
              (is (zero? (:declines (allowance/report))))))
          (is (= :counter-only (:budget (last @requests)))))
        (testing "each candidate keeps its own request and sample quote"
          (binding [allowance/*account* (position-account 3)]
            (doseq [[side expected] [[:left 1152] [:right 576] [:invalid nil]]]
              (let [ledger (acq/join-context
                             {:revision 7 :producer side :target :labels
                              :scope {:type :val-eq} :join-key {:var '?v}
                              :additional-keys [] :witnesses #{:label}})
                    scope  (acq/conditioning ledger)
                    result (#'ev/attribute-stat
                             view ledger :label :distinct-values :value-scan
                             {:population rows})
                    input  (last @requests)
                    sample (second (:observations input))]
                (is (= expected result))
                (is (= scope (select-keys input (keys scope))))
                (is (= [:bounded-sample rows :fanout-prior]
                       [(:budget input) (:population input)
                        (get-in input [:native-quote :method])]))
                (is (= (:quote sample) (:native-quote input)))
                (when-not expected
                  (is (= [:unknown :invalid-fanout]
                         ((juxt :kind :reason) sample))))))
            (is (zero? (:declines (allowance/report))))))))))

(deftest missing-domain-shares-native-priors-and-keeps-provider-scope
  (let [schema {:label {:db/valueType :db.type/string}}
        rows   4608
        label  #(str "v" (mod (long %) 288))
        trace  #(atom {:observations [] :omitted 0 :work {}})
        domain #(ev/value-scan-domain % :label rows)]
    (doseq [limit [0 512]]
      (with-open [^Closeable conn
                  (d/create-conn nil schema {:wal? false :cache-limit limit})]
        (d/transact! conn (mapv #(hash-map :label (label %)) (range rows)))
        (let [db    @conn
              aid   (get-in (i/schema (:store db)) [:label :db/aid])
              calls (atom [])
              view  (ev/with-provider
                      db :catalog
                      (fn [{:keys [quantity] :as request}]
                        (swap! calls conj request)
                        (when (= quantity :fanout-ratio) 4.0)))]
          (i/transact-kv (d/datalog-kv conn)
                         [[:del c/meta (card/count-key aid) :int-int]])
          (testing "provider ratios need no native sampling allowance"
            (binding [ev/*trace*          (trace)
                      allowance/*account* (position-account 1)]
              (is (= 1152 (domain view)))
              (is (= [:distinct-values :fanout-ratio] (mapv :quantity @calls)))
              (is (= [:attribute :value-scan :label rows]
                     ((juxt :scope :purpose :attr :population) (last @calls))))
              (is (= {:provider-reads 2 :cardinalities 1}
                     (:work @ev/*trace*)))
              (is (= 0 (:declines (allowance/report))))))
          (testing "a declined or zero ratio never triggers a native draw"
            (let [skip (ev/with-acquisition-policy
                         view :skip-ratio
                         #(when (= :fanout-ratio (:quantity %)) :skip))
                  zero (ev/with-provider
                         db :zero
                         #(when (= :fanout-ratio (:quantity %)) 0.0))]
              (binding [allowance/*account* (position-account 2)]
                (is (nil? (domain skip)))
                (is (= :distinct-values (:quantity (last @calls))))
                (is (nil? (domain zero)))
                (is (= 0 (:declines (allowance/report)))))))
          (testing "parallel candidates and a join pay for one native prior"
            (binding [ev/*trace*          (trace)
                      allowance/*account* (position-account (+ 771 5))]
              (let [jobs   (mapv (fn [_] (future (domain db))) (range 4))
                    ledger (acq/join-context {})]
                (is (= [288 288 288 288] (mapv deref jobs)))
                (is (= {:cardinalities 4 :default-ratios 1 :ratio-reuses 3}
                       (:work @ev/*trace*)))
                (is (= 16.0 (ev/fanout-prior db ledger :label)))
                (is (= 1 (get-in @ledger [:work :ratio-reuses])))
                (is (= 1152 (domain view)))
                (is (= :catalog (:source (last (:observations @ev/*trace*)))))
                (is (= 0 (:declines (allowance/report))))
                (is (= 0 (get-in (allowance/report)
                                 [:remaining :positions]))))))
          (testing "native scans reuse the join's prior without tracing"
            (binding [allowance/*account* (position-account 772)]
              (is (= 16.0 (ev/fanout-prior db nil :label)))
              (is (= 288 (domain db)))
              (is (= 0 (:declines (allowance/report))))))
          (testing "a retained store prior survives a fresh planning account"
            (binding [ev/*trace*          (trace)
                      allowance/*account* (position-account 1)]
              (if (= limit 512)
                (do (is (= 288 (domain db)))
                    (is (= 1 (get-in @ev/*trace* [:work :ratio-reuses])))
                    (is (= 0 (get-in (last (:observations @ev/*trace*))
                                     [:quote :positions]))))
                (is (nil? (domain db)))))))))))

(deftest native-prior-reuse-preserves-conditioned-acquisition
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8}
                       {:db/id 2 :owner 1} {:db/id 3 :owner 1}])
    (let [ratios (java.util.concurrent.ConcurrentHashMap.)
          calls  (atom [])
          view   (ev/with-provider
                   @conn :catalog
                   (fn [r]
                     (swap! calls conj [(:producer r) (:budget r)])
                     (when (= :special (:producer r)) 7.0)))
          prior  (fn [db producer]
                   (let [ledger (acq/join-context {:producer producer})
                         value  (ev/fanout-prior db ledger :owner ratios)]
                     [value (:source (first (:observations @ledger)))]))]
      (is (= [2.0 :native] (prior view :a)))
      (is (= [7.0 :catalog] (prior view :special)))
      (is (= [2.0 :reuse] (prior view :b)))
      (is (= [1.0 :policy]
             (prior (ev/with-acquisition-policy view :skip
                                                (constantly :skip)) :c)))
      (is (= [[:a :bounded-sample] [:special :bounded-sample]
              [:b :bounded-sample]]
             @calls)))))

(deftest join-priors-and-normalization
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8}
                       {:db/id 2 :owner 1} {:db/id 3 :owner 1}])
    (let [db       @conn
          ctx      (acq/join-context {:revision 7})
          calls    (atom [])
          supplied (ev/with-provider
                     db :catalog
                     (fn [request]
                       (swap! calls conj request)
                       (case (:quantity request)
                         :fanout-ratio 1.25
                         :scan-entries {:kind :exact :value 10})))
          skip     (ev/with-acquisition-policy supplied :cheap
                                               (constantly :skip))]
      (is (= 1.25 (ev/fanout-prior supplied ctx :owner)))
      (is (= 10 (ev/normalization-rows supplied ctx :owner :coverage)))
      (is (= 2 (get-in @ctx [:work :provider-reads])))
      (is (= [:visits :coverage] (mapv :purpose @calls)))
      (is (every? #(= 7 (:revision %)) @calls))
      (is (= 1.0 (ev/fanout-prior skip ctx :owner)))
      (is (zero? (ev/normalization-rows skip ctx :owner :coverage)))
      (is (= 2 (count @calls)))
      (is (= 2 (ev/normalization-rows db ctx :owner :coverage)))
      (is (= 1 (get-in @ctx [:work :counts])))
      (testing "delegation charges both the callback and native work"
        (let [view   (ev/with-provider db :trial (constantly nil))
              ledger (acq/join-context {})]
          (ev/fanout-prior view ledger :owner)
          (ev/normalization-rows view ledger :owner :coverage)
          (ev/distinct-values view ledger :owner '?o)
          (is (= {:provider-reads 3 :degree-lookups 0 :default-ratios 1
                  :counts 1 :cardinalities 1}
                 (:work @ledger)))))
      (doseq [bad [-1 ##NaN ##Inf "large"]]
        (is (thrown? clojure.lang.ExceptionInfo
                     (ev/fanout-prior
                       (ev/with-provider db :bad (constantly bad))
                       ctx :owner)))))))

(deftest acquisition-totals-include-omitted-observations
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:rank 8}])
    (let [view (ev/with-provider @conn :trial (constantly nil))]
      (binding [ev/*trace* (atom {:observations [] :omitted 0 :work {}})]
        (dotimes [_ 257]
          (ev/scan-evidence view '?e {:attr :rank} 10))
        (is (= 256 (count (:observations @ev/*trace*))))
        (is (= 1 (:omitted @ev/*trace*)))
        (is (= {:provider-reads 257 :counts 257} (:work @ev/*trace*)))))))

(deftest acquisition-work-includes-delegation-and-unused-roots
  (with-open [^Closeable conn (database)]
    (let [limit (long c/init-exec-size-threshold)
          n     (+ 3 limit)
          query '[:find ?o ?s ?e :where
                  [?o :rank 8] [?o :score ?s] [?e :owner ?o]]
          calls (atom [])
          trace (fn [ranks]
                  (reset! calls [])
                  (let [view (ev/with-provider
                               @conn :trial
                               (fn [{:keys [quantity]}]
                                 (swap! calls conj quantity)
                                 (when (= :star-sample quantity) ranks)))
                        plan (d/explain {:evidence? true} query view)]
                    (:evidence plan)))
          star  (fn [facts]
                  (some #(when (and (= :star-rows (:quantity %))
                                    (= '?o (:entity %))) %)
                        facts))]
      (d/transact! conn
                   (conj (mapv #(hash-map :db/id % :rank 8 :score %)
                               (range 1 (inc n)))
                         {:db/id (inc n) :owner 1}))
      (doseq [ranks [nil (vec (range limit))]]
        (let [report (trace ranks)
              facts  (:observations report)
              root   (star facts)
              work   (:work root)
              fact   (first (:observations root))]
          (is (some #{:star-sample} @calls))
          (is (= (count @calls)
                 (get-in report [:work :provider-reads])
                 (reduce + (keep #(get-in % [:work :provider-reads]) facts))))
          (is (= 1 (:provider-reads work)))
          (is (= (if ranks :trial :native) (:source fact)))
          (is (= (:root-rows work) (:consumed-rows work) (:sample-rows work)
                 scan/*root-sample-target*))
          (is (= (:consumed-rows work) (:consumed-rows fact)))
          (is (= (if ranks limit scan/*root-sample-target*)
                 (:acquired-rows work) (:acquired-rows fact)))))
      (testing "a consumed root can fail the merge"
        (d/transact! conn [[:db/retract 1 :score 1] {:score 7} {:score 8}])
        (let [work (:work (star (:observations (trace [0 1 2]))))]
          (is (= 3 (:acquired-rows work) (:consumed-rows work)))
          (is (= 2 (:sample-rows work))))))))

(deftest rejected-dimension-draw-is-charged-once
  (with-open [^Closeable conn (database)]
    (d/transact! conn
      (concat (for [i (range 1 65)] {:db/id i :rank 8})
              (for [i (range 65 130)] {:db/id i :score i})
              [{:db/id 130 :owner 1}]))
    (binding [c/init-exec-size-threshold 32
              scan/*root-sample-target* 8]
      (let [query  '[:find ?o ?s ?e :where
                     [?o :rank 8] [?o :score ?s] [?e :owner ?o]]
            info   (d/explain {:evidence? true :run? true} query @conn)
            facts  (get-in info [:evidence :observations])
            failed (filter #(= :missing-projection (:reason %)) facts)
            root   (some #(when (and (= :star-rows (:quantity %))
                                     (= '?o (:entity %))) %) facts)
            work   (get-in info [:evidence :work])]
        (is (empty? (:result info)))
        (is (= 1 (count failed)))
        (is (= {:acquired-rows 8 :consumed-rows 8} (:work (first failed))))
        (is (= 32 (get-in root [:work :acquired-rows])))
        (is (= 40 (:acquired-rows work) (:consumed-rows work)))))))

(deftest replaceable-sample-ranks
  (with-open [^Closeable conn (database)]
    (let [n     (+ 3 (long c/init-exec-size-threshold))
          query '[:find ?o ?e :where [?o :rank ?r] [?e :owner ?o]]]
      (d/transact! conn
                   (conj (mapv #(hash-map :db/id % :rank %)
                               (range 1 (inc n)))
                         {:db/id (inc n) :owner 1}))
      (let [ranked (fn [ranks]
                     (ev/with-provider
                       @conn :ranks
                       #(when (= :star-sample (:quantity %)) ranks)))
            view   (ranked [0 2 4])
            skip   (ev/with-acquisition-policy
                     view :cheap
                     #(when (= :star-sample (:quantity %)) :skip))
            star   (fn [database]
                     (let [report (d/explain {:evidence? true} query database)]
                       (some #(when (and (= :star-rows (:quantity %))
                                         (= '?o (:entity %))) %)
                             (get-in report [:evidence :observations]))))]
        (is (= 3 (get-in (star view) [:work :sample-rows])))
        (is (= :ranks (get-in (star view) [:observations 0 :source])))
        (is (= :skipped (:acquisition (star skip))))
        (is (nil? (get-in (star skip) [:work :provider-reads])))
        (is (= #{[1 (inc n)]} (d/q query view) (d/q query skip)))
        (doseq [bad [[0 0] [-1] [n] [2 1]]]
          (is (thrown? Exception (star (ranked bad)))))))))

(deftest joined-query-evidence
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 7}
                       {:db/id 2 :owner 1 :score 12}
                       {:db/id 3 :owner 1 :score 14}])
    (let [db     @conn
          query  '[:find ?e ?r ?s
                   :where [?e :owner ?o] [?o :rank ?r] [?e :score ?s]]
          view   (ev/with-estimator
                   db :stale
                   (fn [{:keys [quantity]}]
                     (when (= :join-rows quantity) {:visits 0 :rows 0})))
          facts  (fn [db]
                   (get-in (d/explain {:evidence? true :run? true} query db)
                           [:evidence :observations]))
          native (facts db)
          stale  (facts view)]
      (is (= #{[2 7 12] [3 7 14]} (d/q query view)))
      (is (= #{:scan-entries :star-rows :join-rows}
             (set (map :quantity native))))
      (is (some #(= :unknown (:kind %)) stale))
      (is (some #(and (= :join-rows (:quantity %))
                      (= :stale (:source %))
                      (= :estimate (:kind %)))
                stale))
      (is (every? (comp int? :revision) stale))
      (is (= 1 (count (distinct (map :revision stale))))))))

(deftest join-estimates-condition-on-the-restricted-key-population
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8}
                       {:db/id 2 :rank 9}
                       {:db/id 3 :owner 1 :score 12}
                       {:db/id 4 :owner 1 :score 14}])
    (let [query (fn [r] [:find '?e '?s :where
                         ['?o :rank r] ['?e :owner '?o] ['?e :score '?s]])
          calls (atom [])
          rank  (fn [side] (get-in side [:stars '?o :bound 0 :val]))
          view  (ev/with-estimator
                  @conn :conditioned
                  (fn [{:keys [quantity producer target] :as req}]
                    (when (= :join-rows quantity)
                      (swap! calls conj req)
                      (let [n ({8 2 9 0} (or (rank producer) (rank target)))]
                        {:rows n :visits n}))))
          run   (fn [r]
                  (reset! calls [])
                  (let [result (d/explain {:evidence? true} (query r) view)]
                    (is (some #(and (= :conditioned (:source %))
                                    (= (if (= r 8) 2 0) (:value %))
                                    (= r (rank (:producer %))))
                              (get-in result [:evidence :observations])))
                    (into {} (map (juxt #(get-in % [:link :type]) identity))
                          @calls)))
          left  (run 8)
          right (run 9)]
      (is (= #{[3 12] [4 14]} (d/q (query 8) view)))
      (is (empty? (d/q (query 9) view)))
      (is (= [1 2] ((juxt :input-rows :target-rows) (:_ref left))))
      (is (= (dissoc (:_ref left) :producer :observations)
             (dissoc (:_ref right) :producer :observations)))
      (is (= [2 0] (mapv #(get-in % [:_ref :observations 0 :sum])
                          [left right])))
      (is (= [8 9] (mapv (comp rank :producer :_ref) [left right])))
      (is (= [8 9] (mapv (comp rank :target :ref) [left right])))
      (is (= '{:var ?o :producer #{[:entity ?o]}
               :target #{[:value ?e :owner]}}
             (:join-key (:_ref left)))))))

(deftest join-prefix-and-consumer-requirements
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8 :owner 5}
                       {:db/id 2 :rank 9 :owner 6}
                       {:db/id 3 :owner 1 :score 12}
                       {:db/id 4 :owner 1 :score 12}
                       {:db/id 5 :rank 15}
                       {:db/id 6 :rank 16}])
    (let [query '[:find ?s (count ?o) :with ?e
                  :where [?o :rank ?r] [(< ?r 10)] [(even? ?r)]
                  [?e :owner ?o] [?e :score ?s] [?o :owner ?d] [?d :rank 15]]
          calls (atom [])
          view  (ev/with-estimator @conn :fallback
                                    (fn [req] (swap! calls conj req) nil))
          facts (get-in (d/explain {:evidence? true} query view)
                        [:evidence :observations])
          joins (filter #(and (= :join-rows (:quantity %))
                              (= '?o (:entity %))
                              (= '?e (get-in % [:link :tgt]))) @calls)
          stars (map #(get-in % [:producer :stars]) joins)]
      (is (= [[12 2]] (d/q query view)))
      (is (some #(= '#{?o} (set (keys %))) stars))
      (is (some #(= 15 (get-in % ['?d :bound 0 :val])) stars))
      (is (every? #(not (contains? % '?e)) stars))
      (is (some #(some (fn [c]
                         (and (= :rank (:attr c))
                              (= [:open 10] (get-in c [:range 0 1]))
                              (= '[(even? ?r)] (:pred c))))
                       (get-in % ['?o :free]))
                stars))
      (is (= '{:find #{?s ?o} :with #{?e} :required #{?s ?o ?e}
               :group-by #{?s} :aggregates [{:fn count :var ?o}]}
             (:witnesses (first joins))))
      (is (some #(and (= :native (:source %))
                      (= (:producer (first joins)) (:producer %)))
                facts))
      (is (= @calls (edn/read-string (pr-str @calls)))))))

(deftest equality-domains-and-detached-restrictions
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8 :score 1}
                       {:db/id 2 :rank 1 :score 8}])
    (let [calls (atom [])
          view  (ev/with-estimator @conn :fallback
                                    (fn [req] (swap! calls conj req) nil))
          query '[:find ?e ?o
                  :where [?o :rank ?r] [?e :score ?r] [(even? ?r)]
                  [?o :score ?k] [?e :rank ?k]]]
      (d/explain {:evidence? true} query view)
      (let [req (some #(when (and (= '?o (:entity %))
                                  (= '?r (get-in % [:join-key :var]))) %)
                      @calls)]
        (is (= '#{[:value ?o :rank]} (get-in req [:join-key :producer])))
        (is (= '#{[:value ?e :score]} (get-in req [:join-key :target])))
        (is (= '#{?k} (:additional-keys req)))
        (is (= '[(even? ?r)] (get-in req [:link :pred])))
        (is (= @calls (edn/read-string (pr-str @calls)))))))
  (let [raw  (byte-array [1 2])
        data (pop/clause {:attr :score :pred odd?
                          :val [(with-meta '?k {:f even?}) raw]})]
    (aset-byte raw 0 (byte 7))
    (is (nil? (meta (get-in data [:val 0]))))
    (is (= [1 2] (get-in data [:val 1 ::pop/bytes])))
    (is (= ::pop/opaque (:pred data)))))

(deftest conditioned-prefix-membership
  (let [nodes  '{?o {:bound [{:attr :rank :val 8}]}
                 ?e {:free [{:attr :owner :var ?o}]}}
        groups '{:later {:owner ?e :clauses [{:attr :score :var ?s}]}}
        ctx    (pop/context nodes (keys nodes) groups {})
        left   (pop/side ctx '[?o] '[?o] nil)
        right  (pop/side ctx '[?e] '[?e ?o] nil)
        full   (pop/extend-side left right false)
        exists (pop/extend-side left right true)
        later  (pop/side ctx '[?o ?e :later] '[?o ?e ?s] nil)]
    (is (= (:stars full) (:stars exists)))
    (is (= '#{?e} (:existential exists)))
    (is (= '#{?o} (set (keys (:bindings exists)))))
    (is (= '#{[:entity ?o] [:value ?e :owner]}
           (get-in full [:bindings '?o])))
    (is (= full (pop/side ctx '[?o ?e] '[?o ?e] nil)))
    (is (= 1 (count (get-in full [:stars '?e :free]))))
    (is (= 2 (count (get-in later [:stars '?e :free]))))
    (is (= '#{[:value ?e :score]} (get-in later [:bindings '?s])))))

(deftest cached-join-prices-respect-the-consumer
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8}
                       {:db/id 2 :owner 1 :score 12}
                       {:db/id 3 :owner 1 :score 12}])
    (let [seen (atom #{})
          view (ev/with-estimator
                 @conn :witness
                 (fn [{:keys [quantity witnesses]}]
                   (when (= :join-rows quantity)
                     (swap! seen conj (:aggregates witnesses)))
                   nil))]
      ;; The graph and both sets of required variables are identical.
      (binding [q/*cache?* false]
        (doseq [op '[count sum]]
          (d/explain {} [:find (list op '?s) :with '?e :where
                         '[?o :rank 8] '[?e :owner ?o] '[?e :score ?s]]
                     view)))
      (is (= '#{[{:fn count :var ?s}] [{:fn sum :var ?s}]} @seen)))))

(deftest count-planning-and-execution-share-the-reader
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :score 20 :rank 10}])
    (let [started (promise)
          resume  (promise)
          view    (ev/with-estimator
                    @conn :pause
                    (fn [{:keys [revision]}]
                      (deliver started revision)
                      (when-not (deref resume 10000 false)
                        (throw (ex-info "Writer timed out" {})))
                      nil))
          count!  (future (q/count-plan query view))]
      (try
        (is (int? (deref started 10000 nil)))
        (d/transact! conn [{:db/id 2 :score 30 :rank 20}])
        (finally (deliver resume true)))
      (is (= 1 (deref count! 10000 ::timeout)))
      (is (= 2 (q/count-plan query @conn))))))

(deftest bounded-reduction-stays-on-the-planned-revision
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :score 10}])
    (let [db       @conn
          revision (fn []
                     (:revision (ev/scan-evidence db '?e {:attr :score} 5)))
          emit     (fn [_ _ _ sink]
                     (pipe/add-batch sink [1 2 3 4 5]))
          reduce!  (fn []
                     (pipeline/reduce-step-batches
                       db [:emit] 2
                       (fn [out rows] (conj out [(revision) (vec rows)]))
                       [] emit))]
      (cache/run-query
        nil [db]
        (fn [_]
          (let [id       (revision)
                expected [[id [1 2]] [id [3 4]] [id [5]]]]
            (is (int? id))
            (is (= expected (reduce!)))
            (is (= :done (deref (future
                                  (d/transact! conn [{:score 20}])
                                  :done)
                                10000 ::timeout)))
            (is (= expected (reduce!)))))))))

(deftest exhausted-statistics-keep-only-existing-observations
  (with-open [^Closeable conn (database)]
    (d/transact! conn [{:db/id 1 :rank 8}
                       {:db/id 2 :owner 1} {:db/id 3 :owner 1}])
    (doseq [trace? [false true]]
      (let [ratios (java.util.HashMap.)
            prior  #(ev/fanout-prior @conn nil :owner ratios)]
        (binding [allowance/*limits* {:positions 0}
                  ev/*trace* (when trace?
                               (atom {:observations [] :omitted 0 :work {}}))]
          (binding [allowance/*account* (allowance/account true)]
            (is (nil? (ev/distinct-values @conn :owner :group)))
            (is (= 0 (ev/normalization-rows @conn nil :owner :join)))
            (is (= (double c/magic-link-ratio) (prior)))
            (is (.isEmpty ratios))
            (is (= 3 (:declines (allowance/report))))
            (.put ratios :owner 2.0)
            (is (= 2.0 (prior)))
            (is (= 3 (:declines (allowance/report))))))))))
