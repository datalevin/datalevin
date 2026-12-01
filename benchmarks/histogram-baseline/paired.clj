(ns paired
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [datalevin.core :as d]
            [datalevin.db :as db]
            [datalevin.interface :as i]
            [datalevin.query :as q]
            [datalevin.query.cache :as cache]
            [datalevin.query.execute :as exe]
            [datalevin.query.optimizer.histogram :as h]
            [datalevin.query-optimizer :as opt]
            [datalevin.query.plan :as p]
            [datalevin.util :as u])
  (:import [datalevin.utl LRUCache]))

(def relations {:a {:anchor :a/group}
                :b {:anchor :b/a :references {:b/a :a}}
                :c {:anchor :c/b :columns [:c/keep] :references {:c/b :b}}})
(def query '[:find ?a ?b ?c :in $ ?g :where
             [?a :a/group ?g] [?b :b/a ?a] [?c :c/b ?b] [?c :c/keep true]])
(def arms [[:native :production] [:histogram :synopsis] [:exact :one-hop] [:exact :synopsis] [:histogram :one-hop]])

(defn fresh [seed f]
  (let [cache (LRUCache. 20)]
    (binding [q/*cache?* false opt/*plan-cache* cache q/*plan-cache* cache
              u/*reservoir-sampling-seed* seed]
      (f))))

(defn inspect-plan [database query inputs]
  (let [ctx (exe/plan-context* (cache/parsed-q query) (into [database] inputs))
        stages (get-in ctx [:plan '$ 0])]
    {:root (:attr (first (:steps (first stages)))) :estimate (:size (last stages))
     :stages (mapv #(select-keys % [:size :cost]) stages)}))

(defn tsv [folder file rows]
  (with-open [w (io/writer (io/file folder file))]
    (doseq [row rows] (.write w (str (str/join "\t" row) "\n")))))

(defn generate [root]
  (let [n 8192
        shuffle-ids (fn [xs seed]
                      (let [ids (java.util.ArrayList. xs)]
                        (java.util.Collections/shuffle ids (java.util.Random. seed))
                        (vec ids)))
        as (shuffle-ids (range 1 (inc n)) 396)
        bs (shuffle-ids (range (inc n) (inc (* 2 n))) 397)
        schema {:a/group {:db/valueType :db.type/long} :b/a {:db/valueType :db.type/ref}
                :c/b {:db/valueType :db.type/ref} :c/keep {:db/valueType :db.type/boolean}}]
    (doseq [layout ["original" "swapped"]
            :let [path (io/file root layout)
                  _ (when (.exists path) (throw (ex-info "Fixture directory exists" {:path path})))
                  datoms (concat
                           (for [i (range n)] (d/datom (as i) :a/group (case (mod i 32) 0 1 1 2 0)))
                           (for [i (range n)
                                 :let [j (if (= layout "swapped")
                                           (case (mod i 32) 0 (inc i) 1 (dec i) i) i)]]
                             (d/datom (bs i) :b/a (as j)))
                           (mapcat (fn [j [b k]]
                                     (let [e (+ 1 (* 2 n) j)]
                                       [(d/datom e :c/b b) (d/datom e :c/keep (zero? (mod k 64)))]))
                                   (range)
                                   (for [i (range n) k (range (if (zero? (mod i 32)) 256 1))]
                                     [(bs i) k])))]]
      (d/close-db (d/init-db datoms (str path) schema {:background-sampling? false})))))

(defn collect [database relations]
  (let [start (System/nanoTime)
        catalog (h/analyze database relations 100)
        mid (System/nanoTime)
        refreshed (h/analyze database relations 100)
        end (System/nanoTime)]
    (assert (= catalog refreshed))
    [catalog {:ms (/ (- mid start) 1e6) :refresh-ms (/ (- end mid) 1e6)
              :catalog-bytes (alength (.getBytes (pr-str catalog) "UTF-8"))}]))

(defn run [path out]
  (let [conn (d/get-conn path nil {:background-sampling? false})
        database (d/db conn)]
    (try
      (.mkdirs (io/file out))
      (let [[catalog collection] (collect database relations)
            values (fn [attr] (into {} (map (juxt :e :v)) (d/datoms database :ave attr)))
            groups (values :a/group) parents (values :b/a)
            owners (values :c/b) flags (values :c/keep)
            truth (group-by #(groups (first %))
                            (for [[c b] owners :when (flags c)] [(parents b) b c]))
            lookup (fn [attr k] (i/av-size (:store database) attr k))
            views (into {} (map (fn [[base joins :as arm]]
                                  [arm (if (= base :native) database (h/with-estimator database catalog base joins))]) arms))
            synopsis (views [:histogram :synopsis])
            ranges [[[:closed 1001] [:open 2001]]]
            range-count (d/q '[:find (count ?b) . :where [?b :b/a ?a] [(<= 1001 ?a)] [(< ?a 2001)]] database)
            degree (h/column catalog :c/b)
            degrees (frequencies (vals owners))
            complete (h/summarize degrees 1000)
            self-pairs (reduce + (map #(* % %) (vals degrees)))
            self-query '[:find ?l ?r :where [?l :c/b ?k] [?r :c/b ?k]]
            hot (->> (:mcv degree) (sort-by (juxt (comp - val) key)) ffirst)
            pq (fn [q g] (:estimate (fresh 396 #(inspect-plan synopsis q [g]))))]
        (assert (= range-count (db/-index-range-size database :b/a 1001 2000)))
        (tsv out "a.tsv" (sort groups))
        (tsv out "b.tsv" (sort parents))
        (tsv out "c.tsv" (for [[c b] (sort owners)] [c b (flags c)]))
        (tsv out "degrees.tsv" (for [b (sort (keys parents))] [b (lookup :c/b b)]))
        (tsv out "estimates.tsv"
             (concat [["uniform_range" (h/restriction (h/column catalog :b/a) {:range ranges}) range-count]
                      ["mcv" (h/equality degree hot) (lookup :c/b hot)]
                      ["key_equality_join" (:estimate (fresh 396 #(inspect-plan synopsis self-query []))) self-pairs]
                      ["mcv_target1000" (h/equality complete hot) (lookup :c/b hot)]
                      ["key_join_target1000" (h/equijoin complete complete) self-pairs]]
                     (for [g [1 2]
                           [label est actual]
                           [["base" (h/equality (h/column catalog :a/group) g)
                             (count (filter #{g} (vals groups)))]
                            ["ab" (pq '[:find ?a ?b :in $ ?g :where [?a :a/group ?g] [?b :b/a ?a]] g)
                             (count (filter #(= g (groups %)) (vals parents)))]
                            ["abc" (pq (subvec query 0 (dec (count query))) g)
                             (count (filter #(= g (groups (parents %))) (vals owners)))]
                            ["filtered" (pq query g) (count (truth g))]]]
                       [(str label g) est actual])))
        (spit (io/file out "catalog.edn") (pr-str catalog))
        (spit (io/file out "collection.edn")
              (pr-str (assoc collection :datoms (+ (count groups) (count parents) (* 2 (count owners)))
                             :hot-key hot)))
        (doseq [g [1 2] arm arms]
          (assert (= (set (truth g)) (fresh 395 #(d/q query (views arm) g)))))
        (with-open [w (io/writer (io/file out "trials.edn"))]
          (doseq [seed (range 396 406) g [1 2]
                  arm (take (count arms) (drop (mod (+ seed g) (count arms)) (cycle arms)))]
            (let [view (views arm)
                  start (System/nanoTime)
                  result (fresh seed #(d/q query view g))
                  ms (/ (- (System/nanoTime) start) 1e6)
                  planning-start (System/nanoTime)
                  plan (fresh seed #(inspect-plan view query [g]))
                  planning-ms (/ (- (System/nanoTime) planning-start) 1e6)]
              (assert (= result (set (truth g))))
              (.write w (str (pr-str (assoc plan :planning-ms planning-ms :seed seed :binding g :arm arm :ms ms)) "\n")))))
        (println out collection))
      (finally (d/close conn)))))

(when-not (= ["--library"] *command-line-args*)
  (try
    (let [[root out] *command-line-args*]
      (if (= root "--generate")
        (generate out)
        (doseq [layout ["original" "swapped"]]
          (run (str (io/file root layout)) (str (io/file out layout))))))
    (finally (p/shutdown-pipe-thread-pool!) (shutdown-agents))))
