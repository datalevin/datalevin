;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.plan-build.siblings
  "Reprice independent indexed expansions when a target sample was drawn
  inside a point restriction that the incoming join keys do not establish."
  (:require
   [clojure.set :as set]
   [datalevin.db :as db]
   [datalevin.query.optimizer.estimates :refer [estimate-round]]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.optimizer.join-enumeration :as enumeration]
   [datalevin.query.optimizer.memo :as memo]
   [datalevin.query.optimizer.delivery :as delivery]
   [datalevin.query.optimizer.plan-build.join :as join]
   [datalevin.query.optimizer.plan-cost :as cost]
   [datalevin.query.plan :as plan]
   [datalevin.query.plan.columns :as cols])
  (:import
   [datalevin.storage Store]
   [java.util Map]
   [java.util.concurrent ConcurrentHashMap]))

(defn- reverse-expansion
  [{:keys [steps]}]
  (let [[link merge] steps]
    (when (and (= :_ref (:type link))
               (= :link (plan/step-type link))
               (symbol? (:var link))
               (nil? (:fidx link))
               (or (= 1 (count steps))
                   (and (= 2 (count steps))
                        (= :merge (plan/step-type merge)))))
      link)))

(defn- point-sampled-target?
  [schema ref-attr base]
  (let [[init merge] (:steps base)
        attrs        (:attrs-v merge)]
    (and (not (:know-e? init))
         (some? (cost/point-scan-value init))
         (or (:sample merge) (:result merge))
         (not= ref-attr (:attr init))
         (some #(= ref-attr (first %)) attrs)
         (not-any? (comp :pred second) attrs)
         (every? #(not= :db.cardinality/many (:db/cardinality (schema %)))
                 (cons (:attr init) (map first attrs))))))

(defn- bound-variables
  [stage]
  (into #{} (comp (mapcat #(if (set? %) % [%])) (filter symbol?))
        (:cols (peek (:steps stage)))))

(defn- independent?
  [prefix parent bases]
  (loop [seen          (bound-variables prefix)
         [base & more] bases]
    (if base
      (let [vars (bound-variables base)]
        (and (= #{parent} (set/intersection vars seen))
             (recur (into seen vars) more)))
      true)))

(defn- sibling
  [database schema step base]
  (let [attr     (:attr step)
        ;; A scan inside the point range can measure the remaining predicates.
        ;; The reverse lookup starts with all target rows carrying the
        ;; reference.
        survival (when (point-sampled-target? schema attr base)
                   (let [population (evidence/normalization-rows
                                      database nil attr :sibling)]
                     (when (pos? population)
                       (min 1.0 (/ (double (:size base)) population)))))]
    {:link     {:type :_ref :attr attr :tgt (:var step)}
     :base     base
     :survival survival}))

(defn- rebuild
  [database sources rules ratios build-cache parent prefix siblings]
  (let [local-ratios (ConcurrentHashMap. ^Map ratios)]
    (reduce
      (fn [stages {:keys [link base survival]}]
        (let [prev         (peek stages)
              last-step    (peek (:steps prev))
              index        (join/index-by-link (:cols last-step) parent link)
              key          (conj (:out last-step) (:tgt link))
              prices       (when (some? index)
                             (join/estimate-join-size
                               database sources rules parent link
                               local-ratios build-cache prev index base))
              [raw output] prices
              stage
              (when prices
                (let [size (if survival
                             (estimate-round (* (double raw) (double survival)))
                             output)]
                  (enumeration/indexed-extension
                    database prev parent key link index base [raw size])))]
          (if stage
            (conj stages (evidence/inherit-price
                           (join/inherit-key-sources prev stage) prices))
            (reduced nil))))
      [prefix] siblings)))

(defn- compare-orders
  [database sources rules ratios build-cache parent prefix siblings required]
  ;; Restore the key producers stripped from the search trace before repricing.
  (let [input    (reduce join/inherit-key-sources prefix)
        price    #(rebuild
                    database sources rules ratios build-cache parent input %)
        original (price siblings)
        moved    (price (into [(peek siblings)] (pop siblings)))
        demand   {:required-vars required :quality :exact :complete? true}
        offer    (fn [trace]
                   (let [last (peek trace)]
                     {:cost (:cost last)
                      :properties (delivery/rows (bound-variables last))}))]
    (when (and original
               moved
               (let [rival (offer moved)]
                 (identical? rival
                             (memo/choose-realized
                               demand (offer original) [rival] 0.0))))
      (into prefix (map #(dissoc % ::join/key-sources)) (next moved)))))

(defn prefer-filtered-sibling
  "Try moving the final point-filtered sibling to the front of its indexed
  suffix. Both candidates keep the prefix, operators and common bound key."
  [database sources rules bases ratios build-cache incumbent]
  (let [trace    (vec incumbent)
        terminal (reverse-expansion (peek trace))]
    (when (and terminal
               (<= 3 (count trace))
               (instance? Store (:store database))
               (not (db/pending-tx-cache? database)))
      (let [schema (db/-schema database)
            target (bases [(:var terminal)])]
        (when (and (point-sampled-target? schema (:attr terminal) target)
                   (every?
                     #(#{:init :merge :identity :link} (plan/step-type %))
                     (mapcat :steps trace)))
          (let [slot       (:index terminal)
                suffix     (->> (rseq trace)
                                (map reverse-expansion)
                                (take-while #(= slot (:index %)))
                                reverse
                                vec)
                prefix     (subvec trace 0 (- (count trace) (count suffix)))
                last-stage (peek prefix)
                parent     (cols/column-var
                             (get (:cols (peek (:steps last-stage))) slot))
                targets    (mapv #(bases [(:var %)]) suffix)]
            (when (and parent
                       (> (count suffix) 1)
                       (every? some? targets)
                       (independent? last-stage parent targets))
              (let [siblings (mapv #(sibling database schema %1 %2)
                                   suffix targets)]
                (when (:survival (peek siblings))
                  (compare-orders database sources rules ratios build-cache
                                  parent prefix siblings
                                  (bound-variables (peek trace))))))))))))
