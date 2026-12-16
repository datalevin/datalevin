;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.optimizer.bound-limit
  "Plan bound index joins and price unordered windows from observed yield."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.access :as access]
   [datalevin.query.execute.result :as result])
  (:import
   [datalevin.parser BindScalar Constant Pattern SrcVar Variable]))

(def ^:private max-patterns 16)
(def ^:const probe-work 128)
(def ^:const max-work 4096)
(def ^:private ^:const max-probe-extension 512)
(def ^:private ^:const max-retained-cells 65536)

(defn- window-end ^long [^long offset ^long limit]
  (+ offset (min limit (- Long/MAX_VALUE offset))))

(defn probe-decision
  "Use the latest tranche's cost per distinct row to extend a live walk."
  [target work distinct previous]
  (let [sample-work     (- (long work) (long (:work previous)))
        sample-rows     (- (long distinct) (long (:distinct previous)))
        remaining-rows  (- (long target) (long distinct))
        remaining-work  (when (pos? sample-rows)
                          (* (double remaining-rows)
                             (/ (double sample-work) sample-rows)))
        estimate        (when remaining-work
                          (+ (double work) (double remaining-work)))]
    (merge
      {:work work :distinct distinct :estimated-work estimate}
      (cond
        (> (long work) (- max-work 2)) {:reason :work-ceiling}
        (nil? estimate)              {:reason :no-distinct-rows}
        (> (double estimate) max-work) {:reason :estimated-work}
        :else
        (let [extension (-> (Math/ceil (double remaining-work))
                            long (max probe-work) (min max-probe-extension))]
          {:work-limit (min max-work (+ (long work) extension))})))))

(defn- entity-id? [x]
  (and (int? x)
       (not (neg? (long x)))))

(defn- scalar-binding? [binding]
  (when (instance? BindScalar binding)
    (let [v (:variable binding)]
      (or (instance? Variable v)
          (and (instance? SrcVar v)
               (= '$ (:symbol v)))))))

(defn- term [el]
  (cond
    (instance? Variable el) (:symbol el)
    (and (instance? Constant el)
         (entity-id? (:value el))) (:value el)))

(defn- ref-pattern [clause]
  (when (and (instance? Pattern clause)
             (= '$ (dp/source-symbol (:source clause)))
             (= 3 (count (:pattern clause))))
    (let [[e attr v] (:pattern clause)
          e          (term e)
          v          (term v)
          attr       (when (instance? Constant attr) (:value attr))]
      (when (and e v (keyword? attr))
        {:e e :v v :attr attr}))))

(defn- join-step [bound {:keys [e v] :as pattern}]
  (let [e? (or (int? e) (contains? bound e))
        v? (or (int? v) (contains? bound v))]
    (cond
      (and e? v?) (assoc pattern :index :eav :check? true)
      e?          (assoc pattern :index :eav :bind v)
      v?          (assoc pattern :index :ave :bind e))))

(defn- order-joins [patterns bindings find]
  (loop [bound (set (keys bindings))
         todo  patterns
         steps []]
    (if (seq todo)
      (let [ready (keep #(join-step bound %) todo)
            step  (or (some #(when (:check? %) %) ready) (first ready))]
        (when step
          (let [pattern (select-keys step [:e :v :attr])]
            (recur (cond-> bound (:bind step) (conj (:bind step)))
                   (into [] (remove #{pattern}) todo)
                   (conj steps step)))))
      (when (every? bound find) steps))))

(defn shape
  "Find a bounded window and a join order starting from the available keys."
  [parsed inputs]
  (let [{:keys [qlimit qoffset qorder qwhere qin]} parsed
        offset (or qoffset 0)]
    (when (and (int? qlimit)
               (pos? (long qlimit))
               (int? offset)
               (not (neg? (long offset)))
               (empty? qorder)
               (<= 2 (count qwhere) max-patterns)
               (result/adaptive-limit-query? parsed)
               (every? #(instance? Variable %) (:elements (:qfind parsed)))
               (= (count qin) (count inputs))
               (every? scalar-binding? qin))
      (let [values   (access/scalar-input-values parsed inputs)
            bindings (dissoc values '$)
            patterns (mapv ref-pattern qwhere)
            find     (mapv :symbol (:elements (:qfind parsed)))]
        (when (and (= (count qin) (count values))
                   (contains? values '$)
                   (every? entity-id? (vals bindings))
                   (every? some? patterns))
          (when-let [steps (order-joins patterns bindings find)]
            {:db        (values '$)
             :bindings  bindings
             :find      find
             :steps     steps
             :limit     qlimit
             :offset    offset
             :target    (window-end offset qlimit)
             :max-rows  (quot max-retained-cells (max 1 (count find)))}))))))

(defn plan
  "Assign index attributes from the schema on the execution snapshot."
  [{:keys [steps] :as shape} schema]
  (when (every? (fn [{:keys [attr]}]
                  (let [{:keys [db/aid db/valueType db/noindex]} (schema attr)]
                    (and (some? aid)
                         (= :db.type/ref valueType)
                         (not noindex))))
                steps)
    (assoc shape :steps
           (mapv #(assoc % :aid (get-in schema [(:attr %) :db/aid])) steps))))
