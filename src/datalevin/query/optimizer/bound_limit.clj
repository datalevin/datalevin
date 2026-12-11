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
  "Choose an indexed join order for small unordered windows."
  (:require
   [datalevin.parser :as dp]
   [datalevin.query.access :as access]
   [datalevin.query.execute.result :as result])
  (:import
   [datalevin.parser BindScalar Constant Pattern SrcVar Variable]))

(def ^:private max-window 64)
(def ^:private max-patterns 16)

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
               (<= 1 (long qlimit) max-window)
               (int? offset)
               (<= 0 (long offset) (- max-window (long qlimit)))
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
            (let [target (+ (long offset) (long qlimit))
                  ;; Allow several unsuccessful branches at each depth.
                  budget (min 4096 (max 128 (* 16 target (count steps))))]
              {:db       (values '$)
               :bindings bindings
               :find     find
               :steps    steps
               :limit    qlimit
               :offset   offset
               :target   target
               :budget   budget})))))))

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
