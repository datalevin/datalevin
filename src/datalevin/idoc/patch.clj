;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.idoc.patch
  "Apply document patches and identify the paths that need reindexing."
  (:require
   [datalevin.util :refer [raise]]))

(def ^:private patch-update-ops
  #{:conj :merge :assoc :dissoc :inc :dec})

(defn- normalize-patch-path
  [path]
  (let [path (cond
               (vector? path)  path
               (keyword? path) [path]
               (string? path)  [path]
               :else
               (raise "Idoc patch path must be a keyword, string, or vector"
                      {:path path}))]
    (when (empty? path)
      (raise "Idoc patch path cannot be empty" {:path path}))
    (doseq [seg path]
      (cond
        (integer? seg)
        (when (neg? ^long seg)
          (raise "Idoc patch index must be non-negative"
                 {:path path :segment seg}))

        (or (keyword? seg) (string? seg))
        (when (#{:? :*} seg)
          (raise "Idoc patch path does not allow wildcard segments"
                 {:path path :segment seg}))

        :else
        (raise "Idoc patch path segment must be keyword, string, or integer"
               {:path path :segment seg})))
    path))

(defn- root-path
  [path]
  (let [n (count path)]
    (loop [i 0]
      (cond
        (= i n) path
        (integer? (nth path i)) (subvec path 0 i)
        :else (recur (unchecked-inc ^long i))))))

(defn- path-prefix?
  [prefix path]
  (and (<= (count prefix) (count path))
       (= prefix (subvec path 0 (count prefix)))))

(defn- add-minimal-path
  [paths path]
  (if (some #(path-prefix? % path) paths)
    paths
    (conj (reduce (fn [out existing]
                    (if (path-prefix? path existing)
                      out
                      (conj out existing)))
                  [] paths)
          path)))

(defn- normalize-patch-op
  [op]
  (when-not (sequential? op)
    (raise "Idoc patch op must be sequential" {:op op}))
  (let [argc (count op)
        kind (nth op 0 nil)
        path (normalize-patch-path (nth op 1 nil))]
    (case kind
      :set    (do
                (when-not (= 3 argc)
                  (raise "Idoc patch :set expects exactly one value"
                         {:op op :path path :args (drop 2 op)}))
                (object-array [:set path (nth op 2) nil]))
      :unset  (do
                (when-not (= 2 argc)
                  (raise "Idoc patch :unset does not take extra args"
                         {:op op :path path :args (drop 2 op)}))
                (object-array [:unset path nil nil]))
      :update (let [update-op (nth op 2 nil)
                    uargs     (drop 3 op)]
                (when-not (patch-update-ops update-op)
                  (raise "Unknown idoc patch update op"
                         {:op op :update-op update-op}))
                (object-array [:update path update-op uargs]))

      (raise "Unknown idoc patch op" {:op op :path path}))))

(defn- apply-update-op
  [current update-op args]
  (case update-op
    :conj
    (let [v (cond
              (nil? current)    []
              (vector? current) current
              :else             (raise
                                  "Idoc patch :conj requires a vector value"
                                  {:value current}))]
      (apply conj v args))

    :merge
    (let [m (cond
              (nil? current) {}
              (map? current) current
              :else          (raise "Idoc patch :merge requires a map value"
                                    {:value current}))]
      (apply merge m args))

    :assoc
    (let [m (cond
              (nil? current) {}
              (map? current) current
              :else          (raise "Idoc patch :assoc requires a map value"
                                    {:value current}))]
      (apply assoc m args))

    :dissoc
    (let [m (cond
              (nil? current) {}
              (map? current) current
              :else          (raise "Idoc patch :dissoc requires a map value"
                                    {:value current}))]
      (apply dissoc m args))

    :inc
    (do
      (when (seq args)
        (raise "Idoc patch :inc does not take extra args" {:args args}))
      (let [n (if (nil? current) 0 current)]
        (when-not (integer? n)
          (raise "Idoc patch :inc requires an integer" {:value current}))
        (inc ^long n)))

    :dec
    (do
      (when (seq args)
        (raise "Idoc patch :dec does not take extra args" {:args args}))
      (let [n (if (nil? current) 0 current)]
        (when-not (integer? n)
          (raise "Idoc patch :dec requires an integer" {:value current}))
        (dec ^long n)))))

(defn- update-in-idoc*
  [doc path f]
  (letfn [(step [node segs]
            (if (empty? segs)
              (f node)
              (let [seg  (first segs)
                    rest (rest segs)]
                (cond
                  (integer? seg)
                  (let [v   (if (vector? node)
                              node
                              (raise "Idoc patch path expects vector"
                                     {:path path :segment seg}))
                        idx (long seg)]
                    (when (or (neg? idx) (>= idx (count v)))
                      (raise "Idoc patch index out of bounds"
                             {:path path :segment seg :size (count v)}))
                    (assoc v idx (step (nth v idx) rest)))

                  (or (keyword? seg) (string? seg))
                  (let [m (cond
                            (nil? node) {}
                            (map? node) node
                            :else       (raise "Idoc patch path expects map"
                                               {:path path :segment seg}))]
                    (assoc m seg (step (get m seg) rest)))

                  :else
                  (raise
                    "Idoc patch path segment must be keyword, string, or "
                    "integer"
                    {:path path :segment seg})))))]
    (step doc path)))

(defn- assoc-in-idoc
  [doc path value]
  (update-in-idoc* doc path (constantly value)))

(defn- update-in-idoc
  [doc path f]
  (update-in-idoc* doc path f))

(defn- unset-in-idoc
  [doc path]
  (letfn [(step [node segs ctx]
            (cond
              (nil? node)   nil
              (empty? segs) node
              :else
              (let [seg  (first segs)
                    rest (rest segs)]
                (cond
                  (integer? seg)
                  (let [v   (cond
                              (vector? node) node
                              (nil? node)    nil
                              :else
                              (raise "Idoc patch path expects vector"
                                     {:path path :segment seg}))
                        idx (long seg)]
                    (when (or (neg? idx) (>= idx (count v)))
                      (raise "Idoc patch index out of bounds"
                             {:path path :segment seg :size (count v)}))
                    (if (seq rest)
                      (assoc v idx (step (nth v idx) rest (conj ctx seg)))
                      (into [] cat [(subvec v 0 idx) (subvec v (inc idx))])))

                  (or (keyword? seg) (string? seg))
                  (let [m (cond
                            (map? node) node
                            (nil? node) nil
                            :else       (raise "Idoc patch path expects map"
                                               {:path path :segment seg}))]
                    (if (seq rest)
                      (if (contains? m seg)
                        (let [child  (get m seg)
                              child' (step child rest (conj ctx seg))]
                          (if (= child child') m (assoc m seg child')))
                        m)
                      (dissoc m seg)))

                  :else
                  (raise
                    "Idoc patch path segment must be keyword, string, or "
                    "integer"
                    {:path path :segment seg})))))]
    (step doc path [])))

(defn apply-patch
  [doc ops]
  (let [ops (cond
              (nil? ops) []
              (sequential? ops) ops
              :else (raise "Idoc patch ops must be sequential" {:ops ops}))]
    (loop [doc   doc
           paths []
           more  (seq ops)]
      (if (seq more)
        (let [op                  (first more)
              ^objects normalized (normalize-patch-op op)
              kind                (aget normalized 0)
              path                (aget normalized 1)
              value               (aget normalized 2)
              args                (aget normalized 3)
              doc'                (case kind
                                    :set    (assoc-in-idoc doc path value)
                                    :unset  (unset-in-idoc doc path)
                                    :update (update-in-idoc
                                              doc path
                                              #(apply-update-op % value args)))]
          (recur doc' (add-minimal-path paths (root-path path)) (next more)))
        {:doc doc :paths paths}))))
