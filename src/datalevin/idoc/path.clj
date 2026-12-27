;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.idoc.path
  "Encode paths, traverse documents, and collect index entries by path."
  (:require
   [clojure.string :as str]
   [datalevin.idoc.document :as document]
   [datalevin.util :as u :refer [raise]])
  (:import
   [java.util HashMap HashSet]))

(defn- encode-string-seg
  [s]
  (let [s (-> (str s)
              (str/replace "%" "%25")
              (str/replace "/" "%2F"))]
    (cond
      (str/starts-with? s ":") (str "%3A" (subs s 1))
      (str/starts-with? s "#") (str "%23" (subs s 1))
      :else s)))

(defn- append-path-seg
  [^String path seg]
  (cond
    (keyword? seg) (str path "/:" (subs (str seg) 1))
    (string? seg)  (str path "/" (encode-string-seg seg))
    (integer? seg)
    (if (neg? ^long seg)
      (raise "Idoc vector index must be non-negative" {:segment seg})
      (str path "/#" seg))
    :else
    (raise "Idoc path segment must be a keyword, string, or integer"
           {:segment seg})))

(defn encode-path
  [segments]
  (reduce append-path-seg "" segments))

(defn- decode-string-seg
  [s]
  (let [s (cond
            (str/starts-with? s "%3A") (str ":" (subs s 3))
            (str/starts-with? s "%23") (str "#" (subs s 3))
            :else s)
        s (str/replace s "%2F" "/")
        s (str/replace s "%25" "%")]
    s))

(defn decode-path
  [path]
  (if (empty? path)
    []
    (do
      (when-not (str/starts-with? path "/")
        (raise "Idoc path must start with '/'" {:path path}))
      (let [len (count path)]
        (loop [idx 0
               out []]
          (if (>= ^long idx len)
            out
            (let [idx1 (u/long-inc idx)]
              (if (and (= (nth path (int idx)) \/)
                       (< ^long idx1 len)
                       (= (nth path (int idx1)) \:))
                (let [start (+ ^long idx 2)
                      ;; Stop at any "/" (both "/:" for keywords and "/" for
                      ;; strings)
                      next  (long (or (str/index-of path "/" start) len))
                      seg   (subs path (int start) (int next))]
                  (recur next (conj out (keyword seg))))
                (let [start idx1
                      next  (long (or (str/index-of path "/" start) len))
                      seg   (subs path (int start) (int next))]
                  (recur next
                         (conj out
                               (if-let [position
                                        (when (re-matches #"#(?:0|[1-9][0-9]*)"
                                                          seg)
                                          (parse-long (subs seg 1)))]
                                 position
                                 (decode-string-seg seg)))))))))))))

(defn selector-segments
  "Return the segments of an idoc path selector for option `k`. Raise when
  the selector is malformed, merging `data` into the error data."
  ([selector k] (selector-segments selector k nil))
  ([selector k data]
   (let [segments (cond
                    (keyword? selector) [selector]
                    (string? selector)  [selector]
                    (vector? selector)  selector
                    :else
                    (raise
                      "Idoc path selector must be a keyword, string, or vector"
                      (assoc data :key k :selector selector)))]
     (doseq [seg segments]
       (when-not (or (keyword? seg) (string? seg)
                     (and (integer? seg)
                          (not (neg? ^long seg))))
         (raise
           "Idoc path selector segments must be keywords, strings, or "
           "non-negative integers"
           (assoc data :key k :selector selector :segment seg))))
     segments)))

(defn check-selectors
  "Check the selectors given for option `k` and return them. Raise when
  they are malformed, merging `data` into the error data."
  ([k selectors] (check-selectors k selectors nil))
  ([k selectors data]
   (when-not (sequential? selectors)
     (raise "Idoc path selector option must be a sequential collection"
            (assoc data :key k :value selectors)))
   (doseq [selector selectors]
     (selector-segments selector k data))
   selectors))

(defn- normalize-selector
  [format selector k]
  (mapv #(document/normalize-seg format %) (selector-segments selector k)))

(defn- compile-path-prefixes
  [format k selectors]
  (when (some? selectors)
    (check-selectors k selectors)
    (vec (distinct (map #(normalize-selector format % k)
                        selectors)))))

(defn compile-path-filter
  [format indexed-paths excluded-paths]
  (let [included (compile-path-prefixes format :indexed-paths indexed-paths)
        excluded (compile-path-prefixes format :excluded-paths excluded-paths)]
    (when (or (some? included) (seq excluded))
      {:included included
       :excluded (or excluded [])})))

(defn- path-prefix-match?
  [prefix path]
  (loop [prefix (seq prefix)
         path   (seq path)]
    (cond
      (nil? prefix)                   true
      (nil? path)                     false
      (= (first prefix) (first path)) (recur (next prefix) (next path))
      (and (integer? (first path))
           (not (integer? (first prefix))))
      (recur prefix (next path))
      :else                           false)))

(defn- indexed-path?
  [path-filter path]
  (if-not path-filter
    true
    (let [{:keys [included excluded]} path-filter
          path                        (decode-path path)]
      (and (or (nil? included)
               (some #(path-prefix-match? % path) included))
           (not-any? #(path-prefix-match? % path) excluded)))))

(defn- get-path*
  [doc segments strict?]
  (letfn [(strict-miss [seg]
            (cond
              (integer? seg)
              (raise "Idoc patch path expects vector"
                     {:segment seg :path segments})

              (or (keyword? seg) (string? seg))
              (raise "Idoc patch path expects map"
                     {:segment seg :path segments})

              :else
              (raise
                "Idoc patch path segment must be keyword, string, or integer"
                {:segment seg :path segments})))
          (step [node segs]
            (if (empty? segs)
              node
              (let [seg  (first segs)
                    rest (rest segs)]
                (cond
                  (nil? node) nil

                  (vector? node)
                  (if (integer? seg)
                    (if (and (<= 0 (long seg))
                             (< (long seg) (count node)))
                      (step (nth node (long seg)) rest)
                      nil)
                    (if strict?
                      (strict-miss seg)
                      (let [vals (keep #(step % segs) node)]
                        (when (seq vals) (vec vals)))))

                  (and strict?
                       (integer? seg))
                  (strict-miss seg)

                  (map? node)
                  (if (or (not strict?) (keyword? seg) (string? seg))
                    (step (get node seg) rest)
                    (strict-miss seg))

                  strict?
                  (strict-miss seg)

                  :else nil))))]
    (step doc segments)))

(defn- get-path-strict
  [doc segments]
  (get-path* doc segments true))

(defn get-path
  [doc segments]
  (get-path* doc segments false))

(defn normalize-path
  [format segments]
  (mapv #(if (integer? %) (long %) (document/normalize-seg format %)) segments))

(defn match-path?
  [pattern path]
  (let [p    (vec pattern)
        t    (vec path)
        lp   (count p)
        lt   (count t)
        memo (volatile! {})]
    (letfn [(step [^long i ^long j]
              (if-some [res (get @memo [i j])]
                res
                (let [res (cond
                            (= i lp) (every? integer? (subvec t (int j)))
                            :else
                            (let [seg (nth p (int i))]
                              (or
                                ;; Omitted vector positions retain membership
                                ;; semantics; an explicit integer selects one.
                                (and (< j lt)
                                     (integer? (nth t (int j)))
                                     (not (integer? seg))
                                     (step i (u/long-inc j)))
                                (cond
                                  (= seg :*)
                                  (or (step (u/long-inc i) j)
                                      (and (< j lt)
                                           (step i (u/long-inc j))))

                                  (= seg :?)
                                  (and (< j lt)
                                       (step (u/long-inc i) (u/long-inc j)))

                                  :else
                                  (and (< j lt)
                                       (= seg (nth t (int j)))
                                       (step (u/long-inc i)
                                             (u/long-inc j)))))))]
                  (vswap! memo assoc [i j] res)
                  res)))]
      (step 0 0))))

(defn doc->path-values
  ([doc] (doc->path-values doc []))
  ([doc path0]
   (letfn [(add-leaf [acc ^String path v]
             (assoc! acc path (conj (get acc path #{}) v)))
           (walk [acc node ^String path]
             (cond
               (nil? node)    acc
               (map? node)    (reduce-kv
                                (fn [a k v]
                                  (walk a v (append-path-seg path k)))
                                acc node)
               (vector? node) (reduce-kv
                                (fn [a k v]
                                  (walk a v (append-path-seg path k)))
                                acc node)
               :else          (add-leaf acc path node)))]
     (persistent! (walk (transient {}) doc (encode-path path0))))))

(defn- collect-path-values!
  [^HashMap acc node ^String path path-filter]
  (cond
    (nil? node) acc

    (map? node)
    (reduce-kv (fn [a k v]
                 (collect-path-values!
                   a v (append-path-seg path k) path-filter))
               acc node)

    (vector? node)
    (reduce-kv (fn [a k v]
                 (collect-path-values!
                   a v (append-path-seg path k) path-filter))
               acc node)

    :else
    (do
      (when (indexed-path? path-filter path)
        (let [^HashSet s (u/get-or-put! acc path (HashSet.))]
          (.add s node)))
      acc)))

(defn doc->path-values-mutable
  ([doc] (doc->path-values-mutable doc []))
  ([doc path0] (doc->path-values-mutable doc path0 nil))
  ([doc path0 path-filter]
   (collect-path-values! (HashMap.) doc (encode-path path0) path-filter)))

(defn diff-path-values
  ([old new] (diff-path-values old new []))
  ([old new path0] (diff-path-values old new path0 nil))
  ([old new path0 path-filter]
   (letfn [(add-leaf [^HashMap acc ^String path v]
             (when (indexed-path? path-filter path)
               (let [^HashSet s (u/get-or-put! acc path (HashSet.))]
                 (.add s v)))
             acc)
           (collect! [^HashMap acc node ^String path]
             (cond
               (nil? node)    acc
               (map? node)    (reduce-kv
                                (fn [a k v]
                                  (collect! a v (append-path-seg path k)))
                                acc node)
               (vector? node) (reduce-kv
                                (fn [a k v]
                                  (collect! a v (append-path-seg path k)))
                                acc node)
               :else          (add-leaf acc path node)))
           (walk [old new ^String path ^HashMap acc-old ^HashMap acc-new]
             (cond
               (identical? old new)
               [acc-old acc-new]

               (and (map? old)
                    (map? new))
               (let [step (fn [[ao an] k ov nv]
                            (walk ov nv (append-path-seg path k) ao an))
                     acc  (reduce-kv (fn [acc k ov]
                                       (step acc k ov (get new k)))
                                     [acc-old acc-new] old)]
                 (reduce-kv (fn [[ao an] k nv]
                              (if (contains? old k)
                                [ao an]
                                (step [ao an] k nil nv)))
                            acc new))

               :else
               [(collect! acc-old old path)
                (collect! acc-new new path)]))]
     (let [^HashMap acc-old (HashMap.)
           ^HashMap acc-new (HashMap.)]
       (walk old new (encode-path path0) acc-old acc-new)
       [acc-old acc-new]))))

(defn patch-path-values-mutable
  ([doc paths] (patch-path-values-mutable doc paths nil))
  ([doc paths path-filter]
  (reduce
    (fn [^HashMap acc path]
      (if-some [node (get-path-strict doc path)]
        (collect-path-values! acc node (encode-path path) path-filter)
        acc))
    (HashMap.) paths)))

(defn values-for-path
  [format doc path]
  (let [path (normalize-path format path)]
    (if (some #{:? :*} path)
      (let [path-values (doc->path-values doc)]
        (into [] cat (for [[p vals] path-values
                           :let     [segs (decode-path p)]
                           :when    (match-path? path segs)]
                       vals)))
      (letfn [(collect [acc node]
                (cond
                  (or (nil? node) (map? node)) acc
                  (vector? node) (reduce collect acc node)
                  :else (conj! acc node)))]
        (persistent! (collect (transient []) (get-path doc path)))))))
