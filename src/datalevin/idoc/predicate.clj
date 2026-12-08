;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.idoc.predicate
  "Parse and evaluate document predicates and classify exact index matches."
  (:require
   [datalevin.bits :as b]
   [datalevin.constants :as c]
   [datalevin.idoc.document :as document]
   [datalevin.idoc.path :as path]
   [datalevin.util :as u :refer [raise]]))

(defn- path-expr? [x] (or (keyword? x) (string? x) (vector? x)))

(defn- path-expr->segments
  [x]
  (cond
    (keyword? x) [x]
    (string? x) [x]
    (vector? x) x
    :else (raise "Idoc path must be keyword, string, or vector" {:path x})))

(defn- strict-eq?
  [a b]
  (let [[ta a'] (document/value-type a)
        [tb b'] (document/value-type b)]
    (and (= ta tb)
         (= a' b'))))

(defn- pred-chain-values
  [doc-val args ^long pos]
  (let [argsv (vec args)]
    (u/concatv (subvec argsv 0 pos) [doc-val] (subvec argsv pos))))

(defn- pred-match?
  ([op doc-val args]
   (pred-match? op doc-val args 0))
  ([op doc-val args pos]
   (let [vals    (pred-chain-values doc-val args pos)
         [t0 v0] (document/value-type (first vals))
         cmp-ok  (fn [a b]
                   (case op
                     :>  (pos? (compare a b))
                     :>= (not (neg? (compare a b)))
                     :<  (neg? (compare a b))
                     :<= (not (pos? (compare a b)))))]
     (case op
       :nil? (identical? doc-val :json/null)
       (:> :>= :< :<=)
       (when-not (or (nil? v0) (identical? t0 :data))
         (loop [prev v0
                i    1]
           (if (>= i (count vals))
             true
             (let [[ti vi] (document/value-type (nth vals i))]
               (when (= t0 ti)
                 (and (cmp-ok prev vi)
                      (recur vi (u/long-inc i))))))))))))

(defn parse-predicate
  [expr ctx-path]
  (let [op        (keyword (first expr))
        argsv     (vec (rest expr))
        vec-idxs  (keep-indexed
                    (fn [idx arg] (when (vector? arg) idx))
                    argsv)
        path-idxs (keep-indexed
                    (fn [idx arg] (when (path-expr? arg) idx))
                    argsv)]
    (when (and ctx-path
               (seq path-idxs))
      (raise "Map value predicates cannot specify a path" {:expr expr}))
    (cond
      ctx-path
      (do
        (when-not (seq ctx-path)
          (raise "Predicate requires a path" {:expr expr}))
        {:op op :path ctx-path :args argsv :pos 0})

      (empty? path-idxs)
      (raise "Predicate requires a path" {:expr expr})

      (and (seq vec-idxs)
           (> (count vec-idxs) 1))
      (raise "Predicate requires a single path" {:expr expr})

      :else
      (let [^long pos (if (seq vec-idxs)
                        (first vec-idxs)
                        (when (= 1 (count path-idxs)) (first path-idxs)))
            _         (when (nil? pos)
                        (raise "Predicate requires a single path" {:expr expr}))
            path      (path-expr->segments (nth argsv pos))
            args'     (vec (concat (subvec argsv 0 pos)
                                   (subvec argsv (inc pos))))]
        {:op op :path path :args args' :pos pos}))))

(defn- child-entries
  [doc]
  (if (map? doc) doc (map-indexed vector doc)))

(defn- doc-matches*
  [format doc expr ctx-path]
  (cond
    (map? expr)
    (when (or (map? doc) (vector? doc))
      (if (and (vector? doc)
               (seq expr)
               (not-any? #(or (integer? %) (#{:? :*} %)) (keys expr)))
        ;; A map pattern without positions must match a single array element.
        (boolean (some #(doc-matches* format % expr ctx-path) doc))
        (every?
          (fn [[k v]]
            (let [k' (document/normalize-seg format k)]
              (cond
                (= k' :?)
                (or (boolean
                      (some (fn [[ck cv]]
                              (doc-matches* format cv v
                                            (conj (or ctx-path [])
                                                  (document/normalize-seg
                                                    format ck))))
                            (child-entries doc)))
                    (and (vector? doc)
                         (boolean (some #(doc-matches* format % {k v} ctx-path)
                                        doc))))

                (= k' :*)
                (letfn [(match-depth [node path]
                          (or (doc-matches* format node v path)
                              (cond
                                (or (map? node) (vector? node))
                                (boolean
                                  (some
                                    (fn [[ck cv]]
                                      (match-depth
                                        cv
                                        (conj path (document/normalize-seg
                                                     format ck))))
                                    (child-entries node)))

                                :else false)))]
                  (match-depth doc (or ctx-path [])))

                (integer? k')
                (and (vector? doc)
                     (<= 0 ^long k')
                     (< ^long k' (long (count doc)))
                     (doc-matches* format (nth doc k') v
                                   (conj (or ctx-path []) k')))

                (vector? doc)
                (boolean (some #(doc-matches* format % {k v} ctx-path) doc))

                :else
                (doc-matches* format (get doc k') v
                              (conj (or ctx-path []) k')))))
          expr)))

    (vector? expr)
    (let [[op & rest] expr]
      (case op
        :and (every? #(doc-matches* format doc % ctx-path) rest)
        :or  (boolean (some #(doc-matches* format doc % ctx-path) rest))
        :not (not (doc-matches* format doc (first rest) ctx-path))
        (raise "Unknown idoc logical operator" {:op op :expr expr})))

    (and (sequential? expr)
         (not (vector? expr)))
    (let [op   (keyword (first expr))
          args (rest expr)]
      (if (and (nil? ctx-path)
               (seq args)
               (some path-expr? args))
        (let [{:keys [path args pos]} (parse-predicate expr nil)
              vals                    (path/values-for-path format doc path)]
          (boolean (some #(pred-match? op % args pos) vals)))
        (cond
          (vector? doc)
          (boolean (some #(doc-matches* format % expr ctx-path) doc))

          :else
          (pred-match? op doc args))))

    :else
    (cond
      (vector? doc) (boolean (some #(doc-matches* format % expr ctx-path) doc))
      (nil? doc)    false
      :else         (strict-eq? doc expr))))

(defn matches-doc?
  [format doc expr]
  (doc-matches* format doc expr nil))

(defn- index-exact-value?
  [v]
  (let [[vt v'] (document/value-type v)]
    (not (b/giant? (b/indexable 0 0 v' vt c/g0)))))

(defn- exact-predicate?
  [expr ctx-path]
  (let [op   (keyword (first expr))
        args (rest expr)
        args (if (and (nil? ctx-path)
                      (some path-expr? args))
               (:args (parse-predicate expr nil))
               args)]
    (if (#{:> :<} op)
      false
      (every? index-exact-value? args))))

(defn exact-expr?
  ([expr] (exact-expr? expr nil))
  ([expr ctx-path]
   (cond
     (map? expr)
     (let [n (count expr)]
       (cond
         (zero? n) true
        (= 1 n)
        (let [[k v] (first expr)]
          (exact-expr? v (conj (or ctx-path []) k)))
         :else false))

     (vector? expr)
     (let [op (first expr)]
       (case op
         :or  (every? #(exact-expr? % ctx-path) (rest expr))
         :and false
         :not false
         false))

     (and (sequential? expr)
          (not (vector? expr)))
     (exact-predicate? expr ctx-path)

     :else
     (index-exact-value? expr))))
