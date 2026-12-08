;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.analyzer
  "Analyzers for fulltext search. See `datalevin.search-utils` for public API"
  (:require
   [clojure.string :as str]
   [datalevin.stem :as s]
   [datalevin.constants :as c])
  (:import
   [java.util HashSet]
   [java.text Normalizer Normalizer$Form]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.tartarus.snowball SnowballStemmer]))

(defn en-stop-words?
  "return true if the given word is an English stop words"
  [w]
  (.contains ^HashSet c/*en-stop-words-set* w))

(defn en-punctuations?
  "return true if the given character is an English punctuation"
  [c]
  (.contains ^HashSet c/*en-punctuations-set* c))

(defn en-analyzer
  "English analyzer (tokenizer) does the following:

  - split on white space and punctuation, remove them
  - lower-case all characters
  - remove stop words

  Return a list of [term, position, offset].

  This is the default analyzer of search engine when none is provided."
  [^String x]
  (let [^HashSet punctuations c/*en-punctuations-set*
        ^HashSet stop-words   c/*en-stop-words-set*
        len                   (.length x)
        len-1                 (dec len)
        res                   (FastList.)]
    (loop [i     0
           pos   0
           in?   false
           start 0
           sb    (StringBuilder.)]
      (if (< i len)
        (let [c (.charAt x i)]
          (if (or (Character/isWhitespace c) (.contains punctuations c))
            (if in?
              (let [word (.toString sb)]
                (when-not (.contains stop-words word)
                  (.add res [word pos start]))
                (recur (inc i) (inc pos) false i (StringBuilder.)))
              (recur (inc i) pos false i sb))
            (recur (inc i) pos true (if in? start i)
                   (.append sb (Character/toLowerCase c)))))
        (let [c (.charAt x len-1)]
          (if (or (Character/isWhitespace c) (.contains punctuations c))
            res
            (let [word (.toString sb)]
              (when-not (.contains stop-words word)
                (.add res [word pos start]))
              res)))))))

(defn en-stop-words-token-filter [t] (if (en-stop-words? (first t)) [] [t]))

(defn- english-stop-word-filter?
  [f]
  (or (identical? en-stop-words-token-filter f)
      ;; The public filter is an inter-fn and gets a new identity on thaw.
      (let [m (meta f)]
        (and (identical? :datalevin/inter-fn (:type m))
             (= '(fn [t] (datalevin.analyzer/en-stop-words-token-filter t))
                (:source m))))))

(defn ^:no-doc prepare-analyzer-opts
  "Record the positions of built-in English filters in a fixed filter list."
  [opts]
  (let [filters (:token-filters opts)]
    (if (vector? filters)
      (assoc opts ::english-filters
             (into #{} (keep-indexed #(when (english-stop-word-filter? %2) %1))
                   filters))
      opts)))

(defn- token-filters-xf
  [token-filters english-filters]
  (let [filters (vec token-filters)]
    (fn [rf]
      ;; Install downstream filters first so tokens retain the configured order.
      (loop [i          (dec (count filters))
             rf         rf
             english-xf nil]
        (if (neg? i)
          rf
          (let [f (nth filters i)]
            (if (if english-filters (contains? english-filters i)
                    (english-stop-word-filter? f))
              (let [xf (or english-xf
                           (let [^HashSet stop-words c/*en-stop-words-set*]
                             (remove #(.contains stop-words (first %)))))]
                (recur (dec i) (xf rf) xf))
              (recur (dec i) ((mapcat f) rf) english-xf))))))))

(defn create-analyzer
  [{:keys [tokenizer token-filters ::english-filters]
    :or   {tokenizer     en-analyzer
           token-filters []}}]
  (fn [s]
    (let [tokens     (tokenizer s)
          filters-tx (if (and english-filters
                              (empty? english-filters))
                       (apply comp (map #(mapcat %) token-filters))
                       (token-filters-xf token-filters english-filters))]
      (sequence filters-tx tokens))))

(defn lower-case-token-filter [t] [(update t 0 (fn [s] (str/lower-case s)))])

(defn unaccent-token-filter
  [t]
  [(update t 0 (fn [s]
                 (-> (Normalizer/normalize s Normalizer$Form/NFD)
                     (str/replace #"[^\p{ASCII}]", ""))))])

(defn create-stop-words-token-filter
  [stop-word-pred]
  (fn [t] (if (stop-word-pred (first t)) [] [t])))

(defn prefix-token-filter
  [[^String word pos start]]
  (for [idx (range 1 (inc (.length word)))]
    [(subs word 0 idx) pos start]))

(defn create-ngram-token-filter
  [min-gram-size max-gram-size]
  (fn [[^String word pos start]]
    (let [length (.length word)]
      (loop [idx       0
             gram-size min-gram-size
             ngrams    (transient [])]
        (if (or (= idx length) (< length (+ idx ^long gram-size)))
          (persistent! ngrams)
          (if-not (< ^long gram-size ^long max-gram-size)
            (recur (inc idx) min-gram-size
                   (conj! ngrams
                          [(subs word idx (min (+ idx ^long gram-size) length))
                           pos start]))
            (recur idx (inc ^long gram-size)
                   (conj! ngrams
                          [(subs word idx (min (+ idx ^long gram-size) length))
                           pos start]))))))))

(defn create-min-length-token-filter
  [min-length]
  (fn [[^String word _ _ :as t]]
    (if (< (.length word) ^long min-length) [] [t])))

(defn create-max-length-token-filter
  [max-length]
  (fn [[^String word _ _ :as t]]
    (if (> (.length word) ^long max-length) [] [t])))

(defn create-stemming-token-filter
  [^String language]
  (fn [t]
    (let [^SnowballStemmer stemmer (s/get-stemmer language)]
      [(update t 0 (fn [s]
                     (.setCurrent stemmer s)
                     (.stem stemmer)
                     (.getCurrent stemmer)))])))

(defn create-regexp-tokenizer
  [pat]
  (fn [^String s]
    (let [matcher    (re-matcher pat s)
          res        (volatile! [])
          string-end (.length s)]
      (loop [pos                0
             last-separator-end 0]
        (if (.find matcher)
          (let [match-start (.start matcher)
                match-end   (.end matcher)
                token       (subs s last-separator-end match-start)]
            (vswap! res conj [token pos last-separator-end])
            (recur (inc pos) match-end))
          (when (not= last-separator-end string-end)
            (let [token (subs s last-separator-end string-end)]
              (vswap! res conj [token pos last-separator-end])))))
      @res)))
