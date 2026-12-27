;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.input-program
  "Own ordinary parsed :in bindings before v2 descriptor/session callbacks.
  Binding expansion uses the engine's Relation representation and shared join."
  (:require
   [datalevin.inline :as inl]
   [datalevin.db :as db]
   [datalevin.parser :as parser]
   [datalevin.query.source :as source]
   [datalevin.query.source.collection :as collection]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.inputs :as inputs]
   [datalevin.query.source.native :as native]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :as value :refer [fail!]]
   [datalevin.relation :as relation])
  (:import
   [datalevin.parser BindColl BindIgnore BindScalar BindTuple Constant Function
    Predicate RulesVar SrcVar Variable]
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]))

(defn- ensure! [ok] (when-not ok (fail! :query-source/invalid :inputs)))

(defn parse!
  "Keep ordinary parser diagnostics inside the invocation boundary."
  [parse form]
  (try (parse form)
       (catch clojure.lang.ExceptionInfo e
         (if (= "parser" (some-> e ex-data :error namespace))
           (fail! :query-source/invalid :syntax)
           (throw e)))))

(defn- retain! [runtime token] (rt/own! runtime #(control/release! token)))

(defn- containers!
  [runtime ^long rows ^long width]
  (retain!
    runtime
    (control/reserve!
      (:control runtime)
      {:retained-bytes
       (value/add-charge
         512
         (value/multiply-charge rows (+ 192 (* 32 width))))})))

(defn- layout!
  [runtime binding ^long depth]
  (control/check-active! (:control runtime))
  (when (> depth 128)
    (fail! :query-source/limit :inputs))
  (containers! runtime 1 1)
  (cond
    (instance? BindIgnore binding) {:kind :ignore :columns [] :single? true}
    (instance? BindScalar binding)
    (let [v (:variable binding)]
      (cond
        (instance? SrcVar v)   {:kind   :source
                                :symbol (:symbol v)}
        (instance? RulesVar v) {:kind :rules}
        (instance? Variable v) {:kind    :scalar
                                :columns [(:symbol v)]
                                :single? true}
        :else                  (fail! :query-source/unsupported :inputs)))
    (instance? BindTuple binding)
    (let [children (mapv #(layout! runtime % (inc depth)) (:bindings binding))]
      {:kind     :tuple
       :children children
       :columns  (into [] (mapcat :columns) children)
       :single?  (every? :single? children)
       :flat?    (every? #(#{:scalar :ignore} (:kind %)) children)})
    (instance? BindColl binding)
    (let [child (layout! runtime (:binding binding) (inc depth))]
      {:kind    :collection
       :child   child
       :columns (:columns child)})
    :else
    (fail! :query-source/unsupported :inputs)))

(defn- owned-singleton!
  [runtime columns values]
  (containers! runtime 1 (count columns))
  (relation/relation! (zipmap columns (range))
                      (doto (FastList.) (.add (object-array values)))))

(defn- singleton!
  [runtime check! columns values]
  (retain! runtime (rt/charge-copy! runtime values))
  (run! #(value/execution-value! % check!) values)
  (owned-singleton! runtime columns (value/owned-copy values check!)))

(defn- binding!
  [runtime check! join! {:keys [kind columns children child flat?]} input]
  (check!)
  (case kind
    :ignore (singleton! runtime check! [] [])
    :scalar (singleton! runtime check! columns [input])
    :tuple
    (if flat?
      (let [scratch (control/reserve!
                      (:control runtime)
                      {:retained-bytes (+ 512 (* 256 (count children)))})]
        (try
          (let [read! (inputs/item-reader input)
                values
                (reduce
                  (fn [values {:keys [kind]}]
                    (check!)
                    (if-let [[x] (read!)]
                      (if (= :ignore kind) values
                          (do (retain! runtime (rt/charge-copy! runtime x))
                              (value/execution-value! x check!)
                              (conj values (value/owned-copy x check!))))
                      (fail! :query-source/invalid :inputs)))
                  [] children)]
            (owned-singleton! runtime columns values))
          (finally (control/release! scratch))))
      (let [read! (inputs/item-reader input)]
        (reduce
          (fn [rel child]
            (check!)
            (if-let [[item] (read!)]
              (join! rel (binding! runtime check! join! child item))
              (fail! :query-source/invalid :inputs)))
          (singleton! runtime check! [] []) children)))
    :collection
    (let [read! (inputs/item-reader input)
          _     (containers! runtime 0 (count columns))
          rows  (FastList.)
          attrs (zipmap columns (range))]
      (if (or (= :scalar (:kind child)) (:flat? child))
        ;; Scalars and flat tuples become rows directly. Each row is charged
        ;; once, as the owned copy of its values; the copy's container
        ;; charge covers the row array and its list slot.
        (let [charge! (rt/chunked-charger runtime #(retain! runtime %))
              kinds   (if (= :scalar (:kind child))
                        [:scalar]
                        (mapv :kind (:children child)))]
          (loop []
            (check!)
            (when-let [[item] (read!)]
              (let [values (if (= :scalar (:kind child))
                             [item]
                             (let [read-value! (inputs/item-reader item)]
                               (reduce (fn [values kind]
                                         (check!)
                                         (if-let [[x] (read-value!)]
                                           (if (= :ignore kind) values
                                               (conj values x))
                                           (fail! :query-source/invalid
                                                  :inputs)))
                                       [] kinds)))]
                (when (= (.size rows) Integer/MAX_VALUE)
                  (fail! :query-source/limit :inputs))
                (charge! values)
                (run! #(value/execution-value! % check!) values)
                (.add rows (object-array (value/owned-copy values check!))))
              (recur)))
          (charge!)
          (relation/relation! attrs rows))
        (do
          (loop []
            (check!)
            (when-let [[item] (read!)]
              ;; Complete and own the child before pulling a producer's next
              ;; item. A nested binding can itself expand into several
              ;; correlated rows.
              (let [rel          (binding! runtime check! join! child item)
                    ^List tuples (:tuples rel)
                    n            (.size tuples)]
                (when (> (+ (long (.size rows)) (long n)) Integer/MAX_VALUE)
                  (fail! :query-source/limit :inputs))
                (containers! runtime n (count columns))
                (dotimes [i n]
                  (check!)
                  (.add rows (.get tuples i))))
              (recur)))
          (relation/relation! attrs rows))))
    (fail! :query-source/unsupported :inputs)))

(defn- window!
  [parsed scalars]
  (reduce
    (fn [parsed key]
      (let [x (get parsed key)]
        (if (symbol? x)
          (let [v (get scalars x ::missing)]
            (when-not (and (integer? v)
                           (<= (if (= key :qlimit) 1 0) v Long/MAX_VALUE))
              (fail! :query-source/invalid :window))
            (assoc parsed key v))
          parsed)))
    parsed [:qlimit :qoffset]))

(defn- source-entry!
  [runtime ^java.util.IdentityHashMap sources symbol input]
  (cond
    (db/db? input)
    (do
      (rt/with-context runtime {:source-symbol symbol}
        (fn [_] (native/validate! input)))
      {:symbol symbol :native input})

    (inl/implements-protocol? source/IQuerySource input)
    {:symbol symbol :source input}

    (collection/collection? input)
    {:symbol symbol
     :native (or (.get sources input)
                 (let [captured (collection/capture! runtime input)]
                   (.put sources input captured)
                   captured))}

    :else (fail! :query-source/unsupported :inputs)))

(defn prepare!
  "Consume the declared number of arguments and bind scalar, tuple, collection
  and nested relation inputs. join! is the compiler's bounded shared hash join.
  Return owned actual input columns/rows, scalar constraints, parsed rules and
  source aliases. No provider callback occurs here; ignored arguments and tuple
  binding tails stay unread. Local source facts are owned completely."
  [runtime parsed arguments join!]
  (let [check!  #(control/check-active! (:control runtime))
        where   (:qwhere parsed)
        layouts (mapv #(layout! runtime % 0) (:qin parsed))
        sources (java.util.IdentityHashMap.)
        read!   (inputs/item-reader arguments)
        initial {:entries  []
                 :rules    []
                 :bindings {}
                 :scalars  {}
                 :relation (singleton! runtime check! [] [])}
        prepared
        (reduce
          (fn [result {:keys [kind symbol columns single?] :as layout}]
            (check!)
            (let [item (read!)]
              (ensure! item)
              (let [input (first item)]
                (case kind
                  :source
                  (update result :entries conj
                          (if-let [shared (::sources runtime)]
                            (or (get shared symbol)
                                (fail! :query-source/invalid :inputs))
                            (source-entry! runtime sources symbol input)))
                  :rules
                  (do
                    (retain! runtime (rt/charge-copy! runtime input))
                    (when-not (or (nil? input) (sequential? input))
                      (fail! :query-source/unsupported :inputs))
                    (let [owned  (value/owned-copy input check!)
                          parsed (parse! parser/parse-rules owned)]
                      (parse! #(parser/validate-rule-calls parsed %) where)
                      (when (some parser/aggregate-rule? parsed)
                        (fail! :query-source/unsupported :inputs))
                      ;; The raw rules let the compiler inline non-recursive
                      ;; calls, as native planning does.
                      (assoc result :rules parsed :raw-rules owned)))
                  (let [rel          (binding! runtime check! join! layout
                                               input)
                        ^List tuples (:tuples rel)
                        constants    (when (and single?
                                                (= 1 (.size tuples)))
                                       (zipmap columns
                                               (vec ^objects (.get tuples 0))))]
                    (cond-> (update result :relation join! rel)
                      constants        (update :bindings merge constants)
                      (= :scalar kind) (update :scalars merge constants)))))))
          initial layouts)]
    ;; Pull only one extra argument to detect arity; never count an unused tail.
    (ensure! (nil? (read!)))
    (let [parsed  (window! parsed (:scalars prepared))
          plain   (into #{}
                        (remove #(.startsWith (name %) "?"))
                        (keys (:scalars prepared)))

          ;; Plain scalar names currently serve dynamic windows. Function
          ;; arguments using them need the ordinary host-symbol resolver bridge.
          _       (when (and (seq plain)
                             (seq (parser/collect
                                    #(and (or (instance? Predicate %)
                                              (instance? Function %))
                                          (some
                                            (fn [arg]
                                              (and
                                                (instance? Constant arg)
                                                (contains? plain (:value arg))))
                                            (:args %)))
                                    (:qwhere parsed))))
                    (fail! :query-source/unsupported :inputs))

          rel     (:relation prepared)
          columns (filterv
                    #(not (contains? plain (:variable %)))
                    (collection/columns check! rel))
          ;; Dropped window parameters do not change row multiplicity.
          attrs   (:attrs rel)
          rows    (FastList.)]
      (containers! runtime (.size ^List (:tuples rel)) (count columns))
      (doseq [^objects row (:tuples rel)]
        (check!)
        (.add rows
              (object-array (mapv #(aget row (int (attrs (:variable %))))
                                  columns))))
      (assoc prepared :parsed parsed
             :columns columns
             :bindings (apply dissoc (:bindings prepared) plain)
             :relation (relation/relation!
                         (zipmap (map :variable columns) (range)) rows)))))

(defn scoped-input!
  "Keep only the declared inputs of an existential body. Equal projected
  rows need only one witness, and an empty input must stay empty."
  [runtime {:keys [columns relation bindings] :as input} shared]
  (let [kept (filterv #(contains? shared (:variable %)) columns)]
    (if (= (count kept) (count columns))
      input
      (let [rows (count (:tuples relation))]
        (containers! runtime (if (seq kept) rows (min 1 rows)) (count kept))
        (assoc input
               :columns kept
               :bindings (select-keys bindings shared)
               :scalars (select-keys (:scalars input) shared)
               :relation (relation/project-distinct
                           relation (mapv :variable kept)))))))

(defn replay
  "Rebuild rewrite arguments from admitted inputs. Tuples and collections
  can be one-shot producers, so replay their bound columns as a relation.
  Local source lists are cleared when the initial compilation closes."
  [{:keys [in] :as query} {:keys [entries raw-rules scalars columns relation]}]
  (let [simple (filterv symbol? in)
        extra  (into [] (comp (map :variable) (remove (set simple))) columns)]
    (when (or (= in simple) (seq extra))
      (let [bindings
            (reduce
              (fn [m {:keys [symbol source native]}]
                (assoc m symbol
                       (if (collection/owned? native)
                         (vec (:rows native))
                         (or source native))))
              (assoc scalars '% raw-rules) entries)
            args (mapv bindings simple)]
        (if (seq extra)
          (let [indices (mapv (:attrs relation) extra)
                project (fn [^objects row]
                          (mapv #(aget row (int %)) indices))]
            [(assoc query :in (conj simple [extra]))
             (conj args (eduction (map project) (:tuples relation)))])
          [query args])))))
