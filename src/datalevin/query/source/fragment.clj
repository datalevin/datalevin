;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.source.fragment
  "Owned boundaries between a native prefix and one parameterized SQL fragment."
  (:require
   [datalevin.inline :as inl]
   [clojure.set :as set]
   [clojure.string :as str]
   [datalevin.parser :as parser]
   [datalevin.query.source :as source]
   [datalevin.query.source.batch :as batch]
   [datalevin.query.source.contract :as contract]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.diagnostics :as diagnostics]
   [datalevin.query.source.expression :as expression]
   [datalevin.query.source.input-program :as input-program]
   [datalevin.query.source.native-plan :as native-plan]
   [datalevin.query.source.permissions :as permissions]
   [datalevin.query.source.region :as region]
   [datalevin.query.source.relational :as relational]
   [datalevin.query.source.result-window :as window]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.session :as session]
   [datalevin.query.source.site-join :as site-join]
   [datalevin.query.source.value :as value :refer [ensure!]]
   [datalevin.spill :as spill])
  (:import
   [datalevin.parser Constant FindColl FindRel FindTuple Not Pattern
    Predicate Variable]
   [datalevin.utl QueryKey$KeyMap QueryKey$KeySet]
   [java.io Closeable]))

(defn- staged!
  "Reserve the copy of a staged row in stage, a volatile vector of tokens.
  A stage lives until the next one holds its own charged copies."
  [runtime stage row]
  (vswap! stage conj
          (rt/charge-copy! runtime row)
          (control/reserve! (:control runtime) {:retained-bytes 192}))
  row)

(defn- release-stage! [stage]
  (run! control/release! @stage)
  (vreset! stage []))

(defn- release-staged!
  "Release the staging of the first n rows of stage: their result rows,
  the same row objects, now carry their charges."
  [stage n]
  (let [k (min (count @stage) (* 2 (long n)))]
    (run! control/release! (subvec @stage 0 k))
    (vswap! stage subvec k)))

(defn- vars [node] (into #{} (map :symbol) (parser/collect-vars-distinct node)))

(defn- fresh
  [taken stem]
  (first (remove taken (map #(symbol (str "?fragment_" stem "_" %)) (range)))))

(defn- determined
  "Variables whose value one binding of seed fixes: values of cardinality-one
  attributes of determined entities, transitively."
  [descriptors patterns seed]
  (loop [out seed]
    (let [more (reduce
                 (fn [out {:keys [source-symbol terms]}]
                   (let [[[ek e] [_ a] [vk v]] terms]
                     (if (and (= :var ek vk)
                              (contains? out e)
                              (= :one (get-in (descriptors source-symbol)
                                              [:logical-schema :attributes a
                                               :cardinality])))
                       (conj out v)
                       out)))
                 out patterns)]
      (if (= more out) out (recur more)))))

(defn- remote-variable-types
  [patterns descriptors]
  (reduce
    (fn [out {:keys [source-symbol terms] :as clause}]
      (reduce
        (fn [out [term c]]
          (if (= :var (first term))
            (update out (second term)
                    #(if (or (nil? %) (= % (:type c)))
                       (:type c)
                       ::mixed))
            out))
        out
        (map vector terms
             (contract/pattern-columns
               (descriptors source-symbol) clause))))
    {} patterns))

(defn- exported-predicates
  [root remote-vars input-types types]
  (let [range-inputs  (into #{}
                            (keep (fn [[v t]] (when (= :long t) v)))
                            input-types)]
    (into {}
          (map (juxt :id identity))
          (filter
            (fn [clause]
              (let [vs (contract/variables clause)]
                (or (set/subset? vs remote-vars)
                    (and (#{:< :<= :> :>=} (:operator clause))
                         (some remote-vars vs)
                         (every?
                           #(= :long
                               (get types % (input-types %)))
                           vs)))))
            (region/predicate-clauses
              root (set/union remote-vars range-inputs))))))

(defn- remote-absences
  [compiled root patterns descriptors base]
  (let [root-entity?  (fn [source entity]
                        (some #(and (= source (:source-symbol %))
                                    (= entity (first (:terms %))))
                              patterns))]
    (mapv (fn [i site]
            (some-> (relational/absence-clause
                      compiled descriptors root-entity? site)
                    (assoc :id (+ (long base)
                                  (count (:core-clauses root))
                                  (long i)))))
          (range)
          (:sites compiled))))

(defn- partition-clauses
  [root patterns native-vars exported base absences]
  (reduce
    (fn [out [i {:keys [node]}]]
      (cond
        (nil? out)               (reduced nil)
        (instance? Pattern node) (update out :native conj node)
        (and (instance? Predicate node)
             (get exported (+ (long base) (long i))))
        (update out :remote conj (get exported (+ (long base) (long i))))
        (and (instance? Predicate node)
             (set/subset? (vars node) native-vars)
             (#{'= 'not= '< '<= '> '>= 'nil? 'some?}
               (get-in node [:fn :symbol]))
             (every?
               #(or (instance? Variable %) (instance? Constant %))
               (:args node)))
        (update out :native conj node)
        ;; A negation over native data stays in the native prefix.
        (and (instance? Not node)
             (set/subset? (vars node) native-vars))
        (update out :native conj node)
        :else                    nil))
    {:native [] :remote (into patterns absences)}
    (map-indexed vector (:core-clauses root))))

(defn- prefix-projection
  [elements native-vars remote-vars with boundary]
  (let [native-find (vec
                      (distinct
                        (keep #(when (and (= :variable (:kind %))
                                          (native-vars (:variable %)))
                                 (:variable %))
                              elements)))
        native-with (filterv #(and (native-vars %) (not (remote-vars %)))
                             with)
        prefix-vars (vec (distinct (concat native-find
                                           (filter native-vars with)
                                           boundary)))]
    [native-find native-with prefix-vars]))

(defn- remote-projection
  [elements native-vars aggregate? with group-var]
  (let [remote-find
        (if aggregate?
          (vec (remove #(and (= :variable (:kind %))
                             (native-vars (:variable %)))
                       elements))
          (mapv
            #(hash-map :kind :variable :variable %)
            (distinct (remove native-vars
                              (concat (map :variable elements) with)))))]
    (into [{:kind :variable :variable group-var}]
          (distinct remote-find))))

(defn- fragment-inputs
  [input-types types aggregate? boundary native-with group-var witness-var]
  (into (mapv
          #(hash-map :variable % :type (get types % (input-types %))
                     :nullable? false)
          boundary)
        (cond-> [{:variable group-var :type :long :nullable? false}]
          (and aggregate?
               (seq native-with))
          (conj {:variable  witness-var
                 :type      :long
                 :nullable? false}))))

(defn- column-builder
  [types taken group-var]
  (fn [prefix i element]
    {:variable (fresh taken (str prefix i))
     :type     (if (= :variable (:kind element))
                 (if (= group-var (:variable element))
                   :long
                   (types (:variable element)))
                 (if (#{:count :count-distinct}
                       (:operator element))
                   :long
                   :data))
     :nullable?
     (boolean (#{:min :max} (:operator element)))}))

(defn- grouped-projection
  [elements descriptors native-vars bound anchors parameters clauses
   aggregate? with boundary native-find native-with column]
  (let [partials    (into [] (comp (filter #(= :aggregate (:kind %)))
                                   (distinct))
                          elements)]
    (when (and aggregate?
               (empty? native-with)
               (seq native-find)
               (every? #(if (= :variable (:kind %))
                          (native-vars (:variable %))
                          (#{:count :sum :min :max} (:operator %)))
                       elements)
               (empty? (set/difference parameters bound))
               (or (every? #(#{:min :max} (:operator %)) partials)
                   (set/subset?
                     anchors
                     (determined descriptors (:remote clauses)
                                 (into (set with)
                                       (map :variable) partials)))))
      (let [find (into (mapv #(hash-map :kind :variable :variable %)
                             boundary)
                       partials)]
        {:find    find
         :with    with
         :columns (mapv #(column "grouped_" %1 %2) (range) find)}))))

(defn- fragment-request [prepared external clauses input remote-vars]
  (merge (:request (first (:groups prepared)))
         {:semantics-version 1
          :sources (mapv #(select-keys % [:symbol :descriptor]) external)
          :clauses (:remote clauses)
          :bindings (select-keys (:bindings input) remote-vars)}))

(defn- fragment-boundary
  [{:keys [entries compiled]} input external elements]
  (let [parsed        (:parsed compiled)
        [root]        (:regions compiled)
        native        (filterv :native entries)
        patterns      (mapv
                        #(assoc (:clause %) :source-symbol (:source-symbol %))
                        (:patterns root))
        descriptors   (into {} (map (juxt :symbol :descriptor)) external)
        native-nodes  (filterv
                        #(instance? Pattern %)
                        (map :node (:core-clauses root)))
        native-vars   (set/union (set (map :variable (:columns input)))
                                 (into #{} (mapcat vars) native-nodes))
        remote-vars   (into #{} (mapcat contract/variables) patterns)
        input-types   (into {}
                            (comp (remove :nullable?)
                               (map (juxt :variable :type)))
                            (:columns input))
        types         (remote-variable-types patterns descriptors)
        ;; Range bounds come from one captured input tuple. Keep its columns
        ;; together through projection, deduplication and every provider batch.
        exported      (exported-predicates root remote-vars input-types types)
        shared        (set/intersection native-vars remote-vars)
        bound         (set (keys (:bindings input)))
        anchors       (set/difference shared bound)
        parameters    (set/difference
                        (into #{} (mapcat contract/variables) (vals exported))
                        remote-vars)
        base          (inc (long (reduce max -1 (map :id patterns))))
        ;; A negated fact on an entity the fragment reads from the same
        ;; source is a column absence in the remote statement.
        absences      (remote-absences compiled root patterns descriptors base)
        clauses
        (partition-clauses root patterns native-vars exported base absences)
        aggregate?    (boolean (some #(= :aggregate (:kind %)) elements))
        with          (mapv :symbol (:qwith parsed))
        boundary-vars (set/union anchors (set/difference parameters bound))
        taken         (set/union native-vars remote-vars)]
    (when (and (or (and (seq native)
                        (seq native-nodes))
                   (and (empty? native)
                        (empty? (:native clauses))
                        (seq parameters)
                        (every? #(= (input-types %) (types %)) shared)))
               (or (empty? parameters) (seq anchors))
               clauses
               (every? some? absences)
               (seq boundary-vars)
               (every? taken (concat (map :variable elements) with))
               (every? #(or (not= :aggregate (:kind %))
                            (remote-vars (:variable %)))
                       elements)
               (not-any? #{::mixed} (vals types)))
      {:native native :native-vars native-vars :remote-vars remote-vars
       :input-types input-types :types types :descriptors descriptors
       :anchors anchors :bound bound :parameters parameters :clauses clauses
       :aggregate? aggregate? :with with :taken taken
       :boundary (vec (sort boundary-vars))})))

(defn- fragment-shape [compilation input external elements]
  (when-let [{:keys [native native-vars remote-vars input-types types
                     descriptors anchors bound parameters clauses aggregate?
                     with taken boundary]}
             (fragment-boundary compilation input external elements)]
    (let [prepared (:prepared compilation)
          [native-find native-with prefix-vars]
          (prefix-projection
            elements native-vars remote-vars with boundary)
          group-var   (fresh taken "group")
          witness-var (fresh (conj taken group-var) "witness")
          remote-find
          (remote-projection
            elements native-vars aggregate? with group-var)
          inputs
          (fragment-inputs
            input-types types aggregate? boundary native-with group-var
            witness-var)
          column      (column-builder types taken group-var)
          columns
          (mapv #(column "column_" %1 %2) (range) remote-find)
          request
          (fragment-request prepared external clauses input remote-vars)
          grouped
          (grouped-projection
            elements descriptors native-vars bound anchors parameters
            clauses aggregate? with boundary native-find native-with
            column)]
      {:native-entries native
       :prefix-vars    prefix-vars
       :native-find    native-find
       :native-with    native-with
       :native-vars    native-vars
       :elements       elements
       :aggregate?     aggregate?
       ;; A native prefix is distinct if the output determines the group
       ;; through its find keys or through cardinality-one attributes.
       :distinct-rows?
       (or aggregate?
           (and (empty? with)
                (set/subset? (set prefix-vars)
                             (determined descriptors (:remote clauses)
                                         (set (map :variable elements))))))
       :group-var      group-var
       :witness-var    witness-var
       ;; With many keys, one statement grouped by the boundary replaces
       ;; keyed statements; the native side joins its partial aggregates.
       :grouped
       (when grouped
         (assoc grouped
                :boundary boundary
                :request (merge request
                                {:mode    :relational
                                 :find    (:find grouped)
                                 :with    (:with grouped)
                                 :columns (:columns grouped)})))
       :prefix-query   (parser/map->Query
                         {:qfind  (parser/->FindRel
                                    (mapv parser/->Variable prefix-vars))
                          :qin    []
                          :qwhere (:native clauses)})
       :provider       (:source (first external))
       :request
       (merge request
              (when (and (not aggregate?)
                         (= 1 (count native) (count external))
                         (true? (get (:descriptor (first external))
                                     ::source/independent-rows-upper-bound?)))
                {:datalevin.query.source/independent-rows-upper-bound? true})
              {:mode    :relational-fragment
               :inputs  inputs
               :find    remote-find
               :columns columns
               :with    (if aggregate?
                          (cond-> (filterv remote-vars with)
                            (seq native-with) (conj witness-var))
                          [])})})))

(defn- shape
  [compilation input external]
  (let [elements (mapv
                   relational/projection
                   (parser/find-elements
                     (get-in compilation [:compiled :parsed :qfind])))]
    (when (every? some? elements)
      (fragment-shape compilation input external elements))))

(defn- request-plan!
  [runtime compilation input external]
  (let [compiled  (:compiled compilation)
        n         (+ (count (get-in compiled [:regions 0 :patterns]))
                     (count (get-in compiled [:regions 0 :core-clauses]))
                     (count (parser/find-elements
                              (get-in compiled [:parsed :qfind])))
                     (count (get-in compiled [:parsed :qwith])))
        workspace (control/reserve!
                    (:control runtime) {:retained-bytes (+ 8192 (* 8192 n))})]
    (try
      (when-let [shape (shape compilation input external)]
        (let [token (rt/charge-copy! runtime
                                     (dissoc (:request shape) :control))]
          (try
            (if-let [response (rt/invoke
                                runtime :planning
                                #(source/-plan-relational-fragment
                                   (:provider shape) (:request shape)))]
              (do
                (ensure!
                  (and
                    (value/plain-map? response)
                    (= #{:plan :columns :constraints}
                       (disj (set (keys response))
                             ::source/independent-rows-upper-bound))
                    (or (not (contains?
                               response ::source/independent-rows-upper-bound))
                        (let [n (::source/independent-rows-upper-bound
                                  response)]
                          (and (get-in shape
                                       [:request
                                        ::source/independent-rows-upper-bound?])
                               (integer? n)
                               (<= 0 n Long/MAX_VALUE))))
                    (value/plain-map?
                      (:plan response))
                    (= (:columns (:request shape)) (:columns response))
                    (= #{:max-binding-rows :max-binding-bytes}
                       (set (keys (:constraints response))))
                    (every?
                      #(and (integer? %) (<= 1 % Long/MAX_VALUE))
                      (vals (:constraints response))))
                  :planning)
                (rt/retain-copy! runtime response)
                (rt/retain! runtime token)
                (let [grouped (:grouped shape)
                      plan    (when grouped
                                (relational/local-plan!
                                  runtime nil (:provider shape)
                                  (:request grouped)
                                  (parser/map->Query
                                    {:qfind (parser/->FindRel
                                              (mapv #(parser/->Variable
                                                       (:variable %))
                                                    (:columns grouped)))})))]
                  (assoc shape
                         :response (value/owned-copy response)
                         :grouped (when plan (assoc grouped :plan plan)))))
              (do (control/release! token) nil))
            (catch Throwable e (control/release! token) (throw e)))))
      (finally (control/release! workspace)))))

(defn- plan!
  [runtime {:keys [compiled prepared entries] :as compilation} input]
  (let [groups  (:groups prepared)
        regions (:regions compiled)
        parsed  (:parsed compiled)]
    (when (and (= 1 (count groups))
               ;; Each external negation is a site with one body region; the
               ;; shape turns it into an :absence clause or declines.
               (every? #(and (= :negation (:kind %))
                             (= (:region-id (first regions))
                                (:parent-region %)))
                       (:sites compiled))
               (= (inc (count (:sites compiled))) (count regions))
               (empty? (:rules compiled))
               (empty? (:qhaving parsed))
               (empty? (:qorder parsed))
               (nil? *math-context*))
      (let [external (:entries (first groups))]
        (when (and (seq external)
                   (or (seq (:columns input))
                       (< (count external) (count entries)))
                   (seq (:patterns (first regions)))
                   (every?
                     #(inl/implements-protocol? source/IRelationalFragmentSource
                                                (:source %))
                     external)
                   (every?
                     #(or (instance? Pattern %) (instance? Predicate %)
                          (instance? Not %))
                     (:qwhere parsed)))
          (request-plan! runtime compilation input external))))))

(defn- independent-driver
  [runtime shape input snapshots]
  (let [{:keys [aggregate? native-entries prefix-query request response]}
        shape

        rows     (:datalevin.query.source/independent-rows-upper-bound response)
        bindings (:bindings input)]
    (when (and rows
               (not aggregate?)
               (= 1 (count native-entries))
               (= 1 (count (:sources request)))
               (every?
                 #(contains? bindings (:variable %))
                 (:columns input)))
      (let [keys (into #{} (map :variable) (:inputs request))
            native-rows
            (native-plan/prefix-seed-rows
              runtime snapshots
              (:native (first native-entries))
              (:qwhere prefix-query) bindings keys)]
        ;; Require a margin for native probe work and rough seed counts. The
        ;; bound is advisory for placement, including when it happens to be
        ;; zero.
        (when (and native-rows
                   (<= (max 1 (long rows)) (quot (long native-rows) 2)))
          (get-in request [:sources 0 :symbol]))))))

(defn- prepare-groups!
  [runtime shape relation]
  (let [{:keys [prefix-vars native-find native-with aggregate? request]}
        shape

        indices (mapv (:attrs relation) prefix-vars)
        groups  (QueryKey$KeyMap.)
        order   (atom [])]
    (doseq [^objects tuple (:tuples relation)]
      (control/check-active! (:control runtime))
      (rt/retain-bytes! runtime 2048)
      (let [values (mapv #(aget tuple (int %)) indices)
            _      (rt/retain-copy! runtime values)
            row    (zipmap prefix-vars (value/owned-copy values))
            key    (if aggregate? (mapv row native-find) values)]
        (when (every?
                (fn [{:keys [variable type]}]
                  (value/matches-type? type (row variable)))
                (take
                  (- (count (:inputs request))
                     (if (and aggregate?
                              (seq native-with))
                       2
                       1))
                  (:inputs request)))
          (let [group
                (or (.get groups key)
                    (let [g {:id        (long (count @order))
                             :host      row
                             :seen      (QueryKey$KeySet.)
                             :witnesses (QueryKey$KeyMap.)
                             :bindings  (atom [])}]
                      (.put groups key g) (swap! order conj g) g))
                witnesses (:witnesses group)
                witness   (mapv row native-with)
                witness-id
                (or (.get ^QueryKey$KeyMap witnesses witness)
                    (let [id (long (.size ^QueryKey$KeyMap witnesses))]
                      (.put ^QueryKey$KeyMap witnesses witness id) id))
                values
                (mapv
                  (fn [{:keys [variable]}]
                    (cond (= variable (:group-var shape))   (:id group)
                          (= variable (:witness-var shape)) witness-id
                          :else                             (row variable)))
                  (:inputs request))]
            (when (.add ^QueryKey$KeySet (:seen group) values)
              (rt/retain-copy! runtime values)
              (swap! (:bindings group) conj values))))))
    @order))

(defn- batches
  [shape groups]
  (let [request (:request shape)
        columns (:inputs request)
        ;; One statement carries the whole batch, so the provider's declared
        ;; maximum, not a fixed lookup batch size, bounds it with the limit.
        cap
        (min (long (get-in request [:limits :binding-rows]))
             (long (get-in shape [:response :constraints :max-binding-rows])))
        byte-cap
        (min (long (get-in request [:limits :binding-bytes]))
             (long (get-in shape [:response :constraints :max-binding-bytes])))
        pack
        #(mapv (fn [i values] {:binding-id (long i) :values values}) (range) %)
        ;; Generated binding vectors carry no metadata or backing, and the
        ;; group id input makes them unique, so a batch's exact charge is its
        ;; header plus a charge per binding: size each binding once.
        header (value/owned-bindings-header-charge columns nil)
        add    #(if (value/at-most? %1 byte-cap) (value/add-charge %1 %2) %1)
        sized
        (mapv
          (fn [group]
            (let [rows @(:bindings group)]
              [rows
               (reduce
                 (fn [n values]
                   (control/check-active! (:control request))
                   (add n (value/owned-binding-element-charge
                            {:binding-id 0 :values values} nil)))
                 header rows)]))
          groups)
        fits? #(and (<= (long %1) cap) (value/at-most? %2 byte-cap))]
    (loop [sized   sized
           pending []
           bytes   header
           out     []]
      (control/check-active! (:control request))
      (if-let [[rows own] (first sized)]
        (when (fits? (count rows) own)
          (let [total (add bytes (- (long own) (long header)))]
            (if (fits? (+ (count pending) (count rows)) total)
              (recur (next sized) (into pending rows) total out)
              (recur sized [] header (conj out (pack pending))))))
        (cond-> out (seq pending) (conj (pack pending)))))))

(defn- describe!
  "Describe a shape with a :request as one region of its own program."
  [runtime compilation shape groups policy kind]
  (when (:diagnostics runtime)
    (let [descriptors (into {}
                            (map (juxt :symbol :descriptor))
                            (:entries compilation))]
      (diagnostics/sources!
        runtime
        (mapv
          #(assoc
             % :definition-id (:definition-id (descriptors (:source %)))
             :definition-fingerprint
             (:definition-fingerprint (descriptors (:source %)))
             :scope-id (get-in (descriptors (:source %)) [:scope :id]))
          (session/explain! runtime groups)))
      (diagnostics/region!
        runtime
        {:program-id         (diagnostics/program! runtime)
         :region-id          0
         :policy             policy
         :selection          :provider
         :conditional-inputs true
         :steps
         [{:source-symbol  (get-in shape [:request :sources 0 :symbol])
           :alternative-id (name kind)
           :covers         (set (map :id (get-in shape [:request :clauses])))
           :access         {:kind kind}
           :columns        (get-in shape [:request :columns])}]
         :operators          []}))))

(defn- close-after!
  [primary close]
  (try
    (close)
    (catch Throwable e
      (if primary
        (when-not (identical? primary e)
          (.addSuppressed ^Throwable primary e))
        (throw e)))))

(defn- consume!
  "Fetch one keyed statement's rows into emit! until it is exhausted or
  done? holds."
  [runtime shape group bindings emit! done?]
  (let [request          (:request shape)
        response         (:response shape)
        descriptor       (get-in request [:sources 0 :descriptor])
        open
        (merge
          (:context group)
          {:source-symbol          (get-in request [:sources 0 :symbol])
           :region-id              0
           :scope-id               (get-in descriptor [:scope :id])
           :definition-fingerprint (:definition-fingerprint descriptor)
           :alternative-id         "relational-fragment"
           :plan                   (:plan response)
           :columns                (:columns response)
           :bindings               bindings})
        permission
        (permissions/reserve-open! (:consumption group)
                                   {:id         "relational-fragment"
                                    :scope-id   (:scope-id open)
                                    :properties {:replay   :identical
                                                 :ordering []}}
                                   open)
        close-permission (rt/own! runtime #(.close ^Closeable permission))
        trace            (diagnostics/cursor! runtime open true)
        group-index      (.indexOf
                           ^java.util.List (mapv :variable (:inputs request))
                           (:group-var shape))
        allowed          (set (map #(nth (:values %) group-index) bindings))
        primary          (volatile! nil)]
    (try
      (let [cursor (rt/invoke
                     runtime :open #(source/-open-relational-fragment-cursor
                                      (:session group) open))]
        (ensure! (inl/implements-protocol? source/IQuerySourceCursor cursor)
                 :planning)
        (let [close (rt/own! runtime #(source/-close-cursor! cursor))
              fetch {:control   (:control runtime)
                     :max-rows  (get-in request [:limits :batch-rows])
                     :max-bytes (get-in request [:limits :batch-bytes])}]
          (try
            (loop []
              (let [b (batch/accept!
                        runtime (:columns response) false fetch
                        (rt/invoke
                          runtime :fetch #(source/-next-batch! cursor fetch))
                        identity)]
                (try
                  (doseq [row (:rows b)
                          :while (not (done?))]
                    (control/check-active! (:control runtime))
                    (ensure! (contains? allowed (first row)) :planning)
                    (emit! row))
                  (diagnostics/batch!
                    runtime trace (:row-count b) (:byte-count b))
                  (finally
                    (some-> (:reservation b) control/release!)))
                (when-not (or (:exhausted? b) (done?))
                  (recur))))
            (when (:diagnostics runtime)
              (diagnostics/metrics!
                runtime trace
                (rt/invoke runtime :metrics #(source/-cursor-metrics cursor))))
            (catch Throwable e
              (vreset! primary e)
              (throw e))
            (finally
              (close-after! @primary close)))))
      (catch Throwable e
        (vreset! primary e)
        (throw e))
      (finally
        (close-after! @primary close-permission)))))

(defn- close-scope!
  [runtime]
  (let [actions (reverse
                  (first (swap-vals! (:cleanup runtime) (constantly []))))
        error   (volatile! nil)]
    (doseq [action actions]
      (try
        (action)
        (catch Throwable e
          (if-let [first-error @error]
            (.addSuppressed ^Throwable first-error e)
            (vreset! error e)))))
    (when-let [e @error]
      (throw e))))

(defn- grouped-query
  "The original query over partial rows: each aggregate combines its
  partials, and the boundary keeps the partials of distinct keys apart."
  [parsed grouped]
  (let [n       (count (:boundary grouped))
        partial (zipmap (subvec (:find grouped) n)
                        (map :variable (subvec (:columns grouped) n)))
        combine {:count 'sum :sum 'sum :min 'min :max 'max}
        element (fn [e]
                  (if-let [p (when (parser/aggregate? e)
                               (relational/projection e))]
                    (assoc e
                           :fn (parser/->PlainSymbol (combine (:operator p)))
                           :args [(parser/->Variable (partial p))])
                    e))
        find    (:qfind parsed)
        find    (if (or (instance? FindRel find) (instance? FindTuple find))
                  (update find :elements #(mapv element %))
                  (update find :element element))
        found   (set (parser/find-vars find))]
    (assoc parsed :qfind find
           :qwith (mapv parser/->Variable
                        (remove found (:boundary grouped))))))

(defn- grouped-rows!
  "Join one statement's partial rows, one per boundary key, to the native
  prefix groups. Keys without a native group are dropped."
  [runtime shape session groups query]
  (let [{:keys [boundary plan]} (:grouped shape)
        n        (count boundary)
        check!   #(control/check-active! (:control runtime))
        partials (QueryKey$KeyMap.)
        _        (doseq [row (relational/rows!
                                runtime (assoc plan :group session))]
                   (check!)
                   ;; A returned group has facts, so even min and max are set.
                   (ensure! (and (every? some? (subvec row n))
                                 (nil? (.put partials (subvec row 0 n)
                                             (subvec row n))))
                            :planning))
        found    (zipmap (map :variable (drop n (:columns (:grouped shape))))
                         (range))
        place    (zipmap boundary (range))
        vars     (into (vec (parser/find-vars (:qfind query)))
                       (map :symbol) (:qwith query))
        out      (spill/new-spillable-set nil {:spill-threshold
                                               Long/MAX_VALUE})]
    (doseq [group groups
            values @(:bindings group)
            :let [key (subvec values 0 n)
                  partial (.get partials key)]
            :when partial]
      (check!)
      ;; The host is one native row of the group: only find values are
      ;; shared by all its rows, so boundary values come from the key.
      (let [row (mapv #(cond (place %)  (nth key (place %))
                             (found %)  (nth partial (found %))
                             :else      (get (:host group) %))
                      vars)]
        (rt/retain-copy! runtime row)
        (rt/retain-bytes! runtime 192)
        (.cons ^clojure.lang.IPersistentCollection out
               (value/owned-copy row))))
    out))

(defn- prepare-run!
  "Run the native prefix and size keyed batches before any session is
  acquired. Return nil on decline. Otherwise the result holds the prefix
  scope's :close, which the caller runs after the fragment."
  [runtime shape input execute? compile-prefix]
  (let [prefix-runtime (assoc runtime :cleanup (atom []))
        close          (rt/own! runtime #(close-scope! prefix-runtime))
        ready
        (try
          (let [relation
                (if (and (empty? (:native-entries shape))
                         (empty? (get-in shape [:prefix-query :qwhere])))
                  (:relation input)
                  (compile-prefix prefix-runtime shape input execute?))
                groups  (when execute?
                          (prepare-groups! prefix-runtime shape relation))
                batches (when execute?
                          (batches shape groups))
                ;; Keys that do not fit one keyed statement go to the grouped
                ;; statement, whose cost does not grow with the key count.
                grouped? (and execute?
                              (:grouped shape)
                              (or (nil? batches) (next batches)))]
            (when (or (not execute?) (some? batches) grouped?)
              {:shape    shape
               :groups   groups
               :batches  batches
               :grouped? grouped?}))
          (catch Throwable e
            (close-after! e close)
            (throw e)))]
    (if ready
      (assoc ready :close close)
      (do (close) nil))))

(defn- run-prepared!
  "Run a prepared fragment on acquired sessions, the first of which serves
  its source. A reduction {:rf :init} receives each result row as it arrives
  when the rows are distinct result rows; the result is then the reduced
  value, marked :streamed. An internal result feeds another result and
  charges no result quota; hold! receives its rows' reservations."
  ([runtime compilation prepared sessions execute? reduction internal?]
   (run-prepared! runtime compilation prepared sessions execute? reduction
                  internal? nil))
  ([runtime compilation {:keys [shape groups batches grouped?]} sessions
    execute? reduction internal? hold!]
   (let [session (first sessions)]
     (ensure!
       (inl/implements-protocol? source/IRelationalFragmentSession
                   (:session session))
       :planning)
     (describe! runtime compilation shape sessions
                :relational-fragment-v1 :relational-fragment)
     (cond
       (not execute?)
       {:result nil :fragment? true}
       grouped?
       (let [parsed (get-in compilation [:compiled :parsed])
             query  (grouped-query parsed (:grouped shape))]
         {:fragment? true
          :result
          (relational/finish!
            runtime query nil
            (grouped-rows! runtime shape session groups query)
            false internal? hold!)})
       :else
       (let [parsed  (get-in compilation [:compiled :parsed])
             ;; Streamed rows are owned copies charged to no result quota.
             stream  (when (and reduction
                                (:distinct-rows? shape)
                                (relational/streamable-find? parsed))
                       (volatile! (:init reduction)))
             coll?   (instance? FindColl (:qfind parsed))
             done?   #(boolean (and stream (reduced? @stream)))
             bounded (when-not stream
                       (window/collector! runtime parsed))
             collected
             (when-not (or stream bounded)
               (spill/new-spillable-set
                 nil {:spill-threshold Long/MAX_VALUE}))
             ;; Collected rows are charged until the result holds them.
             stage   (volatile! [])
             elements (:elements shape)
             remote-positions
             (into {}
                   (map-indexed
                     (fn [i e]
                       [(if (= :variable (:kind e))
                          (:variable e)
                          e)
                        i]))
                   (get-in shape [:request :find]))
             all-vars
             (into (vec (parser/find-vars
                          (:qfind (get-in compilation
                                          [:compiled :parsed]))))
                   (map :symbol)
                   (get-in compilation [:compiled :parsed :qwith]))
             emit!
             (fn [row]
               (let [id (first row)]
                 (ensure!
                   (and (integer? id)
                        (not (neg? (compare id 0)))
                        (value/at-most? id (dec (count groups))))
                   :planning)
                 (let [host (:host (nth groups (int id)))
                       output
                       (if (:aggregate? shape)
                         (mapv
                           (fn [e]
                             (if (and (= :variable (:kind e))
                                      ((:native-vars shape)
                                       (:variable e)))
                               (get host (:variable e))
                               (nth row (remote-positions
                                          (if (= :variable
                                                 (:kind e))
                                            (:variable e)
                                            e)))))
                           elements)
                         (mapv
                           #(if ((:native-vars shape) %)
                              (get host %)
                              (nth row (remote-positions %)))
                           all-vars))]
                   (cond
                     stream
                     (let [row (value/owned-copy output)]
                       (vswap! stream (:rf reduction)
                               (if coll? (first row) row)))
                     bounded
                     ((:add! bounded) output)
                     :else
                     (do
                       (staged! runtime stage output)
                       (.cons
                         ^clojure.lang.IPersistentCollection
                         collected
                         (value/owned-copy output)))))))]
         (try
           (doseq [bindings batches
                   :while    (not (done?))]
             (consume! runtime shape session bindings emit! done?))
           (if stream
             {:fragment? true :streamed true :result (unreduced @stream)}
             {:fragment? true
              :result
              (relational/finish!
                runtime parsed
                (mapv
                  #(hash-map :variable
                             (symbol (str "?fragment_final_" %)))
                  (range (count elements)))
                (if bounded
                  ((:rows bounded))
                  collected)
                (:aggregate? shape)
                internal?
                hold!
                (when-not (:aggregate? shape)
                  #(release-staged! stage %)))})
           (finally (release-stage! stage))))))))

(defn try!
  "Compile the native prefix through the shared compiler. Return nil before
  acquisition on decline or an oversized complete aggregate group; never split
  such groups or merge partial aggregates. Pins are owned by the caller."
  [runtime compilation input snapshots execute? compile-prefix reduction]
  (when-let [shape (plan! runtime compilation input)]
    (or
      (when-let [driver (independent-driver runtime shape input snapshots)]
        {:independent-driver driver})
      (when-let [ready (prepare-run! runtime shape input execute?
                                     compile-prefix)]
        (let [primary (volatile! nil)]
          (try
            (run-prepared! runtime compilation ready
                           (session/acquire! runtime (:prepared compilation))
                           execute? reduction false)
            (catch Throwable e
              (vreset! primary e)
              (throw e))
            (finally
              (close-after! @primary (:close ready)))))))))

(defn- query-var? [x] (and (symbol? x) (str/starts-with? (name x) "?")))

(defn- input-vars
  "Collection and relation columns constrain rows even without a fixed value."
  [{:keys [bindings columns]}]
  (into (set (keys bindings)) (map :variable) columns))

(defn- fact-key
  "[source entity attribute] of a data pattern on an entity variable."
  [source clause]
  (when (vector? clause)
    (let [[x & more] clause
          [src terms] (if (and (symbol? x) (str/starts-with? (name x) "$"))
                        [x more]
                        [source clause])
          [e a]       terms]
      (when (and (query-var? e) (keyword? a))
        [src e a]))))

(defn- absent-key
  "[source entity attribute] whose every fact a negation of one data pattern
  denies: the pattern leaves its value unconstrained."
  [clause]
  (when (seq? clause)
    (let [[x & more]        clause
          [src [op & body]] (if (= 'not x) ['$ clause] [x more])]
      (when (and (= 'not op) (symbol? src) (= 1 (count body)))
        (let [pattern (first body)
              [s :as k] (fact-key src pattern)
              terms   (if (= s (first pattern)) (rest pattern) pattern)]
          (when (and k
                     (<= (count terms) 3)
                     (or (< (count terms) 3) (= '_ (nth terms 2))))
            k))))))

(defn- disjoint?
  "True when, for some witness variable, one branch holds a fact the other
  negates, so no witness tuple satisfies both."
  [witnesses a b]
  (let [facts  #(into #{} (keep (partial fact-key '$)) %)
        absent #(into #{} (keep absent-key) %)
        denies (fn [x y]
                 (some #(contains? witnesses (second %))
                       (set/intersection (facts x) (absent y))))]
    (boolean (or (denies a b) (denies b a)))))

(defn- union-branches
  "The branches of a `where` that is one `or-join` on plain variables."
  [parsed]
  (let [[clause & more] (:qorig-where parsed)]
    (when (and (seq? clause) (nil? more) (= 'or-join (first clause)))
      (let [[_ vars & branches] clause]
        (when (and (vector? vars)
                   (every? query-var? vars)
                   (<= 2 (count branches) 8))
          {:vars     (set vars)
           :branches (mapv #(if (and (seq? %) (= 'and (first %)))
                              (vec (rest %))
                              [%])
                           branches)})))))

(defn- union-shape
  "The branch queries when the union's result equals the union of theirs,
  and its counts the sums of theirs, else nil."
  [compilation input]
  (let [parsed     (get-in compilation [:compiled :parsed])
        union      (union-branches parsed)
        found      (parser/find-elements (:qfind parsed))
        elements   (mapv relational/projection found)
        aggregate? (some #(= :aggregate (:kind %)) elements)
        with       (mapv :symbol (:qwith parsed))
        witnesses  (into (set with) (map :variable) elements)
        inputs     (input-vars input)
        used       #(into #{} (filter query-var?) (flatten (seq %)))]
    (when (and union
               (every? some? elements)
               (apply distinct? elements)
               (empty? (:qhaving parsed))
               (empty? (:qorder parsed))
               (nil? *math-context*)
               (empty? (get-in compilation [:compiled :rules]))
               (= 1 (count (get-in compilation [:prepared :groups])))
               (set/subset? witnesses (:vars union))
               (every? #(or (= :variable (:kind %)) (= :count (:operator %)))
                       elements)
               ;; An input outside the join variables would be a fresh
               ;; variable inside its branch, not the input.
               (every? #(set/subset? (set/intersection inputs (used %))
                                     (:vars union))
                       (:branches union))
               (or (not aggregate?)
                   (every? (fn [[i a]]
                             (every? #(disjoint? witnesses a %)
                                     (subvec (:branches union) (inc (long i)))))
                           (map-indexed vector (:branches union)))))
      {:elements   elements
       :aggregate? aggregate?
       :branches   (:branches union)
       :query
       (assoc parsed
              :qfind (parser/->FindRel
                       (if aggregate?
                         (vec found)
                         (into (vec found) (map parser/->Variable) with)))
              :qwith (when aggregate? (:qwith parsed))
              :qlimit nil :qoffset nil :qreturn-map nil)})))

(defn try-union!
  "Run a `where` that is one `or-join` of whole conjunctions as one fragment
  per branch, on sessions acquired once: each branch reads the same
  snapshots and plans like the query with that body alone. A branch of a
  relation that is not a fragment can run as one whole relational query
  instead. Return nil before acquisition unless every branch runs one of
  these ways."
  [runtime compilation input execute? compile-prefix compile-branch]
  (when-let [{:keys [elements aggregate? branches query]}
             (union-shape compilation input)]
    (let [compilations
          (mapv #(assoc compilation :compiled
                        (:compiled
                          (compile-branch
                            (assoc query
                                   :qorig-where %
                                   :qwhere (parser/parse-where %))
                            input)))
                branches)
          shapes (mapv #(plan! runtime % input) compilations)
          ;; Partial aggregates come from fragments only.
          plans  (mapv (fn [shape branch]
                         (when (and (nil? shape) (not aggregate?))
                           (relational/branch-plan! runtime branch input)))
                       shapes compilations)]
      (when (every? some? (map #(or %1 %2) shapes plans))
        (let [readies (volatile! [])
              primary (volatile! nil)]
          (try
            (when-let [prepared
                       (reduce
                         (fn [out shape]
                           (if (nil? shape)
                             (conj out nil)
                             (if-let [ready (prepare-run! runtime shape input
                                                          execute?
                                                          compile-prefix)]
                               (do (vswap! readies conj ready)
                                   (conj out ready))
                               (reduced nil))))
                         [] shapes)]
              (let [groups  (session/acquire! runtime (:prepared compilation))
                    parsed  (get-in compilation [:compiled :parsed])
                    ;; The result of a plain relation is the merged rows
                    ;; themselves.
                    direct? (and (not aggregate?)
                                 (instance? FindRel (:qfind parsed))
                                 (empty? (:qwith parsed))
                                 (nil? (:qlimit parsed))
                                 (nil? (:qoffset parsed))
                                 (nil? (:qreturn-map parsed)))
                    ;; Branch rows feed the merged result, the only one
                    ;; charged as a result: a row two branches return is one
                    ;; result. Plain rows are merged as they are, under
                    ;; their branches' charges; tagged partials are charged
                    ;; until the result holds them.
                    branches (volatile! [])
                    releases (volatile! [])
                    release! (fn []
                               (release-stage! branches)
                               (run! #(%) @releases)
                               (vreset! releases []))
                    merged   (volatile! [])]
                (try
                  (let [hold!   #(vswap! branches conj %)
                        results
                        (mapv (fn [branch ready plan]
                                (if ready
                                  (:result (run-prepared!
                                             runtime branch ready groups
                                             execute? nil true hold!))
                                  (do (describe! runtime branch plan groups
                                                 :relational-v1 :relational)
                                      (when execute?
                                        (relational/rows!
                                          runtime
                                          (assoc plan
                                                 :group (first groups)
                                                 :row-releases releases))))))
                              compilations prepared plans)]
                    (if-not execute?
                      {:result nil :fragment? true}
                      (let [collected (spill/new-spillable-set
                                        nil {:spill-threshold Long/MAX_VALUE})
                            taken     (into (set (:qwith query))
                                            (map :variable) elements)
                            tag       (fresh taken "branch")]
                        (doseq [[i rows] (map-indexed vector results)
                                row      rows]
                          (control/check-active! (:control runtime))
                          (.cons ^clojure.lang.IPersistentCollection collected
                                 (if aggregate?
                                   (staged! runtime merged (conj (vec row) i))
                                   (vec row))))
                        ;; The result charges these rows itself next, or
                        ;; the stage holds their tagged copies.
                        (when (or aggregate? direct?) (release!))
                        {:fragment? true
                         :result
                         (if aggregate?
                           ;; Disjoint branches: each count is the sum of
                           ;; theirs. The tag keeps equal partials of two
                           ;; branches apart.
                           (relational/finish!
                             runtime
                             (grouped-query
                               parsed
                               {:boundary [tag]
                                :find     (into [{:kind     :variable
                                                  :variable tag}]
                                                elements)
                                :columns
                                (into [{:variable tag}]
                                      (map-indexed
                                        (fn [i e]
                                          {:variable
                                           (if (= :aggregate (:kind e))
                                             (fresh taken (str "partial" i))
                                             (:variable e))}))
                                      elements)})
                             nil collected false)
                           (relational/finish! runtime parsed nil collected
                                               false))})))
                (finally
                  (release!)
                  (release-stage! merged)))))
            (catch Throwable e
              (vreset! primary e)
              (throw e))
            (finally
              ;; Close every prefix scope; the first failure is primary.
              (doseq [ready (reverse @readies)]
                (try
                  (close-after! @primary (:close ready))
                  (catch Throwable e
                    (vreset! primary e))))
              (when-let [e @primary]
                (throw e)))))))))

(defn- anti-shape
  "For a relation whose `where` holds one top-level `not`, the negated body
  as a query of the variables it shares with the rest, and the rest as a
  query of the result and those variables, else nil. Shared single-valued
  inputs are the same in both and need no join; every other shared
  variable must be bound by a fact of the body. Then a row of the rest
  survives exactly when its shared values are not a row of the body."
  [compilation input]
  (let [parsed   (get-in compilation [:compiled :parsed])
        where    (:qorig-where parsed)
        negated? #(and (seq? %) (#{'not 'not-join} (first %)))
        [clause] (filter negated? where)
        others   (vec (remove #(identical? clause %) where))
        found    (parser/find-elements (:qfind parsed))
        elements (mapv relational/projection found)
        used     #(into #{} (filter query-var?) (flatten (seq %)))
        join?    (= 'not-join (first clause))
        body     (vec (if join? (drop 2 clause) (rest clause)))
        facts    (into #{}
                       (comp (filter #(and (vector? %)
                                           (not (seq? (first %)))))
                             (mapcat used))
                       body)
        inputs   (input-vars input)
        scalars  (set (keys (:bindings input)))
        shared   (if join?
                   (set (second clause))
                   (set/intersection (used body)
                                     (into inputs (used others))))
        keys     (vec (sort (set/difference shared scalars)))
        native   (into #{} (comp (filter :native) (map :symbol))
                       (:entries compilation))
        source?  #(and (symbol? %) (str/starts-with? (name %) "$"))
        ;; Patterns without a source read the default one.
        reads    (into (into #{} (filter source?) (flatten (seq body)))
                       (keep #(when (and (vector? %)
                                         (not (seq? (first %)))
                                         (not (source? (first %))))
                                '$))
                       (tree-seq sequential? seq body))]
    (when (and clause
               (= 1 (count (filter negated? where)))
               ;; Each part runs as a fragment or a relational query; other
               ;; sources may not even capture a part alone.
               (every? #(or (:native %)
                            (inl/implements-protocol?
                              source/IRelationalQuerySource (:source %)))
                       (:entries compilation))
               (seq others)
               (or (not join?) (vector? (second clause)))
               (seq keys)
               (set/subset? (set keys) facts)
               ;; A join variable the rest leaves unbound is not shared.
               (set/subset? (set keys) (into inputs (used others)))
               (instance? FindRel (:qfind parsed))
               (every? #(= :variable (:kind %)) elements)
               (empty? (:qwith parsed))
               (empty? (:qhaving parsed))
               (empty? (:qorder parsed))
               (nil? (:qlimit parsed))
               (nil? (:qoffset parsed))
               (nil? (:qreturn-map parsed))
               (nil? *math-context*)
               (empty? (get-in compilation [:compiled :rules]))
               (= 1 (count (get-in compilation [:prepared :groups]))))
      (let [result (mapv :variable elements)
            extra  (vec (remove (set result) keys))
            query  (assoc parsed :qwith nil :qlimit nil :qoffset nil
                          :qreturn-map nil)]
        {:keys  keys
         ;; Declared scalar inputs correlate even though they need no key.
         :join-vars (when join? shared)
         ;; A body over native data alone runs as a native query.
         :native-body? (boolean (and (seq native) (every? native reads)))
         :width (count result)
         :key-positions
         (mapv #(.indexOf ^java.util.List (into result extra) %) keys)
         :body  (assoc query
                       :qfind (parser/->FindRel (mapv parser/->Variable keys))
                       :qorig-where body
                       :qwhere (parser/parse-where body))
         :rest  (assoc query
                       :qfind (parser/->FindRel
                                (mapv parser/->Variable (into result extra)))
                       :qorig-where others
                       :qwhere (parser/parse-where others))}))))

(def ^:private ^:const max-anti-values
  "Body rows sent to a provider to exclude; more are filtered in core."
  65536)

(defn- native-rows!
  "Run an anti-join's body over native data alone, once, and return its
  rows of the shared variables. Its scope closes with the releases, or
  with the runtime."
  [runtime compilation {:keys [keys body]} input compile-prefix releases]
  (let [scope (assoc runtime :cleanup (atom []))
        close (rt/own! runtime #(close-scope! scope))]
    (try
      (let [relation (compile-prefix
                       scope
                       {:native-entries (filterv :native
                                                 (:entries compilation))
                        :prefix-query   (parser/map->Query
                                          {:qfind  (:qfind body)
                                           :qin    []
                                           :qwhere (:qwhere body)})}
                       input true)
            indices  (mapv (:attrs relation) keys)]
        (vswap! releases conj close)
        (map (fn [^objects tuple] (mapv #(aget tuple (long %)) indices))
             (:tuples relation)))
      (catch Throwable e
        (close-after! e close)
        (throw e)))))

(defn try-anti!
  "Run a relation with one top-level `not` as two queries on sessions
  acquired once: the negated body alone, once, and the rest of the query
  with the variables they share; then keep the rows of the rest whose
  shared values the body did not return. Each runs as a fragment or as one
  whole relational query. Return nil before acquisition otherwise."
  [runtime compilation input execute? compile-prefix compile-branch]
  (when-let [{:keys [keys width key-positions body rest native-body? join-vars]
              :as   anti}
             (anti-shape compilation input)]
    (let [body-input   (if join-vars
                         (input-program/scoped-input! runtime input join-vars)
                         input)
          ;; A native body needs no session: run it first, and let the
          ;; provider exclude its values, else core filters the rows.
          body-rows    (when (and native-body? execute?)
                         (vec (native-rows! runtime compilation anti body-input
                                            compile-prefix (volatile! []))))
          rest-input   (cond-> input
                         (and body-rows
                              (<= (count body-rows) max-anti-values))
                         (assoc :datalevin.query.source/anti-values
                                {:variables keys :tuples body-rows}))
          inputs       [body-input rest-input]
          compilations (mapv #(when-not (and native-body? (identical? %1 body))
                                (assoc compilation :compiled
                                       (:compiled (compile-branch %1 %2))))
                             [body rest] inputs)
          shapes       (mapv #(when %1 (plan! runtime %1 %2))
                             compilations inputs)
          plans        (mapv (fn [shape branch in]
                               (cond
                                 (nil? branch) ::native
                                 (nil? shape)
                                 (relational/branch-plan! runtime branch in)))
                             shapes compilations inputs)]
      (when (every? some? (map #(or %1 %2) shapes plans))
        (let [readies (volatile! [])
              primary (volatile! nil)]
          (try
            (when-let [prepared
                       (reduce
                         (fn [out [shape in]]
                           (if (nil? shape)
                             (conj out nil)
                             (if-let [ready (prepare-run! runtime shape in
                                                          execute?
                                                          compile-prefix)]
                               (do (vswap! readies conj ready)
                                   (conj out ready))
                               (reduced nil))))
                         [] (map vector shapes inputs))]
              (let [groups   (session/acquire! runtime
                                               (:prepared compilation))
                    parsed   (get-in compilation [:compiled :parsed])
                    ;; Both parts' rows are internal; only the surviving
                    ;; rows are results, charged by the result itself.
                    branches (volatile! [])
                    releases (volatile! [])
                    release! (fn []
                               (release-stage! branches)
                               (run! #(%) @releases)
                               (vreset! releases []))]
                (try
                  (let [hold!   #(vswap! branches conj %)
                        ctl     (:control runtime)
                        ;; The body runs first; its shared values then
                        ;; filter the rest's rows as they arrive.
                        seen    (QueryKey$KeySet.)
                        absent? (fn [row]
                                  (.contains seen
                                             (mapv #(nth row %)
                                                   key-positions)))
                        ;; The body's rows only fill seen.
                        [_ rows]
                        (mapv
                          (fn [branch ready plan]
                            (let [rest?  (identical? branch
                                                     (peek compilations))
                                  result
                                  (cond
                                    ready
                                    (:result (run-prepared!
                                               runtime branch ready groups
                                               execute? nil true hold!))
                                    (= ::native plan)
                                    body-rows
                                    :else
                                    (do (describe! runtime branch plan groups
                                                   :relational-v1 :relational)
                                        (when execute?
                                          (relational/rows!
                                            runtime
                                            (cond-> (assoc plan
                                                           :group
                                                           (first groups)
                                                           :row-releases
                                                           releases)
                                              rest? (assoc :retain-row?
                                                           (complement
                                                             absent?)))))))]
                              (when-not rest?
                                (doseq [row result]
                                  (control/check-active! ctl)
                                  (.add seen (vec row))))
                              result))
                          compilations prepared plans)]
                    (if-not execute?
                      {:result nil :fragment? true}
                      (let [collected (spill/new-spillable-set
                                        nil {:spill-threshold
                                             Long/MAX_VALUE})]
                        (doseq [row rows]
                          (control/check-active! ctl)
                          (let [row (vec row)]
                            (when-not (.contains seen
                                                 (mapv row key-positions))
                              (.cons ^clojure.lang.IPersistentCollection
                                     collected
                                     (subvec row 0 width)))))
                        ;; The result charges the surviving rows next.
                        (release!)
                        {:fragment? true
                         :result    (relational/finish! runtime parsed nil
                                                        collected false)})))
                  (finally (release!)))))
            (catch Throwable e
              (vreset! primary e)
              (throw e))
            (finally
              (doseq [ready (reverse @readies)]
                (try
                  (close-after! @primary (:close ready))
                  (catch Throwable e
                    (vreset! primary e))))
              (when-let [e @primary]
                (throw e)))))))))

(defn- projection [variables]
  (parser/->FindRel (mapv parser/->Variable variables)))

(defn- local-shape
  "For a relation whose `where` binds values with scalar functions, the rest
  as one query of the variables the functions, the find and `:with` need,
  and the function clauses, with the predicates over their outputs, to
  compile against the fetched columns. Else nil."
  [compilation input]
  (let [parsed    (get-in compilation [:compiled :parsed])
        where     (:qorig-where parsed)
        call?     #(and (vector? %) (seq? (first %)))
        used      #(into #{} (filter query-var?) (flatten (seq %)))
        functions (filterv #(and (call? %) (= 2 (count %))) where)
        outputs   (into #{} (map second) functions)
        local?    #(and (call? %)
                        (or (= 2 (count %))
                            (seq (set/intersection outputs (used %)))))
        locals    (filterv local? where)
        others    (vec (remove local? where))
        bound     (into #{} (comp (remove call?) (mapcat used)) others)
        needed    (into (set (parser/find-vars (:qfind parsed)))
                        (map :symbol) (:qwith parsed))
        needed    (into needed (mapcat used) locals)
        ;; Keep every observable witness, including :with and local inputs.
        ;; Extra entity keys only let a provider avoid a DISTINCT.
        inputs    (set/difference needed outputs)
        keyed     (into inputs
                        (keep #(let [[x y] %]
                                 (if (and (symbol? x)
                                          (str/starts-with? (name x) "$"))
                                   (when (query-var? y) y)
                                   (when (query-var? x) x))))
                        (remove call? others))
        fetched   (vec (sort keyed))]
    (when (and (seq functions)
               (every? #(or (vector? %) (call? %)) where)
               (every? #(and (query-var? (second %))
                             (expression/scalar-functions (ffirst %))
                             (every? (fn [arg] (or (query-var? arg)
                                                   (not (seq? arg))))
                                     (rest (first %))))
                       functions)
               ;; Each output is new, bound once, and read only locally.
               (= (count functions) (count outputs))
               (empty? (set/intersection outputs (used others)))
               (not-any? outputs (input-vars input))
               (every? bound fetched)
               (seq others)
               (every? #(or (:native %)
                            (inl/implements-protocol?
                              source/IRelationalQuerySource (:source %)))
                       (:entries compilation))
               (nil? *math-context*)
               (empty? (get-in compilation [:compiled :rules]))
               (= 1 (count (get-in compilation [:prepared :groups]))))
      {:fetched fetched
       :inputs  (when (and (seq inputs)
                           (not= inputs keyed))
                  (vec (sort inputs)))
       :locals  (assoc parsed :qin [] :qorig-where locals
                       :qwhere (parser/parse-where locals))
       :query   (assoc parsed
                       :qfind (projection fetched)
                       :qwith nil :qhaving nil :qorder nil :qlimit nil
                       :qoffset nil :qreturn-map nil
                       :qorig-where others
                       :qwhere (parser/parse-where others))})))

(defn- projection-time ^double [planning hint scale]
  (let [link (double (site-join/transfer-cost hint (:rows hint) 1 0 planning))]
    (if scale
      (+ link (* (double scale) (double (:source-cost hint))))
      link)))

(defn- prefer-distinct?
  "Only pay for source deduplication when it should save rows and cost."
  [planning projected keyed]
  (and keyed
       (neg? (compare (:rows projected) (:rows keyed)))
       (or (= :cardinality (:cost-model planning))
           (let [scale (when (and (:source-cost projected)
                                  (:source-cost keyed))
                         (:source-ns-per-cost-unit planning))]
             (< (projection-time planning projected scale)
                (projection-time planning keyed scale))))))

(defn- local-projection!
  "Negotiate the same branch with and without optional entity keys. Only
  competing plans need the session before the local program is compiled."
  [runtime {:keys [prepared] :as branch} input fetched inputs]
  (let [planning  (:planning prepared)
        keyed     (relational/branch-plan! runtime branch input)
        price?    (and (> (long (:max-alternatives planning)) 1)
                       (>= (long (:estimate-max-requests planning)) 2)
                       (pos? (long (:estimate-budget-ms planning))))
        projected (when (and inputs
                             (or (nil? keyed) price?))
                    (relational/branch-plan!
                      runtime
                      (assoc-in branch [:compiled :parsed :qfind]
                                (projection inputs))
                      input))]
    (cond
      (nil? projected) [keyed fetched]
      (nil? keyed)     [projected inputs]
      :else
      (let [groups   (session/acquire! runtime prepared)
            group    (first groups)
            estimate (relational/estimator runtime planning)
            narrow   (estimate group projected)]
        (if (and narrow
                 (prefer-distinct? planning narrow (estimate group keyed)))
          [projected inputs groups]
          [keyed fetched groups])))))

(defn try-local-functions!
  "Run a relation whose `where` binds values with scalar functions as one
  query of the rest, as a fragment or one whole relational query, then
  evaluate the functions and the predicates over their outputs on its rows,
  with native semantics. Return nil before acquisition otherwise."
  [runtime compilation input execute? compile-prefix compile-branch
   compile-locals]
  (when-let [{:keys [fetched inputs locals query]}
             (local-shape compilation input)]
    (let [branch (assoc compilation :compiled
                        (:compiled (compile-branch query input)))
          shape  (plan! runtime branch input)
          [plan columns acquired]
          (when-not shape
            (local-projection! runtime branch input fetched inputs))]
      (when (or shape plan)
        (let [primary (volatile! nil)
              ready   (when shape
                        (prepare-run! runtime shape input execute?
                                      compile-prefix))]
          (when (or plan ready)
            (try
              (let [compute! (compile-locals runtime locals
                                             (or columns fetched))
                    groups   (or acquired
                                 (session/acquire! runtime
                                                   (:prepared compilation)))
                    branches (volatile! [])
                    releases (volatile! [])]
                (try
                  (let [rows (if ready
                               (:result (run-prepared!
                                          runtime branch ready groups
                                          execute? nil true
                                          #(vswap! branches conj %)))
                               (do (describe! runtime branch plan groups
                                              :relational-v1 :relational)
                                   (when execute?
                                     (relational/rows!
                                       runtime
                                       (assoc plan
                                              :group (first groups)
                                              :row-releases releases)))))]
                    {:result (when execute? (compute! rows)) :fragment? true})
                  (finally
                    (release-stage! branches)
                    (run! #(%) @releases))))
              (catch Throwable e
                (vreset! primary e)
                (throw e))
              (finally
                (when ready
                  (try
                    (close-after! @primary (:close ready))
                    (catch Throwable e
                      (vreset! primary e))))
                (when-let [e @primary]
                  (throw e))))))))))
