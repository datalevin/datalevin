(ns ^:no-doc datalevin.query.source.session
  "Captured alias requirements and grouped acquisition for the revised contract.
  Public source execution validates captured descriptors before acquisition.
  Native read contexts remain engine-owned."
  (:require
   [datalevin.inline :as inl]
   [clojure.set :as set]
   [datalevin.query.source :as source]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.permissions :as permissions]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.schema :as schema]
   [datalevin.query.source.value :as value :refer [fail!]])
  (:import
   [java.io Closeable]
   [java.util IdentityHashMap]))

(def ^:private rank {:best-effort 0 :statement 1 :snapshot 2})
(def ^:private common-keys
  [:spi-version :features :query-id :authorization :consistency :control
   :limits])

(defrecord Prepared [control query-id groups requirements native-requirements
                     planning state])

(defn- ensure! [ok phase]
  (when-not ok (fail! :query-source/invalid phase)))

(defn- fields! [m required optional phase]
  (ensure! (and (value/plain-map? m)
                (every? #(contains? m %) required)
                (every? #(or (required %) (optional %) (qualified-keyword? %))
                        (keys m))) phase))

(defn- source-symbol? [x]
  (and (symbol? x)
       (.startsWith (name x) "$")))

(defn- nonnegative? [x]
  (and (integer? x)
       (<= 0 x Long/MAX_VALUE)))

(defn- positive? [x]
  (and (nonnegative? x)
       (pos? (long x))))

(defn- at-least? [actual minimum]
  (>= (long (rank actual)) (long (rank minimum))))

(defn- supports? [capabilities minimum]
  (boolean (some #(at-least? % minimum) capabilities)))

(defn- strongest [requirements]
  (reduce #(if (at-least? %1 %2) %1 %2) :best-effort requirements))

(def ^:private planning-defaults
  {:max-alternatives 32 :estimate-max-age-ms 300000 :estimate-budget-ms 100
   :estimate-max-requests 8 :local-row-ns 1000 :local-column-ns 250
   :cost-model :elapsed})

(def ^:private planning-keys
  (into (set (keys planning-defaults)) [:link-rtt-ns :transfer-ns-per-byte
                                        :source-ns-per-cost-unit
                                        :pre-aggregate? :prefer-joins?]))

(defn- options! [ctl options aliases]
  (fields! options #{} #{:limits :authorization :consistency :sources :planning
                         :native-extrema :ignore-nil-extrema} :context)
  (let [default   (get options :consistency :snapshot)
        overrides (get options :sources {})
        planning  (get options :planning {})]
    (ensure! (and (contains? rank default)
                  (value/plain-map? overrides)
                  (set/subset? (set (keys overrides)) aliases)) :context)
    (doseq [[_ override] overrides]
      (fields! override #{:consistency} #{} :context)
      (ensure! (contains? rank (:consistency override)) :context))
    (fields! planning #{} planning-keys :context)
    (doseq [[k v] planning :when (planning-keys k)]
      (ensure! (case k
                 (:max-alternatives :source-ns-per-cost-unit) (positive? v)
                 :cost-model (#{:elapsed :cardinality} v)
                 (:pre-aggregate? :prefer-joins?) (boolean? v)
                 (nonnegative? v)) :context))
    (let [specs (get options :native-extrema {})]
      (ensure! (value/plain-map? specs) :context)
      (doseq [[variable spec] specs]
        (fields! spec #{:source :attribute} #{} :context)
        (ensure! (and (symbol? variable)
                      (.startsWith (name variable) "?")
                      (contains? aliases (:source spec))
                      (keyword? (:attribute spec))) :context)))
    (let [variables (get options :ignore-nil-extrema #{})]
      (ensure! (and (set? variables)
                    (every? #(and (symbol? %) (.startsWith (name %) "?"))
                            variables)) :context))
    (when (some? (:limits options))
      (let [limits (:limits options)]
        (ensure! (value/plain-map? limits) :context)
        (doseq [[k v] limits]
          (ensure! (and (contains? control/default-limits k)
                        (nonnegative? v)
                        (or (not (#{:batch-rows :batch-bytes :binding-rows
                                    :binding-bytes
                                    :in-flight-batches :concurrent-requests} k))
                            (positive? v))
                        ;; The caller creates the runtime first. A stronger
                        ;; parent
                        ;; cap is fine; silently ignoring a requested cap is
                        ;; not.
                        (<= (long (get (control/limits ctl) k)) (long v)))
                   :context))))
    {:native-extrema (get options :native-extrema {})
     :ignore-nil-extrema (get options :ignore-nil-extrema #{})
     :requirements (into {}
                         (map (fn [alias]
                                [alias (get-in overrides [alias :consistency]
                                               default)])) aliases)
     :authorization (get options :authorization {:principal-id :application})
     :planning (merge planning-defaults (select-keys planning planning-keys))}))

(deftype ^:private InvocationOptions [control normalized])

(defn invocation-options!
  "Normalize admitted options before input or provider callbacks and own the
  result."
  [runtime options aliases]
  (let [ctl        (:control runtime)
        normalized (options! ctl options (into #{} (map #(with-meta % nil))
                                               aliases))
        token      (rt/charge-copy! runtime normalized)]
    (rt/own! runtime #(control/release! token))
    (InvocationOptions. ctl (value/owned-copy normalized
                                              #(control/check-active! ctl)))))

(defn validate-options! [runtime options aliases]
  (options! (:control runtime) options aliases)
  nil)

(defn- logical-view [descriptor]
  ;; Ignore inert envelope annotations without erasing complete nominal types
  ;; or accepted scope parameters. Different logical views are kept separately.
  (let [{:keys [pattern-contract logical-schema scope completion]} descriptor]
    {:pattern-contract
     {:kind (:kind pattern-contract)
      :attributes (into {}
                        (map (fn [[a t]]
                               [a (select-keys t [:entity-type :value-type])]))
                        (:attributes pattern-contract))}
     :logical-schema
     {:domains (into {} (map (fn [[id d]] [id (select-keys d [:entity-type])]))
                     (:domains logical-schema))
      :attributes (into {}
                        (map (fn [[a d]]
                               [a (select-keys d [:entity-domain :cardinality
                                                  :absence
                                                 :reference-domain])]))
                        (:attributes logical-schema))}
     :scope (select-keys scope [:id :kind :parameters])
     :completion (select-keys completion [:domain :extent])}))

(defn- compatible-views! [runtime entries]
  (reduce (fn [accepted {:keys [descriptor]}]
            (let [id         (:definition-id descriptor)
                  scope      (:scope descriptor)
                  scope-view (select-keys scope [:kind :parameters])]
              (when-let [previous (get-in accepted [:scopes (:id scope)])]
                (ensure! (= previous scope-view) :descriptor))
              (if-let [previous (get-in accepted [:definitions id])]
                (do
                  (when-not (= (:definition-fingerprint previous)
                               (:definition-fingerprint descriptor))
                    (fail! :query-source/stale-definition :descriptor))
                  (when-not (identical? previous descriptor)
                    (let [nodes (reduce + (for [d [previous descriptor]]
                                            (+
                                              (count
                                                (get-in d [:pattern-contract
                                                           :attributes]))
                                              (count (get-in d [:logical-schema
                                                                :domains]))
                                              (count
                                                (get-in d [:logical-schema
                                                           :attributes])))))
                          token (control/reserve! (:control runtime)
                                                 {:retained-bytes
                                                    (+ 4096
                                                       (* 512 (long nodes)))})]
                      (try (ensure! (= (logical-view previous)
                                       (logical-view descriptor)) :descriptor)
                           (finally (control/release! token)))))
                  (assoc-in accepted [:scopes (:id scope)] scope-view))
                (-> accepted
                    (assoc-in [:definitions id] descriptor)
                    (assoc-in [:scopes (:id scope)] scope-view)))))
          {:definitions {} :scopes {}} entries))

(defn- prepare-entries!
  [runtime entries options ^IdentityHashMap captured]
  (let [ctl        (:control runtime)
        tokens     (volatile! [])
        retained?  (volatile! false)
        own-token! (fn [token] (vswap! tokens conj token) token)]
    (try
      (control/check-active! ctl)
      (ensure! (vector? entries) :inputs)
      (own-token! (control/reserve!
                    ctl {:retained-bytes (+ 2048 (* 2048 (count entries)))}))
      (let [raw-aliases (mapv :symbol entries)
            aliases     (into #{} (map #(when (symbol? %) (with-meta % nil)))
                              raw-aliases)
            _
            (ensure! (and (every? source-symbol? raw-aliases)
                          (= (count aliases) (count raw-aliases))) :inputs)
            _
            (doseq [alias raw-aliases]
              (own-token! (rt/charge-metadata! runtime alias :inputs)))
            {:keys [requirements authorization planning native-extrema
                    ignore-nil-extrema]}
            (if (and captured
                     (instance? InvocationOptions options))
              (let [checked    ^InvocationOptions options
                    normalized (.-normalized checked)]
                (ensure! (and (identical? ctl (.-control checked))
                              (= aliases
                                 (set (keys (:requirements normalized)))))
                         :context)
                normalized)
              (let [options (if (nil? options) {} options)
                    token   (rt/charge-metadata! runtime options :context 1024)
                    normalized
                    (try (options! ctl options aliases)
                         (finally (control/release! token)))]
                (own-token! (rt/charge-copy! runtime normalized))
                (value/owned-copy normalized #(control/check-active! ctl))))
            descriptors (when-not captured (IdentityHashMap.))
            entries
            (mapv (fn [{:keys [symbol source descriptor native]}]
                    (control/check-active! ctl)
                    (let [symbol (with-meta symbol nil)]
                      (if descriptor
                        (do
                          (ensure! (and (nil? native)
                                        (inl/implements-protocol?
                                          source/IQuerySource source))
                                   :inputs)
                          (if captured
                            (ensure! (identical? descriptor
                                                 (.get captured source))
                                     :descriptor)
                            (when-not (.containsKey ^IdentityHashMap descriptors
                                                    descriptor)
                              (own-token! (rt/charge-metadata!
                                            runtime descriptor :descriptor))
                              (schema/admitted-source-info!
                                descriptor #(control/check-active! ctl))
                              (.put ^IdentityHashMap descriptors descriptor
                                    true)))
                          {:symbol symbol :source source
                           :descriptor descriptor})
                        (do (ensure! (some? native) :inputs)
                          {:symbol symbol :native native})))) entries)
            physical    (group-by #(select-keys (:descriptor %)
                                                [:source-instance-id
                                                 :compute-context-id])
                                  (filter :descriptor entries))
            group-keys  (into [] (distinct)
                              (map #(select-keys (:descriptor %)
                                                 [:source-instance-id
                                                  :compute-context-id])
                                   (filter :descriptor entries)))
            common
            {:spi-version 2 :features #{} :query-id (:query-id runtime)
             :authorization authorization
             :control ctl :limits (control/limits ctl)}
            groups
            (mapv (fn [members]
                    (control/check-active! ctl)
                    (let [minimum  (strongest (map #(requirements (:symbol %))
                                                   members))
                          features (reduce set/intersection #{}
                                           (map
                                             #(get-in % [:descriptor :features])
                                             members))
                          _        (compatible-views! runtime members)]
                      (doseq [{:keys [descriptor]} members]
                        (when-not (and (supports? (:read-capabilities
                                                    descriptor) minimum)
                                       (set/subset? (:required-features
                                                      descriptor) features))
                          (fail! :query-source/unsupported :acquisition)))
                      {:aliases (mapv :symbol members) :entries members
                       :request (assoc common :features features :consistency
                                       minimum
                                              :source-descriptors
                                       (into [] (distinct)
                                             (map :descriptor members))
                                              :read-requirements
                                       (select-keys requirements
                                                    (map :symbol members)))}))
                  ;; Preserve query input order, including for >32 groups. Hash
                  ;; iteration order must not determine acquisition or cleanup.
                  (mapv physical group-keys))
            prepared    (->Prepared ctl (:query-id runtime) groups requirements
                                    (select-keys requirements
                                                 (map :symbol
                                                      (filter :native entries)))
                                    planning
                                    (atom :prepared))
            prepared    (assoc prepared :native-extrema native-extrema
                               :ignore-nil-extrema ignore-nil-extrema)
            held        @tokens]
        (rt/own! runtime #(do (reset! (:state prepared) :closed)
                             (doseq [token held] (control/release! token))))
        (vreset! retained? true)
        prepared)
      (finally (when-not @retained? (doseq [token @tokens]
                                      (control/release! token)))))))

(defn prepare!
  "Admit raw descriptors once per identity and prepare all groups before
  acquisition."
  [runtime entries options]
  (prepare-entries! runtime entries options nil))

(defn prepare-captured!
  "Borrow descriptors admitted and owned by this invocation's capture step."
  [runtime entries options captured]
  (let [prepared (prepare-entries! runtime entries options captured)]
    (if-let [shared (::groups runtime)]
      ;; A split may name only some aliases of a physical group. Keep the
      ;; original session's authorization, consistency and consumption state.
      (let [borrow
            (fn [{:keys [aliases entries request]}]
              (let [group (get shared (first aliases))
                    owner (:request group)]
                (ensure!
                  (and group
                       (identical? (:control request) (:control owner))
                       (= (:query-id request) (:query-id owner))
                       (= (:authorization request) (:authorization owner))
                       (at-least? (:consistency owner) (:consistency request))
                       (every? #(identical? group (get shared %)) aliases))
                  :acquisition)
                (assoc group :aliases aliases :entries entries)))
            groups (mapv borrow (:groups prepared))]
        (assoc prepared
               :groups (mapv #(select-keys % [:aliases :entries :request])
                             groups)
               :borrowed groups))
      prepared)))

(defn repeatable-inputs?
  "An optional key pass must leave an open available for the actual join.
  Native views and captured collections can be read repeatedly."
  [runtime inputs]
  (every? #(permissions/repeatable-default? (:consumption %))
          (keep (::groups runtime) inputs)))

(defn- session-info! [request info]
  (fields! info #{:spi-version :features :session-id :source-instance-id
                  :compute-context-id
                  :authorization-token :consistency :acquired-at-ms
                  :data-version :request-constraints}
           #{:consumption :consumption-groups} :session)
  (ensure! (and (= 2 (:spi-version info))
                (= (:features request)
                   (:features info))
                (some? (:session-id info))
                (some? (:authorization-token info))
                (nonnegative? (:acquired-at-ms info))
                (contains? rank (:consistency info))) :session)
  (let [actual (:consistency info)]
    (when-not (and (at-least? actual (:consistency request))
                   (every? #(supports? (:read-capabilities %) actual)
                           (:source-descriptors request)))
      (fail! :query-source/unsupported :session))
    (ensure! (or (= :snapshot actual) (nil? (:data-version info))) :session))
  (doseq [descriptor (:source-descriptors request)]
    (ensure!
      (= (select-keys descriptor [:source-instance-id :compute-context-id])
         (select-keys info [:source-instance-id :compute-context-id]))
      :session))
  (permissions/request-constraints! (:request-constraints info)
                                    #(control/check-active! (:control request)))
  info)

(defn- close-after-error! [runtime primary closers]
  (control/cancel! (:control runtime) (control/reason (ex-data primary)))
  (doseq [close (reverse closers)]
    (try (close)
         (catch Throwable e
           (.addSuppressed ^Throwable primary
                           (rt/redacted-error runtime :close e)))))
  (throw primary))

(defn groups-by-alias [groups]
  (into {} (mapcat (fn [group] (map #(vector % group) (:aliases group))))
        groups))

(defn- open-groups!
  [runtime prepared]
  (let [ctl       (:control runtime)
        closers   (volatile! [])
        own!
        (fn [runtime action]
          (let [close (rt/own! runtime action)] (vswap! closers conj close)
            close))
        snapshot! (fn [runtime identifier]
                    (let [token (rt/charge-copy! runtime identifier)]
                      (own! runtime #(control/release! token))
                      (value/diagnostic-copy identifier
                                             #(control/check-active! ctl))))]
    (try
      (let [groups
            (mapv
              (fn [{:keys [aliases entries request] :as group}]
                (rt/with-context runtime {:source-symbol (first aliases)}
                  (fn [runtime]
                    (let [session (rt/invoke runtime :acquisition
                                    #(source/-open-session
                                      (:source (first entries)) request))]
                      (ensure! (inl/implements-protocol?
                                 source/IQuerySourceSession session)
                               :session)
                      (let [close (own! runtime
                                        #(source/-close-session! session))
                            registration
                            (source/register-cancel!
                              ctl #(source/-cancel-session!
                                    session %))]
                        (own! runtime #(try (close)
                                            (finally (source/unregister-cancel!
                                                       registration)))))
                      (let [info  (rt/invoke runtime :session
                                             #(source/-session-info session))
                            token (rt/charge-metadata! runtime info :session
                                                       2048)]
                        (try
                          (session-info! request info)
                          (let [consumption (permissions/consumption ctl info)
                                _
                                (own! runtime
                                      #(.close ^Closeable consumption))
                                retained    (control/reserve!
                                              ctl {:retained-bytes 2048})
                                _
                                (own! runtime #(control/release! retained))
                                constraints (:request-constraints info)]
                            (assoc group :session session :consumption
                                   consumption
                                         :context
                                   (select-keys request common-keys)
                                         :actual-consistency (:consistency info)
                                         :session-id
                                   (snapshot! runtime (:session-id info))
                                         :authorization-token
                                   (snapshot! runtime
                                              (:authorization-token info))
                                         :data-version
                                   (snapshot! runtime (:data-version info))
                                         :request-constraints
                                         {:max-concurrent-requests
                                            (:max-concurrent-requests
                                              constraints)
                                          :rate-limit
                                            (when-some [rate (:rate-limit
                                                               constraints)]
                                              {:requests (:requests rate)
                                               :per-ms (:per-ms rate)})}))
                          (finally (control/release! token))))))))
              (:groups prepared))]
        (control/check-active! ctl)
        (reset! (:state prepared) :acquired)
        groups)
      (catch Throwable e
        (reset! (:state prepared) :failed)
        (close-after-error! runtime
                            (rt/redacted-error runtime
                                               (or (:phase (ex-data e))
                                                   :acquisition) e)
                            @closers)))))

(defn acquire!
  "Acquire prepared groups exactly once. A variant borrows its parent's
  groups until its own cursors close. Only the owner installs cancellation
  callbacks and closes sessions, including on partial acquisition failure."
  [runtime prepared]
  (let [ctl (:control runtime)]
    (control/check-active! ctl)
    (ensure! (and (instance? Prepared prepared)
                  (identical? ctl (:control prepared))
                  (= (:query-id runtime) (:query-id prepared))
                  (compare-and-set! (:state prepared) :prepared :acquiring))
             :acquisition)
    (if-let [groups (:borrowed prepared)]
      (do (reset! (:state prepared) :acquired) groups)
      (open-groups! runtime prepared))))

(defn share!
  "Acquire the physical sessions once. Give the original placement the
  same single-use borrowing rights as each generated stage."
  [runtime prepared]
  (let [groups (acquire! runtime prepared)
        state  (atom :prepared)]
    (rt/own! runtime #(reset! state :closed))
    [(assoc runtime ::groups (groups-by-alias groups))
     (assoc prepared :borrowed groups :state state)]))

(defn explain!
  "Copy per-alias requested/actual guarantees and the physical group minimum.
  Authorization, effective tokens, backend metadata, and source values stay
  private. Native read guarantees are reported by the existing native engine."
  [runtime groups]
  (let [n     (reduce + (map #(count (:aliases %)) groups))
        token (control/reserve! (:control runtime)
                {:retained-bytes (value/add-charge
                                   1024 (value/multiply-charge 1024 n))})]
    (try
      (let [result (into []
                         (mapcat (fn [{:keys [aliases request actual-consistency
                                              data-version]}]
                                   (map (fn [alias]
                                          (rt/diagnostic-copy! runtime
                                            {:source alias
                                             :requested-consistency
                                               (get-in request
                                                       [:read-requirements
                                                        alias])
                                             :effective-consistency
                                               (:consistency request)
                                             :consistency actual-consistency
                                             :data-version data-version}))
                                        aliases))) groups)]
        (rt/own! runtime #(control/release! token))
        result)
      (catch Throwable e (control/release! token) (throw e)))))
