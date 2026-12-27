(ns ^:no-doc datalevin.query.source.schema
  "Pure v2 EAV descriptor checks, independent of protocols and execution."
  (:require
   [clojure.set :as set]
   [datalevin.query.source.contract :as contract]
   [datalevin.query.source.value :as value :refer [ensure! fail! fields!]]))

(defn- identifier? [x check!]
  (and (some? x)
       (value/portable? x check!)))

(defn logical-schema!
  "Validate complete attribute coverage, domains and full entity/reference
  types. The caller has already validated/admitted the immutable descriptor."
  [pattern-contract schema check!]
  (fields! schema #{:domains :attributes} #{} :descriptor)
  (let [domains            (:domains schema)
        attributes         (:attributes schema)
        pattern-attributes (:attributes pattern-contract)]
    (ensure! (and (value/plain-map? domains)
                  (seq domains)
                  (value/plain-map? attributes)
                  (= (set (keys pattern-attributes)) (set (keys attributes))))
             :descriptor)
    (doseq [[id domain] domains]
      (check!)
      (ensure! (identifier? id check!) :descriptor)
      (fields! domain #{:entity-type} #{} :descriptor)
      (contract/type! (:entity-type domain) check!))
    (doseq [[attribute guarantees] attributes]
      (check!)
      (fields! guarantees #{:entity-domain :reference-domain :cardinality
                            :absence}
               #{} :descriptor)
      (let [{:keys [entity-domain reference-domain cardinality absence]}
            guarantees
            {:keys [entity-type value-type]} (get pattern-attributes attribute)]
        (ensure! (and (contains? domains entity-domain)
                      (= entity-type
                         (get-in domains [entity-domain :entity-type]))
                      (#{:one :many :unknown} cardinality)
                      (= :no-fact absence)
                      (or (nil? reference-domain)
                          (and (contains? domains reference-domain)
                               (= value-type
                                  (get-in domains [reference-domain
                                                   :entity-type])))))
                 :descriptor))))
  schema)

(defn admitted-source-info!
  "Check descriptor structure after metadata-charge has admitted every value,
  annotation, and retained vector parent. No second portable-value walk."
  [info check!]
   (check!)
   (ensure! (and (value/plain-map? info)
                 (contains? info :spi-versions)
                 (set? (:spi-versions info))
                 (seq (:spi-versions info))
                 (every? pos-int? (:spi-versions info)))
            :descriptor)
   (when-not (= #{2} (:spi-versions info)) (fail! :query-source/version
                                                  :descriptor))
   (fields! info #{:spi-versions :source-instance-id :compute-context-id
                   :definition-id
                   :definition-fingerprint :features :required-features
                   :pattern-contract
                   :logical-schema :read-capabilities :scope :completion}
            #{} :descriptor)
   (let [{:keys [definition-fingerprint features required-features
                 read-capabilities]} info]
     (ensure! (and (some? (:source-instance-id info))
                   (some? (:compute-context-id info))
                   (some? (:definition-id info))
                   (string? definition-fingerprint)
                   (seq definition-fingerprint))
              :descriptor)
     (ensure! (and (set? features)
                   (every? keyword? features)
                   (set? required-features)
                   (set/subset? required-features features))
              :descriptor)
     (ensure! (and (set? read-capabilities)
                   (seq read-capabilities)
                   (every? #{:best-effort :statement :snapshot}
                           read-capabilities))
              :descriptor))
   (when-not (= :eav (get-in info [:pattern-contract :kind]))
     (fail! :query-source/unsupported :descriptor))
   (contract/pattern-contract! (:pattern-contract info) check!)
   (logical-schema! (:pattern-contract info) (:logical-schema info) check!)
   (let [{:keys [scope completion]} info]
     (fields! scope #{:id :kind :parameters} #{} :descriptor)
     (ensure! (and (string? (:id scope))
                   (seq (:id scope))
                   (#{:full :restricted} (:kind scope))
                   (value/plain-map? (:parameters scope))
                   (or (= :restricted (:kind scope))
                       (empty? (:parameters scope))))
              :descriptor)
     (fields! completion #{:domain :extent} #{} :descriptor)
     (ensure! (and (= :finite (:domain completion))
                   (#{:all-matches :declared-view} (:extent completion)))
              :descriptor))
   info)

(defn source-info!
  "Validate a revised EAV descriptor, including all portable annotations.
  Call admitted-source-info! only after bounded metadata admission."
  ([info] (source-info! info (fn [])))
  ([info check!]
   (ensure! (value/portable? info check!) :descriptor)
   (admitted-source-info! info check!)))

