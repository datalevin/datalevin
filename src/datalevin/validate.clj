;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.validate
  "All validation functions for Datalevin.
   Pure checks that raise on invalid input — no data transformation."
  (:require
   [clojure.string :as s]
   [datalevin.interface :as i
    :refer [schema opts populated? visit-list-range]]
   [datalevin.index :as idx]
   [datalevin.custom-datalog :as cd]
   [datalevin.datom :as d]
   [datalevin.udf :as udf]
   [datalevin.constants :as c]
   [datalevin.secondary-index :as si]
   [datalevin.util :as u :refer [raise]]
   [datalevin.bits :as b]
   [datalevin.lmdb :as lmdb])
  (:import
   [java.nio.charset StandardCharsets]
   [java.security MessageDigest]
   [datalevin.bits Retrieved CustomReference]
   [java.util Arrays]
   [datalevin.datom Datom]
   [datalevin.lmdb KVTxData]
   [java.nio.charset StandardCharsets]
   [java.security MessageDigest]))

;; ---- Storage / schema validators ----

(defn definition?
  "Whether a schema entry explicitly selects a metadata definition contract."
  [props]
  (contains? props :datalevin/definition-kind))

(defn validate-definition
  "Validate the owner-independent envelope without interpreting its payload."
  [entry props]
  (let [body-keys (filter #(and (qualified-keyword? %)
                                (= "definition" (name %)))
                          (keys props))]
    (when-not (and (keyword? (:datalevin/definition-kind props))
                   (= 1 (count body-keys))
                   (= 2 (count props))
                   (map? (get props (first body-keys))))
      (raise "Schema definitions require a keyword kind and one "
             "owner-namespaced definition map"
             {:error :schema/validation :attribute entry})))
  props)

(defn validate-schema-entry-transition
  "Definitions and native attributes cannot replace one another in place."
  [entry old-props new-props]
  (when (and old-props
             (not= (definition? old-props) (definition? new-props)))
    (raise "Cannot convert between a native attribute and a schema definition"
           {:error :schema/validation :attribute entry})))

(defn validate-indexed-attr
  "Reject attribute conditions that require an opted-out AVE index."
  [schema attr]
  (when (:db/noindex (schema attr))
    (raise "Attribute "
           attr " has :db/noindex true; call index-attr to enable value "
                "searches, or bind the entity before reading the attribute"
           {:error :query/unindexed-attribute :attribute attr})))

(defn populated-attribute?
  "Check for stored values, including attributes absent from AVE."
  [store attr]
  (cond
    (definition? ((schema store) attr)) false
    (:db/noindex ((schema store) attr))
    (boolean (i/head-filter store :eav #(= attr (:a %))
                           (d/datom c/e0 nil nil)
                           (d/datom c/emax nil nil)))
    :else (populated? store :ave (d/datom c/e0 attr c/v0)
                      (d/datom c/emax attr c/vmax))))

(defn validate-noindex-change
  "Changing AVE participation requires an empty attribute, also on reopen."
  [lmdb attr old-props new-props]
  (when (and old-props
             (not= (true? (:db/noindex old-props))
                   (true? (:db/noindex new-props))))
    (let [aid (:db/aid old-props)]
      (when (i/list-range-some
              lmdb c/eav
              (fn [kv]
                (= aid (.-a ^Retrieved (b/read-buffer (lmdb/v kv) :avg))))
              [:all] :id [:all] :avg true)
        (raise "Changing :db/noindex is not allowed when data exist; use "
               "index-attr to enable indexing"
               {:error :schema/validation :attribute attr :key :db/noindex})))))

(defn validate-closed-schema
  "Validate that attribute is defined in schema when :closed-schema? is true."
  [schema opts attr value]
  (when (definition? (schema attr))
    (raise "Schema definitions cannot store datoms"
           {:error :schema/definition-not-attribute :attribute attr}))
  (when (and (opts :closed-schema?)
             (not (schema attr)))
    (raise "Attribute is not defined in schema when
`:closed-schema?` is true: " attr {:attr attr :value value})))

(defn validate-cardinality-change
  "Validate cardinality change from many to one."
  [store attr old new]
  (when (and (identical? old :db.cardinality/many)
             (identical? new :db.cardinality/one))
    (when (populated-attribute? store attr)
      (raise "Cardinality change is not allowed when data exist"
             {:attribute attr}))))

(defn validate-value-type-change
  "Validate value type change when data exist.
   Allows migration from untyped (:data) to a specific type."
  [store attr old new]
  (when (not= old new)
    (when-let [props ((schema store) attr)]
      (let [old-vt (idx/value-type props)]
        (when (or (not (identical? old-vt :data)) (cd/custom-type? new))
          (when (populated-attribute? store attr)
            (raise "Value type change is not allowed when data exist"
                   {:attribute attr})))))))

(defn violate-unique?
  "Check if adding uniqueness to an attribute would violate existing data."
  [lmdb idx-schema low-datom high-datom]
  (let [prev-v   (volatile! nil)
        bucket   (volatile! nil)
        seen     (volatile! #{})
        violate? (volatile! false)
        visitor  (fn [kv]
                   (let [avg     ^Retrieved (b/read-buffer (lmdb/k kv) :avg)
                         v       (idx/retrieved->v lmdb avg)
                         custom? (instance? CustomReference (.-v avg))
                         duplicate?
                         (if custom?
                           (let [^bytes ref
                                 (.-reference ^CustomReference (.-v avg))
                                 prefix (Arrays/copyOf
                                          ref (- (alength ref) Long/BYTES))]
                             (when-not (Arrays/equals ^bytes @bucket ^bytes
                                                      prefix)
                               (vreset! bucket prefix)
                               (vreset! seen #{}))
                             (contains? @seen v))
                           (= @prev-v v))]
                     (if duplicate?
                       (do (vreset! violate? true)
                           :datalevin/terminate-visit)
                       (if custom? (vswap! seen conj v) (vreset! prev-v v)))))]
    (visit-list-range
      lmdb c/ave visitor
      [:closed (idx/index->k :ave lmdb idx-schema low-datom false)
       (idx/index->k :ave lmdb idx-schema high-datom true)] :avg
      [:closed c/e0 c/emax] :id)
    @violate?))

(defn validate-uniqueness-change
  "Validate uniqueness change is consistent with existing data."
  [store lmdb attr old new]
  (when (and (not old)
             new)
    (let [low-datom  (d/datom c/e0 attr c/v0)
          high-datom (d/datom c/emax attr c/vmax)]
      (when (populated? store :ave low-datom high-datom)
        (when (violate-unique? lmdb (schema store) low-datom high-datom)
          (raise "Attribute uniqueness change is inconsistent with data"
                   {:attribute attr}))))))

(def ^:private embedding-schema-keys
  [:db/embedding :db.embedding/domains :db.embedding/autoDomain])

(def ^:private idoc-index-schema-keys
  [:db.idoc/indexedPaths :db.idoc/excludedPaths])

(defn- validate-embedding-schema-change
  [store attr old-props new-props]
  (when-let [k (some (fn [k]
                       (when (not= (get old-props k) (get new-props k))
                         k))
                     embedding-schema-keys)]
    (when (populated-attribute? store attr)
      (raise "Embedding schema changes require an explicit rebuild"
               {:attribute attr :key k}))))

(defn- validate-idoc-index-schema-change
  [store attr old-props new-props]
  (when-let [k (some (fn [k]
                       (when (not= (get old-props k) (get new-props k))
                         k))
                     idoc-index-schema-keys)]
    (when (populated-attribute? store attr)
      (raise "Idoc path indexing schema changes require an explicit rebuild"
               {:attribute attr :key k}))))

(defn validate-schema-mutation
  "Validate schema attribute changes (cardinality, value type, uniqueness)."
  [store lmdb attr old-props new-props]
  (validate-schema-entry-transition attr old-props new-props)
  (when (definition? new-props) (validate-definition attr new-props))
  (validate-noindex-change lmdb attr old-props new-props)
  (doseq [k [:db/cardinality :db/valueType :db/unique]
          :let [v' (old-props k)
                v  (new-props k)]
          :when (not= v' v)]
    (case k
      :db/cardinality (validate-cardinality-change
                        store attr
                        (or v' :db.cardinality/one)
                        (or v :db.cardinality/one))
      :db/valueType   (validate-value-type-change store attr v' v)
      :db/unique      (validate-uniqueness-change store lmdb attr v' v)
      :pass-through))
  (validate-embedding-schema-change store attr old-props new-props)
  (validate-idoc-index-schema-change store attr old-props new-props))

(def ^:private boolean-opts
  #{:validate-data? :auto-entity-time? :closed-schema? :background-sampling?
    :wal? :wal-sync-adaptive?
    :wal-segment-prealloc? :wal-commit-marker?
    :wal-rollback?})

(def ^:private non-negative-int-opts
  #{:cache-limit
    :wal-group-commit
    :wal-group-commit-ms
    :wal-meta-flush-max-txs
    :wal-meta-flush-max-ms
    :ha-max-promotion-lag-lsn
    :ha-demotion-drain-ms})

(def ^:private positive-int-opts
  #{:write-batch-size
    :wal-commit-wait-ms
    :async-secondary-index-worker-max-jobs
    :async-secondary-index-worker-lease-ms
    :async-secondary-index-retry-base-ms
    :async-secondary-index-retry-max-ms
    :wal-replica-floor-ttl-ms
    :wal-retention-pin-backpressure-threshold-ms
    :wal-commit-marker-version
    :wal-segment-max-bytes
    :wal-segment-max-ms
    :wal-segment-prealloc-bytes
    :wal-retention-bytes
    :wal-retention-ms
    :wal-vec-checkpoint-interval-ms
    :wal-vec-max-lsn-delta
    :wal-vec-max-buffer-bytes
    :wal-vec-chunk-bytes
    :ha-node-id
    :ha-lease-renew-ms
    :ha-lease-timeout-ms
    :ha-promotion-base-delay-ms
    :ha-promotion-rank-delay-ms
    :ha-clock-skew-budget-ms
    :ha-follower-max-batch-records
    :ha-follower-target-batch-bytes})

(def ^:private keyword-enum-opts
  {:wal-durability-profile    #{:strict :relaxed :extra}
   :wal-sync-mode             #{:fsync :fdatasync :extra :none}
   :wal-segment-prealloc-mode #{:native :none}
   :wal-rollout-mode          #{:active :rollback}})

(def ^:private peer-id-pattern
  #"^(.+):([0-9]+)$")

(defn- validate-peer-id
  [peer-id where]
  (when-not (u/non-blank-string? peer-id)
    (raise "HA peer-id must be a non-blank host:port string"
           {:error   :ha/validation
            :where   where
            :peer-id peer-id}))
  (let [[_ host port-str] (re-matches peer-id-pattern peer-id)]
    (when (or (s/blank? host) (nil? port-str))
      (raise "HA peer-id must have host:port format"
             {:error   :ha/validation
              :where   where
              :peer-id peer-id}))
    (let [port (try
                 (Long/parseLong ^String port-str)
                 (catch NumberFormatException _
                   (raise "HA peer-id port must be a valid integer"
                          {:error   :ha/validation
                           :where   where
                           :peer-id peer-id
                           :port    port-str})))]
      (when-not (<= 1 port 65535)
        (raise "HA peer-id port must be in [1, 65535]"
               {:error   :ha/validation
                :where   where
                :peer-id peer-id
                :port    port}))))
  true)

(defn- validate-ha-member
  [m idx]
  (when-not (map? m)
    (raise "HA member must be a map"
           {:error :ha/validation
            :where :ha-members
            :index idx
            :value m}))
  (let [node-id  (:node-id m)
        endpoint (:endpoint m)]
    (when-not (u/positive-int? node-id)
      (raise "HA member :node-id must be a positive integer"
             {:error  :ha/validation
              :where  :ha-members
              :index  idx
              :member m}))
    (when-not (u/non-blank-string? endpoint)
      (raise "HA member :endpoint must be a non-blank string"
             {:error  :ha/validation
              :where  :ha-members
              :index  idx
              :member m})))
  true)

(defn- validate-ha-members-shape
  [members]
  (when-not (sequential? members)
    (raise "Option :ha-members expects a sequential collection"
             {:error :ha/validation
              :option :ha-members
              :value members}))
  (let [members (vec members)]
    (when (empty? members)
      (raise "Option :ha-members must be non-empty for consensus HA"
               {:error :ha/validation
                :option :ha-members}))
    (doseq [[idx m] (map-indexed vector members)]
      (validate-ha-member m idx))
    (let [node-ids   (mapv :node-id members)
          sorted-ids (vec (sort node-ids))]
      (when-not (= (count node-ids) (count (set node-ids)))
        (raise "Option :ha-members contains duplicate :node-id values"
                 {:error :ha/validation
                  :option :ha-members
                  :node-ids node-ids}))
      (when-not (= node-ids sorted-ids)
        (raise "Option :ha-members must be ordered by ascending :node-id"
                 {:error :ha/validation
                  :option :ha-members
                  :node-ids node-ids
                  :expected-order sorted-ids})))
    members))

(defn- validate-ha-command-hook-shape
  [option hook-label hook]
  (when-not (map? hook)
    (raise (str "Option " option " expects a map")
           {:error  :ha/validation
            :option option
            :value  hook}))
  (let [cmd (:cmd hook)]
    (when-not (and (vector? cmd)
                   (seq cmd)
                   (every? u/non-blank-string? cmd))
      (raise (str "HA " hook-label
                  " hook :cmd must be a non-empty vector of non-blank strings")
             {:error  :ha/validation
              :option option
              :hook   hook})))
  (doseq [[k pred msg] [[:timeout-ms u/positive-int?
                         (str "HA " hook-label
                              " hook :timeout-ms must be a positive integer")]
                        [:retries u/non-negative-int?
                         (str "HA " hook-label
                              " hook :retries must be a non-negative integer")]
                        [:retry-delay-ms u/non-negative-int?
                         (str "HA " hook-label
                              (clojure.core/str
                                " hook :retry-delay-ms must be a "
                                "non-negative integer"))]]]
    (when-not (pred (get hook k))
      (raise msg
             {:error  :ha/validation
              :option option
              :hook   hook})))
  true)

(defn- validate-ha-fencing-hook-shape
  [hook]
  (validate-ha-command-hook-shape
    :ha-fencing-hook "fencing" hook))

(defn- validate-ha-fencing-hook-required
  [hook]
  (when-not (some? hook)
    (raise
      "Consensus HA requires :ha-fencing-hook at startup; failover is "
      "disabled without it"
      {:error :ha/missing-fencing-hook
       :option :ha-fencing-hook
       :value hook}))
  hook)

(defn- validate-ha-clock-skew-hook-shape
  [hook]
  (validate-ha-command-hook-shape
    :ha-clock-skew-hook "clock skew" hook))

(defn- validate-ha-client-credentials-shape
  [credentials]
  (when-not (map? credentials)
    (raise "Option :ha-client-credentials expects a map"
           {:error  :ha/validation
            :option :ha-client-credentials
            :value  credentials}))
  (let [username (:username credentials)
        password (:password credentials)]
    (when-not (and (u/non-blank-string? username)
                   (not (s/includes? username ":")))
      (raise
        "Option :ha-client-credentials :username must be a non-blank string "
        "without ':'"
        {:error       :ha/validation
         :option      :ha-client-credentials
         :credentials credentials}))
    (when-not (u/non-blank-string? password)
      (raise
        "Option :ha-client-credentials :password must be a non-blank string"
        {:error       :ha/validation
         :option      :ha-client-credentials
         :credentials credentials})))
  true)

(defn- validate-ha-voter
  [v idx]
  (when-not (map? v)
    (raise "HA control-plane voter must be a map"
           {:error :ha/validation
            :where :ha-control-plane
            :index idx
            :value v}))
  (validate-peer-id (:peer-id v) :ha-control-plane-voter)
  (when-not (or (true? (:promotable? v)) (false? (:promotable? v)))
    (raise "HA control-plane voter :promotable? must be boolean"
           {:error :ha/validation
            :where :ha-control-plane
            :index idx
            :voter v}))
  (if (:promotable? v)
    (when-not (u/positive-int? (:ha-node-id v))
      (raise "Promotable HA voter must include positive :ha-node-id"
             {:error :ha/validation
              :where :ha-control-plane
              :index idx
              :voter v}))
    (when (contains? v :ha-node-id)
      (raise "Non-promotable HA voter must not include :ha-node-id"
             {:error :ha/validation
              :where :ha-control-plane
              :index idx
              :voter v})))
  true)

(defn- validate-ha-control-plane-shape
  ([cp]
   (validate-ha-control-plane-shape cp true))
  ([cp require-local-runtime?]
   (when-not (map? cp)
     (raise "Option :ha-control-plane expects a map"
            {:error  :ha/validation
             :option :ha-control-plane
             :value  cp}))
   (when-not (= :sofa-jraft (:backend cp))
     (raise "Option :ha-control-plane :backend must be :sofa-jraft in V2"
            {:error   :ha/validation
             :option  :ha-control-plane
             :backend (:backend cp)}))
   (when-not (u/non-blank-string? (:group-id cp))
     (raise "Option :ha-control-plane :group-id must be a non-blank string"
            {:error    :ha/validation
             :option   :ha-control-plane
             :group-id (:group-id cp)}))
   (when (or require-local-runtime?
             (contains? cp :local-peer-id))
     (validate-peer-id (:local-peer-id cp) :ha-control-plane-local-peer))
   (when (or require-local-runtime?
             (contains? cp :raft-dir))
     (when-not (u/non-blank-string? (:raft-dir cp))
       (raise
         "Option :ha-control-plane :raft-dir must be a non-blank durable path"
         {:error  :ha/validation
          :option :ha-control-plane
          :field  :raft-dir
          :value  (:raft-dir cp)})))
   (doseq [[k v] [[:rpc-timeout-ms (:rpc-timeout-ms cp)]
                  [:election-timeout-ms (:election-timeout-ms cp)]
                  [:operation-timeout-ms (:operation-timeout-ms cp)]]]
     (when-not (u/positive-int? v)
       (raise "HA control-plane timeout must be a positive integer"
              {:error  :ha/validation
               :option :ha-control-plane
               :field  k
               :value  v})))
   (let [voters (:voters cp)]
     (when-not (vector? voters)
       (raise "Option :ha-control-plane :voters must be a vector"
              {:error  :ha/validation
               :option :ha-control-plane
               :voters voters}))
     (when (< (count voters) 3)
       (raise "Consensus HA requires at least 3 control-plane voters"
              {:error       :ha/validation
               :option      :ha-control-plane
               :voter-count (count voters)}))
     (doseq [[idx v] (map-indexed vector voters)]
       (validate-ha-voter v idx))
     (let [peer-ids            (mapv :peer-id voters)
           local-peer-id       (:local-peer-id cp)
           local-peer-present? (contains? cp :local-peer-id)
           local-count         (count (filter #(= local-peer-id %) peer-ids))
           promotable-voters   (filter :promotable? voters)
           promotable-node-ids (mapv :ha-node-id promotable-voters)]
       (when-not (= (count peer-ids) (count (set peer-ids)))
         (raise "HA control-plane voter :peer-id values must be unique"
                {:error    :ha/validation
                 :option   :ha-control-plane
                 :peer-ids peer-ids}))
       (when (or require-local-runtime? local-peer-present?)
         (when-not (= local-count 1)
           (raise
             "HA local control-plane peer must appear exactly once in :voters"
             {:error         :ha/validation
              :option        :ha-control-plane
              :local-peer-id local-peer-id
              :matches       local-count})))
       (when-not (= (count promotable-node-ids)
                    (count (set promotable-node-ids)))
         (raise "Promotable HA voters must map one-to-one by :ha-node-id"
                {:error               :ha/validation
                 :option              :ha-control-plane
                 :promotable-node-ids promotable-node-ids}))))
   cp))

(defn- canonical-ha-membership-payload
  [opts]
  (let [members (->> (:ha-members opts)
                     (sort-by :node-id)
                     (mapv (fn [{:keys [node-id endpoint]}]
                             (array-map :node-id node-id
                                        :endpoint endpoint))))
        voters  (->> (get-in opts [:ha-control-plane :voters])
                     (sort-by :peer-id)
                     (mapv (fn [{:keys [peer-id promotable? ha-node-id]}]
                             (if promotable?
                               (array-map :peer-id peer-id
                                          :promotable? true
                                          :ha-node-id ha-node-id)
                               (array-map :peer-id peer-id
                                          :promotable? false)))))
        mapping (->> (get-in opts [:ha-control-plane :voters])
                     (filter :promotable?)
                     (sort-by :ha-node-id)
                     (mapv (fn [{:keys [ha-node-id peer-id]}]
                             [ha-node-id peer-id])))]
    (array-map
     :version 2
     :ha-members members
     :control-plane-voters voters
     :promotable-mapping mapping)))

(defn derive-ha-membership-hash
  "Derive deterministic SHA-256 membership hash for consensus HA options."
  [opts]
  (let [payload           (pr-str (canonical-ha-membership-payload opts))
        ^MessageDigest md (MessageDigest/getInstance "SHA-256")]
    (u/hexify (.digest md (.getBytes payload StandardCharsets/UTF_8)))))

(def ^:private non-persistable-ha-option-keys
  #{:ha-node-id
    :ha-client-credentials
    :ha-fencing-hook
    :ha-clock-skew-hook})

(def ^:private non-persistable-ha-control-plane-option-keys
  #{:local-peer-id
    :raft-dir})

(defn validate-ha-store-opts
  "Validate the persistable/shared portion of consensus-lease HA options.
   Accepts node-local HA fields when present in memory, but does not require
   them to exist."
  [opts]
  (let [opts (or opts {})
        mode (:ha-mode opts)]
    (when (and (some? mode)
               (not= mode :consensus-lease))
      (raise "Option :ha-mode expects nil or :consensus-lease"
             {:error  :ha/validation
              :option :ha-mode
              :value  mode}))
    (when (= mode :consensus-lease)
      (when (and (contains? opts :wal?)
                 (not (true? (:wal? opts))))
        (raise "Consensus-lease HA requires :wal? true"
               {:error  :ha/validation
                :option :wal?
                :value  (:wal? opts)}))
      (when (= :relaxed (:wal-durability-profile opts))
        (raise "Consensus-lease HA requires :wal-durability-profile :strict "
               "or :extra"
               {:error  :ha/validation
                :option :wal-durability-profile
                :value  (:wal-durability-profile opts)}))
      (let [node-id                (:ha-node-id opts)
            members                (validate-ha-members-shape
                                     (:ha-members opts))
            member-ids             (mapv :node-id members)
            member-id-set          (set member-ids)
            renew-ms               (:ha-lease-renew-ms opts)
            timeout-ms             (:ha-lease-timeout-ms opts)
            stale-leader-window-ms
            (when (and (integer? renew-ms)
                       (integer? timeout-ms))
              (- (long timeout-ms) (long renew-ms)))
            base-delay-ms          (:ha-promotion-base-delay-ms opts)
            rank-delay-ms          (:ha-promotion-rank-delay-ms opts)
            max-lag-lsn            (:ha-max-promotion-lag-lsn opts)
            demotion-drain-ms
            (long (or (:ha-demotion-drain-ms opts)
                      c/*ha-demotion-drain-ms*))
            clock-skew-budget-ms
            (long (or (:ha-clock-skew-budget-ms opts)
                      c/*ha-clock-skew-budget-ms*))
            follower-max-batch-records
            (long (or (:ha-follower-max-batch-records opts)
                      c/*ha-follower-max-batch-records*))
            follower-target-batch-bytes
            (long (or (:ha-follower-target-batch-bytes opts)
                      c/*ha-follower-target-batch-bytes*))
            cp                     (validate-ha-control-plane-shape
                                     (:ha-control-plane opts) false)
            voters                 (:voters cp)
            local-peer-id          (:local-peer-id cp)
            local-voter            (when local-peer-id
                                     (first
                                       (filter #(= local-peer-id (:peer-id %))
                                               voters)))
            promotable-node-id-set (->> voters
                                        (filter :promotable?)
                                        (map :ha-node-id)
                                        set)
            db-identity            (:db-identity opts)]
        (when-not (u/non-blank-string? db-identity)
          (raise
            "Option :db-identity must be a non-blank string in consensus mode"
            {:error  :ha/validation
             :option :db-identity
             :value  db-identity}))
        (when-not (and (u/positive-int? renew-ms)
                       (u/positive-int? timeout-ms)
                       (u/positive-int? base-delay-ms)
                       (u/positive-int? rank-delay-ms))
          (raise "Consensus HA timing options must be positive integers"
                 {:error         :ha/validation
                  :renew-ms      renew-ms
                  :timeout-ms    timeout-ms
                  :base-delay-ms base-delay-ms
                  :rank-delay-ms rank-delay-ms}))
        (when-not (u/non-negative-int? max-lag-lsn)
          (raise
            "Option :ha-max-promotion-lag-lsn must be a non-negative integer"
            {:error  :ha/validation
             :option :ha-max-promotion-lag-lsn
             :value  max-lag-lsn}))
        (when-not (u/non-negative-int? demotion-drain-ms)
          (raise "Option :ha-demotion-drain-ms must be a non-negative integer"
                 {:error  :ha/validation
                  :option :ha-demotion-drain-ms
                  :value  demotion-drain-ms}))
        (when-not (u/positive-int? clock-skew-budget-ms)
          (raise "Option :ha-clock-skew-budget-ms must be a positive integer"
                 {:error  :ha/validation
                  :option :ha-clock-skew-budget-ms
                  :value  clock-skew-budget-ms}))
        (when-not (u/positive-int? follower-max-batch-records)
          (raise
            "Option :ha-follower-max-batch-records must be a positive integer"
            {:error  :ha/validation
             :option :ha-follower-max-batch-records
             :value  follower-max-batch-records}))
        (when-not (u/positive-int? follower-target-batch-bytes)
          (raise
            "Option :ha-follower-target-batch-bytes must be a positive integer"
            {:error  :ha/validation
             :option :ha-follower-target-batch-bytes
             :value  follower-target-batch-bytes}))
        (when (< (long timeout-ms) (unchecked-multiply 2 (long renew-ms)))
          (raise "Option :ha-lease-timeout-ms must be >= 2 * :ha-lease-renew-ms"
                 {:error               :ha/validation
                  :ha-lease-timeout-ms timeout-ms
                  :ha-lease-renew-ms   renew-ms}))
        (when (or (nil? stale-leader-window-ms)
                  (< (long stale-leader-window-ms) 0)
                  (> (unchecked-multiply 2 (long clock-skew-budget-ms))
                     (long stale-leader-window-ms)))
          (raise
            (str (clojure.core/str
                   "Option :ha-clock-skew-budget-ms is too large for the "
                   "lease window; ")
                 "require 2 * :ha-clock-skew-budget-ms <= "
                 "(:ha-lease-timeout-ms - :ha-lease-renew-ms)")
            {:error                   :ha/validation
             :ha-clock-skew-budget-ms clock-skew-budget-ms
             :ha-lease-timeout-ms     timeout-ms
             :ha-lease-renew-ms       renew-ms
             :stale-leader-window-ms  stale-leader-window-ms}))
        (when (some? (:ha-fencing-hook opts))
          (validate-ha-fencing-hook-shape (:ha-fencing-hook opts)))
        (when (some? (:ha-client-credentials opts))
          (validate-ha-client-credentials-shape
            (:ha-client-credentials opts)))
        (when (some? (:ha-clock-skew-hook opts))
          (validate-ha-clock-skew-hook-shape (:ha-clock-skew-hook opts)))
        (let [missing (seq (sort (remove promotable-node-id-set member-id-set)))
              extras  (seq
                        (sort (remove member-id-set promotable-node-id-set)))]
          (when (or missing extras)
            (raise "Promotable control-plane voters must map exactly to "
                   ":ha-members node IDs"
                   {:error                     :ha/validation
                    :missing-promotable-voters missing
                    :extra-promotable-voters   extras
                    :ha-members                member-ids
                    :promotable-voters         (sort promotable-node-id-set)})))
        (when (some? node-id)
          (when-not (u/positive-int? node-id)
            (raise
              "Option :ha-node-id must be a positive integer in consensus mode"
              {:error  :ha/validation
               :option :ha-node-id
               :value  node-id}))
          (when-not (contains? member-id-set node-id)
            (raise "Option :ha-node-id must exist in :ha-members"
                   {:error      :ha/validation
                    :option     :ha-node-id
                    :ha-node-id node-id
                    :ha-members member-ids}))
          (when local-voter
            (when-not (:promotable? local-voter)
              (raise
                "Local control-plane voter must be promotable in consensus mode"
                {:error         :ha/validation
                 :local-peer-id local-peer-id
                 :voter         local-voter}))
            (when-not (= node-id (:ha-node-id local-voter))
              (raise
                "Local control-plane voter :ha-node-id must match :ha-node-id"
                {:error       :ha/validation
                 :ha-node-id  node-id
                 :local-voter local-voter}))))
        (when-let [expected (:ha-membership-hash opts)]
          (when-not (u/non-blank-string? expected)
            (raise "Option :ha-membership-hash must be a non-blank string "
                   "when provided"
                   {:error  :ha/validation
                    :option :ha-membership-hash
                    :value  expected}))
          (let [derived (derive-ha-membership-hash opts)]
            (when-not (= expected derived)
              (raise
                "Local HA membership hash does not match authoritative hash"
                {:error    :ha/validation
                 :option   :ha-membership-hash
                 :expected expected
                 :derived  derived})))))))
  opts)

(defn validate-ha-options
  "Validate consensus-lease HA options as a coherent set.
   Returns `opts` unchanged on success."
  [opts]
  (let [opts (validate-ha-store-opts opts)
        mode (:ha-mode opts)]
    (when (= mode :consensus-lease)
      (let [node-id       (:ha-node-id opts)
            members       (:ha-members opts)
            member-ids    (mapv :node-id members)
            member-id-set (set member-ids)
            cp            (validate-ha-control-plane-shape
                            (:ha-control-plane opts))
            voters        (:voters cp)
            local-peer-id (:local-peer-id cp)
            local-voter   (first (filter #(= local-peer-id (:peer-id %))
                                         voters))]
        (validate-ha-fencing-hook-shape
          (validate-ha-fencing-hook-required
            (:ha-fencing-hook opts)))
        (when-not (u/positive-int? node-id)
          (raise
            "Option :ha-node-id must be a positive integer in consensus mode"
            {:error  :ha/validation
             :option :ha-node-id
             :value  node-id}))
        (when-not (contains? member-id-set node-id)
          (raise "Option :ha-node-id must exist in :ha-members"
                 {:error      :ha/validation
                  :option     :ha-node-id
                  :ha-node-id node-id
                  :ha-members member-ids}))
        (when-not (:promotable? local-voter)
          (raise
            "Local control-plane voter must be promotable in consensus mode"
            {:error         :ha/validation
             :local-peer-id local-peer-id
             :voter         local-voter}))
        (when-not (= node-id (:ha-node-id local-voter))
          (raise "Local control-plane voter :ha-node-id must match :ha-node-id"
                 {:error       :ha/validation
                  :ha-node-id  node-id
                  :local-voter local-voter})))))
  opts)

(defn validate-option-mutation
  "Validate option key/value before commit."
  [k v]
  (let [k (c/canonical-wal-option-key k)]
    (cond
      (= k :multi-process-writes?)
      (raise "Select :multi-process-writes? when opening the database"
             {:option k :value v})

      (= k :wal-shared?)
      (when-not (false? v)
        (raise "Shared-WAL mode is no longer supported" {:option k :value v}))

      (contains? non-persistable-ha-option-keys k)
      (raise (str "Option " k " is node-local HA runtime config and cannot "
                  "be persisted via assoc-opt")
             {:option k :value v})

      (= k :ha-mode)
      (when-not (or (nil? v) (= :consensus-lease v))
        (raise "Option :ha-mode expects nil or :consensus-lease"
               {:option k :value v}))

      (= k :ha-members)
      (when (some? v)
        (validate-ha-members-shape v))

      (= k :ha-control-plane)
      (when (some? v)
        (when-let [local-fields
                   (seq
                     (sort
                       (filter
                         #(contains? v %)
                         non-persistable-ha-control-plane-option-keys)))]
          (raise "Option :ha-control-plane cannot persist node-local fields "
                 "via assoc-opt"
                 {:option       k
                  :value        v
                  :local-fields local-fields}))
        (validate-ha-control-plane-shape v false))

      (= k :ha-membership-hash)
      (when-not (or (nil? v) (u/non-blank-string? v))
        (raise "Option :ha-membership-hash expects nil or a non-blank string"
               {:option k :value v}))

      (= k :db-identity)
      (when-not (u/non-blank-string? v)
        (raise "Option :db-identity expects a non-blank string"
               {:option k :value v}))

      (boolean-opts k)
      (when-not (or (true? v) (false? v))
        (raise "Option " k " expects a boolean, got " v
               {:option k :value v}))

      (= k :columnar-memory-mib)
      (when-not (and (integer? v)
                     (<= 0 v (quot Long/MAX_VALUE 1048576)))
        (raise "Option :columnar-memory-mib expects a non-negative integer "
               "that fits in a signed long when converted to bytes"
               {:option k :value v}))

      (= k :write-batch-delay-us)
      (when-not (and (integer? v)
                     (<= 0 (long v) 1000000))
        (raise
          "Option :write-batch-delay-us expects an integer from 0 to 1000000"
          {:option k :value v}))

      (non-negative-int-opts k)
      (when-not (and (integer? v)
                     (not (neg? ^long v)))
        (raise "Option " k " expects a non-negative integer, got " v
               {:option k :value v}))

      (positive-int-opts k)
      (when-not (and (integer? v)
                     (pos? ^long v))
        (raise "Option " k " expects a positive integer, got " v
               {:option k :value v}))

      (= k :db-name)
      (when-not (string? v)
        (raise "Option :db-name expects a string, got " v
               {:option k :value v}))

      :else
      (when-let [allowed (keyword-enum-opts k)]
        (when-not (allowed v)
          (raise "Option " k " expects one of " allowed ", got " v
                 {:option k :value v :allowed allowed}))))))

;; ---- Key size validation ----

(def ^:private size-exempt-key-types
  "Key types that are either fixed-size or manage their own sizing internally.
   Datalog keys use the giant mechanism and never overflow."
  #{:long :id :int :short :byte :int-int :avg :attr :raw
    :float :double :boolean :instant :uuid
    :ints :bitmap :term-info :doc-info :pos-info :instant-pre-06})

(defn validate-key-size
  "Validate that a key does not exceed the LMDB max key size (511 bytes).
   For KV API use — Datalog keys use the giant mechanism and never overflow."
  [key key-type]
  (when (and key
             (not (size-exempt-key-types key-type)))
    (when (> ^long (b/measure-size key) c/+max-key-size+)
      (raise "Key cannot be larger than 511 bytes" {:input key}))))

;; ---- KV validation ----

(def ^:private kv-ops #{:put :del :put-list :del-list})

(defn validate-kv-op
  "Validate that the KV operation is a known operator."
  [op]
  (when-not (kv-ops op)
    (raise "Unknown kv transact operator: " op {})))

(defn validate-kv-key
  "Validate a KV key: must not be nil; optionally check data type."
  [k kt validate-data?]
  (when (nil? k)
    (raise "Key cannot be nil" {}))
  (when validate-data?
    (when-not (b/valid-data? k kt)
      (raise "Invalid data, expecting " kt " got " k {:input k}))))

(defn validate-kv-value
  "Validate a KV value: must not be nil; optionally check data type."
  [v vt validate-data?]
  (when (nil? v)
    (raise "Value cannot be nil" {}))
  (when validate-data?
    (when-not (b/valid-data? v vt)
      (raise "Invalid data, expecting " vt " got " v {:input v}))))

(defn validate-kv-tx-data
  "Validate a single KVTxData: op shape, key, value, and key size."
  [^KVTxData tx validate-data?]
  (let [op (.-op tx)
        k  (.-k tx)
        kt (.-kt tx)
        v  (.-v tx)
        vt (.-vt tx)]
    (validate-kv-op op)
    (validate-kv-key k kt validate-data?)
    (validate-key-size k kt)
    (case op
      :put      (validate-kv-value v vt validate-data?)
      :put-list (do (when-not (or (sequential? v) (instance? java.util.List v))
                      (raise "List value must be a sequential collection, got "
                               (if (nil? v) "nil" (type v)) {:input v}))
                    (doseq [vi v]
                      (validate-kv-value vi vt validate-data?)))
      :del-list (do (when-not (or (sequential? v) (instance? java.util.List v))
                      (raise "List value must be a sequential collection, got "
                               (if (nil? v) "nil" (type v)) {:input v}))
                    (when validate-data?
                      (doseq [vi v]
                        (when-not (b/valid-data? vi vt)
                          (raise "Invalid data, expecting " vt " got " vi
                                   {:input vi})))))
      :del      nil)))

(defn validate-encoded-key
  "LMDB keys and duplicate values contain between 1 and 511 encoded bytes."
  [value]
  (when-not (and (bytes? value)
                 (<= 1 (alength ^bytes value) c/+max-key-size+))
    (raise "Encoded key or duplicate value must contain 1 to 511 bytes"
           {:error :kv/invalid-encoded-size})))

(defn validate-storage-tx-data
  "Validate physical WAL rows without interpreting their :raw bytes as user
  data types. Typed metadata retains its ordinary validation."
  [^KVTxData tx validate-data?]
  (let [op (.-op tx)
        k  (.-k tx)
        kt (.-kt tx)
        v  (.-v tx)
        vt (.-vt tx)]
    (if (= :clear op)
      (when-not (and (nil? k)
                     (nil? v)
                     (= :raw kt)
                     (= :raw vt)
                     (empty? (.-flags tx)))
        (raise "Invalid physical DBI clear" {:error :kv/invalid-encoded-size}))
      (do
        (validate-kv-op op)
        (if (= kt :raw)
          (validate-encoded-key k)
          (do (validate-kv-key k kt validate-data?) (validate-key-size k kt)))
        (let [validate-value (fn [v]
                               (if (= vt :raw)
                                 (if (#{:put-list :del-list} op)
                                   (validate-encoded-key v)
                                   (when-not (bytes? v)
                                     (raise "Physical WAL value must "
                                            "contain encoded bytes" {})))
                                 (validate-kv-value v vt validate-data?)))]
          (case op
            :put (validate-value v)
            (:put-list :del-list)
            (do
              (when-not (or (sequential? v) (instance? java.util.List v))
                (raise "Physical WAL list value must be a sequential collection"
                       {}))
              (doseq [value v] (validate-value value)))
            :del nil))))))

;; ---- DB validators ----

(defn validate-schema-key
  "Validate a single schema key-value pair against expected values."
  [a k v expected]
  (when-not (or (nil? v) (contains? expected v))
    (raise "Bad attribute specification for " {a {k v}}
             ", expected one of " expected
             {:error     :schema/validation
              :attribute a
              :key       k
              :value     v})))

(defn validate-schema-update
  "Validate the shape of a schema update.

  Property values are validated after the update is merged with the stored
  attribute definitions. This permits partial property maps and the
  :db/retract property-removal marker."
  [schema-update]
  (when-not (or (nil? schema-update) (map? schema-update))
    (raise "Schema update must be a map"
             {:error :schema/validation
              :value schema-update}))
  (doseq [[a props] schema-update]
    (when-not (keyword? a)
      (raise "Schema attribute must be a keyword: " a
               {:error     :schema/validation
                :attribute a}))
    (when-not (map? props)
      (raise "Schema properties for " a " must be a map"
               {:error     :schema/validation
                :attribute a
                :value     props})))
  schema-update)

(def tuple-props #{:db/tupleAttrs :db/tupleTypes :db/tupleType})

(defn- normalize-attr-preds
  [preds]
  (cond
    (nil? preds)        nil
    (or (symbol? preds)
        (keyword? preds)
        (udf/descriptor? preds)) [preds]
    (sequential? preds) preds
    :else               nil))

(defn- attr-pred-udf-ref?
  [pred]
  (or (keyword? pred) (udf/descriptor? pred)))

(defn- validate-attr-preds-schema
  [a preds]
  (let [preds'  (normalize-attr-preds preds)
        ex-data {:error     :schema/validation
                 :attribute a
                 :key       :db.attr/preds
                 :value     preds}]
    (when-not preds'
      (raise
        a " :db.attr/preds must be a qualified symbol, predicate UDF "
          "descriptor map, registered UDF keyword id, or a sequential "
          "collection of those"
               ex-data))
    (when (empty? preds')
      (raise a " :db.attr/preds cannot be empty" ex-data))
    (doseq [pred preds']
      (cond
        (symbol? pred)
        (when-not (qualified-symbol? pred)
          (raise
            a " :db.attr/preds entries must be qualified symbols, predicate "
              "UDF descriptor maps, or registered UDF keyword ids, got: "
                   pred
                   (assoc ex-data :predicate pred)))

        (udf/descriptor? pred)
        (udf/ensure-kind pred :predicate)

        (keyword? pred)
        nil

        :else
        (raise
          a " :db.attr/preds entries must be qualified symbols, predicate "
            "UDF descriptor maps, or registered UDF keyword ids, got: "
                 pred
                 (assoc ex-data :predicate pred))))))

(def ^:private embedding-metric-types
  #{:cosine :dot-product :euclidean :haversine :divergence :pearson
    :jaccard :hamming :tanimoto :sorensen :custom})

(defn- validate-embedding-domain-list
  [a domains]
  (let [ex-data {:error     :schema/validation
                 :attribute a
                 :key       :db.embedding/domains}]
    (when-not (sequential? domains)
      (raise a " :db.embedding/domains must be a sequential collection"
               ex-data))
    (when (empty? domains)
      (raise a " :db.embedding/domains cannot be empty" ex-data))
    (doseq [domain domains]
      (when-not (and (string? domain)
                     (not (s/blank? domain)))
        (raise a " :db.embedding/domains entries must be non-blank strings"
                 (assoc ex-data :value domain))))))

(defn- validate-embedding-domain-config*
  [where domain config]
  (when-not (map? config)
    (raise "Embedding domain config must be a map"
           {:error  :store/validation
            :where  where
            :domain domain
            :value  config}))
  (when-let [provider (:provider config)]
    (when-not (keyword? provider)
      (raise "Embedding provider id must be a keyword"
             {:error    :store/validation
              :where    where
              :domain   domain
              :provider provider})))
  (when-let [dimensions (:dimensions config)]
    (when-not (u/positive-int? dimensions)
      (raise "Embedding dimensions must be a positive integer"
             {:error      :store/validation
              :where      where
              :domain     domain
              :dimensions dimensions})))
  (when-let [metric-type (:metric-type config)]
    (when-not (embedding-metric-types metric-type)
      (raise "Embedding metric type is not supported"
             {:error       :store/validation
              :where       where
              :domain      domain
              :metric-type metric-type})))
  (when-let [indexing-mode (:indexing-mode config)]
    (when-not (si/supported-indexing-modes indexing-mode)
      (raise "Embedding indexing mode is not supported"
             {:error         :store/validation
              :where         where
              :domain        domain
              :indexing-mode indexing-mode
              :expected      si/supported-indexing-modes})))
  (when-let [metadata (:embedding-metadata config)]
    (when-not (map? metadata)
      (raise "Embedding metadata must be a map"
             {:error    :store/validation
              :where    where
              :domain   domain
              :metadata metadata}))))

(defn validate-embedding-options
  [opts]
  (when-let [embedding-opts (:embedding-opts opts)]
    (validate-embedding-domain-config* :embedding-opts nil embedding-opts))
  (when-let [embedding-domains (:embedding-domains opts)]
    (when-not (map? embedding-domains)
      (raise "Option :embedding-domains expects a map"
               {:error :store/validation
                :option :embedding-domains
                :value embedding-domains}))
    (doseq [[domain config] embedding-domains]
      (when-not (and (string? domain)
                     (not (s/blank? domain)))
        (raise "Embedding domain names must be non-blank strings"
                 {:error :store/validation
                  :option :embedding-domains
                  :domain domain}))
      (validate-embedding-domain-config* :embedding-domains domain config)))
  (when-let [embedding-providers (:embedding-providers opts)]
    (when-not (map? embedding-providers)
      (raise "Option :embedding-providers expects a map"
               {:error :store/validation
                :option :embedding-providers
                :value embedding-providers})))
  opts)

(defn- validate-search-domain-config*
  [where domain config]
  (when-not (map? config)
    (raise "Search domain config must be a map"
             {:error :store/validation
              :where where
              :domain domain
              :config config}))
  (when-let [indexing-mode (:indexing-mode config)]
    (when-not (si/supported-indexing-modes indexing-mode)
      (raise "Search indexing mode is not supported"
               {:error :store/validation
                :where where
                :domain domain
                :indexing-mode indexing-mode
                :expected si/supported-indexing-modes}))))

(defn validate-search-options
  [opts]
  (when-let [search-opts (:search-opts opts)]
    (validate-search-domain-config* :search-opts nil search-opts))
  (when-let [search-domains (:search-domains opts)]
    (when-not (map? search-domains)
      (raise "Option :search-domains expects a map"
               {:error :store/validation
                :option :search-domains
                :value search-domains}))
    (doseq [[domain config] search-domains]
      (when-not (and (string? domain)
                     (not (s/blank? domain)))
        (raise "Search domain names must be non-blank strings"
                 {:error :store/validation
                  :option :search-domains
                  :domain domain}))
      (validate-search-domain-config* :search-domains domain config)))
  opts)

(defn- validate-vector-domain-config*
  [where domain config]
  (when-not (map? config)
    (raise "Vector domain config must be a map"
             {:error :store/validation
              :where where
              :domain domain
              :config config}))
  (when-let [indexing-mode (:indexing-mode config)]
    (when-not (si/supported-indexing-modes indexing-mode)
      (raise "Vector indexing mode is not supported"
               {:error :store/validation
                :where where
                :domain domain
                :indexing-mode indexing-mode
                :expected si/supported-indexing-modes}))))

(defn validate-vector-options
  [opts]
  (when-let [vector-opts (:vector-opts opts)]
    (validate-vector-domain-config* :vector-opts nil vector-opts))
  (when-let [vector-domains (:vector-domains opts)]
    (when-not (map? vector-domains)
      (raise "Option :vector-domains expects a map"
               {:error :store/validation
                :option :vector-domains
                :value vector-domains}))
    (doseq [[domain config] vector-domains]
      (when-not (and (string? domain)
                     (not (s/blank? domain)))
        (raise "Vector domain names must be non-blank strings"
                 {:error :store/validation
                  :option :vector-domains
                  :domain domain}))
              (validate-vector-domain-config* :vector-domains domain config)))
  opts)

(defn- validate-idoc-path-selector
  [where k selector]
  (let [segments (cond
                   (keyword? selector) [selector]
                   (string? selector)  [selector]
                   (vector? selector)  selector
                   :else nil)]
    (when-not segments
      (raise "Idoc path selector must be a keyword, string, or vector"
               {:error :store/validation
                :where where
                :key k
                :selector selector}))
    (doseq [seg segments]
      (when-not (or (keyword? seg) (string? seg)
                    (and (integer? seg)
                         (not (neg? ^long seg))))
        (raise "Idoc path selector segments must be keywords, strings, or "
               "non-negative integers"
                 {:error :store/validation
                  :where where
                  :key k
                  :selector selector
                  :segment seg})))))

(defn- validate-idoc-path-selectors
  [where k selectors]
  (when-not (sequential? selectors)
    (raise "Idoc path selector option must be a sequential collection"
             {:error :store/validation
              :where where
              :key k
              :value selectors}))
  (doseq [selector selectors]
    (validate-idoc-path-selector where k selector)))

(defn- validate-idoc-domain-config*
  [where domain config]
  (when-not (map? config)
    (raise "Idoc domain config must be a map"
             {:error :store/validation
              :where where
              :domain domain
              :config config}))
  (when-let [mode (:indexing-mode config)]
    (when-not (si/supported-indexing-modes mode)
      (raise "Idoc indexing mode is not supported"
               {:error :store/validation :where where :domain domain
                :indexing-mode mode :expected si/supported-indexing-modes})))
  (doseq [k [:indexed-paths :excluded-paths]]
    (when (contains? config k)
      (validate-idoc-path-selectors where k (get config k)))))

(defn validate-idoc-options
  [opts]
  (when-let [idoc-opts (:idoc-opts opts)]
    (validate-idoc-domain-config* :idoc-opts nil idoc-opts))
  (when-let [idoc-domains (:idoc-domains opts)]
    (when-not (map? idoc-domains)
      (raise "Option :idoc-domains expects a map"
               {:error :store/validation
                :option :idoc-domains
                :value idoc-domains}))
    (doseq [[domain config] idoc-domains]
      (when-not (and (string? domain)
                     (not (s/blank? domain)))
        (raise "Idoc domain names must be non-blank strings"
                 {:error :store/validation
                  :option :idoc-domains
                  :domain domain}))
      (validate-idoc-domain-config* :idoc-domains domain config)))
  opts)

(defn validate-secondary-index-worker-options
  [opts]
  (doseq [k [:async-secondary-index-worker-max-jobs
             :async-secondary-index-worker-lease-ms
             :async-secondary-index-retry-base-ms
             :async-secondary-index-retry-max-ms]]
    (when (contains? opts k)
      (validate-option-mutation k (get opts k))))
  (let [base-ms (:async-secondary-index-retry-base-ms opts)
        max-ms  (:async-secondary-index-retry-max-ms opts)]
    (when (and base-ms
               max-ms
               (> (long base-ms) (long max-ms)))
      (raise "Option :async-secondary-index-retry-base-ms must be <= "
             ":async-secondary-index-retry-max-ms"
               {:option :async-secondary-index-retry-base-ms
                :value base-ms
                :max-retry-ms max-ms})))
  opts)

(defn validate-schema
  "Validate full schema structure."
  [schema]
  (validate-schema-update schema)
  (doseq [[a kv] schema :when (definition? kv)]
    (validate-definition a kv))
  (doseq [[a kv] schema :when (not (definition? kv))]
    (let [comp? (:db/isComponent kv false)]
      (validate-schema-key a :db/isComponent (:db/isComponent kv) #{true false})
      (when (and comp?
                 (not (identical? (:db/valueType kv) :db.type/ref)))
        (raise
          "Bad attribute specification for " a
          ": {:db/isComponent true} should also have {:db/valueType "
          ":db.type/ref}"
          {:error     :schema/validation
           :attribute a
           :key       :db/isComponent})))
    (validate-schema-key a :db/unique (:db/unique kv)
                         #{:db.unique/value :db.unique/identity})
    (when-not (cd/custom-type? (:db/valueType kv))
      (validate-schema-key a :db/valueType (:db/valueType kv)
                           c/datalog-value-types))
    (validate-schema-key a :db/cardinality (:db/cardinality kv)
                         #{:db.cardinality/one :db.cardinality/many})
    (validate-schema-key a :db/fulltext (:db/fulltext kv)
                         #{true false})
    (validate-schema-key a :db/noindex (:db/noindex kv) #{true false})
    (when (and (:db/noindex kv)
               (or (:db/unique kv)
                   (identical? :db.type/ref (:db/valueType kv))))
      (raise "Cannot use :db/noindex on unique or reference attributes"
             {:error :schema/validation :attribute a :key :db/noindex}))
    (validate-schema-key a :db/embedding (:db/embedding kv)
                         #{true false})
    (validate-schema-key a :db/idocFormat (:db/idocFormat kv)
                         #{:edn :json :markdown})
    (validate-schema-key a :db.embedding/autoDomain
                         (:db.embedding/autoDomain kv)
                         #{true false})

    (when (some? (:db.attr/preds kv))
      (validate-attr-preds-schema a (:db.attr/preds kv)))

    (when (contains? kv :db.embedding/domains)
      (validate-embedding-domain-list a (:db.embedding/domains kv)))

    (doseq [k [:db.idoc/indexedPaths :db.idoc/excludedPaths]]
      (when (contains? kv k)
        (when-not (identical? (:db/valueType kv) :db.type/idoc)
          (raise "Bad attribute specification for idoc path indexing"
                   {:error     :schema/validation
                    :attribute a
                    :key       k
                    :valueType (:db/valueType kv)}))
        (validate-idoc-path-selectors :schema k (get kv k))))

    (when (and (:db/embedding kv)
               (not (identical? (:db/valueType kv) :db.type/string)))
      (raise "Bad attribute specification for embedding"
               {:error     :schema/validation
                :attribute a
                :key       :db/embedding
                :valueType (:db/valueType kv)}))

    ;; tuple should have one of tuple-props
    (when (and (identical? :db.type/tuple (:db/valueType kv))
               (not (some tuple-props (keys kv))))
      (raise
        "Bad attribute specification for " a
        ": {:db/valueType :db.type/tuple} should also have :db/tupleAttrs, :"
        "db/tupleTypes, or :db/tupleType"
        {:error     :schema/validation
         :attribute a
         :key       :db/valueType}))

    ;; :db/tupleAttrs is a non-empty sequential coll
    (when (contains? kv :db/tupleAttrs)
      (let [ex-data {:error     :schema/validation
                     :attribute a
                     :key       :db/tupleAttrs}]
        (when (identical? :db.cardinality/many (:db/cardinality kv))
          (raise a " has :db/tupleAttrs, must be :db.cardinality/one" ex-data))

        (let [attrs (:db/tupleAttrs kv)]
          (when-not (sequential? attrs)
            (raise a " :db/tupleAttrs must be a sequential collection, got: "
                   attrs ex-data))

          (when (empty? attrs)
            (raise a " :db/tupleAttrs can\u2019t be empty" ex-data))

          (doseq [attr attrs
                  :let [ex-data (assoc ex-data :value attr)]]
            (when (definition? (schema attr))
              (raise a " :db/tupleAttrs must refer to native attributes"
                     ex-data))
            (when (contains? (schema attr) :db/tupleAttrs)
              (raise
                a
                " :db/tupleAttrs can\u2019t depend on another tuple attribute: "
                attr ex-data))

            (when (identical? :db.cardinality/many
                              (:db/cardinality (schema attr)))
              (raise
                a " :db/tupleAttrs can’t depend on :db.cardinality/many "
                  "attribute: " attr ex-data))

            (when-let [value-type (:db/valueType (schema attr))]
              (when-not (c/tuple-value-types value-type)
                (raise
                  a " :db/tupleAttrs can’t depend on attribute with "
                    "unsupported tuple component type: "
                  attr " (" value-type ")" ex-data)))))))

    (when (contains? kv :db/tupleType)
      (let [ex-data {:error     :schema/validation
                     :attribute a
                     :key       :db/tupleType}
            attr    (:db/tupleType kv)]
        (when-not (c/tuple-value-types attr)
          (raise
            a " :db/tupleType must be a supported scalar tuple component "
              "type, got: "
            attr ex-data))))

    (when (contains? kv :db/tupleTypes)
      (let [ex-data {:error     :schema/validation
                     :attribute a
                     :key       :db/tupleTypes}
            attrs   (:db/tupleTypes kv)]
        (when-not (and (sequential? attrs)
                       (< 1 (count attrs))
                       (every? c/tuple-value-types attrs))
          (raise
            a " :db/tupleTypes must be a sequential collection of more than "
              "one supported scalar tuple component types, got: "
            attrs ex-data))))))

(defn validate-attr
  "Validate that an attribute is a keyword."
  [attr at]
  (when-not (keyword? attr)
    (raise "Bad entity attribute " attr " at " at ", expected keyword"
             {:error :transact/syntax, :attribute attr, :context at})))

(defn validate-val
  "Validate that a value is not nil."
  [v at]
  (when (nil? v)
    (raise "Cannot store nil as a value at " at
             {:error :transact/syntax, :value v, :context at})))

(defn validate-datom-unique
  "Validate unique constraint on a datom. Called from db.clj's validate-datom
   with pre-resolved unique? and found? predicates to avoid circular
   dependency."
  [unique? ^Datom datom found?]
  (let [a (.-a datom)
        v (.-v datom)]
    (when (and unique?
               (d/datom-added datom))
      (when-some [found (found?)]
        (raise "Cannot add " datom " because of unique constraint: " found
                 {:error     :transact/unique
                  :attribute a
                  :datom     datom})))
    v))

(defn validate-upserts
  "Throws if not all upserts point to the same entity.
   Returns single eid that all upserts point to, or null.
   tempid-fn? is a predicate that checks if a value is a tempid."
  [entity upserts tempid-fn?]
  (let [upsert-ids (reduce-kv
                     (fn [m a v->e]
                       (reduce-kv
                         (fn [m v e]
                           (assoc m e [a v]))
                         m v->e))
                     {} upserts)]
    (if (<= 2 (count upsert-ids))
      (let [[e1 [a1 v1]] (first upsert-ids)
            [e2 [a2 v2]] (second upsert-ids)]
        (raise "Conflicting upserts: " [a1 v1] " resolves to " e1 ", but "
               [a2 v2] " resolves to " e2
               {:error     :transact/upsert
                :assertion [e1 a1 v1]
                :conflict  [e2 a2 v2]}))
      (let [[upsert-id [a v]] (first upsert-ids)
            eid               (:db/id entity)]
        (when (and
                (some? upsert-id)
                (some? eid)
                (not (tempid-fn? eid))
                (not= upsert-id eid))
          (raise "Conflicting upsert: " [a v] " resolves to " upsert-id
                 ", but entity already has :db/id " eid
                 {:error     :transact/upsert
                  :assertion [upsert-id a v]
                  :conflict  {:db/id eid}}))
        upsert-id))))

;; ---- Type validation ----

(defn validate-type
  "Validate that data matches declared value type when :validate-data? is set.
   Returns the value type."
  [store a v]
  (let [st-opts   (opts store)
        st-schema (schema store)
        vt        (idx/value-type (st-schema a))]
    (or (not (st-opts :validate-data?))
        (cd/custom-type? vt)
        (b/valid-data? v vt)
        (raise "Invalid data, expecting" vt " got " v {:input v}))
    vt))

(defn- resolve-attr-pred
  [pred resolve-udf]
  (let [callable (if (attr-pred-udf-ref? pred)
                   (if resolve-udf
                     (resolve-udf pred)
                     (raise "Attribute predicate UDF " pred
                              " requires a UDF resolver"
                              {:error     :schema/validation
                               :key       :db.attr/preds
                               :predicate pred}))
                   (let [resolved (requiring-resolve pred)]
                     (if (var? resolved) @resolved resolved)))]
    (when-not (ifn? callable)
      (raise "Attribute predicate " pred " does not resolve to a callable value"
               {:error     :schema/validation
                :key       :db.attr/preds
                :predicate pred
                :resolved  callable}))
    callable))

(defn validate-attr-preds
  "Validate a normalized attribute value against :db.attr/preds."
  ([e a v props]
   (validate-attr-preds e a v props nil))
  ([e a v props resolve-udf]
   (doseq [pred (normalize-attr-preds (:db.attr/preds props))]
     (let [pred-return ((resolve-attr-pred pred resolve-udf) v)]
       (when-not (true? pred-return)
         (raise "Entity " e " attribute " a " value " v
                  " failed pred " pred
                  {:error                :transact/attr-pred
                   :entity               e
                   :attribute            a
                   :value                v
                   :predicate            pred
                   :db.error/pred-return pred-return}))))))

;; ---- Transaction form validators ----

(defn validate-tempid-op
  "Validate that tempids are only used with :db/add."
  [tempid? op entity]
  (when (and tempid?
             (not (identical? op :db/add)))
    (raise "Can't use tempid in '" entity
           "'. Tempids are allowed in :db/add only"
             {:error :transact/syntax, :op entity})))

(defn validate-ensure-arity
  "Validate :db/ensure arity: expected predicate and at least one argument."
  [argc entity]
  (when (< (long argc) 3)
    (raise
      "Bad arity for :db/ensure, expected predicate and at least one argument: "
             entity
             {:error :transact/syntax
              :operation :db/ensure
              :tx-data entity})))

(defn validate-ensure-predicate
  "Validate that :db/ensure predicate is directly callable, a qualified
  symbol, or a UDF descriptor/id."
  [pred entity]
  (when-not (or (ifn? pred)
                (var? pred)
                (qualified-symbol? pred)
                (udf/descriptor? pred)
                (keyword? pred))
    (raise ":db/ensure predicate must be a function, var, qualified symbol, "
           "UDF descriptor, or registered UDF id: "
             pred
             {:error :transact/syntax
              :operation :db/ensure
              :predicate pred
              :tx-data entity})))

(defn validate-ensure-tempid
  "Validate that a :db/ensure tempid argument resolved."
  [arg entity]
  (raise ":db/ensure could not resolve tempid argument " arg
           {:error :transact/syntax
            :operation :db/ensure
            :tempid arg
            :tx-data entity}))

(defn validate-ensure-result
  "Validate that :db/ensure predicate returned truthy."
  [result pred args entity]
  (when-not result
    (raise ":db/ensure failed for predicate " pred " with args " args
             {:error     :transact/ensure
              :operation :db/ensure
              :predicate pred
              :args      args
              :result    result
              :tx-data   entity})))

(defn validate-cas-value
  "Validate CAS compare-and-swap: existing value must match expected old value.
   For multival attrs, checks if ov is among datom values.
   For single-val attrs, checks if the single datom value equals ov."
  [multival? e a ov nv datoms]
  (if multival?
    (when-not (some (fn [^Datom d] (d/value-equal? (.-v d) ov)) datoms)
      (raise ":db.fn/cas failed on datom [" e " " a " " (map :v datoms)
             "], expected " ov
               {:error :transact/cas, :old datoms, :expected ov, :new nv}))
    (let [v (:v (first datoms))]
      (when-not (d/value-equal? v ov)
        (raise ":db.fn/cas failed on datom [" e " " a " " v "], expected " ov
                 {:error :transact/cas, :old (first datoms), :expected ov,
                  :new nv})))))

(defn validate-patch-idoc-arity
  "Validate patchIdoc arity: expected 4 or 5 items."
  [argc entity op]
  (when-not (or (= argc 4) (= argc 5))
    (raise "Bad arity for :db.fn/patchIdoc, expected 4 or 5 items: "
             entity
             {:error :transact/syntax, :operation op, :tx-data entity})))

(defn validate-patch-idoc-type
  "Validate that the attribute has idoc value type."
  [value-type a]
  (when-not (identical? value-type :db.type/idoc)
    (raise "Attribute is not an idoc type: " a
             {:attribute a})))

(defn validate-patch-idoc-cardinality
  "Validate patchIdoc cardinality rules for old value."
  [many? old-v a]
  (when (and many?
             (nil? old-v))
    (raise "Idoc patch requires old value for cardinality many attribute: "
             a {:attribute a}))
  (when (and (not many?)
             (some? old-v))
    (raise
      "Idoc patch old value is only supported for cardinality many attribute: "
             a {:attribute a})))

(defn validate-patch-idoc-old-value
  "Validate that old value exists for cardinality-many idoc patch."
  [old-datom old-v a]
  (when-not old-datom
    (raise "Idoc patch old value not found: " old-v
             {:attribute a :value old-v})))

(defn validate-custom-tx-fn-value
  "Validate that a resolved entity has a fn? :db/fn attribute."
  [fun op entity]
  (when-not (fn? fun)
    (raise "Entity " op " expected to have :db/fn attribute with fn? value"
             {:error :transact/syntax, :operation :db.fn/call,
              :tx-data entity})))

(defn validate-installed-callable-entity
  "Validate stored function attributes on an entity map."
  [entity]
  (when (and (contains? entity :db/fn)
             (contains? entity :db/udf))
    (raise "Entity cannot have both :db/fn and :db/udf at " entity
             {:error :transact/syntax, :tx-data entity}))
  (when (contains? entity :db/udf)
    (let [descriptor (udf/descriptor (:db/udf entity))]
      (when-let [ident (:db/ident entity)]
        (when-not (= ident (:udf/id descriptor))
          (raise "Installed :db/udf id must match :db/ident at " entity
                   {:error      :transact/syntax
                    :tx-data    entity
                    :db/ident   ident
                    :descriptor descriptor})))
      descriptor)))

(defn validate-installed-udf-ident
  "Validate that an installed descriptor matches the entity ident when known."
  [ident descriptor at]
  (when (and ident
             (not= ident (:udf/id descriptor)))
    (raise "Installed :db/udf id must match :db/ident at " at
             {:error      :transact/syntax
              :db/ident   ident
              :descriptor descriptor
              :context    at})))

(defn validate-custom-tx-fn-entity
  "Validate that an entity exists for a custom transaction function."
  [ident op entity]
  (when-not ident
    (raise "Can\u2019t find entity for transaction fn " op
             {:error :transact/syntax, :operation :db.fn/call,
              :tx-data entity})))

(defn validate-tuple-direct-write
  "Validate that tuple attrs cannot be modified directly."
  [match? entity]
  (when-not match?
    (raise "Can\u2019t modify tuple attrs directly: " entity
             {:error :transact/syntax, :tx-data entity})))

(defn validate-tx-op
  "Validate that the operation is a known transaction operation."
  [op entity]
  (raise "Unknown operation at "
         entity ", expected :db/add, :db/retract, :db/ensure, :db.fn/call, :"
                "db.fn/retractAttribute, :db.fn/retractEntity or an ident "
                "corresponding to an installed transaction function (e.g. "
                "{:db/ident <keyword> :db/fn <Ifn>} or {:db/ident <keyword> "
                ":db/udf <descriptor>}, usage of :db/ident requires "
                "{:db/unique :db.unique/identity} in schema)"
           {:error :transact/syntax, :operation op, :tx-data entity}))

(defn validate-tx-entity-type
  "Validate that the entity is a valid type (map, vector, or datom)."
  [entity]
  (raise "Bad entity type at " entity ", expected map, vector, or datom"
           {:error :transact/syntax, :tx-data entity}))

;; ---- Entity-id / lookup-ref validators ----

(defn validate-lookup-ref-shape
  "Validate that a lookup ref contains exactly 2 elements."
  [eid]
  (when (not= (count eid) 2)
    (raise "Lookup ref should contain 2 elements: " eid
             {:error :lookup-ref/syntax, :entity-id eid})))

(defn validate-lookup-ref-unique
  "Validate that a lookup ref attribute is marked as :db/unique."
  [unique? eid]
  (when-not unique?
    (raise "Lookup ref attribute should be marked as :db/unique: " eid
             {:error :lookup-ref/unique, :entity-id eid})))

(defn validate-entity-id-syntax
  "Validate entity id syntax: must be a number or lookup ref."
  [eid]
  (raise "Expected number or lookup ref for entity id, got " eid
           {:error :entity-id/syntax, :entity-id eid}))

(defn validate-map-entity-id-syntax
  "Validate :db/id in a map entity: must be a number, string, or lookup ref."
  [eid]
  (raise "Expected number, string or lookup ref for :db/id, got " eid
           {:error :entity-id/syntax, :entity-id eid}))

(defn validate-entity-id-exists
  "Validate that an entity id resolves to an existing entity."
  [result eid]
  (when-not result
    (raise "Nothing found for entity id " eid
             {:error     :entity-id/missing
              :entity-id eid})))

(defn validate-reverse-ref-attr
  "Validate that a reverse-ref attribute is a keyword."
  [attr]
  (when-not (keyword? attr)
    (raise "Bad entity attribute: " attr ", expected keyword"
             {:error :transact/syntax, :attribute attr})))

(defn validate-reverse-ref-type
  "Validate that a reverse attribute has :db/valueType :db.type/ref in schema."
  [ref? a eid vs]
  (when-not ref?
    (raise "Bad attribute "
           a ": reverse attribute name requires {:db/valueType "
             ":db.type/ref} in schema"
             {:error   :transact/syntax, :attribute a,
              :context {:db/id eid, a vs}})))

;; ---- Finalize-phase consistency validators ----

(defn validate-value-tempids
  "Validate that all tempids used as ref values were also used as entity ids.
   unused is a collection of tempid values that were never added as entities."
  [unused]
  (when (seq unused)
    (raise "Tempids used only as value in transaction: " (sort unused)
             {:error :transact/syntax, :tempids unused})))

(defn validate-upsert-retry-conflict
  "Validate that a tempid does not conflict during upsert retry.
   Raised when a tempid resolves to two different eids across retries."
  [eid tempid upserted-eid]
  (when eid
    (raise "Conflicting upsert: " tempid " resolves"
             " both to " upserted-eid " and " eid
             {:error :transact/upsert})))

(defn validate-upsert-conflict
  "Validate that an upserted eid does not conflict with an existing resolution.
   Raised when no unprocessed tempid is available to retry."
  [tempid e upserted-eid entity]
  (when-not tempid
    (raise "Conflicting upsert: " e " resolves to " upserted-eid
             " via " entity {:error :transact/upsert})))

(defn validate-tx-data-shape
  "Validate that tx-data is nil or a sequential collection."
  [tx-data]
  (when-not (or (nil? tx-data)
                (sequential? tx-data))
    (raise "Bad transaction data " tx-data ", expected sequential collection"
             {:error :transact/syntax, :tx-data tx-data})))

(defn validate-attr-deletable
  "Validate that an attribute can be deleted (no datoms exist for it)."
  [populated?]
  (when populated?
    (raise "Cannot delete attribute with datoms" {})))

(defn validate-datom
  "Validate that a bulk-load input element is a Datom."
  [datom]
  (when-not (d/datom? datom)
    (raise "init-db expects list of Datoms, got " (type datom)
             {:error :init-db})))
