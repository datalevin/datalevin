;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.ha.replication.source
  "Select WAL sources consistent with the current lease and handle log gaps."
  (:require
   [clojure.string :as s]
   [datalevin.ha.replication.replay :as replay]
   [datalevin.ha.util :refer [long-max2 long-min2 ordered-ha-members]]
   [datalevin.util :refer [raise]]))

(defn ha-follower-gap-error?
  [e]
  (let [data (ex-data e)]
    (or (= :txlog/not-enabled (:type data))
        (contains? #{:ha/txlog-gap
                     :ha/txlog-source-behind
                     :ha/txlog-source-authority-mismatch
                     :ha/txlog-non-contiguous
                     :ha/txlog-record-invalid-term
                     :ha/txlog-divergent-local-record
                     :ha/txlog-gap-unresolved}
                   (:error data)))))

(defn- collect-ha-gap-actual-lsns
  [x]
  (cond
    (map? x)
    (let [actual-lsn (:actual-lsn x)]
      (into (if (integer? actual-lsn)
              [(long actual-lsn)]
              [])
            (mapcat collect-ha-gap-actual-lsns)
            (vals x)))

    (sequential? x)
    (into [] (mapcat collect-ha-gap-actual-lsns) x)

    :else
    []))

(defn ha-gap-bootstrap-next-lsn
  [fallback-next-lsn gap-data]
  (let [fallback-next-lsn (long fallback-next-lsn)
        retained-start-lsn
        (when-let [actuals (seq (filter
                                  #(> (long %) fallback-next-lsn)
                                  (collect-ha-gap-actual-lsns gap-data)))]
          (apply min actuals))]
    (long-max2 fallback-next-lsn
               (long (or retained-start-lsn 0)))))

(defn ha-leader-endpoint
  [m lease]
  (or (:leader-endpoint lease)
      (some->> (:ha-members m)
               (filter #(= (:leader-node-id lease) (:node-id %)))
               first
               :endpoint)))

(defn- ha-default-follower-source-endpoints
  [m lease]
  (let [local-endpoint  (:ha-local-endpoint m)
        leader-endpoint (ha-leader-endpoint m lease)
        ordered-members (ordered-ha-members m)
        fallback-endpoints
        (into []
              (comp
               (map :endpoint)
               (remove nil?)
               (remove s/blank?)
               (remove #(= % local-endpoint))
               (remove #(= % leader-endpoint)))
              ordered-members)]
    (->> (cond-> []
           (and (string? leader-endpoint)
                (not (s/blank? leader-endpoint))
                (not= leader-endpoint local-endpoint))
           (conj leader-endpoint)
           :always
           (into fallback-endpoints))
         distinct
         vec)))

(defn- reuse-ha-follower-source-order?
  [m]
  (and (true? (:ha-follower-source-order-dynamic? m))
       (vector? (:ha-follower-source-order m))
       (= (:ha-follower-source-order-authority-version m)
          (:ha-authority-version m))))

(defn ha-follower-source-endpoints
  [m lease]
  (let [default-sources (ha-default-follower-source-endpoints m lease)]
    (if-not (reuse-ha-follower-source-order? m)
      default-sources
      (let [leader-endpoint (ha-leader-endpoint m lease)
            valid-endpoints (set default-sources)
            cached-tail
            (->> (:ha-follower-source-order m)
                 (filter valid-endpoints)
                 (remove #(= % leader-endpoint))
                 distinct
                 vec)
            merged
            (->> (concat
                  (when (and (string? leader-endpoint)
                             (not (s/blank? leader-endpoint))
                             (valid-endpoints leader-endpoint))
                    [leader-endpoint])
                  cached-tail
                  (remove (set cached-tail) default-sources))
                 (filter valid-endpoints)
                 distinct
                 vec)]
        (if (seq merged)
          merged
          default-sources)))))

(defn- ha-source-watermark-lsn
  [leader-endpoint source-endpoint watermark]
  (when (:reachable? watermark)
    (let [last-lsn  (some-> (:last-applied-lsn watermark) long)
          txlog-lsn (some-> (or (:txlog-last-applied-lsn watermark)
                                (:last-applied-lsn watermark))
                            long)]
      (if (= source-endpoint leader-endpoint)
        (or last-lsn txlog-lsn)
        txlog-lsn))))

(defn- ha-source-authority-check
  [lease source-endpoint watermark]
  (let [leader-endpoint (:leader-endpoint lease)
        leader-node-id  (:leader-node-id lease)
        lease-term      (:term lease)]
    (cond
      (= source-endpoint leader-endpoint)
      {:ok? true}

      (not (:reachable? watermark))
      {:ok? false
       :reason :source-watermark-unreachable
       :watermark watermark}

      (not (:ha-runtime? watermark))
      {:ok? false
       :reason :source-not-ha-runtime
       :watermark watermark}

      (not (integer? leader-node-id))
      {:ok? false
       :reason :lease-missing-leader-node-id
       :leader-node-id leader-node-id}

      (not (integer? lease-term))
      {:ok? false
       :reason :lease-missing-term
       :lease-term lease-term}

      (not (integer? (:ha-authority-owner-node-id watermark)))
      {:ok? false
       :reason :source-missing-authority-owner-node-id
       :watermark watermark}

      (not (integer? (:ha-authority-term watermark)))
      {:ok? false
       :reason :source-missing-authority-term
       :watermark watermark}

      (not= (long leader-node-id)
            (long (:ha-authority-owner-node-id watermark)))
      {:ok? false
       :reason :source-authority-owner-mismatch
       :leader-node-id (long leader-node-id)
       :source-authority-owner-node-id
       (long (:ha-authority-owner-node-id watermark))
       :watermark watermark}

      (not= (long lease-term)
            (long (:ha-authority-term watermark)))
      {:ok? false
       :reason :source-authority-term-mismatch
       :lease-term (long lease-term)
       :source-authority-term (long (:ha-authority-term watermark))
       :watermark watermark}

      :else
      {:ok? true
       :watermark watermark})))

(defn- assert-ha-source-authority!
  [lease source-endpoint watermark]
  (let [check (ha-source-authority-check lease source-endpoint watermark)]
    (when-not (:ok? check)
      (raise
        "Follower txlog replay source is not aligned with current authority"
        {:error           :ha/txlog-source-authority-mismatch
         :source-endpoint source-endpoint
         :leader-endpoint (:leader-endpoint lease)
         :leader-node-id  (:leader-node-id lease)
         :lease-term      (:term lease)
         :source-check    (dissoc check :ok?)
         :watermark       watermark}))))

(defn- ha-leader-safe-lsn
  [lease leader-watermark]
  (let [authority-lsn (long (or (:leader-last-applied-lsn lease) 0))]
    (long-max2 authority-lsn
               (if (:reachable? leader-watermark)
                 (long (or (:last-applied-lsn leader-watermark) 0))
                 0))))

(defn- ha-gap-fallback-follower-probe
  [fetch-watermark db-name m lease leader-endpoint leader-safe-lsn required-lsn
   {:keys [endpoint node-id]}]
  (try
    (let [watermark       (fetch-watermark
                            db-name m endpoint)
          authority-check (ha-source-authority-check
                            lease endpoint watermark)
          raw-last-lsn    (ha-source-watermark-lsn
                            leader-endpoint
                            endpoint
                            watermark)
          last-lsn        (when (some? raw-last-lsn)
                            (long-min2 raw-last-lsn
                                       leader-safe-lsn))
          eligible?       (and (:ok? authority-check)
                               (some? last-lsn)
                               (not (neg? (Long/compare
                                            (long last-lsn)
                                            (long required-lsn)))))]
      {:endpoint             endpoint
       :node-id              node-id
       :watermark            watermark
       :authority-ok?        (:ok? authority-check)
       :authority-check      authority-check
       :last-applied-lsn     last-lsn
       :raw-last-applied-lsn raw-last-lsn
       :leader-safe-lsn      leader-safe-lsn
       :eligible?            eligible?})
    (catch Throwable e
      {:endpoint             endpoint
       :node-id              node-id
       :watermark            nil
       :authority-ok?        false
       :authority-check      {:ok?     false
                              :reason  :probe-exception
                              :message (ex-message e)
                              :data    (ex-data e)}
       :last-applied-lsn     nil
       :raw-last-applied-lsn nil
       :leader-safe-lsn      leader-safe-lsn
       :eligible?            false})))

(defn- ha-gap-fallback-follower-timeout
  [leader-safe-lsn {:keys [endpoint node-id]}]
  {:endpoint             endpoint
   :node-id              node-id
   :watermark            nil
   :authority-ok?        false
   :authority-check      {:ok?    false
                          :reason :probe-timeout}
   :last-applied-lsn     nil
   :raw-last-applied-lsn nil
   :leader-safe-lsn      leader-safe-lsn
   :eligible?            false})

(defn ha-gap-fallback-source-selection
  [parallel-mapv fetch-watermark db-name m lease next-lsn leader-watermark]
  (let [required-lsn    (long (max 0 (dec (long next-lsn))))
        leader-safe-lsn (ha-leader-safe-lsn lease leader-watermark)
        local-endpoint  (:ha-local-endpoint m)
        leader-endpoint (ha-leader-endpoint m lease)
        follower-members
        (->> (ordered-ha-members m)
             (filter (fn [{:keys [endpoint]}]
                       (and (string? endpoint)
                            (not (s/blank? endpoint))
                            (not= endpoint local-endpoint)
                            (not= endpoint leader-endpoint))))
             vec)
        followers
        (parallel-mapv
          m
          (fn [member]
            (ha-gap-fallback-follower-probe
              fetch-watermark db-name m lease leader-endpoint
              leader-safe-lsn required-lsn member))
          follower-members
          (fn [member]
            (ha-gap-fallback-follower-timeout leader-safe-lsn member)))
        eligible-followers
        (sort-by (juxt (comp - :last-applied-lsn) :node-id)
                 (filter :eligible? followers))
        unknown-followers
        (sort-by :node-id
                 (filter :authority-ok? (remove :eligible? followers)))
        source-endpoints
        (->> (concat (when (and (string? leader-endpoint)
                                (not (s/blank? leader-endpoint))
                                (not= leader-endpoint local-endpoint))
                       [leader-endpoint])
                     (map :endpoint eligible-followers)
                     (map :endpoint unknown-followers))
             distinct
             vec)
        source-watermarks
        (->> followers
             (filter :authority-ok?)
             (keep (fn [{:keys [endpoint watermark]}]
                     (when (some? watermark)
                       [endpoint watermark])))
             (into {}))]
    {:source-endpoints  source-endpoints
     :source-watermarks source-watermarks}))

(defn ha-source-advertised-last-applied-lsn
  [fetch-watermark db-name m lease source-endpoint leader-watermark
   source-watermark]
  (let [leader-endpoint (ha-leader-endpoint m lease)
        authority-lsn   (long (or (:leader-last-applied-lsn lease) 0))
        leader-safe-lsn (ha-leader-safe-lsn lease leader-watermark)
        watermark       (or source-watermark
                            (if (= source-endpoint leader-endpoint)
                              leader-watermark
                              (fetch-watermark
                                db-name m source-endpoint)))]
    (if (= source-endpoint leader-endpoint)
      (let [remote-lsn (ha-source-watermark-lsn
                         leader-endpoint
                         source-endpoint
                         watermark)]
        {:known?                     (or (some? remote-lsn)
                                         (pos? authority-lsn))
         ;; Use the source's fresh watermark when we have it. The cached lease
         ;; observation can be ahead of what the leader currently serves during
         ;; follower catch-up, and treating that stale authority LSN as
         ;; authoritative turns speculative cursor overshoot into a false gap.
         :last-applied-lsn           (when (or (some? remote-lsn)
                                               (pos? authority-lsn))
                                       (long (or remote-lsn authority-lsn)))
         :authority-last-applied-lsn authority-lsn
         :watermark                  watermark})
      (let [raw-last-lsn (ha-source-watermark-lsn
                           leader-endpoint
                           source-endpoint
                           watermark)
            last-lsn     (when (some? raw-last-lsn)
                           (long-min2 raw-last-lsn leader-safe-lsn))]
        {:known?               (some? last-lsn)
         :last-applied-lsn     last-lsn
         :raw-last-applied-lsn raw-last-lsn
         :leader-safe-lsn      leader-safe-lsn
         :watermark            watermark}))))

(defn bootstrap-floor-covers-source-behind?
  [m source-endpoint next-lsn source-last-applied-lsn]
  (let [local-last-applied-lsn
        (long (max 0
                   (long (or (:ha-local-last-applied-lsn m)
                             0))))
        bootstrap-floor-lsn
        (long (max 0
                   (long (or (:ha-follower-bootstrap-snapshot-last-applied-lsn
                              m)
                             0))))]
    (and (pos? bootstrap-floor-lsn)
         (= source-endpoint
            (:ha-follower-bootstrap-source-endpoint m))
         (= local-last-applied-lsn bootstrap-floor-lsn)
         (= (long next-lsn)
            (unchecked-inc local-last-applied-lsn))
         (< (long source-last-applied-lsn)
            local-last-applied-lsn))))

(defn fetch-ha-follower-records-with-gap-fallback
  [{:keys [parallel-mapv fetch-watermark fetch-leader-watermark
           fetch-txlog-batch]}
   db-name m lease next-lsn upto-lsn]
  (let [sources              (ha-follower-source-endpoints m lease)
        leader-endpoint      (ha-leader-endpoint m lease)
        cached-source-order? (reuse-ha-follower-source-order? m)
        leader-watermark*    (delay (fetch-leader-watermark
                                      db-name m lease))]
    (loop [remaining         sources
           source-order      sources
           reordered?        cached-source-order?
           source-watermarks {}
           gap-errors        []]
      (if-let [source-endpoint (first remaining)]
        (let [attempt
              (try
                (let [leader-source?
                      (= source-endpoint leader-endpoint)
                      source-watermark
                      (when-not leader-source?
                        (or (get source-watermarks
                                 source-endpoint)
                            (fetch-watermark
                              db-name m source-endpoint)))

                      _ (when source-watermark
                          (assert-ha-source-authority!
                            lease source-endpoint source-watermark))

                      records
                      (vec (or (fetch-txlog-batch
                                 db-name m source-endpoint next-lsn upto-lsn)
                               []))]
                  (if (seq records)
                    (let [last-record-term
                          (do
                            (replay/assert-contiguous-lsn! next-lsn records)
                            (replay/assert-ha-follower-record-terms!
                              lease source-endpoint records
                              (:ha-follower-last-applied-term m)))]
                      {:ok?   true
                       :value {:source-endpoint                source-endpoint
                               :records                        records
                               :last-record-term               last-record-term
                               :source-order                   source-order
                               :source-order-dynamic?          reordered?
                               :source-last-applied-lsn-known? false
                               :source-last-applied-lsn        nil}})
                    (let [{:keys [known? last-applied-lsn]}
                          (ha-source-advertised-last-applied-lsn
                            fetch-watermark db-name m lease source-endpoint
                            @leader-watermark* source-watermark)
                          source-last-applied-lsn
                          (long (or last-applied-lsn 0))
                          local-last-applied-lsn
                          (long (max 0
                                     (long (or (:ha-local-last-applied-lsn m)
                                               0))))
                          speculative-cursor?
                          (> (long next-lsn)
                             (unchecked-inc local-last-applied-lsn))]
                      (cond
                        (and known?
                             (< source-last-applied-lsn
                                (long (max 0
                                           (dec (long next-lsn))))))
                        (if (or (bootstrap-floor-covers-source-behind?
                                  m
                                  source-endpoint
                                  next-lsn
                                  source-last-applied-lsn)
                                (and speculative-cursor?
                                     (>= source-last-applied-lsn
                                         local-last-applied-lsn)))
                          ;; Either the advisory replay cursor overshot a
                          ;; source that is caught up to the local floor, or a
                          ;; just-installed bootstrap snapshot already proves
                          ;; the local floor while the source watermark is
                          ;; stale. Return an empty success so the caller
                          ;; clamps to the materialized local floor instead of
                          ;; re-entering snapshot bootstrap.
                          {:ok? true
                           :value
                           {:source-endpoint                source-endpoint
                            :records                        records
                            :source-order                   source-order
                            :source-order-dynamic?          reordered?
                            :source-last-applied-lsn-known? true
                            :source-last-applied-lsn
                            source-last-applied-lsn}}
                          {:ok? false
                           :gap-error
                           {:source-endpoint source-endpoint
                            :message
                            (clojure.core/str
                              "Follower txlog replay source is behind local "
                              "cursor")
                            :data
                            {:error        :ha/txlog-source-behind
                             :expected-lsn (long next-lsn)
                             :actual-lsn   nil
                             :source-last-applied-lsn
                             source-last-applied-lsn}}})

                        (and known?
                             (>= source-last-applied-lsn
                                 (long next-lsn)))
                        {:ok? false
                         :gap-error
                         {:source-endpoint source-endpoint
                          :message
                          "Follower txlog replay detected empty source gap"
                          :data
                          {:error        :ha/txlog-gap
                           :expected-lsn (long next-lsn)
                           :actual-lsn   nil
                           :source-last-applied-lsn
                           source-last-applied-lsn}}}

                        reordered?
                        {:ok?   false
                         :skip? true}

                        :else
                        {:ok? true
                         :value
                         {:source-endpoint                source-endpoint
                          :records                        records
                          :source-order                   source-order
                          :source-order-dynamic?          reordered?
                          :source-last-applied-lsn-known? known?
                          :source-last-applied-lsn
                          (when known?
                            (long (or last-applied-lsn 0)))}}))))
                (catch Exception e
                  (if (ha-follower-gap-error? e)
                    {:ok? false
                     :gap-error
                     {:source-endpoint source-endpoint
                      :message         (ex-message e)
                      :data            (ex-data e)}}
                    (if reordered?
                      {:ok? false
                       :gap-error
                       {:source-endpoint source-endpoint
                        :message         (ex-message e)
                        :data
                        (assoc (or (ex-data e) {})
                               :error (or (:error (ex-data e))
                                          :ha/txlog-source-unavailable))}}
                      (throw e)))))]
          (cond
            (:ok? attempt)
            (:value attempt)

            (:skip? attempt)
            (recur (rest remaining)
                   source-order
                   reordered?
                   source-watermarks
                   gap-errors)

            :else
            (let [{fallback-sources             :source-endpoints
                   prefetched-source-watermarks :source-watermarks}
                  (when-not reordered?
                    (ha-gap-fallback-source-selection
                      parallel-mapv fetch-watermark db-name m lease next-lsn
                      @leader-watermark*))
                  remaining'    (if reordered?
                                  (rest remaining)
                                  (->> fallback-sources
                                       (remove #{source-endpoint})
                                       vec))
                  source-order' (if reordered?
                                  source-order
                                  (vec (cons source-endpoint remaining')))]
              (recur remaining'
                     source-order'
                     true
                     (if reordered?
                       source-watermarks
                       (merge source-watermarks
                              prefetched-source-watermarks))
                     (conj gap-errors (:gap-error attempt))))))
        (raise
          "Follower txlog replay gap unresolved across deterministic sources"
          {:error                 :ha/txlog-gap-unresolved
           :expected-lsn          next-lsn
           :upto-lsn              upto-lsn
           :source-order          source-order
           :source-order-dynamic? reordered?
           :gap-errors            gap-errors})))))
