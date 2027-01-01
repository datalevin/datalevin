(ns ^:no-doc datalevin.embedded
  "Internal Nippy protocol for the embedded native image."
  (:require
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.embedded-resources :as res]
   [datalevin.native-value :as nv]
   [datalevin.query.resolve :as resolve]
   [datalevin.storage.metadata :as metadata]
   [datalevin.util :as u])
  (:import
   [java.util.concurrent LinkedBlockingQueue])
  (:gen-class
   :name datalevin.Embedded
   :main false
   :methods [^{:static true} [call [bytes] bytes]
             ^{:static true} [install [java.util.function.BiFunction] void]]))

(defn -install [callback] (reset! res/host callback))

(defonce ^:private connections (atom {}))
(defonce ^:private next-id (atom 0))

(defn- open! [op dir schema opts datoms]
  (when (or (not (string? dir)) (empty? dir) (u/dtlv-uri? dir))
    (throw (ex-info "Expected a local database directory"
                    {:error :embedded/invalid-directory})))
  (let [id   (swap! next-id inc)
        host (get-in opts [:runtime-opts :udf-registry])
        opts (res/runtime-options opts)
        conn (case op
               :open-kv {:kv (d/open-kv dir opts)}
               :init    {:db (d/conn-from-datoms datoms dir schema opts)}
               :open    {:db (d/create-conn dir schema opts)})]
    (swap! connections assoc id
           (assoc conn :indexes (atom {}) :host host
                  :registry (get-in opts [:runtime-opts :udf-registry])))
    id))

(defn- transact! [conn txs]
  (let [report (d/transact! conn txs)
        {:keys [store max-eid max-tx]} (:db-after report)]
    (cond-> {:tx-data (:tx-data report)
             :tempids (dissoc (:tempids report) :max-eid)
             :db-info (metadata/store-counters store max-eid max-tx)}
      (:new-attributes report)
      (assoc :new-attributes (:new-attributes report)))))

(defn- kv-call [kv op args]
  (case op
    :register-type      (apply d/register-type kv args)
    :open-dbi           (do (apply d/open-dbi kv args) nil)
    :list-dbis          (vec (d/list-dbis kv))
    :entries            (apply d/entries kv args)
    :clear-dbi          (do (apply d/clear-dbi kv args) nil)
    :drop-dbi           (do (apply d/drop-dbi kv args) nil)
    :transact-kv        (apply d/transact-kv kv args)
    :get-value          (apply d/get-value kv args)
    :get-rank           (apply d/get-rank kv args)
    :get-by-rank        (apply d/get-by-rank kv args)
    :get-first          (apply d/get-first kv args)
    :get-first-n        (apply d/get-first-n kv args)
    :get-range          (apply d/get-range kv args)
    :key-range          (apply d/key-range kv args)
    :key-range-count    (apply d/key-range-count kv args)
    :range-count        (apply d/range-count kv args)
    :stat               (apply d/stat kv args)
    :copy               (do (apply d/copy kv args) nil)
    :sync               (do (apply d/sync kv args) nil)
    :get-env-flags      (d/get-env-flags kv)
    :set-env-flags      (do (apply d/set-env-flags kv args) nil)
    :txlog-watermarks   (d/txlog-watermarks kv)
    :open-tx-log        (vec (apply d/open-tx-log kv args))
    :create-snapshot    (d/create-snapshot! kv)
    :list-snapshots     (vec (d/list-snapshots kv))
    :gc-txlog-segments  (apply d/gc-txlog-segments! kv args)
    :sample-kv          (apply d/sample-kv kv args)
    :get-list           (apply d/get-list kv args)
    :in-list?           (apply d/in-list? kv args)
    :list-count         (apply d/list-count kv args)
    :list-range         (apply d/list-range kv args)
    :list-range-first   (apply d/list-range-first kv args)
    :list-range-first-n (apply d/list-range-first-n kv args)
    :list-range-count   (apply d/list-range-count kv args)
    :put-list-items     (apply d/put-list-items kv args)
    :del-list-items     (apply d/del-list-items kv args)
    (throw (ex-info (str "Unknown KV operation " op)
                    {:error :embedded/unsupported}))))

(defn- db-call [conn op args]
  (let [db @conn]
    (case op
      :register-type     (apply d/register-type conn args)
      :clear             (do (d/clear conn) nil)
      :index-attr        (apply d/index-attr conn args)
      :update-schema     (apply d/update-schema conn args)
      :cardinality       (apply d/cardinality db args)
      :analyze           (apply d/analyze db args)
      :datalog-index-cache-limit (apply d/datalog-index-cache-limit db args)
      :entid             (apply d/entid db args)
      :count-datoms      (apply d/count-datoms db args)
      :datoms            (vec (apply d/datoms db args))
      :seek-datoms       (vec (apply d/seek-datoms db args))
      :rseek-datoms      (vec (apply d/rseek-datoms db args))
      :search-datoms     (vec (apply d/search-datoms db args))
      :index-range       (vec (apply d/index-range db args))
      :fulltext-datoms   (vec (apply d/fulltext-datoms db args))
      :pull-many         (apply d/pull-many db args)
      (throw (ex-info (str "Unknown database operation " op)
                      {:error :embedded/unsupported})))))

(defn- lookup [id]
  (or (get @connections id) (res/callback-view id)))

(defn- source-inputs [[inputs sources]]
  ;; Only the facade supplies source positions. Ordinary query data can
  ;; never be interpreted as a handle.
  (reduce-kv (fn [bound index id]
               (if-let [conn (:db (lookup id))]
                 (assoc bound index @conn)
                 (throw (ex-info "Unavailable database source"
                                 {:error :embedded/closed}))))
             inputs sources))

(defn- execute [{:keys [db kv simulated? indexes registry host]} op a b extra]
  (when (and simulated?
             (not (or (#{:pull :query :explain :sources :schema :db-info} op)
                      (and (= op :db)
                           (not (#{:clear :index-attr :update-schema
                                   :register-type} a))))))
    (throw (ex-info "Simulated views are read only"
                    {:error :embedded/unsupported})))
  (case op
    :simulate     (let [report (d/tx-data->simulated-report @db a)
                        id     (swap! next-id inc)
                        view   {:db (atom (:db-after report))
                                :simulated? true :host host}]
                    (swap! connections assoc id view)
                    [id (select-keys report [:tx-data :tempids])])
    :db           (db-call db a b)
    :kv           (let [store (or kv (d/datalog-kv db))]
                    (if (= a :index)
                      (res/index-call store indexes registry b)
                      (kv-call store a b)))
    :db-info      (let [{:keys [store max-eid max-tx]} @db]
                    (assoc (metadata/store-counters store max-eid max-tx)
                           :opts (d/opts db)))
    :schema       (d/schema db)
    :fill-db      (do (d/reset-conn! db (d/fill-db @db a)) nil)
    :transact     (transact! db a)
    :transact-ack (d/transact-ack! db a)
    :explain      (binding [resolve/*resolver-mode* :server-safe]
                    (apply d/explain extra a @db b))
    :sources      (binding [resolve/*resolver-mode* :server-safe]
                    (let [inputs (source-inputs b)]
                      (if extra
                        (apply d/explain extra a @db inputs)
                        (apply d/q a @db inputs))))
    :query        (binding [resolve/*resolver-mode* :server-safe]
                    (apply d/q a @db b))
    :pull         (d/pull @db a b)
    (throw (ex-info (str "Unknown embedded operation " op)
                    {:error :embedded/unsupported}))))

(defn- answer [result]
  (let [value @result]
    (if (instance? Throwable value) (throw value) value)))

(defn- transaction-loop [^LinkedBlockingQueue queue ready tx]
  (deliver ready true)
  (loop []
    (let [[op a b extra reply] (.take queue)]
      (if (= op :finish)
        (when-not a
          (if-let [kv (:kv tx)]
            (d/abort-transact-kv kv)
            (d/abort-transact (:db tx))))
        (do
          (deliver reply
                   (try
                     (execute tx op a b extra)
                     (catch Throwable t t)))
          (recur))))))

(defn- begin! [{:keys [kv db host]} kv?]
  ;; Native callers can change threads between requests. Run the entire
  ;; transaction, including commit or rollback, on its opening thread.
  (let [queue  (LinkedBlockingQueue.)
        ready  (promise)
        done   (promise)
        run    (fn []
                 (try
                   (if kv?
                     (d/with-transaction-kv [tx (or kv (d/datalog-kv db))]
                       (transaction-loop queue ready {:kv tx}))
                     (d/with-transaction [tx db]
                       (transaction-loop queue ready {:db tx})))
                   (deliver done true)
                   (catch Throwable t
                     (deliver ready t)
                     (deliver done t))))
        thread (Thread. ^Runnable run "datalevin-embedded-transaction")
        id     (swap! next-id inc)]
    (.setDaemon thread true)
    (.start thread)
    (answer ready)
    (swap! connections assoc id {:queue queue :done done :host host})
    id))

(defn- transaction-call [{:keys [^LinkedBlockingQueue queue done]}
                         op a b extra]
  (locking queue
    (when (realized? done)
      (throw (ex-info "Transaction is closed" {:error :embedded/closed})))
    (when (or (#{:begin :begin-kv :simulate :fill-db} op)
              (and (= op :db)
                   (= a :clear)))
      (throw (ex-info "Invalid operation in a transaction"
                      {:error :embedded/unsupported})))
    (let [reply (promise)]
      (.put queue [op a b extra reply])
      (answer (if (= op :finish) done reply)))))

(defn- dispatch [[op target a b extra]]
  (case op
    :version c/version
    :service-open (res/open-service target a)
    :service (res/service-call target a b)
    (:open :init :open-kv) (open! op target a b extra)
    ;; The facade pins the parent until all in-flight calls have returned.
    (let [{:keys [db kv simulated? queue done] :as handle}
          (or (lookup target)
              (throw (ex-info "Closed database handle"
                              {:error :embedded/closed})))]
      (cond
        (= op :close)
        (do
          (swap! connections dissoc target)
          (cond
            queue (when-not (realized? done)
                    (transaction-call handle :finish false nil nil))
            (not simulated?)
            (try
              (res/close-indexes (:indexes handle))
              (finally (if kv (d/close-kv kv) (d/close db)))))
          nil)

        queue (transaction-call handle op a b extra)

        (and (not simulated?)
             (#{:begin :begin-kv} op))
        (begin! handle (= op :begin-kv))

        :else (execute handle op a b extra)))))

(defn- error-kind [cause]
  (let [{:keys [error var operation]} (ex-data cause)]
    (cond
      (and (= error :query/where)
           (symbol? var)
           (not (.startsWith (name var) "?")))
      :embedded/no-eval

      (and (= error :transact/syntax)
           (= operation :db.fn/call))
      :embedded/no-eval

      (keyword? error) error)))

(defn- request-host [[op target _ opts]]
  ;; Service IDs and connection IDs occupy separate number spaces.
  (case op
    (:open :init :open-kv)
    (res/registry-id (get-in opts [:runtime-opts :udf-registry]))
    :service (res/registry-id target)
    (:version :service-open) nil
    (:host (lookup target))))

(defn- read-request [^bytes bytes]
  ;; Decode native inputs only with the target store's registry. Normal
  ;; requests need a single pass. Use distinct placeholders for map keys.
  (let [found? (volatile! false)
        reader (fn [_ _] (vreset! found? true) (Object.))
        form   (binding [nv/*wire-native-value* true
                         nv/*wire-reader* reader]
                 (bits/deserialize bytes))]
    (if @found?
      (if-let [host (request-host form)]
        (res/deserialize host bytes)
        (throw (ex-info "Missing native type binding" {:error :udf/not-found})))
      form)))

(defn -call
  "Return a tagged result. Keep exception objects inside the isolate."
  ^bytes [^bytes request]
  (try
    (res/serialize [:ok (dispatch (read-request request))])
    (catch Throwable t
      (let [causes (u/cause-chain t)
            kind   (some error-kind causes)
            msg    (or (some ex-message causes) (str t))]
        (bits/serialize [:error (or kind :embedded/error) msg])))))
