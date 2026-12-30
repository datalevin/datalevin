(ns ^:no-doc datalevin.embedded
  "Internal Nippy protocol for the embedded native image."
  (:require
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.query.resolve :as resolve]
   [datalevin.storage.metadata :as metadata]
   [datalevin.util :as u])
  (:gen-class
   :name datalevin.Embedded
   :main false
   :methods [^{:static true} [call [bytes] bytes]]))

(defonce ^:private connections (atom {}))
(defonce ^:private next-id (atom 0))

(defn- open! [dir schema opts]
  (when (or (not (string? dir)) (empty? dir) (u/dtlv-uri? dir))
    (throw (ex-info "Expected a local database directory"
                    {:error :embedded/invalid-directory})))
  (let [id   (swap! next-id inc)
        conn (d/create-conn dir schema opts)]
    (swap! connections assoc id conn)
    id))

(defn- transact! [conn txs]
  (let [report (d/transact! conn txs)
        {:keys [store max-eid max-tx]} (:db-after report)]
    (cond-> {:tx-data (:tx-data report)
             :tempids (dissoc (:tempids report) :max-eid)
             :db-info (metadata/store-counters store max-eid max-tx)}
      (:new-attributes report)
      (assoc :new-attributes (:new-attributes report)))))

(defn- dispatch [[op target a b]]
  (case op
    :version c/version
    :open    (open! target a b)
    ;; The facade keeps the handle alive until the last in-flight call
    ;; returns. No registry lock is held while the engine is running.
    (let [conn (or (get @connections target)
                   (throw (ex-info "Closed database handle"
                                   {:error :embedded/closed})))]
      (case op
        :close        (do (swap! connections dissoc target)
                          (d/close conn)
                          nil)
        :transact     (transact! conn a)
        :transact-ack (d/transact-ack! conn a)
        :query        (binding [resolve/*resolver-mode* :server-safe]
                        (apply d/q a @conn b))
        :pull         (d/pull @conn a b)
        (throw (ex-info (str "Unknown embedded operation " op)
                        {:error :embedded/unsupported}))))))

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

(defn -call
  "Return a tagged result. Keep exception objects inside the isolate."
  ^bytes [^bytes request]
  (try
    (bits/serialize [:ok (dispatch (bits/deserialize request))])
    (catch Throwable t
      (let [causes (u/cause-chain t)
            kind   (some error-kind causes)
            msg    (or (some ex-message causes) (str t))]
        (bits/serialize [:error (or kind :embedded/error) msg])))))
