(ns ^:no-doc datalevin.embedded
  "Internal Nippy protocol for the embedded native image."
  (:require
   [datalevin.bits :as bits]
   [datalevin.constants :as c]
   [datalevin.core :as d]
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
        :transact     (select-keys (d/transact! conn a) [:tx-data :tempids])
        :transact-ack (d/transact-ack! conn a)
        :query        (apply d/q a @conn b)
        :pull         (d/pull @conn a b)
        (throw (ex-info (str "Unknown embedded operation " op)
                        {:error :embedded/unsupported}))))))

(defn -call
  "Return a tagged result. Keep exception objects inside the isolate."
  ^bytes [^bytes request]
  (try
    (bits/serialize [:ok (dispatch (bits/deserialize request))])
    (catch Throwable t
      (let [causes (u/cause-chain t)
            kind   (some #(let [k (:error (ex-data %))]
                            (when (keyword? k) k)) causes)
            msg    (or (some ex-message causes) (str t))]
        (bits/serialize [:error (or kind :embedded/error) msg])))))
