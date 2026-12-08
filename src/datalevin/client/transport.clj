;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.client.transport
  "Socket setup, authentication, and connection-local request framing."
  (:require
   [datalevin.client.request :as cr]
   [datalevin.prepared :as prepared]
   [datalevin.util :refer [raise]])
  (:import
   [java.net StandardSocketOptions]
   [java.nio.channels SelectionKey Selector SocketChannel]
   [java.util LinkedHashMap]))

(defn- check-connect! []
  (when (.isInterrupted (Thread/currentThread))
    (throw (InterruptedException. "Interrupted while connecting to server")))
  (cr/check! :connect))

(defn connect-socket
  "Connect to the server, owning partial transports until success."
  ^SocketChannel [host port timeout-ms resolve-address
                  {:keys [open-channel open-selector]}]
  (let [budget            (cr/current)
        timeout-ms        (long (max 1 (long timeout-ms)))
        deadline-ns       (let [local (+ (System/nanoTime)
                                         (* 1000000 timeout-ms))]
                            (if budget (min local (cr/deadline)) local))
        ^SocketChannel ch (if open-channel (open-channel) (SocketChannel/open))]
    (try
      (check-connect!)
      (cr/track-transport! ch)
      (.setOption ch StandardSocketOptions/SO_KEEPALIVE true)
      (.setOption ch StandardSocketOptions/TCP_NODELAY true)
      (.configureBlocking ch false)
      (cr/check! :resolve)
      (let [address (resolve-address host port)]
        (check-connect!)
        (when (>= (System/nanoTime) deadline-ns)
          (raise "Unable to connect to server: timed out"
                 {:error      :socket/timeout :phase :connect
                  :timeout-ms timeout-ms}))
        (if (.connect ch address)
          (do
            (check-connect!)
            (.configureBlocking ch true)
            ch)
          (let [^Selector selector (cr/track-transport!
                                     (if open-selector
                                       (open-selector)
                                       (Selector/open)))
                connected?
                (try
                  (.register ch selector SelectionKey/OP_CONNECT)
                  (loop []
                    (check-connect!)
                    (let [remaining-ms (max 0
                                            (quot (+ 999999
                                                     (- deadline-ns
                                                        (System/nanoTime)))
                                                  1000000))]
                      (when-not (pos? remaining-ms)
                        (raise "Unable to connect to server: timed out"
                               {:host       host
                                :port       port
                                :timeout-ms timeout-ms
                                :error      :socket/timeout}))
                      (let [ready (.select selector remaining-ms)]
                        ;; Interrupted selectors return immediately, sometimes
                        ;; alongside readiness. Never retry or publish then.
                        (check-connect!)
                        (if (pos? ready)
                          (do
                            (.clear (.selectedKeys selector))
                            (if (.finishConnect ch)
                              true
                              (recur)))
                          (recur)))))
                  (finally
                    (try (.close selector)
                         (finally (cr/untrack-transport! selector)))))]
            (when connected?
              (check-connect!)
              (.configureBlocking ch true)
              ch))))
      (catch Exception e
        (try
          (.close ch)
          (catch Exception _ nil))
        (cr/untrack-transport! ch)
        (cr/check! :connect)
        (throw (ex-info (str "Unable to connect to server: " (ex-message e))
                        (merge (ex-data e) {:host       host :port port
                                            :timeout-ms timeout-ms}) e))))))

(defn exchange-request!
  "Send a request, using the connection-local prepared handle when available."
  [connection msg wire-opts ^LinkedHashMap prepared-handles exchange!]
  (let [prepared-id (::prepared/id (meta msg))
        enabled?    (and
                      prepared-id
                      (if (= :tx-data-prepared (:type msg))
                        (:prepared-write? wire-opts)
                        (and
                          (:prepared-read? wire-opts)
                          (case (:type msg)
                            :update-kv (:prepared-update? wire-opts)
                            :q         (:prepared-query? wire-opts)
                            true))))
        id          (when enabled? prepared-id)]
    (loop [register? (and enabled?
                          (nil? (.get prepared-handles id)))]
      (let [wire-msg
            (if enabled?
              (if register?
                (with-meta (assoc msg :prepare-id id) nil)
                (cond-> {:type :execute-prepared :handle id
                         :value (nth (:args msg) 2)
                         :writing? (:writing? msg)}
                  (#{:update-kv :tx-data-prepared} (:type msg))
                  (merge (select-keys msg [:client-op-id :client-op-hash
                                           :client-op-response-kind]))
                  (:ha-read-min-tx msg)
                  (assoc :ha-read-min-tx (:ha-read-min-tx msg))))
              (if prepared-id (with-meta msg nil) msg))
            response
            (if (and (= :tx-data-prepared (:type msg))
                     (not (:prepared-write? wire-opts)))
              {:type     :error-response
               :message  "Prepared writes are not supported by this peer"
               :err-data {:error :prepared/unsupported}}
              (exchange! connection wire-msg wire-opts))]
        (if (and enabled?
                 (not register?)
                 (= :error-response (:type response))
                 (= :prepared/missing
                    (get-in response [:err-data :error])))
          (do (.remove prepared-handles id) (recur true))
          (do
            (when (and register?
                       (#{:command-complete :copy-out-response}
                         (:type response)))
              ;; A compact pull decoder may already have installed the
              ;; result layout in this same bounded handle cache.
              (prepared/remember! prepared-handles id
                                  (or (.get prepared-handles id)
                                      true)))
            response))))))

(defn authenticate
  "Authenticate within one deadline, closing temporary connections before
  retry."
  [host port username password connect-time-out receive-time-out
   open-connection exchange! close-connection!]
  (cr/with-budget (cr/budget receive-time-out 0 nil nil)
    (loop [delay-ms 25]
      (cr/check! :authentication)
      (let [conn (open-connection host port connect-time-out receive-time-out)
            {:keys [type client-id]}
            (try
              (let [{:keys [type message err-data] :as response}
                    (exchange! conn {:type     :authentication
                                     :username username
                                     :password password})]
                (if (or (= type :authentication-ok)
                        (and (= type :error-response)
                             (= :server/busy (:error err-data))
                             (= :password-hashing-capacity (:reason err-data))
                             (true? (:retryable? err-data))))
                  response
                  (raise "Authentication failure: " message (or err-data {}))))
              (catch Throwable t
                (cr/cleanup-after-failure! t #(close-connection! conn))
                (throw t)))]
        (close-connection! conn)
        (if (= type :authentication-ok)
          client-id
          (do
            (cr/check! :authentication)
            (Thread/sleep (min delay-ms (cr/remaining-ms receive-time-out)))
            (recur (min 200 (* 2 delay-ms)))))))))
