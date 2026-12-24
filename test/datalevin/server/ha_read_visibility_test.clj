;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns datalevin.server.ha-read-visibility-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.client.copy :as copy]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.ha.replication.store :as repl]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.protocol :as p]
   [datalevin.read-encode :as enc]
   [datalevin.server.connection :as connection]
   [datalevin.server.dispatch :as dispatch]
   [datalevin.server.handlers :as handlers]
   [datalevin.util :as u])
  (:import
   [java.net InetSocketAddress]
   [java.nio ByteBuffer]
   [java.nio.channels SelectionKey ServerSocketChannel SocketChannel]
   [datalevin.storage Store]))

(deftest deferred-read-requires-publication-before-send
  (let [dir  (u/tmp-dir (str "ha-read-publication-" (random-uuid)))
        conn (d/create-conn dir {:v {:db/valueType :db.type/long}}
                            {:wal? true :background-sampling? false})]
    (try
      (d/transact! conn [{:db/id 1 :v 1}])
      (let [^Store store (:store @conn)
            lsn #(i/get-value (kv/raw-lmdb (.-lmdb store)) c/kv-info
                              c/wal-local-payload-lsn :keyword :data)
            admitted {:ha-authority (Object.) :ha-db-identity "db"
                      :ha-role :leader :ha-node-id 1
                      :ha-authority-owner-node-id 1
                      :ha-authority-read-ok? true :ha-authority-term 1
                      :ha-leader-term 1
                      :ha-authority-lease {:db-identity "db" :term 1
                                           :leader-node-id 1
                                           :leader-last-applied-lsn (lsn)}}
            state (atom admitted)
            deps  {:db-state (fn [_ _] admitted)
                   :dbs (fn [_] {"db" @state})}
            seen  (atom nil)
            value (enc/read-result
                    (fn [out]
                      ;; This commit races with response serialization after
                      ;; admission. Its value and its LSN are visible together.
                      @(future (d/transact! conn [{:db/id 1 :v 2}]))
                      (enc/write-value! out (reset! seen
                                                (:v (d/pull @conn [:v] 1))))))
            check #(try
                     (#'handlers/check-ha-read-publication!
                       deps nil "db" admitted store)
                     (catch clojure.lang.ExceptionInfo e (:reason (ex-data e))))
            send!
            (fn [result]
              (try
                (#'handlers/with-ha-read-floor
                  deps nil "db" false {:type :q} store
                  (fn []
                    (p/write-message-owned
                      nil (ByteBuffer/allocate 65536)
                      {:type :command-complete :result result} nil nil
                      (fn []
                        (connection/*before-response-send*)
                        (throw (ex-info "Frame admitted" {:reason :sent}))))))
                (catch clojure.lang.ExceptionInfo e (:reason (ex-data e)))))]
        (is (= :sent (send! value)))
        (is (= 1 @seen))
        ;; A new request pins the unconfirmed commit and must be rejected.
        (is (= :unconfirmed-read (send! 2)))
        (swap! state assoc-in [:ha-authority-lease :leader-last-applied-lsn]
               (lsn))
        (is (nil? (check)))
        (swap! state assoc :ha-role :follower)
        (is (= :not-leader (check)))
        (reset! state (assoc admitted :ha-authority (Object.)
                             :ha-authority-lease (:ha-authority-lease @state)))
        (is (= :unconfirmed-read (check))))
      (finally (d/close conn) (u/delete-files dir)))))

(deftest follower-snapshot-requires-fresh-authority-on-every-frame
  (let [now    (System/currentTimeMillis)
        state  {:ha-authority (Object.) :ha-db-identity "db"
                :ha-role :follower :ha-node-id 2 :ha-authority-owner-node-id 1
                :ha-authority-read-ok? true :ha-authority-term 3
                :ha-last-authority-refresh-ms now
                :ha-lease-local-deadline-ms (+ now 5000)
                :ha-follower-leader-endpoint "node1"
                :ha-follower-last-applied-term 3
                :ha-follower-next-lsn 11 :ha-local-last-applied-lsn 10
                :ha-authority-lease {:db-identity "db" :term 3
                                     :leader-endpoint "node1" :leader-node-id 1
                                     :leader-last-applied-lsn 11}}
        live   (atom state)
        deps   {:dbs (fn [_] {"db" @live})}
        check! (fn [floor]
                 (try
                   (#'handlers/check-publication! deps nil "db" state 10 floor)
                   :ok
                   (catch clojure.lang.ExceptionInfo e (:reason (ex-data e)))))]
    (is (= :not-leader (check! nil)))
    (is (= :ok (check! 10)))
    (doseq [change [{:ha-follower-last-applied-term 2}
                    {:ha-follower-next-lsn 10}
                    {:ha-follower-degraded? true}
                    {:ha-authority-term 4}
                    {:ha-role :leader}
                    {:ha-authority (Object.)}]]
      (reset! live (merge state change))
      (is (= :unconfirmed-read (check! 10))))
    (reset! live (assoc state :ha-membership-mismatch? true))
    (is (= :membership-mismatch (check! 10)))
    (reset! live (assoc state :ha-db-identity-mismatch? true))
    (is (= :db-identity-mismatch (check! 10)))
    (reset! live (assoc state :ha-lease-local-deadline-ms (dec now)))
    (is (= :lease-expired (check! 10)))
    (reset! live (assoc state :ha-last-authority-refresh-ms 0))
    (is (= :authority-read-stale (check! 10)))))

(deftest ha-diagnostics-inherit-the-payload-reader
  (let [dir (u/tmp-dir (str "ha-diagnostics-" (random-uuid)))]
    (try
      (d/with-kv [kv dir {:wal? true}]
        (d/open-dbi kv "values")
        (d/transact-kv kv "values" [[:put 1 10]])
        (let [read! #(repl/fresh-ha-local-watermark-snapshot
                       {:ha-role :leader} kv)
              before (read!)]
          (kv/with-metadata-reader kv
            (fn []
              @(future (d/transact-kv kv "values" [[:put 1 20]]))
              (is (= 10 (d/get-value kv "values" 1)))
              (is (= (:payload-lsn before) (:payload-lsn (read!))))))
          (is (< (long (:payload-lsn before)) (long (:payload-lsn (read!)))))
          (is (= 20 (d/get-value kv "values" 1)))))
      (finally (u/delete-files dir)))))

(deftest publication-rejection-reaches-the-reader
  (with-open [listener (doto (ServerSocketChannel/open)
                         (.bind (InetSocketAddress. "127.0.0.1" 0)))
              client   (SocketChannel/open (.getLocalAddress listener))
              server   (.accept listener)]
    (let [key  (doto (proxy [SelectionKey] [] (channel [] server))
                 (.attach (volatile! {:write-bf (ByteBuffer/allocate 4096)})))
          data {:error :ha/read-rejected :reason :lease-expired}
          err  (ex-info "Expired lease" data)]
      (binding [connection/*before-response-send* #(throw err)]
        (dispatch/handle-message-error!
          {:close-conn-fn (fn [_] (.close server))} key err))
      (let [[reply] (p/receive-ch client (ByteBuffer/allocate 4096) nil 5000)]
        (is (= :error-response (:type reply)))
        (is (= data (:err-data reply)))))))

(deftest rejected-stream-discards-buffered-rows
  (let [error  {:type :error-response :err-data {:error :ha/read-rejected}}
        frames (atom (list [1 2 3] error))]
    (is (= error (copy/receive-result!
                   {:type :q} {:type :copy-out-response}
                   #(first (first (swap-vals! frames rest)))
                   #(throw (AssertionError. "Unexpected connection close")))))))
