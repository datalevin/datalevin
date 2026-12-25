;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns datalevin.server.ha-read-visibility-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.client.copy :as copy]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.ha.replication.bootstrap :as bootstrap]
   [datalevin.ha.replication.store :as repl]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.protocol :as p]
   [datalevin.read-encode :as enc]
   [datalevin.server.auth :as auth]
   [datalevin.server.connection :as connection]
   [datalevin.server.dispatch :as dispatch]
   [datalevin.server.handlers :as handlers]
   [datalevin.server.handlers.maintenance :as maint]
   [datalevin.server.handlers.read :as reads]
   [datalevin.server.handlers.transaction :as txn]
   [datalevin.util :as u])
  (:import
   [java.net InetSocketAddress]
   [java.nio ByteBuffer]
   [java.nio.channels SelectionKey ServerSocketChannel SocketChannel]
   [java.util.concurrent Semaphore]
   [datalevin.storage Store]))

(defn- leader-state [confirmed]
  (let [now (System/currentTimeMillis)]
    {:ha-authority (Object.) :ha-db-identity "db"
     :ha-last-authority-refresh-ms now
     :ha-lease-local-deadline-ms (+ now 30000)
     :ha-lease-renew-ms 10000
     :ha-role :leader :ha-node-id 1
     :ha-authority-owner-node-id 1
     :ha-authority-read-ok? true :ha-authority-term 1
     :ha-leader-term 1
     :ha-authority-lease {:db-identity "db" :term 1
                          :leader-node-id 1
                          :leader-last-applied-lsn confirmed}}))

(deftest explicit-writers-reject-an-unconfirmed-base
  (let [dir  (u/tmp-dir (str "ha-write-base-" (random-uuid)))
        conn (d/create-conn dir auth/server-schema {:wal? true})]
    (try
      (d/transact! conn [{:database/name "db"}])
      (let [^Store store (:store @conn)
            kv       (.-lmdb store)
            state    (leader-state 0)
            lock     (Semaphore. 1)
            released (atom 0)
            key      (doto (proxy [SelectionKey] [])
                       (.attach (volatile! {})))
            deps     {:sys-conn (constantly conn)
                      :get-client
                      (constantly
                        {:permissions [{:permission/act auth/alter-act
                                        :permission/obj auth/database-obj}]})
                      :acquire-transaction-slot! (fn [_] #(swap! released inc))
                      :transaction-lock-timeout-ms (constantly 100)
                      :get-lock (constantly lock)
                      :dbs (constantly {"db" state})
                      :db-state (constantly state)
                      :open-write-txn-with-retry
                      (fn [_ _]
                        {:store store :kv-store kv
                         :wlmdb (i/open-transact-kv kv)})}]
        (doseq [op [:open-transact-kv :open-transact]]
          (is (= :unconfirmed-read
                 (try
                   ((handlers/handler-map op) deps nil key {:args ["db"]})
                   (catch clojure.lang.ExceptionInfo e (:reason (ex-data e))))))
          (is (= 1 (.availablePermits lock))))
        (is (= 2 @released)))
      (finally (d/close conn) (u/delete-files dir)))))

(deftest deferred-read-requires-publication-before-send
  (let [dir  (u/tmp-dir (str "ha-read-publication-" (random-uuid)))
        conn (d/create-conn dir {:v {:db/valueType :db.type/long}}
                            {:wal? true :background-sampling? false})]
    (try
      (d/transact! conn [{:db/id 1 :v 1}])
      (let [^Store store (:store @conn)
            lsn #(i/get-value (kv/raw-lmdb (.-lmdb store)) c/kv-info
                              c/wal-local-payload-lsn :keyword :data)
            admitted (leader-state (lsn))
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
                     (reads/check-ha-read-publication!
                       deps nil "db" admitted store)
                     (catch clojure.lang.ExceptionInfo e (:reason (ex-data e))))
            send!
            (fn [result]
              (try
                (reads/with-ha-read-floor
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
        (let [current @state]
          (reset! state (dissoc current :ha-last-authority-refresh-ms))
          (is (= :authority-read-stale (check)))
          (reset! state (dissoc current :ha-lease-local-deadline-ms))
          (is (= :lease-deadline-missing (check)))
          (reset! state current))
        ;; Lose leadership between reader release and the close response.
        (let [lease (#'connection/acquire! (connection/limits {}))
              key   (doto (proxy [SelectionKey] [])
                      (.attach (volatile! {:connection-lease lease})))
              deps  (assoc deps
                           :store (fn [_ _ _ _] store)
                           :db-state (fn [_ _] @state)
                           :acquire-transaction-slot!
                           (fn [_] #(swap! state assoc :ha-role :follower))
                           :write-message
                           (fn [_ _] (connection/*before-response-send*)))
              ack!  (binding [connection/*serve-read* (constantly true)]
                      (#'txn/serve-read-transaction!
                        deps nil key "db" {:type :open-read-transaction}))]
          (is (= :not-leader
                 (try (ack!)
                      (catch clojure.lang.ExceptionInfo e
                        (:reason (ex-data e)))))))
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
                   (#'reads/check-publication! deps nil "db" state 10 floor)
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

(deftest replication-probe-requires-readable-storage
  (let [failure (ex-info "Invalid argument" {:error :read-failed})
        probe!  (fn [closed?]
                  (let [store (reify i/ILMDB
                                (closed-kv? [_] closed?)
                                (kv-info [_] (throw failure)))
                        state {:ha-authority (Object.)
                               :ha-role :follower
                               :ha-local-last-applied-lsn 40}
                        deps  {:lmdb (fn [_ _ _ _] store)
                               :db-state (fn [_ _] state)
                               :write-message (fn [_ reply] reply)}]
                    (try
                      (maint/ha-watermark deps nil nil
                                             {:args ["db" :replication]})
                      (catch clojure.lang.ExceptionInfo e
                        (:error (ex-data e))))))]
    (is (= :ha/store-unavailable (probe! true)))
    (is (= :read-failed (probe! false)))))

(deftest kv-info-lsn-tolerates-only-missing-markers-and-close-races
  (let [read! (fn [closed? get!]
                (repl/read-kv-info-lsn
                  (reify i/ILMDB
                    (closed-kv? [_] closed?)
                    (get-value [_ dbi key kt vt]
                      (is (= [c/kv-info c/wal-local-payload-lsn :keyword :data]
                             [dbi key kt vt]))
                      (get!)))
                  c/wal-local-payload-lsn))
        fail! #(throw (ex-info "Read failed" {}))]
    (is (zero? (read! true fail!)))
    (is (zero? (read! false (constantly nil))))
    (is (zero? (read! false #(throw (ex-info "LMDB env is closed" {})))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Read failed"
                          (read! false fail!)))))

(deftest bootstrap-reads-installed-markers-on-one-revision
  (let [dir (u/tmp-dir (str "ha-markers-" (random-uuid)))]
    (try
      (d/with-kv [kv dir {:wal? true}]
        (d/open-dbi kv "values")
        (d/transact-kv kv "values" [[:put 1 10]])
        (let [state  {:store kv :ha-role :leader}
              before (repl/fresh-ha-local-watermark-snapshot state kv)
              read!  (fn [store]
                       (let [lsn (repl/read-kv-info-lsn
                                   store c/wal-local-payload-lsn)]
                         @(future (d/transact-kv kv "values" [[:put 1 20]]))
                         lsn))]
          (is (= (repeat 2 (:payload-lsn before))
                 (#'bootstrap/installed-snapshot-lsns kv read!)))
          (let [after (repl/fresh-ha-local-watermark-snapshot state kv)
                stale (assoc state repl/ha-local-watermark-snapshot-key before)
                tail  (#'bootstrap/inspect-ha-local-bootstrap-tail stale 0)]
            (is (< (:payload-lsn before) (:payload-lsn after)))
            (is (= (:watermark-lsn after) (:watermark-lsn tail)))
            (is (= (:payload-lsn after) (:payload-lsn tail))))))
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
