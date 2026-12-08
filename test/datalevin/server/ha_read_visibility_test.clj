;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns datalevin.server.ha-read-visibility-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.client.copy :as copy]
   [datalevin.constants :as c]
   [datalevin.core :as d]
   [datalevin.interface :as i]
   [datalevin.kv :as kv]
   [datalevin.protocol :as p]
   [datalevin.read-encode :as enc]
   [datalevin.server.connection :as connection]
   [datalevin.server.handlers :as handlers]
   [datalevin.util :as u])
  (:import [java.nio ByteBuffer]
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
                      :ha-role :leader :ha-node-id 1 :ha-authority-owner-node-id 1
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
                      (d/transact! conn [{:db/id 1 :v 2}])
                      (enc/write-value! out (reset! seen (:v (d/pull @conn [:v] 1))))))
            check #(try
                     (#'handlers/check-ha-read-publication! deps nil "db" admitted store)
                     (catch clojure.lang.ExceptionInfo e (:reason (ex-data e))))
            err (try
                  (#'handlers/with-ha-read-floor deps nil "db" false {:type :q} store
                    #(p/write-message-owned nil (ByteBuffer/allocate 65536)
                                            {:type :command-complete :result value}
                                            nil nil connection/*before-response-send*))
                  (catch clojure.lang.ExceptionInfo e (ex-data e)))]
        (is (= 2 @seen))
        (is (= :ha/read-rejected (:error err)))
        (is (= :unconfirmed-read (:reason err)))
        (is (< (:ha-confirmed-lsn err) (:ha-local-payload-lsn err)))
        (swap! state assoc-in [:ha-authority-lease :leader-last-applied-lsn] (lsn))
        (is (nil? (check)))
        (swap! state assoc :ha-role :follower)
        (is (= :not-leader (check)))
        (reset! state (assoc admitted :ha-authority (Object.)
                             :ha-authority-lease (:ha-authority-lease @state)))
        (is (= :unconfirmed-read (check))))
      (finally (d/close conn) (u/delete-files dir)))))

(deftest rejected-stream-discards-buffered-rows
  (let [error  {:type :error-response :err-data {:error :ha/read-rejected}}
        frames (atom (list [1 2 3] error))]
    (is (= error (copy/receive-result!
                   {:type :q} {:type :copy-out-response}
                   #(first (first (swap-vals! frames rest)))
                   #(throw (AssertionError. "Unexpected connection close")))))))
