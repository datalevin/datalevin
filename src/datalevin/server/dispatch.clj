;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.dispatch
  "Message dispatch and request handlers."
  (:require
   [clojure.string :as s]
   [datalevin.binding.cpp :as cpp]
   [datalevin.buffer :as bf]
   [datalevin.command :as cmd]
   [datalevin.constants :as c]
   [datalevin.interpret :as inter]
   [datalevin.kv.txlog :as kvtx]
   [datalevin.protocol :as p]
   [datalevin.protocol.context :as codec]
   [datalevin.server.deps :as sdeps]
   [datalevin.server.connection :as connection]
   [datalevin.server.prepared :as prepared]
   [datalevin.util :as u :refer [raise]]
   [taoensso.timbre :as log])
  (:import
   [java.nio ByteBuffer]
   [java.nio.channels ClosedChannelException SelectionKey SocketChannel]
   [java.nio.file FileSystemException]))

(def dispatch-deps-contract
  "Callbacks (and the handler table) `datalevin.server` must inject for
  message dispatch."
  {:callbacks
   #{:cleanup-connection-transactions-fn :cleanup-rejected-close-transact!-fn
     :touch-client-fn :close-conn-fn :dbs-fn :get-kv-store-fn
     :ha-write-commit-check-fn-fn :ha-write-commit-publish-fn-fn
     :new-message-fn :trace-remote-tx-fn :update-db-fn
     :with-db-runtime-read-access-fn :with-ha-write-admission-fn
     :write-message-fn}
   :values {:message-handler-map map?}})

(defn- missing-withtxn-error
  [db-name type reason]
  {:error :ha/write-indeterminate
   :indeterminate? true
   :reason reason
   :db-name db-name
   :type type})

(defn- transaction-owner?
  [skey runner-skey]
  ;; A transaction belongs to this exact TCP connection and its native thread.
  ;; Another socket, even in the same authenticated session, cannot inherit it.
  (identical? skey runner-skey))

(defn- close-type-for-abort
  [type]
  (case type
    :abort-transact :close-transact
    :abort-transact-kv :close-transact-kv
    nil))

(defn- remember-idempotent-abort!
  [_deps _server db-name ^SelectionKey skey abort-type]
  ;; Completion belongs to the socket that aborted, independently of whoever
  ;; acquires the database writer next.
  (vswap! (.attachment skey) assoc-in [:aborted-transaction-closes db-name]
          (close-type-for-abort abort-type)))

(defn- consume-aborted-close!
  [_deps _server db-name ^SelectionKey skey close-type]
  (let [state (.attachment skey)]
    (when (= close-type (get-in @state [:aborted-transaction-closes db-name]))
      (vswap! state update :aborted-transaction-closes dissoc db-name)
      true)))

(defn message-db-name
  "Resolve the database name used for runtime access and replica checks."
  [{:keys [args db-name]}]
  (when-let [db-name (or db-name (nth args 0 nil))]
    (if (string? db-name)
      (u/lisp-case db-name)
      db-name)))

(defn- replica-read-only-error
  [deps server message]
  (when (cmd/replica-write? (:type message))
    (let [db-name (message-db-name message)
          m       (and db-name
                       (get ((:dbs-fn deps) server) db-name))]
      (when (:replica/read-only? m)
        {:error :replica/read-only
         :db-name db-name
         :type (:type message)
         :message "Replica is read-only"}))))

(defn client-disconnect?
  [e]
  (boolean
   (some
    (fn [cause]
      (let [message (ex-message cause)]
        (or (instance? ClosedChannelException cause)
            (= :server/connection-timeout (:error (ex-data cause)))
            (= message "Socket channel is closed.")
            (and (string? message)
                 (or (s/includes? message "Connection reset by peer")
                     (s/includes? message "Broken pipe"))))))
    ;; A closed file channel can have the same cause as a closed socket.
    (take-while #(and (some? %)
                      (not (instance? FileSystemException %)))
                (iterate ex-cause e)))))

(defn- handled-request-error?
  [e]
  (let [data     (ex-data e)
        err-data (:err-data data)]
    (and (instance? clojure.lang.ExceptionInfo e)
         (map? data)
         (nil? (ex-cause e))
         (or (:type data)
             (:error data)
             (:resized data)
             (map? err-data)))))

(defn- log-handled-request-error!
  [e]
  (let [data     (or (ex-data e) {})
        err-data (:err-data data)
        details  (cond-> {:message (ex-message e)}
                   (:type data) (assoc :type (:type data))
                   (:error data) (assoc :error (:error data))
                   (:db-name data) (assoc :db-name (:db-name data))
                   (map? err-data)
                   (cond->
                     (:type err-data) (assoc :err-type (:type err-data))
                     (:error err-data) (assoc :err-error (:error err-data))))]
    (if (handled-request-error? e)
      ;; These request failures are returned to the client and are often
      ;; asserted in tests. Keep them out of stderr unless debug logging is on.
      (log/debug "Handled request error" details)
      (log/error e))))

(defn- close-conn-quietly
  [deps ^SelectionKey skey]
  (try
    ((:close-conn-fn deps) skey)
    (catch Exception _ nil)))

(defn- error-response
  [^SelectionKey skey error-msg error-data]
  (connection/write-message! skey {:type :error-response
                                   :message error-msg
                                   :err-data error-data}))

(defn- reopen-response
  [^SelectionKey skey msg]
  (connection/write-message! skey msg))

(defn handle-message-error!
  [deps ^SelectionKey skey e]
  (let [data (ex-data e)]
    (cond
      (client-disconnect? e)
      (close-conn-quietly deps skey)

      (= (:type data) :reopen)
      (try
        (reopen-response skey data)
        (catch Exception reopen-e
          (when-not (client-disconnect? reopen-e)
            (log/error reopen-e "Failed to send reopen response"))
          (close-conn-quietly deps skey)))

      :else
      (do
        (log-handled-request-error! e)
        (try
          ;; An explicit reader retains its publication guard across requests.
          ;; Rechecking the rejection itself would hide it behind a socket EOF.
          (if (and connection/*before-response-send*
                   (= :ha/read-rejected (:error data)))
            (binding [connection/*before-response-send* nil]
              (error-response skey (ex-message e) data))
            (error-response skey (ex-message e) data))
          (catch Exception response-e
            (when-not (client-disconnect? response-e)
              (log/error response-e "Failed to send error response"))
            (close-conn-quietly deps skey)))))))

(defn- state-txlog-term [state]
  (let [term (:ha-authority-term state)]
    (when (and (:ha-authority state)
               (= :leader (:ha-role state))
               (integer? term)
               (pos? (long term)))
      (long term))))

(declare dispatch-message)

(defn- call-with-write-guards [deps server message f]
  (let [db-name  (first (:args message))
        expected (when db-name (get ((:dbs-fn deps) server) db-name))]
    (binding [kvtx/*commit-payload-ha-term* (state-txlog-term expected)
              cpp/*before-write-commit-fn*
              ((:ha-write-commit-check-fn-fn deps) server message expected)
              kvtx/*after-txlog-append-fn*
              ((:ha-write-commit-publish-fn-fn deps) server message expected)]
      (f))))

(defn with-index-write-admission
  "Admit persistent index writes, including writes inside read-only transports.
  Existing-only opens never enter this path. Rejections throw before `f` runs."
  [deps server message f]
  ;; Copy stays read-only for transport/replay. Its flushes and checkpoints are
  ;; ordinary KV writes, so request and commit admission must see a write here.
  (let [message (if (cmd/ha-write? (:type message)) message
                   (assoc message :type :transact-kv))
        _       (when-let [err (replica-read-only-error deps server message)]
                  (raise "Replica is read-only" err))
        {:keys [ok? error result]}
        ((:with-ha-write-admission-fn deps)
         server message #(call-with-write-guards deps server message f))]
    (if ok?
      result
      (raise "HA write admission rejected" error))))

(defn dispatch-message-with-ha-write-admission
  [deps server ^SelectionKey skey message]
  (if (or (cmd/deferred-write? (:type message))
          (cmd/read-only? (:type message)))
    (dispatch-message deps server skey message)
    (let [type           (:type message)
          transaction    (cmd/transaction-control type)
          cleanup-only?  (= :abort transaction)
          write?         (and (not cleanup-only?)
                              (cmd/ha-write? type))
          precheck-only? (= :open transaction)
          {:keys [ok? error]}
          (if cleanup-only?
            {:ok? true}
            ((:with-ha-write-admission-fn deps)
             server
             message
             #(cond
                precheck-only?
                nil

                write?
                (call-with-write-guards
                 deps server message
                 (fn [] (dispatch-message deps server skey message)))

                :else
                (dispatch-message deps server skey message))))]
      (cond
        (not ok?)
        (do
          ((:cleanup-rejected-close-transact!-fn deps) server message)
          (error-response skey "HA write admission rejected" error))

        cleanup-only?
        (dispatch-message deps server skey message)

        precheck-only?
        (dispatch-message deps server skey message)))))

(defn dispatch-message
  [deps server ^SelectionKey skey message]
  (if-let [handler (get (sdeps/value deps :message-handler-map)
                        (:type message))]
    (handler server skey message)
    (error-response skey
                    (str "Unknown message type " (:type message))
                    {})))

(defn- runtime-read-access-message?
  [{:keys [type writing?]}]
  (and (not writing?)
       (not (cmd/runtime-read-access-exempt? type))))

(defn handle-writing
  [deps server ^SelectionKey skey {:keys [args] :as message}]
  (try
    (let [db-name     (nth args 0)
          type        (:type message)
          _           ((:trace-remote-tx-fn deps) "handle-writing" type db-name)
          _           ((:get-kv-store-fn deps) server db-name)
          db-state    (get ((:dbs-fn deps) server) db-name)
          runner      (:runner db-state)
          runner-skey (:runner-skey db-state)]
      (cond
        (and runner
             (transaction-owner? skey runner-skey))
        ((:new-message-fn deps) runner skey message)

        (and (= :close (cmd/transaction-control type))
             (consume-aborted-close! deps server db-name skey type))
        ((:write-message-fn deps) skey {:type :command-complete})

        runner
        (raise "Active transaction belongs to another client"
                 (missing-withtxn-error db-name type
                                        :transaction-owner-mismatch))

        (= :abort (cmd/transaction-control type))
        (do
          (remember-idempotent-abort! deps server db-name skey type)
          ((:write-message-fn deps) skey {:type :command-complete}))

        (= :close (cmd/transaction-control type))
        (raise "Cannot confirm a transaction that is no longer active"
                 (missing-withtxn-error db-name type
                                        :missing-transaction))

        :else
        (raise "No active with-transaction runner"
                 (missing-withtxn-error db-name type
                                        :missing-transaction))))
    (catch Exception e
      (error-response skey
                      (str "Error Handling with-transaction message:"
                           (ex-message e))
                      (or (ex-data e) {})))))

(defn- set-last-active
  [deps server ^SelectionKey skey]
  (let [{:keys [client-id]} @(.attachment skey)]
    (when client-id
      ((:touch-client-fn deps) server client-id))))

(defn- read-message
  [deps server ^SelectionKey skey fmt msg]
  (try
    (let [{:keys [wire-opts request-decoder]} @(.attachment skey)
          {:keys [type] :as message}
          (p/read-request fmt msg wire-opts (or request-decoder
                                                (p/request-decoder)))]
      (if (and (= type :set-client-id)
               (nil? connection/*read-db*))
        (do (dispatch-message deps server skey message) ::handled)
        message))
    (catch InterruptedException e (throw e))
    (catch Exception e
      (handle-message-error! deps skey e)
      ::handled)))

(defn- transaction-message?
  [message]
  (or (:writing? message)
      (#{:close :abort} (cmd/transaction-control (:type message)))))

(defn- handle-decoded-message
  [deps server skey message]
  (when-not (= ::handled message)
    (let [message (prepared/expand-message skey message)]
      (log/debug "Message received:" (dissoc message :password :args :value))
      (when-let [db connection/*read-db*]
        (when-not (and (= db (first (:args message)))
                       (= db (or (:db-name message) db))
                       (not (:writing? message))
                       (cmd/snapshot-read? (:type message)))
          (raise "Only reads of the pinned database are allowed"
                 {:error :transaction/read-only})))
      (set-last-active deps server skey)
      (if-let [err (when-not (and (not (:writing? message))
                                  (cmd/deferred-write? (:type message)))
                    (replica-read-only-error deps server message))]
        (error-response skey "Replica is read-only" err)
        ;; Ownership and native transaction affinity also apply when a client
        ;; omits :writing? on close/abort.
        (if (transaction-message? message)
          (handle-writing deps server skey message)
          (let [dispatch! #(dispatch-message-with-ha-write-admission
                            deps server skey message)]
            (if (runtime-read-access-message? message)
              ((:with-db-runtime-read-access-fn deps) server message dispatch!)
              (dispatch!))))))))

(defn handle-message
  "Decode, execute and reply on the connection's owning thread."
  ([deps server skey message]
   (try
     (handle-decoded-message deps server skey message)
     (catch InterruptedException e (throw e))
     (catch Exception e
       (handle-message-error! deps skey e))))
  ([deps server skey fmt msg]
   (handle-message deps server skey (read-message deps server skey fmt msg))))

(defn- close-read-connection!
  [deps server skey]
  (try
    (try
      ((:cleanup-connection-transactions-fn deps) server skey)
      (finally ((:close-conn-fn deps) skey)))
    (catch Exception e
      ;; The channel has already been closed in finally. Do not run cleanup
      ;; again through the surrounding read-error handler.
      (log/warn "Client connection cleanup failed" {:message (ex-message e)})
      (log/debug e "Client connection cleanup failure"))))

(defn- receive-frame!
  "Read more bytes into an incomplete frame on the connection owner."
  [^SelectionKey skey ^ByteBuffer buffer]
  (let [state (.attachment skey)
        bf    (if (.hasRemaining buffer)
                buffer
                ;; Grow with received bytes, bounded by the wire policy.
                (let [limit (+ (p/message-size-limit (:wire-opts @state))
                               c/message-header-size)
                      size  (bf/grown-capacity (.capacity buffer)
                                               (inc (.capacity buffer)))
                      next  (bf/resize-buffer! buffer (min limit size) limit)]
                  (vswap! state assoc :read-bf next)
                  next))
        ;; The snapshot deadline continues to run between read requests.
        idle? (and (zero? (.position ^ByteBuffer bf))
                   (or connection/*read-db*
                       (seq (:transaction-owners @state))))]
    (when-not idle? (connection/begin-read! skey))
    (when (pos? ^int (p/read-ch (.channel skey) bf))
      (when idle? (connection/begin-read! skey))
      true)))

(defn handle-read
  "Serve a blocking connection until EOF or cancellation. Process buffered
  frames in order, finishing each handler (including bulk transfers) before
  reading the next request. No request queue or selector rearming is needed."
  [deps server ^SelectionKey skey]
  (let [state             (.attachment skey)
        codec-context
        (or (:codec-context @state)
            ;; Legacy/test keys may not have gone through accept!.
            (let [context (codec/create)]
              (vswap! state assoc :codec-context context)
              context))
        ^SocketChannel ch (.channel skey)
        read-message!     (fn [fmt message]
                            (connection/end-read! skey)
                            (read-message deps server skey fmt message))
        ;; After the open frame is compacted, serve subsequent frames on
        ;; this same thread inside the embedded reader until its close.
        serve!
        (fn [db-name]
          (let [done? (volatile! false)
                handle-message!
                (fn [_ message]
                  (if (and db-name
                           (= :close-read-transaction (:type message))
                           (= [db-name] (:args message)))
                    (vreset! done? true)
                    (handle-message deps server skey message)))]
            (loop []
              (when (and (not @done?)
                         (.isOpen ch)
                         (not (.isInterrupted (Thread/currentThread))))
                (let [^ByteBuffer read-bf (:read-bf @state)]
                  (if (p/extract-message read-bf read-message! handle-message!
                                         (:wire-opts @state))
                    ;; Copy-in may have replaced the shared buffer.
                    (do
                      (vswap! state update :read-bf bf/trim-buffer!
                              c/+buffer-size+)
                      (recur))
                    (when (receive-frame! skey read-bf)
                      (recur))))))
            @done?))]
    (binding [codec/*context*         codec-context
              inter/*inter-fn-cache*  (inter/inter-fn-cache)
              connection/*serve-read* serve!]
      (try
        (serve! nil)
        (catch InterruptedException _ nil)
        (catch Exception e
          (when-not (client-disconnect? e)
            (log/debug e "Closing failed client read")))
        (finally
          ;; Interrupts cancel transport waits; native abort still runs here on
          ;; the same thread that opened the transaction.
          (Thread/interrupted)
          (try (close-read-connection! deps server skey)
               (finally
                 ;; Only the owning thread can release buffers: close! may be
                 ;; called by another thread to interrupt a blocked socket read.
                 (bf/release-buffer! (:read-bf @state))
                 (bf/release-buffer! (:write-bf @state))
                 (vswap! state dissoc :read-bf :write-bf))))))))
