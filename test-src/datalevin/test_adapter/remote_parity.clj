;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.test-adapter.remote-parity
  "Selected-backend counterpart of `datalevin.test.remote-parity`.
  Embedded connections are the Clojure expected-value oracle; remote
  connections and every operation under test run in the Rust peer."
  (:require
   [clojure.test :refer [testing]]
   [datalevin.core :as core]
   [datalevin.test.remote-parity :as parity]
   [datalevin.test-adapter.client :as client]
   [datalevin.util :as u]))

(def boundary-sizes parity/boundary-sizes)
(def profiles parity/profiles)
(def assert-result parity/assert-result)

(defn with-connections
  [schema {:keys [wal? compression] :or {wal? false compression :none}} f]
  (let [name (str "remote-parity-" (java.util.UUID/randomUUID))
        path (u/tmp-dir name)
        uri  (str "dtlv://datalevin:datalevin@localhost/" name)
        opts {:cache-limit 128 :kv-opts {:wal? wal?}
              :client-opts {:pool-size 1 :time-out 10000
                            :wire-compression compression
                            :wire-compression-threshold 0}}]
    (try
      (let [embedded (core/create-conn path schema opts)
            remote   (client/create-conn uri schema opts)]
        (try
          (f embedded remote)
          (finally
            (client/close remote)
            (core/close embedded))))
      (finally (u/delete-files path)))))

(defn transact-both! [embedded remote tx]
  [(client/transact! embedded tx) (client/transact! remote tx)])

(defn assert-query
  [embedded remote query & params]
  (testing (pr-str query)
    (let [expected (apply client/q query embedded params)
          actual   (assert-result expected
                                  (apply client/q query remote params))
          reader   (client/prepare-q remote query)]
      (dotimes [_ 2]
        (assert-result expected (reader (vec params))))
      actual)))
