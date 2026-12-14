;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.test-adapter.protocol
  "Selected-backend wire negotiation for the protocol tests."
  (:require
   [datalevin.test-adapter :as adapter]))

(defn negotiate-wire-opts
  "Negotiate wire opts against peer capabilities on the selected
  backend, mirroring `datalevin.protocol/negotiate-wire-opts`."
  [peer-capabilities]
  (adapter/call! :protocol/negotiate-wire-opts [peer-capabilities]))

(defn write-message
  "Encode one wire frame on the selected backend; returns
  `{:format long :length long :payload bytes}` mirroring
  `datalevin.protocol/write-message-bf` + header reads."
  [value format opts]
  (adapter/call! :protocol/write-message [value format opts]))

(defn read-value
  "Decode one frame payload on the selected backend, mirroring
  `datalevin.protocol/read-value`."
  [format payload opts]
  (adapter/call! :protocol/read-value [format payload opts]))

(defn receive-messages
  "Decode every complete frame in `bytes` on the selected backend."
  [bytes]
  (adapter/call! :protocol/receive-messages [bytes]))

(defn try-receive
  "Try to decode one frame from `bytes` on the selected backend:
  `{:message value-or-nil :buffer unconsumed-bytes}`."
  [bytes]
  (adapter/call! :protocol/try-receive [bytes]))
