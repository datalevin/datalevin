;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.dispatch
  "Optional source detection, independent of the SPI and its executor.
  Loading native query entry points must not initialize external execution.")

(defn install-source-predicate!
  "Called when the public source protocol loads, including before core loads.
  Publish a predicate, not an executor, so native calls remain independent of
  external planning, validation, and accounting namespaces."
  [predicate protocol]
  (datalevin.utl.QuerySourceDispatch/install
    predicate (:on-interface protocol)
    (into-array Class
                (keep (fn [[type methods]] (when (and type
                                                      methods) type))
                      (:impls protocol)))
    (boolean (get-in protocol [:impls nil])))
  nil)
