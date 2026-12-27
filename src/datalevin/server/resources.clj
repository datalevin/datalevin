;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.server.resources
  "Resource ownership during server initialization and cleanup."
  (:require
   [datalevin.util :as u]))

(def close-suppressing! u/close-suppressing!)
(def with-acquired u/with-acquired)

(defn close-all!
  "Attempt every cleanup and report the first failure with suppressed errors."
  [cleanups]
  (let [failure (volatile! nil)]
    (doseq [close! cleanups]
      (try
        (close!)
        (catch Throwable t
          (u/record-failure! failure t))))
    (when-let [t @failure] (throw t))))
