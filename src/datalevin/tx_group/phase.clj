;; Copyright (c) Huahai Yang. All rights reserved.
;; Distributed under the Eclipse Public License 2.0.
(ns ^:no-doc datalevin.tx-group.phase
  "Shared observer for transaction, WAL I/O and protocol lease events.
  When disabled, a volatile read skips evaluation of the event payload.")

(defonce ^:private observer (volatile! nil))

(defn current-observer [] @observer)

(defmacro phase!
  "Record one execution phase. A disabled seam does not evaluate its payload."
  [event context]
  `(when-let [f# (current-observer)] (f# ~event ~context)))

(defn observe!
  "Install a trace/fault observer and return a zero-argument uninstaller.

  Observers run on the emitting thread, including background workers.
  They must be cheap and must not retain the context passed to them."
  [f]
  (let [previous @observer]
    (vreset! observer f)
    (fn []
      (vreset! observer previous)
      nil)))

(defmacro with-observer
  "Install a process-wide observer for the body, restoring it on exit."
  [observer & body]
  `(let [uninstall# (observe! ~observer)]
     (try
       ~@body
       (finally (uninstall#)))))

(defn observed?
  "Whether a trace observer is installed. Diagnostics only."
  []
  (some? @observer))
