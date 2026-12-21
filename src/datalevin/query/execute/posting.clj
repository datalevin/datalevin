;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2.0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.query.execute.posting
  "A residual comparison on a native long posting. Both continuations
  reduce into the same per-input contributions."
  (:require
   [datalevin.bits :as bits]
   [datalevin.db :as db]
   [datalevin.query.optimizer.evidence :as evidence]
   [datalevin.query.plan :as plan]
   [datalevin.timeout :as timeout])
  (:import
   [java.util HashMap]))

(set! *warn-on-reflection* true)
(set! *unchecked-math* :warn-on-boxed)

(defn- qualifies? [op ^long x ^long limit]
  (case op
    < (< x limit)
    <= (<= x limit)
    > (> x limit)
    >= (>= x limit)))

(defn- contribute [need old value]
  (case need
    :existence true
    :multiplicity (inc (long (or old 0)))
    :bindings (conj (or old []) value)))

(defn- append [out need binding matches]
  (if matches
    (case need
      :existence (conj out binding)
      :multiplicity (conj out (conj binding matches))
      :bindings (reduce #(conj %1 (conj binding %2)) out matches))
    out))

(defn- policy [database visit!]
  {:schema (db/-schema database)
   :check! timeout/assert-time-left
   :visit-value! visit!})

(defn- limited-contribution
  "Reserve a row for every binding hit or the first hit of a reduced
  group. Once full, keep just the hit flag for first-hit accounting."
  [room need old value]
  (when (and (not (neg? (long @room)))
             (or (= need :bindings) (nil? old)))
    (vswap! room #(dec (long %))))
  (if (neg? (long @room)) true (contribute need old value)))

(defn- scan-indexed
  "Read one key per position, retaining duplicate keys at different
  bindings. Presence can stop at the first hit during execution. The
  trial observes full lengths and admits each value before decoding."
  [database {:keys [attr need key-slot test]} input budget retain-limit]
  (let [[op cutoff] test
        visits      (volatile! 0)
        matches     (volatile! nil)
        room        (when retain-limit (volatile! retain-limit))
        past-hit    (volatile! 0)
        limit       (long (or budget Long/MAX_VALUE))
        visit!      (fn [raw _ _]
                      (when (>= (long @visits) limit)
                        (throw (ex-info "Trial exhausted" {::cap true})))
                      (vswap! visits #(inc (long %)))
                      (when (and budget
                                 (= need :existence)
                                 @matches)
                        (vswap! past-hit #(inc (long %))))
                      (let [value (bits/avg->inline-value raw)]
                        (when (qualifies? op value cutoff)
                          (vreset! matches
                            (if room
                              (limited-contribution room need @matches value)
                              (contribute need @matches value)))
                          (when (and (nil? budget)
                                     (= need :existence))
                            :datalevin/terminate-visit))))
        scan        (policy database visit!)]
    (try
      (let [rows (reduce
                   (fn [out binding]
                     (vreset! matches nil)
                     (db/-lookup-tuples-controlled
                       database nil attr [(object-array [(binding key-slot)])]
                       true scan)
                     (when-not (and room
                                    (neg? (long @room)))
                       (append out need binding @matches)))
                   [] input)]
        (cond-> {:visits @visits :positions (count input)
                 :required-visits (- (long @visits) (long @past-hit))}
          rows (assoc :rows rows)
          (nil? rows) (assoc :fallback :retention-limit)))
      (catch clojure.lang.ExceptionInfo e
        (if (::cap (ex-data e))
          {:visits @visits :reason :budget}
          (throw e))))))

(defn indexed [database spec input budget]
  (scan-indexed database spec input budget nil))

(defn- hashed
  "Build a table of requested keys. One complete AVE scan tests the
  residual and updates matching buckets, then restores input positions."
  [database {:keys [attr need key-slot test]} input]
  (let [[op cutoff] test
        table       (HashMap.)
        visits      (volatile! 0)
        visit!      (fn [raw eid _]
                      (vswap! visits #(inc (long %)))
                      (when (.containsKey table eid)
                        (let [value (bits/avg->inline-value raw)]
                          (when (qualifies? op value cutoff)
                            (.put table eid
                                  (contribute need (.get table eid) value)))))
                      nil)]
    (doseq [binding input] (.put table (binding key-slot) nil))
    (db/-init-tuples-controlled database nil attr true (policy database visit!))
    {:visits @visits
     :rows (reduce (fn [out binding]
                     (append out need binding (.get table (binding key-slot))))
                   [] input)}))

(defn trial
  "Seal a completed [0,n) segment in an invocation-local reader. An
  output cap can discard progress while preserving the length signal."
  ([database spec prefix budget]
   (trial database spec prefix budget nil))
  ([database spec prefix budget retain-limit]
   (let [revision (evidence/revision database)
         result   (scan-indexed database spec prefix budget retain-limit)
         n        (count prefix)]
     (cond-> (dissoc result :rows)
       (and revision
            (:rows result)
            (= n (:positions result)))
       (assoc :resume
              (fn [db layout input]
                (when (and (identical? (:store database) (:store db))
                           (= revision (evidence/revision db))
                           (= spec layout)
                           (<= n (count input))
                           (= prefix (subvec input 0 n)))
                  result)))))))

(defn execute
  [context {:keys [spec input method decision resume]}]
  (let [database (get-in context [:sources '$])
        prefix   (when resume (resume database spec input))
        from     (long (:positions prefix 0))
        result   (case method
                   :indexed (indexed database spec (subvec input from) nil)
                   :hash (hashed database spec input)
                   :empty {:visits 0 :rows []})
        rows     (if prefix
                   (into (:rows prefix) (:rows result))
                   (:rows result))
        context  (assoc context :rels [] :late-clauses [])]
    (when plan/*explain*
      (vswap! plan/*explain* assoc :posting-acquisition
              (cond-> (assoc decision :execution-visits (:visits result)
                             :reused-positions from)
                (and resume
                     (nil? prefix))
                (assoc :credit 0.0 :fallback :invalid-segment))))
    (if (= :multiplicity (:need spec))
      (assoc context :fused-aggregation
             {:rows rows :input-tuples (count input)})
      (assoc context :result-set (set rows)
             :terminal-collected-symbols (:outputs spec)))))
