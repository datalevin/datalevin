;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.db.tx.compile.upsert
  "Track identity declarations and references during ordered compilation."
  (:require
   [datalevin.db.tx.compile.shared
    :refer [literal-tempid-key]]
   [datalevin.db.tx.plan :as plan])
  (:import
   [java.util ArrayList HashMap HashSet]))

(defn flat-upsert-map-proof
  "Prove one already-demanded plain map using value classes only.
  Bit zero permits cached identity ownership; bit one proves non-nil map syntax.
  Runtime analysis owns sequence demand and supplies the private-tempid flag."
  [ctx entity private-tempid?]
  (if (plan/plain-map? entity)
    (reduce-kv
      (fn [proof attr value]
        (if (and
              (keyword? attr)
              (if (identical? attr :db/id)
                (or private-tempid?
                    (plan/inert-scalar-class? value))
                (let [vt (:db/valueType (get (:schema ctx) attr))]
                  (and (or (contains? plan/ordinary-scalar-types vt)
                           (identical? :db.type/ref vt))
                       (or (nil? value) (plan/inert-scalar-class? value))))))
          (if (nil? value) (bit-and (long proof) 1) proof)
          (reduced 0)))
      3 entity)
    0))

(def ^:private ^:const upsert-eligible-slot 0)
(def ^:private ^:const upsert-extended-slot 1)
(def ^:private ^:const upsert-used-slot 2)
(def ^:private ^:const upsert-declarations-slot 3)
(def ^:private ^:const upsert-candidates-slot 4)
(def ^:private ^:const upsert-subject-slot 5)
(def ^:private ^:const upsert-late-slot 6)
(def ^:private ^:const upsert-declared-slot 7)
(def ^:private implicit-upsert-subject (Object.))

(defn late-upsert-analysis
  "Own the scratch state for one ordered walk. Materialize identity owners
  only after writer admission."
  [extended?]
  (object-array [true (boolean extended?) nil nil nil nil false false]))

(defn active-upserts
  [^objects upserts]
  (when (and upserts
             (aget upserts upsert-eligible-slot)) upserts))

(defn extend-upserts!
  [^objects upserts]
  (aset upserts upsert-extended-slot true))

(defn decline-late-upserts!
  [^objects upserts]
  (when upserts (aset upserts upsert-eligible-slot false)))

(defn- upsert-id?
  [v]
  (or (string? v) (and (instance? Long v)
                       (not (zero? (.longValue ^Long v))))))

(defn- note-upsert-use!
  [^objects upserts tempid]
  (let [^HashSet used (or (aget upserts upsert-used-slot)
                          (let [used (HashSet.)]
                            (aset upserts upsert-used-slot used)
                            used))]
    (.add used tempid)))

(defn note-upsert-reference!
  [^objects upserts v]
  (if (upsert-id? v)
    (when-let [tempid (literal-tempid-key v)]
      (note-upsert-use! upserts tempid))
    (decline-late-upserts! upserts)))

(defn begin-upsert-form!
  [^objects upserts e implicit?]
  (if (or implicit? (upsert-id? e))
    (let [subject (if implicit? implicit-upsert-subject (literal-tempid-key e))
          ^HashSet used
          (aget upserts upsert-used-slot)]
      (aset upserts upsert-subject-slot subject)
      (aset upserts upsert-declared-slot false)
      (aset upserts upsert-late-slot
            (and used
                 subject
                 (.contains used subject))))
    (decline-late-upserts! upserts)))

(defn end-upsert-form!
  [^objects upserts]
  (when-let [^objects upserts (active-upserts upserts)]
    (when-some [subject (aget upserts upsert-subject-slot)]
      (when (and (not (identical? subject implicit-upsert-subject))
                 (not (aget upserts upsert-declared-slot)))
        (note-upsert-use! upserts subject)))))

(defn note-upsert-identity!
  [^objects upserts attr value]
  (if-let [subject (when-not (aget upserts upsert-declared-slot)
                     (aget upserts upsert-subject-slot))]
    (let [^ArrayList declarations
          (or (aget upserts upsert-declarations-slot)
              (let [declarations (ArrayList.)]
                (aset upserts upsert-declarations-slot declarations)
                declarations))]
      (aset upserts upsert-declared-slot true)
      (.add declarations subject)
      (.add declarations attr)
      (.add declarations value)
      (when (aget upserts upsert-late-slot)
        (let [^ArrayList candidates
              (or (aget upserts upsert-candidates-slot)
                  (let [candidates (ArrayList.)]
                    (aset upserts upsert-candidates-slot candidates)
                    candidates))]
          (.add candidates [subject attr value]))))
    (decline-late-upserts! upserts)))

(defn finish-late-upserts
  "Verify uniqueness of the collected identity declarations only when there is
  a late binding to use. Distinct AVs cannot alias a provisional entity, and
  no other identity writes can move a snapshot owner."
  [^objects upserts]
  (when (and (active-upserts upserts)
             (aget upserts upsert-extended-slot))
    (when-let [candidates (aget upserts upsert-candidates-slot)]
      (let [^ArrayList declarations (aget upserts upsert-declarations-slot)
            declared                (HashSet.)
            by-attr                 (HashMap.)]
        (loop [i 0]
          (if (< i (.size declarations))
            (let [subject         (.get declarations i)
                  attr            (.get declarations (inc i))
                  ^HashSet values (or (.get by-attr attr)
                                      (let [values (HashSet.)]
                                        (.put by-attr attr values)
                                        values))]
              (when (and (or (identical? implicit-upsert-subject subject)
                             (.add declared subject))
                         (.add values (.get declarations (+ i 2))))
                (recur (+ i 3))))
            (vec candidates)))))))

(defn upsert-field-state
  [upserts kind]
  (when-let [upserts (active-upserts upserts)]
    (if kind upserts (do (decline-late-upserts! upserts) nil))))
