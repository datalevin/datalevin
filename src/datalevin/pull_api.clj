;;
;; Copyright (c) Nikita Prokopov, Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.pull-api
  "API for pull syntax"
  (:require
   [datalevin.pull-parser :as dpp]
   [datalevin.bits :as b]
   [datalevin.custom-datalog :as cd]
   [datalevin.db :as db]
   [datalevin.constants :as c]
   [datalevin.datom :as dd]
   [datalevin.interface :as i]
   [datalevin.index :as idx]
   [datalevin.prepared :as prepared]
   [datalevin.pull-wire :as wire]
   [datalevin.read-encode :as enc]
   [datalevin.storage :as storage]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u :refer [cond+]])
  (:import
   [datalevin.db DB]
   [datalevin.utl LRUCache]
   [datalevin.datom Datom]
   [datalevin.storage Store]
   [java.util.concurrent.atomic AtomicReference]
   [datalevin.pull_parser PullAttr PullPattern]))

(declare pull-impl attrs-frame ref-frame ->ReverseAttrsFrame)

(defn- first-seq [xs] (if (nil? xs) nil (first xs)))

(defn- next-seq [xs] (if (nil? xs) nil (next xs)))

(defn- conj-seq [xs x] (if (nil? xs) (list x) (cons x xs)))

(defn- assoc-some! [m k v] (if (nil? v) m (assoc! m k v)))

(defn- conj-some! [xs v] (if (nil? v) xs (conj! xs v)))

(defrecord Context [db visitor])

(deftype ^:no-doc FlatPattern [^objects names ^longs aids schema id?
                               ^objects keys layout])

(deftype ^:no-doc CachedPattern [schema pattern flat deps])

(defn- flat-pattern
  [schema ^PullPattern pattern]
  (when (and (not (.-wildcard? pattern))
             (empty? (.-reverse-attrs pattern))
             (every? (fn [^PullAttr attr]
                       (let [name (.-name attr)]
                         (and (keyword? name)
                              (= name (.-as attr))
                              (nil? (.-default attr))
                              (identical? identity (.-xform attr))
                              (not (.-multival? attr))
                              (not (.-ref? attr))
                              (or (= name :db/id)
                                  (integer? (:db/aid (get schema name)))))))
                     (.-attrs pattern)))
    (let [names (mapv :name (.-attrs pattern))
          id?   (boolean (some #{:db/id} names))
          names (filterv #(not= :db/id %) names)]
      (FlatPattern. (object-array names)
                    (long-array (map #(:db/aid (get schema %)) names))
                    schema id? (object-array (map b/serialize names))
                    (wire/layout (into (if id? [:db/id] []) names))))))

(defn visit
  [^Context context pattern e a v]
  (when-some [visitor (.-visitor context)]
    (visitor pattern e a v)))

(defprotocol IFrame
  (-merge [this result])
  (-run [this context]))

(defrecord ResultFrame [value datoms])

(defrecord MultivalAttrFrame [acc ^PullAttr attr datoms]
  IFrame
  (-run [_ _]
    (loop [acc    acc
           datoms datoms]
      (cond+
        :let [^Datom datom (first-seq datoms)]

        (or (nil? datom) (not= (.-a datom) (.-name attr)))
        [(ResultFrame. (not-empty (persistent! acc)) (or datoms ()))]

        ;; got limit, skip rest of the datoms
        (and (.-limit attr)
             (>= (count acc) ^long (.-limit attr)))
        (loop [datoms datoms]
          (let [^Datom datom (first-seq datoms)]
            (if (or (nil? datom) (not= (.-a datom) (.-name attr)))
              [(ResultFrame. (persistent! acc) (or datoms ()))]
              (recur (next-seq datoms)))))

        :else
        (recur (conj! acc (.-v datom)) (next-seq datoms))))))

(defrecord MultivalRefAttrFrame [seen recursion-limits acc pattern
                                 ^PullAttr attr datoms]
  IFrame
  (-merge [_ result]
    (MultivalRefAttrFrame.
      seen
      recursion-limits
      (conj-some! acc (.-value ^ResultFrame result))
      pattern
      attr
      (next-seq datoms)))
  (-run [this context]
    (cond+
      :let [^Datom datom (first-seq datoms)]

      (or (nil? datom) (not= (.-a datom) (.-name attr)))
      [(ResultFrame. (not-empty (persistent! acc)) (or datoms ()))]

      ;; got limit, skip rest of the datoms
      (and (.-limit attr)
           (>= (count acc) ^long (.-limit attr)))
      (loop [datoms datoms]
        (let [^Datom datom (first-seq datoms)]
          (if (or (nil? datom) (not= (.-a datom) (.-name attr)))
            [(ResultFrame. (persistent! acc) (or datoms ()))]
            (recur (next-seq datoms)))))

      :let [id (if (.-reverse? attr) (.-e datom) (.-v datom))]

      :else
      [this (ref-frame context seen recursion-limits pattern attr id)])))

(defrecord AttrsFrame [seen recursion-limits acc ^PullPattern pattern
                       ^PullAttr attr attrs datoms id]
  IFrame
  (-merge [_ result]
    (AttrsFrame.
      seen
      recursion-limits
      (assoc-some!
        acc (.-as attr) ((.-xform attr) (.-value ^ResultFrame result)))
      pattern
      (first-seq attrs)
      (next-seq attrs)
      (not-empty (or (.-datoms ^ResultFrame result) (next-seq datoms)))
      id))
  (-run [_ context]
    (loop [acc    acc
           attr   attr
           attrs  attrs
           datoms datoms]
      (cond+
        ;; exit
        (and (nil? datoms)
             (nil? attr))
        [(->ReverseAttrsFrame seen recursion-limits acc pattern
                              (first-seq (.-reverse-attrs pattern))
                              (next-seq (.-reverse-attrs pattern)) id)]

        ;; :db/id
        (and (some? attr)
             (= :db/id (.-name attr)))
        (recur (assoc! acc (.-as attr) ((.-xform attr) id))
               (first-seq attrs) (next-seq attrs) datoms)

        :let [^Datom datom (first-seq datoms)
              aid #(-> (.-db ^Context context) db/-schema % :db/aid)
              cmp          (when (and datom
                                      attr)
                             (compare (aid (.-name attr)) (aid (.-a datom))))
              attr-ahead?  (or (nil? attr) (and cmp
                                                (pos? ^long cmp)))
              datom-ahead? (or (nil? datom) (and cmp
                                                 (neg? ^long cmp)))]

        ;; wildcard
        (and (.-wildcard? pattern)
             (some? datom)
             attr-ahead?)
        (let [datom-attr (dpp/parse-attr-name (.-db ^Context context)
                                              (.-a datom))]
          (recur acc datom-attr (when attr (conj-seq attrs attr)) datoms))

        ;; advance datom
        attr-ahead?
        (recur acc attr attrs (next-seq datoms))

        :do (visit context :db.pull/attr id (.-name attr) nil)

        ;; advance attr
        (and datom-ahead?
             (nil? attr))
        (recur acc (first-seq attrs) (next-seq attrs) datoms)

        ;; default
        (and datom-ahead?
             (some? (.-default attr)))
        (recur (assoc! acc (.-as attr) (.-default attr))
               (first-seq attrs) (next-seq attrs) datoms)

        ;; xform
        datom-ahead?
        (if-some [value ((.-xform attr) nil)]
          (recur (assoc! acc (.-as attr) value) (first-seq attrs)
                 (next-seq attrs) datoms)
          (recur acc (first-seq attrs) (next-seq attrs) datoms))

        ;; matching attr
        (and (.-multival? attr)
             (.-ref? attr))
        [(AttrsFrame. seen recursion-limits acc pattern attr attrs datoms id)
         (MultivalRefAttrFrame. seen recursion-limits (transient [])
                                pattern attr datoms)]

        (.-multival? attr)
        [(AttrsFrame. seen recursion-limits acc pattern attr attrs datoms id)
         (MultivalAttrFrame. (transient []) attr datoms)]

        (.-ref? attr)
        [(AttrsFrame. seen recursion-limits acc pattern attr attrs datoms id)
         (MultivalRefAttrFrame.
           seen recursion-limits (transient {}) pattern attr datoms)]

        :else
        (recur
          (assoc! acc (.-as attr) ((.-xform attr) (.-v datom)))
          (first-seq attrs) (next-seq attrs) (next-seq datoms))))))

(defrecord ReverseAttrsFrame [seen recursion-limits acc pattern
                              ^PullAttr attr attrs id]
  IFrame
  (-merge [_ result]
    (ReverseAttrsFrame.
      seen
      recursion-limits
      (assoc-some!
        acc (.-as attr) ((.-xform attr) (.-value ^ResultFrame result)))
      pattern
      (first-seq attrs)
      (next-seq attrs)
      id))
  (-run [_ context]
    (loop [acc   acc
           attr  attr
           attrs attrs]
      (cond+
        (nil? attr)
        [(ResultFrame. (not-empty (persistent! acc)) nil)]

        :let [name   (.-name attr)
              datoms (db/-av-datoms (.-db ^Context context) name id)]

        :do (visit context :db.pull/reverse nil name id)

        (and (empty? datoms)
             (some? (.-default attr)))
        (recur (assoc! acc (.-as attr) (.-default attr))
               (first-seq attrs) (next-seq attrs))

        (empty? datoms)
        (recur acc (first-seq attrs) (next-seq attrs))

        (.-component? attr)
        [(ReverseAttrsFrame. seen recursion-limits acc pattern attr attrs id)
         (ref-frame context seen recursion-limits pattern attr
                    (.-e ^Datom (first-seq datoms)))]

        :else
        [(ReverseAttrsFrame. seen recursion-limits acc pattern attr attrs id)
         (MultivalRefAttrFrame.
           seen recursion-limits (transient []) pattern attr datoms)]))))

(defn- auto-expanding?
  [^PullAttr attr]
  (or
    (.-recursive? attr)
    (and
      (.-component? attr)
      (.-wildcard? ^PullPattern (.-pattern attr)))))

(defn ref-frame
  [context seen recursion-limits pattern ^PullAttr attr id]
  (cond+
    (not (auto-expanding? attr))
    (attrs-frame context seen recursion-limits (.-pattern attr) id)

    (seen id)
    (ResultFrame. {:db/id id} nil)

    :let [lim (recursion-limits attr)]

    (and lim
         (<= ^long lim 0))
    (ResultFrame. nil nil)

    :let [seen' (conj seen id)
          recursion-limits'
          (cond
            lim (update recursion-limits attr dec)

            (.-recursion-limit attr)
            (assoc recursion-limits attr (dec ^long (.-recursion-limit attr)))
            :else recursion-limits)]

    :else
    (attrs-frame context seen' recursion-limits'
                 (if (.-recursive? attr) pattern (.-pattern attr)) id)))

(defn attrs-frame
  [^Context context seen recursion-limits ^PullPattern pattern id]
  (let [datoms
        (cond+
          (.-wildcard? pattern)
          (db/-e-datoms (.-db context) id)

          (nil? (.-first-attr pattern))
          nil

          :else
          (db/-range-datoms
            (.-db context) :eav
            (dd/datom id (.-name ^PullAttr (.-first-attr pattern)) nil c/tx0)
            (dd/datom id (.-name ^PullAttr (.-last-attr pattern)) nil
                      c/txmax)))]
    (when (.-wildcard? pattern)
      (visit context :db.pull/wildcard id nil nil))
    (AttrsFrame.
      seen
      recursion-limits
      (transient {})
      pattern
      (first-seq (.-attrs pattern))
      (next-seq (.-attrs pattern))
      datoms
      id)))

(defn- pull-flat
  [^Context context ^PullPattern pattern ^FlatPattern flat eid]
  (timeout/assert-time-left)
  (let [^objects names (.-names flat)
        ^longs aids    (.-aids flat)
        schema         (.-schema flat)
        n              (alength names)
        datoms
        (when (pos? n)
          (db/-range-datoms
            (.-db context) :eav
            (dd/datom eid (.-name ^PullAttr (.-first-attr pattern)) nil c/tx0)
            (dd/datom eid (.-name ^PullAttr (.-last-attr pattern)) nil
                      c/txmax)))
        result
        (loop [index  0
               datoms (seq datoms)
               acc    (if (.-id? flat)
                        (transient {:db/id eid})
                        (transient {}))]
          (if (and (< index n)
                   datoms)
            (let [name         (aget names index)
                  ^Datom datom (first datoms)]
              (if (= name (.-a datom))
                (recur (inc index) (next datoms)
                       (assoc! acc name (.-v datom)))
                ;; Matching attributes need no schema lookup. Compare
                ;; IDs only when skipping an absent or unrequested field.
                (if (< (aget aids index)
                       (long (:db/aid (get schema (.-a datom)))))
                  (recur (inc index) datoms acc)
                  (recur index (next datoms) acc))))
            (not-empty (persistent! acc))))]
    (timeout/assert-time-left)
    result))

(defn pull-impl
  [parsed-opts id]
  (let [{^Context context     :context
         ^PullPattern pattern :pattern
         flat                 :flat} parsed-opts]
    (when-some [eid (db/entid (.-db context) id)]
      (if (and flat
               (nil? (.-visitor context)))
        (pull-flat context pattern flat eid)
        (let [initial-stack (list (attrs-frame context #{} {} pattern eid))
              deadline      timeout/*deadline*]
          (loop [stack initial-stack]
            (timeout/assert-time-left deadline)
            (cond+
              :let [last   (first-seq stack)
                    stack' (next-seq stack)]

              (not (instance? ResultFrame last))
              (recur (reduce conj-seq stack' (-run last context)))

              (nil? stack')
              (.-value ^ResultFrame last)

              :let [penultimate (first-seq stack')
                    stack''     (next-seq stack')]

              :else
              (recur (conj-seq stack'' (-merge penultimate last))))))))))

(defn- cached-pattern
  ^CachedPattern [^DB db pattern]
  (let [store                 (.-store db)
        _                     (when (instance? Store store)
                                (storage/maybe-ensure-current! store))
        ^LRUCache c           (.-pull-patterns db)
        schema                (db/-schema db)
        ^CachedPattern cached (.get c pattern)]
    (if (and cached
             (identical? schema (.-schema cached)))
      cached
      (let [parsed (dpp/parse-pattern db pattern)
            res    (CachedPattern. schema parsed (flat-pattern schema parsed)
                                   (delay (dpp/pattern-deps parsed)))]
        (.put c pattern res)
        res))))

(defn pattern-deps
  "Reuse schema-checked pull parsing and dependency analysis without allocating
  an execution context. Dependencies are realized only for query result
  caching."
  [db pattern]
  @(.-deps (cached-pattern db pattern)))

(defn parse-opts
  ([^DB db pattern] (parse-opts db pattern nil))
  ([^DB db pattern {:keys [visitor]}]
   (let [cached (cached-pattern db pattern)]
     {:pattern (.-pattern cached)
      :flat    (.-flat cached)
      :context (Context. db visitor)})))

(defn pull*
  "Supported opts:

   :visitor a fn of 4 arguments, will be called for every entity/attribute pull
   touches

   (:db.pull/attr     e   a   nil) - when pulling a normal attribute, no matter
   if it has value or not
   (:db.pull/wildcard e   nil nil) - when pulling every attribute on an entity
   (:db.pull/reverse  nil a   v  ) - when pulling reverse attribute"
  ([^DB db pattern id] (pull* db pattern id {}))
  ([^DB db pattern id {:keys [timeout] :as opts}]
   {:pre [(db/db? db)]}
   (if (and (nil? timeout)
            (nil? timeout/*deadline*))
     (pull-impl (parse-opts db pattern opts) id)
     (binding [timeout/*deadline* (timeout/to-deadline timeout)]
       (pull-impl (parse-opts db pattern opts) id)))))

(defn- remote-pull-result
  [db operation pattern ids opts execute]
  ;; Random transforms and qualified implementations can change without a write.
  ;; Inspect nested patterns as well as the root pull attributes.
  (if (some #(and (symbol? %)
                  (or (namespace %) (#{'rand 'rand-int} %)))
            (tree-seq coll? seq pattern))
    (execute)
    (db/cached-remote-read (.-store ^DB db) [operation pattern ids (or opts {})]
                           #(db/db? db) execute)))

(defn pull
  ([db pattern id opts]
   (let [store (.-store ^DB db)]
     (if (and (db/remote-store? store)
              (not (db/pending-tx-cache? db)))
       (remote-pull-result db :pull pattern id opts
                           #(i/pull store pattern id opts))
       (pull* db pattern id opts))))
  ([db pattern id]
   (pull db pattern id {})))

(defn read-result
  "Prepare a scalar pull for direct storage encoding. Other patterns, custom
  codecs, deadlines and transaction overlays retain the ordinary pull path."
  [^DB db pattern id {:keys [visitor timeout] :as opts}]
  (let [store (.-store db)]
    (if (and (instance? Store store)
             (nil? visitor)
             (nil? timeout)
             (nil? timeout/*deadline*)
             (not (db/pending-tx-cache? db)))
      (let [_ (storage/maybe-ensure-current! store)
            {^FlatPattern flat :flat :as parsed}
            (parse-opts db pattern opts)]
        (if (and flat
                 (< (alength ^objects (.-names flat))
                    (long c/+wire-datom-batch-size+))
                 (not-any?
                   #(cd/custom-type? (idx/value-type (get (.-schema flat) %)))
                   (.-names flat)))
          (when-some [eid (db/entid db id)]
            (enc/read-result
              #(storage/write-entity! store % eid (.-keys flat) (.-aids flat)
                                      (.-id? flat))))
          (pull-impl parsed id)))
      (pull db pattern id opts))))

(deftype ^:no-doc PreparedPatternState [schema db parsed direct?])

(defn pull-reader
  "Prepare a pull's fixed pattern and options. Retain its parsed projection
  and context while the schema and DB view match; never retain a snapshot."
  ([pattern opts] (pull-reader pattern opts nil))
  ([pattern {:keys [visitor timeout] :as opts} response-writer]
   (let [state (AtomicReference.)]
     (fn [^DB db id encoded?]
       (when response-writer (wire/begin-response! response-writer))
       (let [store  (.-store db)

             _      (when (instance? Store store)
                      (storage/maybe-ensure-current! store))

             schema (db/-schema db)
             ^PreparedPatternState previous
             (.get state)
             ^PreparedPatternState current
             (if (and previous
                      (identical? db (.-db previous))
                      (identical? schema (.-schema previous)))
               previous
               (let [parsed
                     (if (and previous
                              (identical? schema (.-schema previous)))
                       (assoc (.-parsed previous) :context
                              (Context. db visitor))
                       (parse-opts db pattern opts))
                     ^FlatPattern flat (:flat parsed)
                     direct?
                     (and flat
                          (nil? visitor)
                          (nil? timeout)
                          (< (alength ^objects (.-names flat))
                             (long c/+wire-datom-batch-size+))
                          (not-any? #(cd/custom-type?
                                       (idx/value-type (get schema %)))
                                    (.-names flat)))
                     current
                     (PreparedPatternState. schema db parsed direct?)]
                 (.set state current)
                 current))
             parsed (.-parsed current)]
         (if (and encoded?
                  (.-direct? current)
                  (instance? Store store)
                  (nil? timeout/*deadline*)
                  (not (db/pending-tx-cache? db)))
           (when-some [eid (db/entid db id)]
             (let [^FlatPattern flat (:flat parsed)
                   writer            (when (.-layout flat) response-writer)]
               (when writer (wire/select-layout! writer (.-layout flat)))
               (enc/read-result
                 #(storage/write-entity! store % eid (.-keys flat)
                                         (.-aids flat) (.-id? flat) writer))))
           (if (and (nil? timeout)
                    (nil? timeout/*deadline*))
             (pull-impl parsed id)
             (binding [timeout/*deadline* (timeout/to-deadline timeout)]
               (pull-impl parsed id)))))))))

(defn prepare-pull
  "Prepare a reusable pull for a DB view. Execute it with an entity ID or
  lookup reference. Schema changes refresh the projection automatically.
  Options and result semantics are the same as `pull`.
  Repeated preparations with the same pattern and options share one reader,
  so a preparation made outside a transaction can be reused inside one
  without re-parsing."
  ([db pattern] (prepare-pull db pattern nil))
  ([^DB db pattern opts]
   {:pre [(db/db? db)]}
   (let [store (.-store db)]
     (if (and (db/remote-prepared-store? store)
              (not (db/pending-tx-cache? db)))
       (let [remote (i/prepare-remote-read store :pull [pattern nil opts])]
         (prepared/prepared-read
           (fn [id]
             (remote-pull-result db :pull pattern id opts #(remote id)))))
       (let [^LRUCache cache (.-pull-readers db)
             k               [pattern opts]
             reader          (or (.get cache k)
                                 (let [r (pull-reader pattern opts)]
                                   (parse-opts db pattern opts)
                                   (.put cache k r)
                                   r))]
         (prepared/prepared-read #(reader db % false)
                                 #(reader %1 %2 false)))))))

(defn pull-many*
  ([^DB db pattern ids] (pull-many* db pattern ids {}))
  ([^DB db pattern ids {:keys [timeout] :as opts}]
   {:pre [(db/db? db)]}
   (binding [timeout/*deadline* (timeout/effective-deadline timeout)]
     (let [store (.-store db)

           _     (when (instance? Store store)
                   (storage/maybe-ensure-current! store))

           {^FlatPattern flat :flat :as parsed-opts}
           (parse-opts db pattern opts)]
       (if (and flat
                (nil? (:visitor opts))
                (instance? Store store)
                (not (db/pending-tx-cache? db)))
         (storage/select-entities store (mapv #(db/entid db %) ids)
                                  (.-names flat) (.-aids flat) (.-id? flat))
         (mapv #(pull-impl parsed-opts %) ids))))))

(defn pull-many
  ([db pattern id opts]
   (let [store (.-store ^DB db)]
     (if (and (db/remote-store? store)
              (not (db/pending-tx-cache? db)))
       (remote-pull-result
         db :pull-many pattern id opts #(i/pull-many store pattern id opts))
       (pull-many* db pattern id opts))))
  ([db pattern id]
   (pull-many db pattern id {})))
