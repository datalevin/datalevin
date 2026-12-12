(ns ldbc-snb-bench.bi.dialogue
  (:require
   [datalevin.db :as db]
   [datalevin.interface :as i]
   [datalevin.query.optimizer.posting-sample :as posting]
   [datalevin.query.plan :as plan]
   [datalevin.timeout :as timeout]
   [datalevin.util :as u])
  (:import
   [java.util List]
   [org.eclipse.collections.impl.list.mutable FastList]
   [org.eclipse.collections.impl.map.mutable.primitive LongLongHashMap
    LongObjectHashMap]
   [org.eclipse.collections.impl.set.mutable.primitive LongHashSet]))

(def ^:private ^:const sample-size 128)
(def ^:private ^:const batch-size 16384)

(defn- sample-people [people]
  (let [keys (vec (sort people))
        rows (FastList.)]
    (doseq [rank (u/reservoir-sampling (count keys)
                                      (min sample-size (count keys)))]
      (.add rows (object-array [(nth keys (int rank))])))
    rows))

(defn- posting-count
  "Scale the sum of AVE posting lengths by the represented population."
  [database attr ^List rows index weight]
  (let [store (:store database)]
    (* (double weight)
       (reduce (fn [^double total ^objects row]
                 (timeout/assert-time-left)
                 (+ total (double (i/av-size store attr (aget row index)))))
               0.0 rows))))

(defn- estimate-cohort [database people reverse?]
  (let [^List sample (sample-people people)
        weight (/ (double (count people)) (max 1 (.size sample)))
        messages (posting-count database :message/hasCreator sample 0 weight)
        likes    (posting-count database :likes/person sample 0 weight)]
    (if reverse?
      (let [step (plan/map->LinkStep {:type :_ref :index 0
                                     :var '?message
                                     :attr :message/hasCreator})
            [^List rows msg-weight]
            (posting/sample-step database (i/schema (:store database))
                                 [sample weight] step sample-size)
            ;; A country with no sampled messages has no observed fanout.
            rows (or rows (FastList.))
            msg-weight (double (or msg-weight 0.0))
            replies (db/-eav-filter-presence-list
                      database rows 1 :message/replyOf)]
        {:messages messages :likes likes
         :replies (* msg-weight (.size ^List replies))
         :incoming-replies (posting-count database :message/replyOf
                                          rows 1 msg-weight)
         :incoming-likes (posting-count database :likes/message
                                        rows 1 msg-weight)})
      {:messages messages :likes likes})))

(defn- country-direction-cost [actor recipient]
  (let [{:keys [messages likes replies]} actor
        {targets :messages :keys [incoming-replies incoming-likes]} recipient]
    ;; Each forward probe reads an activity reference and follows its target
    ;; through author, city, country, and the country filter. A reverse probe
    ;; reads message postings first and follows the same lookup chain for
    ;; each incoming activity.
    (+ (min (+ (* 2.0 messages) (* 4.0 replies))
            (+ targets (* 5.0 incoming-replies)))
       (min (* 6.0 likes)
            (+ targets (* 5.0 incoming-likes))))))

(defn choose-plan
  "Price the four country scans against one participant activity scan."
  [database country1 country2 participants]
  (let [a (estimate-cohort database country1 true)
        b (estimate-cohort database country2 true)
        {:keys [messages likes]}
        (estimate-cohort database participants false)
        country-cost (+ (country-direction-cost a b)
                        (country-direction-cost b a))
        ;; Read each posting and probe its reference in EAV. Build one
        ;; owner entry per message and charge a membership check for each
        ;; like and each possible reply.
        index-cost (* 2.0 (+ messages likes))
        hash-cost  (+ messages messages likes)
        exact-cost (+ index-cost hash-cost)]
    {:scan (if (< exact-cost country-cost) :exact :country)
     :country-cost country-cost :exact-cost exact-cost
     :country-cohorts [a b] :participant-messages messages
     :participant-likes likes}))

(defn- add-partner!
  "Index one orientation of a friendship."
  [^LongObjectHashMap partners ^long person ^long other]
  (let [^LongHashSet allowed (or (.get partners person)
                                (let [keys (LongHashSet.)]
                                  (.put partners person keys)
                                  keys))]
    (.add allowed other)))

(defn- matched-pairs
  "Read the activity's message reference and test the exact friendship."
  [database ^List activity attr ^LongLongHashMap owners
   ^LongObjectHashMap partners]
  (loop [pos 0
         found (transient #{})]
    (if (< pos (.size activity))
      (let [_ (timeout/assert-time-left)
            end (min (.size activity) (+ pos batch-size))
            ^List rows (db/-eav-scan-v-list
                         database (.subList activity (int pos) (int end)) 1
                         [[attr {:skip? false :cache-eids? false}]])
            found
            (reduce (fn [out ^objects row]
                      (let [actor (long (aget row 0))
                            owner (.getIfAbsent owners (long (aget row 2)) -1)
                            ^LongHashSet allowed (.get partners actor)]
                        (if (.contains allowed owner)
                          (conj! out [actor owner])
                          out)))
                    found rows)]
        (recur end found))
      (persistent! found))))

(defn exact-pair-activity
  "Scan participant activity with one query-local message-owner hash join."
  [database friendships people]
  (let [partners (LongObjectHashMap.)
        keys     (FastList.)]
    (doseq [[a b] friendships]
      (add-partner! partners (long a) (long b))
      (add-partner! partners (long b) (long a)))
    (doseq [p people] (.add keys (object-array [p])))
    (let [^List messages (db/-val-eq-scan-e-list
                           database keys 0 :message/hasCreator)
          owners (LongLongHashMap.)]
      (doseq [^objects row messages]
        (.put owners (long (aget row 1)) (long (aget row 0))))
      [(matched-pairs database messages :message/replyOf owners partners)
       (matched-pairs database (db/-val-eq-scan-e-list
                                 database keys 0 :likes/person)
                      :likes/message owners partners)])))
