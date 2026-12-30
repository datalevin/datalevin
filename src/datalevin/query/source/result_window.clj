(ns ^:no-doc datalevin.query.source.result-window
  "Owned, distinct result windows with bounded retained rows."
  (:require
   [datalevin.parser :as parser]
   [datalevin.query.execute.result :as result]
   [datalevin.query.source.control :as control]
   [datalevin.query.source.runtime :as rt]
   [datalevin.query.source.value :as value])
  (:import
   [datalevin.parser FindRel]
   [datalevin.utl QueryKey$KeyMap]
   [java.util Comparator PriorityQueue]))

(defn specification [parsed]
  (let [limit     (:qlimit parsed)
        offset    (or (:qoffset parsed) 0)
        names     (get-in parsed [:qreturn-map :symbols])
        positions (reduce (fn [m [i v]] (if (contains? m v) m (assoc m v i)))
                          {} (map-indexed vector
                                          (parser/find-vars (:qfind parsed))))]
    (when (and (instance? FindRel (:qfind parsed))
               (integer? limit)
               (<= 1 limit Long/MAX_VALUE)
               (integer? offset)
               (<= 0 offset Long/MAX_VALUE)
               (= (count names) (count (set names))))
      {:limit limit :offset offset
       :order (mapv (fn [[column direction]]
                      {:column (if (symbol? column) (positions column) column)
                                            :direction direction})
                    (partition 2 (:qorder parsed)))})))

(defn witnesses
  "Hidden columns that distinguish result rows until final projection.
  Aggregation has already consumed its witnesses before windowing."
  [parsed]
  (when (and (seq (:qwith parsed))
             (not-any? parser/aggregate?
                       (parser/find-elements (:qfind parsed))))
    (:qwith parsed)))

(defn collector!
  "Return a bounded collector for finite relational results, or nil.
  Nonaggregate rows are distinct on the complete find and witness tuple.
  Replaced rows release their charges. A planner that has already validated
  the projection width and window specification can supply them directly.
  :full? reports whether the collector holds limit + offset distinct rows."
  ([runtime parsed]
   (when-let [spec (specification parsed)]
     (collector! runtime
                 (+ (count (parser/find-elements (:qfind parsed)))
                    (count (witnesses parsed)))
                 spec)))
  ([runtime width {:keys [limit offset order]}]
    (let [width    (long width)
          ctl      (:control runtime)
          check!   #(control/check-active! ctl)
          capacity (+' (long limit) (long offset))
          cmp      (result/order-comps get [] (mapcat (juxt :column :direction)
                                                      order) check!)
          worst-first
          (reify Comparator
            (compare [_ a b] (.compare ^Comparator cmp (:key b)
                                       (:key a))))
          heap     (PriorityQueue. 1 worst-first)
          members  (QueryKey$KeyMap.)
          release! (fn [{:keys [tokens]}] (run! control/release! tokens))
          close    (fn []
                     ;; Polling rebalances the heap and checks cancellation.
                     (run! release! heap)
                     (.clear heap)
                     (.clear members))
          base
          (control/reserve! ctl {:retained-bytes (+ 4096 (* 128 width))})]
      (rt/own! runtime #(try (close) (finally (control/release! base))))
      {:add! (fn [row]
               (check!)
               (let [key (subvec row 0 width)]
                 (when (and (not (.containsKey members key))
                            (or (not (value/at-most? capacity (.size heap)))
                                (and (seq order)
                                     (neg? (.compare ^Comparator cmp key
                                                     (:key (.peek heap)))))))
                   (when (= (.size heap) capacity)
                     (let [old (.poll heap)] (.remove members (:key old))
                       (release! old)))
                   (let [token    (rt/charge-copy! runtime row)
                         overhead (try (control/reserve!
                                         ctl
                                         {:retained-bytes
                                          (value/indexed-row-charge width)})
                                       (catch Throwable e
                                         (control/release! token) (throw e)))]
                     (try
                       (let [owned (value/owned-copy row check!)
                             entry {:row owned :key (subvec owned 0 width)
                                    :tokens [token overhead]}]
                         (.add heap entry) (.put members (:key entry) entry))
                       (catch Throwable e (control/release! token)
                         (control/release! overhead) (throw e)))))))
       :full? (fn [] (check!) (value/at-most? capacity (.size heap)))
       :rows (fn [] (check!)
               (if (<= (.size heap) (long offset)) []
                   (mapv :row (iterator-seq (.iterator heap)))))})))
