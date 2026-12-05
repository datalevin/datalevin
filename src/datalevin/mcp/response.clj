;;
;; Copyright (c) Huahai Yang. All rights reserved.
;; The use and distribution terms for this software are covered by the
;; Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
;; which can be found in the file LICENSE at the root of this distribution.
;; By using this software in any fashion, you are agreeing to be bound by
;; the terms of this license.
;; You must not remove this notice, or any other, from this software.
;;
(ns ^:no-doc datalevin.mcp.response
  "Format MCP tool results and errors within the session response limits."
  (:require
   [datalevin.json-convert :as jc]
   [datalevin.util :refer [raise]]))

(defn- result-collection
  [x]
  (or (vector? x)
      (list? x)
      (set? x)
      (seq? x)
      (instance? java.util.Collection x)))

(defn- result-size
  [x]
  (cond
    (map? x) (count x)
    (instance? java.util.Map x) (.size ^java.util.Map x)
    (result-collection x) (count x)
    :else nil))

(defn- take-result-items
  [x n]
  (cond
    (vector? x)                        (vec (take n x))
    (list? x)                          (vec (take n x))
    (set? x)                           (vec (take n x))
    (seq? x)                           (vec (take n x))
    (instance? java.util.Collection x) (vec (take n x))
    :else                              x))

(defn- preview-result
  [x limits]
  (let [{:keys [preview-items preview-map-entries preview-chars]} limits]
    (cond
      (string? x)
      (if (and preview-chars
               (> (long (count x))
                  (long preview-chars)))
        (str (subs x 0 preview-chars) "...")
        x)

      (map? x)
      (into {} (take preview-map-entries x))

      (instance? java.util.Map x)
      (into {} (take preview-map-entries (into {} x)))

      (result-collection x)
      (take-result-items x preview-items)

      :else x)))

(defn- add-truncation
  [structured truncation]
  (-> structured
      (update "meta" #(merge {"truncated" true} (or % {})))
      (update-in ["meta" "truncations"] (fnil conj []) truncation)))

(defn- result-byte-truncation?
  [truncation]
  (and (= "bytes" (get truncation "kind"))
       (= "result" (get truncation "path"))))

(defn- set-result-byte-truncation
  [structured mode limits]
  (let [limit      (:max-response-bytes limits)
        truncation {"kind"  "bytes"
                    "path"  "result"
                    "limit" limit
                    "mode"  mode}]
    (-> structured
        (update "meta" #(merge {"truncated" true} (or % {})))
        (update-in ["meta" "truncations"]
                   (fn [truncations]
                     (let [truncations (vec (or truncations []))]
                       (if (some result-byte-truncation? truncations)
                         (mapv #(if (result-byte-truncation? %)
                                  truncation
                                  %)
                               truncations)
                         (conj truncations truncation))))))))

(defn- fits-byte-limit?
  [value limits]
  (letfn [(result-too-large? [^Throwable t]
            (loop [e t]
              (when e
                (let [data (ex-data e)]
                  (if (= :result-too-large (:code data))
                    true
                    (recur (.getCause e)))))))]
    (try
      (jc/write-json-ready-string value limits)
      true
      (catch Throwable t
        (if (result-too-large? t)
          false
          (throw t))))))

(defn- maybe-truncate-result-items
  [structured limits]
  (let [limit  (:max-result-items limits)
        result (get structured "result")
        size   (result-size result)]
    (if (and limit
             (result-collection result)
             size
             (> (long size) (long limit)))
      (-> structured
          (assoc "result" (take-result-items result limit))
          (add-truncation {"kind"     "items"
                           "path"     "result"
                           "limit"    limit
                           "returned" limit
                           "original" size}))
      structured)))

(defn- maybe-truncate-result-bytes
  [structured limits]
  (if (fits-byte-limit? structured limits)
    structured
    (let [limit         (:max-response-bytes limits)
          current       (get structured "result")
          preview       (preview-result current limits)
          previewed     (-> structured
                            (assoc "result" preview)
                            (add-truncation {"kind"  "bytes"
                                             "path"  "result"
                                             "limit" limit
                                             "mode"  "preview"}))]
      (if (fits-byte-limit? previewed limits)
        previewed
        (-> structured
            (assoc "result" nil)
            (add-truncation {"kind"  "bytes"
                             "path"  "result"
                             "limit" limit
                             "mode"  "omitted"}))))))

(defn- prepare-tool-structured
  [structured limits]
  (if (contains? structured "result")
    (-> structured
        (maybe-truncate-result-items limits)
        (maybe-truncate-result-bytes limits))
    structured))

(defn- tool-summary
  [value summary]
  (cond-> {"summary" summary}
    (seq (get-in value ["meta" "truncations"]))
    (assoc "truncations" (get-in value ["meta" "truncations"]))))

(defn- tool-text
  [value limits]
  (if (seq (get-in value ["meta" "truncations"]))
    (jc/write-json-ready-string
      (tool-summary value "Result truncated.")
      limits)
    (jc/write-json-ready-string value limits)))

(defn- compact-tool-text
  [value is-error]
  (cond
    is-error "Tool error. See structuredContent."
    (seq (get-in value ["meta" "truncations"])) "Result truncated."
    :else "See structuredContent."))

(defn- tool-envelope
  [structured text is-error]
  (cond-> {"content"           [{"type" "text"
                                 "text" text}]
           "structuredContent" structured}
    is-error (assoc "isError" true)))

(defn- fit-tool-envelope
  [structured is-error wrap-fn limits]
  (let [full-response (tool-envelope
                        structured (tool-text structured limits) is-error)]
    (if (fits-byte-limit? (wrap-fn full-response) limits)
      full-response
      (let [compact-response
            (tool-envelope
              structured (compact-tool-text structured is-error) is-error)]
        (when (fits-byte-limit? (wrap-fn compact-response) limits)
          compact-response)))))

(defn- preview-tool-structured
  [structured limits]
  (let [current (get structured "result")
        preview (preview-result current limits)]
    (when (not= preview current)
      (-> structured
          (assoc "result" preview)
          (set-result-byte-truncation "preview" limits)))))

(defn- omit-tool-structured
  [structured limits]
  (-> structured
      (assoc "result" nil)
      (set-result-byte-truncation "omitted" limits)))

(defn tool-response
  [structured is-error wrap-fn limits]
  (let [structured (if is-error
                     (jc/json-ready structured)
                     (prepare-tool-structured structured limits))]
    (or (fit-tool-envelope structured is-error wrap-fn limits)
        (when (and (not is-error) (contains? structured "result"))
          (or (when-let [previewed (preview-tool-structured structured limits)]
                (fit-tool-envelope previewed false wrap-fn limits))
              (fit-tool-envelope (omit-tool-structured structured limits)
                                 false wrap-fn limits)))
        (raise "Result exceeds max-response-bytes limit."
               {:code  :result-too-large
                :kind  :bytes
                :limit (:max-response-bytes limits)}))))

(def ^:private public-tool-error-detail-keys
  {:field "field"
   :kind  "kind"
   :limit "limit"})

(defn- public-tool-error-detail-value
  [value]
  (cond
    (keyword? value) (name value)
    (string? value)  value
    (number? value)  value
    (instance? Boolean value) value
    :else nil))

(defn- public-tool-error-details
  [data]
  (into {}
        (keep
          (fn [[k out-key]]
            (when-let [value (public-tool-error-detail-value (get data k))]
              [out-key value])))
        public-tool-error-detail-keys))

(defn tool-error-structured
  [^clojure.lang.ExceptionInfo e]
  (let [data    (or (ex-data e) {})
        details (public-tool-error-details data)]
    (cond-> {"error" (or (.getMessage e) (str (class e)))
             "code"  (str (or (:code data) :tool-error))}
      (seq details) (assoc "details" details))))
