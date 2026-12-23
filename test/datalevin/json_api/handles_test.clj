(ns datalevin.json-api.handles-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.json-api.handles :as handles]))

(deftest clearing-a-session-preserves-new-registrations
  (let [session (handles/new-session-state)
        old     (Object.)
        later   (Object.)
        add!    #(handles/register! session "search" :search %)
        before  (add! old)
        during  (atom nil)]
    (handles/clear-handles! session
                            (fn [_]
                              (reset! during (add! later))
                              true))
    (is (identical? later (handles/resolve-handle session @during)))
    (is (= @during (add! later)))
    (is (not= before (add! old)))
    (is (thrown-with-msg? Exception #"Invalid or expired handle"
          (handles/resolve-handle session before)))))
