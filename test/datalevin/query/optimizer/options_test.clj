(ns datalevin.query.optimizer.options-test
  (:require
   [clojure.test :refer [deftest is]]
   [datalevin.query.optimizer.options :as o]))

(deftest nested-overrides-preserve-the-callers-options
  (let [defaults o/*options*]
    (is (every? true? (vals defaults)))
    (o/with-options {:specialize-eav? false}
      (is (false? (o/enabled? :specialize-eav?)))
      (o/with-options {:magic-rewrite? false}
        (is (false? (o/enabled? :specialize-eav?)))
        (is (false? (o/enabled? :magic-rewrite?)))
        (is (true? (o/enabled? :compile-recursive-loops?))))
      (is (true? (o/enabled? :magic-rewrite?))))
    (is (identical? defaults o/*options*))))

(deftest unknown-options-fail-on-read-and-override
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"Unknown optimizer option :compile-row\?"
                        (o/enabled? :compile-row?)))
  (o/with-options {:compile-rows? false}
    (let [overrides {:compile-rows? true :compile-row? false}]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #":compile-row\?"
                            (o/with-options overrides
                              (is false "Invalid overrides ran the body"))))
      (is (false? (o/enabled? :compile-rows?))))))
