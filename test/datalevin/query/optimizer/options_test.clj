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
