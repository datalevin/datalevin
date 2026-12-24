(ns datalevin.rules.planning-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datalevin.rules :as rules]
   [datalevin.rules.eav-specialize :as eav]))

(deftest binary-recursive-rule-shapes
  (let [base         '[(path ?a ?b) [?b :edge ?a]]
        transitive   '[(path ?x ?y) (path ?z ?y) [?z :edge ?x]]
        synchronized '[(path ?x ?y) [?x :left ?u] (path ?u ?v) [?v :right ?y]]
        context      (fn [branches] {:rules {'path branches}})]
    (testing "the first branch names the output, regardless of edge direction"
      (doseq [[branch recognize]
              [[transitive eav/transitive-eav-rule-plan]
               [synchronized eav/synchronized-eav-rule-plan]]]
        (let [plan (recognize (context [base branch]) 'path)]
          (is (= (assoc plan :head-vars '[?x ?y])
                 (recognize (context [branch base]) 'path)))
          (is (= '[?a ?b] (:head-vars plan)))
          (is (= 1 (:entity-pos (or (:base plan) plan)))))))
    (testing "additional constraints must survive general evaluation"
      (doseq [branch
              [base
               (conj transitive '[(pos? ?z)])
               (assoc transitive 1 '($other path ?z ?y))
               (assoc transitive 2 '[?z :other ?x])
               (assoc synchronized 2 '(path ?v ?u))
               (assoc synchronized 2 '(path ?u ?u))]]
        (let [ctx (context [base branch])]
          (is (nil? (eav/transitive-eav-rule-plan ctx 'path)))
          (is (nil? (eav/synchronized-eav-rule-plan ctx 'path))))))))

(deftest expanded-alternatives-preserve-source-and-branch-boundaries
  (let [program '[[(visible ?x) [?x :active true]]
                  [(visible ?x) [?x :member true] [?x :enabled true]]]
        context {:rules (rules/parse-rules program)}]
    (is (= '[(or-join [?e] [$src ?e :active true]
                      (and [$src ?e :member true] [$src ?e :enabled true]))]
           (rules/expand-nonrecursive-rule-call-for-planning
             context '($src visible ?e))))))
