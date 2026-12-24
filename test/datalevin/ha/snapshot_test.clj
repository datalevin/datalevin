(ns datalevin.ha.snapshot-test
  (:require
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is]]
   [datalevin.ha.snapshot :as ha]
   [datalevin.kv.snapshot :as kv]
   [datalevin.util :as u]))

(deftest only-ha-copies-exclude-writer-locks-at-every-depth
  (let [root   (u/tmp-dir (str "snapshot-copy-" (random-uuid)))
        source (str (io/file root "source"))
        locks  ["write-protocol.lock" "wal-writer.lock"]]
    (try
      (u/create-dirs (str (io/file source "nested" "empty")))
      (doseq [dir ["" "nested"]
              name (conj locks "data.mdb")]
        (spit (io/file source dir name) name))
      (doseq [[dest copy! include-locks?]
              [["ha" ha/copy-dir-contents! false]
               ["kv" kv/copy-dir-contents! true]]]
        (let [path (io/file root dest)]
          (copy! source (str path))
          (is (.isDirectory (io/file path "nested" "empty")))
          (doseq [dir ["" "nested"]]
            (is (= "data.mdb" (slurp (io/file path dir "data.mdb"))))
            (doseq [name locks]
              (is (= include-locks? (.exists (io/file path dir name))))))))
      (finally (u/delete-files root)))))
