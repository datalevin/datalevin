(defproject datalevin.jepsen "0.1.0-SNAPSHOT"
  :description "Jepsen tests for Datalevin HA"
  :url "https://github.com/datalevin/datalevin"
  :license {:name "EPL-1.0"
            :url  "https://www.eclipse.org/legal/epl-1.0/"}
  :managed-dependencies [;; JRaft's logging adapter needs this for Logback 1.6.
                         [com.alipay.sofa.common/sofa-common-tools "2.1.1"]
                         [com.fasterxml.jackson.core/jackson-annotations "2.23"]
                         [com.fasterxml.jackson.core/jackson-core "2.23.0"]]
  :dependencies [[org.clojure/clojure "1.12.8"]
                 [jepsen "0.3.16"]
                 [com.alipay.sofa/jraft-core "1.4.1"
                  :exclusions [org.rocksdb/rocksdbjni]]
                 [com.cognitect/transit-clj "1.2.372"]
                 [com.github.clj-easy/graal-build-time "1.0.6"]
                 [com.github.luben/zstd-jni "1.6.0-1"]
                 [com.taoensso/nippy "3.10.1"]
                 [com.taoensso/timbre "6.8.0"]
                 [io.github.nextjournal/markdown "0.7.232"]
                 [metosin/jsonista "1.0.2"]
                 [nrepl/bencode "1.2.0"]
                 [org.babashka/sci "0.15.60"]
                 [org.bouncycastle/bcprov-jdk18on "1.87"]
                 [org.clojure/tools.cli "1.4.256"]
                 [org.clojars.huahaiy/dtlvnative-macosx-arm64 "1.2.10"]
                 [org.clojars.huahaiy/dtlvnative-linux-arm64 "1.2.10"]
                 [org.clojars.huahaiy/dtlvnative-linux-x86_64 "1.2.10"]
                 [org.clojars.huahaiy/dtlvnative-windows-x86_64 "1.2.10"]
                 [org.eclipse.collections/eclipse-collections "13.0.0"]
                 [org.roaringbitmap/RoaringBitmap "1.6.32"]
                 [me.lemire.integercompression/JavaFastPFOR "0.3.16"]
                 [org.slf4j/slf4j-api "2.0.20"]
                 [ch.qos.logback/logback-classic "1.6.8"]]
  :source-paths ["src" "../src"]
  :java-source-paths ["src/java" "../src/java"]
  :resource-paths ["resources" "../resources"]
  :test-paths ["test"]
  :main datalevin.jepsen.cli
  :repl-options {:init-ns datalevin.jepsen.cli}
  :global-vars {*print-namespace-maps* false
                *unchecked-math*       :warn-on-boxed
                *warn-on-reflection*   true}
  :jvm-opts ["-Djava.awt.headless=true"
             "-Dclojure.compiler.direct-linking=true"
             "--enable-native-access=ALL-UNNAMED"
             "--add-opens=java.base/java.lang=ALL-UNNAMED"
             "--add-opens=java.base/java.util=ALL-UNNAMED"
             "--add-opens=java.base/java.nio=ALL-UNNAMED"
             "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"]
  :javac-options ["--release" "21"])
