(def version "1.2.13")

(def common-uberjar-exclusions
  [#"datalevin/tx_state([$_.]|$)"
   #"datalevin/tx_state/(kv|view)([/$_.]|$)"
   #"datalevin/tx_state/[A-Z][^/]*\.class$"
   #"datalevin/tx_group/(Receipt|Deferred)\.class$"
   #"datalevin/binding/cpp/IPendingReader\.class$"
   #"datalevin/tx_group/test_support"
   #"datalevin/tx_group/batch/(env|private|recovery)([/$_.]|$)"
   #"pod.huahaiy.datalevin-test"
   #"^datalevin/client_recovery_chaos([$_.]|$)"
   #"rust/target/"
   #"rust/fuzz/target/"
   #"rust/test-adapter/target/"
   #"^META-INF/maven/.*"
   #"^META-INF/leiningen/.*/project\.clj$"
   #"^META-INF/leiningen/.*/README(\.[^/]+)?$"
   #"^com/caucho/hessian/test/.*"
   #"^org/bouncycastle/util/test/.*"])

(defproject datalevin version
  :description "A simple, fast and versatile Datalog database"
  :url "https://github.com/datalevin/datalevin"
  :license {:name "EPL-2.0"
            :url  "https://www.eclipse.org/legal/epl-2.0/"}
  :managed-dependencies
  [[babashka/babashka.pods "0.2.0"]
   [com.alipay.sofa/jraft-core "1.4.1"]
   [com.cognitect/transit-clj "1.2.372"]
   [com.fasterxml.jackson.core/jackson-core "2.23.0"]
   [com.github.clj-easy/graal-build-time "1.0.6"]
   [com.taoensso/nippy "3.10.1"]
   [com.taoensso/timbre "6.8.0"]
   [joda-time/joda-time "2.15.2"]
   [me.lemire.integercompression/JavaFastPFOR "0.3.16"]
   [metosin/jsonista "1.0.2"]
   [io.github.nextjournal/markdown "0.7.232"]
   [nrepl/bencode "1.2.0"]
   [org.babashka/sci "0.15.60"]
   [org.bouncycastle/bcprov-jdk18on "1.87"]
   [org.clojure/clojure "1.12.8"]
   [org.clojure/tools.cli "1.4.256"]
   [org.clojure/test.check "1.1.3"]
   [org.eclipse.collections/eclipse-collections "13.0.0"]
   [org.clojars.huahaiy/dtlvnative-macosx-arm64 "1.2.10"]
   [org.clojars.huahaiy/dtlvnative-linux-arm64 "1.2.10"]
   [org.clojars.huahaiy/dtlvnative-linux-x86_64 "1.2.10"]
   [org.clojars.huahaiy/dtlvnative-windows-x86_64 "1.2.10"]
   [org.roaringbitmap/RoaringBitmap "1.6.32"]
   [com.github.luben/zstd-jni "1.6.0-1"]]
  :dependencies
  [[org.clojure/clojure :scope "provided"]
   [com.alipay.sofa/jraft-core :exclusions [org.rocksdb/rocksdbjni]]
   [org.clojars.huahaiy/dtlvnative-macosx-arm64]
   [org.clojars.huahaiy/dtlvnative-linux-arm64]
   [org.clojars.huahaiy/dtlvnative-linux-x86_64]
   [org.clojars.huahaiy/dtlvnative-windows-x86_64]
   [com.github.clj-easy/graal-build-time]
   [com.taoensso/nippy]
   [com.taoensso/timbre]
   [org.babashka/sci]
   [nrepl/bencode]
   [org.clojure/tools.cli]
   [org.bouncycastle/bcprov-jdk18on]
   [metosin/jsonista]
   [io.github.nextjournal/markdown]
   [babashka/babashka.pods]
   [org.roaringbitmap/RoaringBitmap]
   [org.eclipse.collections/eclipse-collections]
   [me.lemire.integercompression/JavaFastPFOR]
   [com.cognitect/transit-clj]
   [com.github.luben/zstd-jni]
   ]
  ;; `test-src` holds the cross-language adapter and WAL validation harness.
  ;; It stays a source path so the sibling dtlvtest harness can
  ;; resolve it through `checkouts/datalevin`, but it is excluded from the
  ;; published jars below.
  :source-paths ["src" "test" "test-src"]
  :java-source-paths ["src/java"]
  ;; :aot :all
  :profiles
  {:uberjar        {:main datalevin.main
                    :aot  [datalevin.main]}
   :core-release   {:java-source-paths ^:replace ["src/java/datalevin/llm"
                                                  "src/java/datalevin/cpp"
                                                  "src/java/datalevin/ha"
                                                  "src/java/datalevin/io"
                                                  "src/java/datalevin/search"
                                                  "src/java/datalevin/utl"
                                                  "src/java/org"]
                    ;; This root-level bridge class is required by Clojure
                    ;; namespaces as well as the separately built Java API.
                    :javac-options ["src/java/datalevin/NativeValue.java"]}
   :native-uberjar {:aot          [datalevin.main],
                    :uberjar-name "main.uberjar.jar"}
   :test0-uberjar  {:main         datalevin.test0
                    :aot          [datalevin.test0],
                    :jar-inclusions
                    [#"_test" #"\/test\/" #"test\d" #"\/data\.json" #"all\.json"
                     #"\.csv" #"\.edn" #"\.txt" #"datalevin/test_adapter"]
                    ;; Native tests need the adapters, while published jars do
                    ;; not. Preserve all other exclusions, including Lein's.
                    :uberjar-exclusions
                    ~(with-meta
                       (into (:uberjar-exclusions
                               leiningen.core.project/defaults)
                             common-uberjar-exclusions)
                       {:replace true})
                    :uberjar-name "test0.uberjar.jar"}
   :dev            {:main         datalevin.test0
                    :dependencies [[org.clojure/test.check]]}}
  :global-vars {*print-namespace-maps* false
                *unchecked-math*       :warn-on-boxed
                *warn-on-reflection*   true}
  :jvm-opts ["-XX:+IgnoreUnrecognizedVMOptions"
             "-Xlint:all"
             "-Dclojure.compiler.direct-linking=true"
             "--enable-native-access=ALL-UNNAMED"
             "--add-opens=java.base/java.lang=ALL-UNNAMED"
             "--add-opens=java.base/java.util=ALL-UNNAMED"
             "--add-opens=java.base/java.nio=ALL-UNNAMED"
             "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"]
  :javac-options ["--release" "21"]
  :jar-exclusions [#"datalevin/tx_state([$_.]|$)"
                   #"datalevin/tx_state/(kv|view)([/$_.]|$)"
                   #"datalevin/tx_state/[A-Z][^/]*\.class$"
                   #"datalevin/tx_group/(Receipt|Deferred)\.class$"
                   #"datalevin/binding/cpp/IPendingReader\.class$"
                   #"datalevin/tx_group/test_support"
                   #"datalevin/tx_group/batch/(env|private|recovery)([/$_.]|$)"
                   ;; AOT class names put the function after the first $.
                   ;; Match _test only in the namespace, as in foo_test$bar.
                   #"^[^$]*_test" #"\/test\/" #"test\d" #"\/data\.json"
                   #"all\.json"
                   #"\.csv" #"\.edn" #"\.java"
                   #"\.md" #"\.txt"
                   #"^java/"
                   #"datalevin/test_adapter"
                   #"^datalevin/client_recovery_chaos([$_.]|$)"
                   #"rust/target/"
                   #"rust/fuzz/target/"
                   #"rust/test-adapter/target/"
                   #"client_quickstart_check\.clj"]
  :uberjar-exclusions ~(conj common-uberjar-exclusions
                             #"datalevin/test_adapter")
  :deploy-repositories [["clojars" {:url           "https://repo.clojars.org"
                                    :username      :env/clojars_username
                                    :password      :env/clojars_password
                                    :sign-releases false}]])
