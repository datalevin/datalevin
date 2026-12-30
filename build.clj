(ns build
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.tools.build.api :as b])
  (:import
   [java.io File InputStream]
   [java.security MessageDigest]
   [java.util.jar JarFile]
   [java.util.zip ZipEntry ZipOutputStream]))

(def class-dir "target/classes")
(def java-release-dir "target/java-release")
(def java-artifact-dir (str java-release-dir "/classes"))
(def java-source-dir (str java-release-dir "/sources"))
(def javadoc-dir (str java-release-dir "/javadoc"))
(def java-local-repo (str java-release-dir "/m2"))
(def java-server-release-dir "target/java-server-release")
(def java-server-artifact-dir (str java-server-release-dir "/classes"))
(def java-server-source-dir (str java-server-release-dir "/sources"))
(def java-server-javadoc-dir (str java-server-release-dir "/javadoc"))
(def java-server-local-repo (str java-server-release-dir "/m2"))
(def java-central-dir "target/java-central")
(def java-central-staging-dir (str java-central-dir "/staging"))
(def embedded-release-dir "target/embedded-release")
(def embedded-artifact-dir (str embedded-release-dir "/classes"))
(def embedded-local-repo (str embedded-release-dir "/m2"))
(def python-bindings-dir "bindings/python")
(def javascript-bindings-dir "bindings/javascript")
(def runtime-dir "target/runtime")
(def runtime-class-dir (str runtime-dir "/classes"))
(def runtime-deps-file (str runtime-dir "/deps.edn"))
(def python-jar-dir (str python-bindings-dir "/src/datalevin/jars"))
(def javascript-jar-dir (str javascript-bindings-dir "/jars"))
(def version (or (some->> (slurp "project.clj")
                          (re-find #"\(def version \"([^\"]+)\"\)")
                          second)
                 "dev"))
(def java-lib 'org.datalevin/datalevin-java)
(def java-server-lib 'org.datalevin/datalevin-java-server)
(def embedded-lib 'org.datalevin/datalevin-embedded)
(def clojure-runtime-lib 'org.clojure/clojure)
(def javacpp-lib 'org.bytedeco/javacpp)
(def java-jar-file (format "target/datalevin-java-%s.jar" version))
(def java-pom-file (format "target/datalevin-java-%s.pom" version))
(def java-source-jar-file (format "target/datalevin-java-%s-sources.jar"
                                  version))
(def java-javadoc-jar-file (format "target/datalevin-java-%s-javadoc.jar"
                                   version))
(def java-server-jar-file (format "target/datalevin-java-server-%s.jar"
                                  version))
(def java-server-pom-file (format "target/datalevin-java-server-%s.pom"
                                  version))
(def java-server-source-jar-file
  (format "target/datalevin-java-server-%s-sources.jar" version))
(def java-server-javadoc-jar-file
  (format "target/datalevin-java-server-%s-javadoc.jar" version))
(def embedded-jar-file (format "target/datalevin-embedded-%s.jar" version))
(def embedded-pom-file (format "target/datalevin-embedded-%s.pom" version))
(def runtime-jar-file (format "target/datalevin-runtime-%s.jar" version))
(def java-central-bundle-file
  (format "%s/datalevin-java-%s-central-bundle.zip" java-central-dir version))
(def deps-config (edn/read-string (slurp "deps.edn")))
(def runtime-deps (:deps deps-config))
(def basis (b/create-basis {:project "deps.edn"}))
(def release-runtime-excluded-deps
  '#{babashka/babashka.pods
     nrepl/bencode
     org.clojure/tools.cli
     org.bouncycastle/bcpkix-jdk18on
     org.bouncycastle/bcprov-jdk18on
     com.alipay.sofa/jraft-core})
(def release-runtime-source-excludes
  ["pod"
   "datalevin/ha"
   "datalevin/ha.clj"
   "datalevin/server"
   "datalevin/main.clj"
   "datalevin/mcp.clj"
   "datalevin/server.clj"
   "datalevin/test_adapter"
   "datalevin/test_adapter.clj"
   "rust/target"
   "rust/fuzz/target"
   "rust/test-adapter/target"
   "datalevin/DatalevinServer.java"])
(def ^:private raft-timer-service
  "META-INF/services/com.alipay.sofa.jraft.util.timer.RaftTimerFactory")
(def release-runtime-class-excludes
  [raft-timer-service
   "datalevin/ha"
   "datalevin/server"
   "datalevin/test_adapter"
   "datalevin/tx_state.class"
   "datalevin/tx_group/Receipt.class"
   "datalevin/tx_group/Deferred.class"
   "datalevin/binding/cpp/IPendingReader.class"
   "datalevin/tx_state/kv"
   "datalevin/tx_state/view"
   "datalevin/tx_group/test_support"
   "datalevin/tx_group/batch/env"
   "datalevin/tx_group/batch/private"
   "datalevin/tx_group/batch/recovery"
   "datalevin/DatalevinServer.class"])
(def runtime-source-includes
  "Source paths copied from `src` into release artifacts. The Rust tree is
  native-only and its `target` caches are never copied; `pod` and `java`
  are covered by `release-runtime-source-excludes`."
  ["datalevin"
   "data_readers.clj"])
(def runtime-excluded-deps
  release-runtime-excluded-deps)
(def runtime-source-excludes
  release-runtime-source-excludes)
(def runtime-class-excludes
  release-runtime-class-excludes)
(def java-server-source-includes
  ["datalevin/ha"
   "datalevin/ha.clj"
   "datalevin/server"
   "datalevin/server.clj"])
(def java-server-java-source-includes
  ["datalevin/DatalevinServer.java"
   "datalevin/ha"])
(def java-server-class-includes
  ["datalevin/DatalevinServer.class"
   "datalevin/ha"])
(def runtime-native-libs
  {"linux-x86_64" 'org.clojars.huahaiy/dtlvnative-linux-x86_64
   "linux-arm64" 'org.clojars.huahaiy/dtlvnative-linux-arm64
   "macosx-arm64" 'org.clojars.huahaiy/dtlvnative-macosx-arm64
   "windows-x86_64" 'org.clojars.huahaiy/dtlvnative-windows-x86_64})
(def runtime-zstd-excludes
  {"linux-x86_64" ["linux/(?!amd64/).*"
                   "win/.*"
                   "darwin/.*"
                   "freebsd/.*"
                   "aix/.*"]
   "linux-arm64"  ["linux/(?!aarch64/).*"
                   "win/.*"
                   "darwin/.*"
                   "freebsd/.*"
                   "aix/.*"]
   "macosx-arm64" ["darwin/(?!aarch64/).*"
                   "linux/.*"
                   "win/.*"
                   "freebsd/.*"
                   "aix/.*"]
   "windows-x86_64" ["win/(?!amd64/).*"
                     "linux/.*"
                     "darwin/.*"
                     "freebsd/.*"
                     "aix/.*"]})
(def runtime-all-zstd-excludes
  ["linux/(?!amd64/|aarch64/).*"
   "win/(?!amd64/).*"
   "darwin/(?!aarch64/).*"
   "freebsd/(?!amd64/).*"
   "aix/.*"])
(def binding-jar-dirs
  [python-jar-dir
   javascript-jar-dir])
(def scm
  {:connection          "scm:git:https://github.com/datalevin/datalevin.git"
   :developerConnection "scm:git:git@github.com:datalevin/datalevin.git"
   :tag                 (str "v" version)
   :url                 "https://github.com/datalevin/datalevin"})
(def bundled-native-libs
  '#{org.clojars.huahaiy/dtlvnative-macosx-arm64
     org.clojars.huahaiy/dtlvnative-linux-arm64
     org.clojars.huahaiy/dtlvnative-linux-x86_64
     org.clojars.huahaiy/dtlvnative-windows-x86_64})
(defn- dissoc-libs
  [deps libs]
  (reduce dissoc deps libs))
(def release-pom-deps
  (assoc (-> runtime-deps
             (dissoc-libs release-runtime-excluded-deps)
             (dissoc-libs bundled-native-libs))
         javacpp-lib
         {:mvn/version "1.5.13"}))
(def java-pom-deps release-pom-deps)
(def java-server-pom-deps
  (merge
    {java-lib {:mvn/version version}}
    (select-keys runtime-deps
                 '[com.alipay.sofa/jraft-core
                   org.bouncycastle/bcpkix-jdk18on
                   org.bouncycastle/bcprov-jdk18on])))
(def embedded-pom-deps release-pom-deps)
(def developers
  [{:id "huahaiy"
    :name "Huahai Yang"
    :email "huahai.yang@gmail.com"}])
(def checksum-algorithms
  [["MD5" "md5"]
   ["SHA-1" "sha1"]
   ["SHA-256" "sha256"]
   ["SHA-512" "sha512"]])

(defn- existing-dirs
  [dirs]
  (->> dirs
       (filter #(.exists (File. ^String %)))
       vec))

(defn- delete-under-root!
  [root paths]
  (doseq [path paths]
    (b/delete {:path (str root "/" path)}))
  ;; A previous AOT build may leave classes for the deleted pending engine.
  ;; Keep lifetime/protocol classes, which the current WAL runtime still uses.
  (doseq [[dir pattern] [["datalevin" #"tx_state(?:[$_].*|\.class)"]
                        ["datalevin/tx_state"
                         (re-pattern
                           (clojure.core/str
                             "(?:(?:kv|view)(?:[$_].*|\\.class)|[A-Z][^/]*"
                             "\\.class)"))]]
          ^File file (.listFiles (File. (str root "/" dir)))
          :when (re-matches pattern (.getName file))]
    (b/delete {:path (.getPath file)})))

(defn- copy-path-under-root!
  [src-root target-root path]
  (let [src    (File. (str src-root "/" path))
        target (File. (str target-root "/" path))]
    (when (.exists src)
      (if (.isDirectory src)
        (b/copy-dir {:src-dirs   [(.getPath src)]
                     :target-dir (.getPath target)})
        (do
          (.mkdirs (.getParentFile target))
          (b/copy-file {:src    (.getPath src)
                        :target (.getPath target)}))))))

(defn- copy-paths-under-root!
  [src-root target-root paths]
  (doseq [path paths]
    (copy-path-under-root! src-root target-root path)))

(def ^:private trimmed-runtime-forbidden-requires
  ["[datalevin.ha"
   "[datalevin.server"])

(defn- relative-path
  [^String root ^File file]
  (str (.relativize (.toPath (File. root)) (.toPath file))))

(defn- assert-trimmed-artifact!
  [^String target-dir]
  (doseq [path (distinct (concat release-runtime-source-excludes
                                 release-runtime-class-excludes))
          :let [trimmed-path (File. target-dir ^String path)]
          :when (.exists trimmed-path)]
    (throw (ex-info "Trimmed artifact still contains an excluded path."
                    {:target-dir target-dir
                     :path       path})))
  (doseq [^File source (file-seq (File. target-dir))
          :when (and (.isFile source)
                     (or (str/ends-with? (.getName source) ".clj")
                         (str/ends-with? (.getName source) ".cljc")))]
    (let [content (slurp source)]
      (doseq [snippet trimmed-runtime-forbidden-requires
              :when (str/includes? content snippet)]
        (throw (ex-info
                 (clojure.core/str
                   "Trimmed artifact source still requires a removed "
                   "runtime namespace.")
                 {:target-dir target-dir
                  :path       (relative-path target-dir source)
                  :snippet    snippet}))))))

(defn- platform-arg->string
  [value]
  (cond
    (nil? value) nil
    (keyword? value) (name value)
    (symbol? value) (name value)
    :else (str value)))

(defn- detect-runtime-native-platform []
  (let [os   (str/lower-case (System/getProperty "os.name" ""))
        arch (str/lower-case (System/getProperty "os.arch" ""))]
    (cond
      (and (str/includes? os "linux")
           (#{"x86_64" "amd64"} arch))
      "linux-x86_64"

      (and (str/includes? os "linux")
           (#{"aarch64" "arm64"} arch))
      "linux-arm64"

      (and (or (str/includes? os "mac")
               (str/includes? os "darwin"))
           (#{"aarch64" "arm64"} arch))
      "macosx-arm64"

      (and (str/includes? os "win")
           (#{"x86_64" "amd64"} arch))
      "windows-x86_64"

      :else
      nil)))

(defn- normalize-runtime-native-platform
  [native-platform]
  (let [platform (or (platform-arg->string native-platform)
                     (detect-runtime-native-platform))]
    (when-not platform
      (throw (ex-info "Unsupported host platform for Datalevin runtime jar."
                      {:os   (System/getProperty "os.name")
                       :arch (System/getProperty "os.arch")})))
    (if (= platform "all")
      :all
      (do
        (when-not (contains? runtime-native-libs platform)
          (throw (ex-info "Unsupported Datalevin runtime native platform."
                          {:native-platform platform
                           :supported       (sort
                                              (keys runtime-native-libs))})))
        platform))))

(defn- runtime-deps-for
  [native-platform]
  (let [platform    (normalize-runtime-native-platform native-platform)
        native-libs (if (= platform :all)
                      bundled-native-libs
                      #{(runtime-native-libs platform)})
        deps        (reduce dissoc runtime-deps runtime-excluded-deps)
        deps        (reduce dissoc deps bundled-native-libs)]
    (merge deps (select-keys runtime-deps native-libs))))

(defn- runtime-uber-excludes
  [native-platform]
  (let [platform (normalize-runtime-native-platform native-platform)]
    (if (= platform :all)
      runtime-all-zstd-excludes
      (runtime-zstd-excludes platform))))

(defn clean [_]
  (b/delete {:path "target"}))

(defn compile-java [_]
  (b/delete {:path class-dir})
  (b/javac {:src-dirs   ["src/java"]
            :class-dir  class-dir
            :basis      basis
            :javac-opts ["--release" "21"]}))

(defn clean-java [_]
  (doseq [path [java-release-dir
                java-server-release-dir
                embedded-release-dir
                java-central-dir
                java-jar-file
                java-pom-file
                java-source-jar-file
                java-javadoc-jar-file
                java-server-jar-file
                java-server-pom-file
                java-server-source-jar-file
                java-server-javadoc-jar-file
                embedded-jar-file
                embedded-pom-file
                runtime-dir
                runtime-jar-file
                java-central-bundle-file]]
    (b/delete {:path path})))

(defn- java-classpath []
  (->> (cons class-dir (:classpath-roots basis))
       distinct
       (str/join File/pathSeparator)))

(defn- run-process!
  ([cmd] (run-process! cmd {:out :capture :err :capture}))
  ([cmd opts]
   (let [{:keys [exit out err]} (b/process (assoc opts :command-args cmd))]
     (when-not (zero? (long exit))
       (throw (ex-info "External command failed."
                       {:command cmd :exit exit :out out :err err})))
     {:out out :err err})))

(defn- copy-jar-prefix!
  [^String jar-path prefix ^String target-dir]
  (with-open [jar (JarFile. jar-path)]
    (doseq [^ZipEntry entry (enumeration-seq (.entries jar))
            :let [entry-name (.getName entry)]
            :when (and (not (.isDirectory entry))
                       (str/starts-with? entry-name prefix))]
      (let [target-file (File. target-dir entry-name)]
        (.mkdirs (.getParentFile target-file))
        (with-open [in  (.getInputStream jar entry)
                    out (io/output-stream target-file)]
          (io/copy in out))))))

(defn native-library
  "Build the embedded shared library with GRAALVM_HOME. Use :quick true
  for a development build. The normal JVM and CLI builds omit this bridge."
  [{:keys [quick]}]
  (let [home    (or (System/getenv "GRAALVM_HOME")
                    (throw (ex-info "Set GRAALVM_HOME" {})))
        out     "target/native-library"
        classes (str out "/classes")
        src     "native/library"
        cp      (str/join File/pathSeparator [classes src (java-classpath)])
        sdk     (b/create-basis
                  {:project nil :user nil
                   :extra {:deps {'org.graalvm.sdk/nativeimage
                                  {:mvn/version "25.0.3"}}}})
        run!
        (fn [tool & args]
          (let [script (io/file home "bin" (str tool ".cmd"))
                exe    (if (.isFile script) script (io/file home "bin" tool))
                cmd    (into [(str exe)] args)]
            (run-process! cmd {})))]
    (compile-java nil)
    (b/delete {:path out})
    (.mkdirs (io/file classes))
    ;; Use zstd-jni's base JNI classes. Its multi-release JDK 22 variants
    ;; use foreign downcalls that are unavailable in this image.
    (copy-jar-prefix!
      (first (get-in basis [:libs 'com.github.luben/zstd-jni :paths]))
      "com/github/luben/zstd/" classes)
    (apply run! "java"
           (into (get-in deps-config [:aliases :dev :jvm-opts])
                 ["-cp" cp "clojure.main" "-e"
                  (str "(set! *warn-on-reflection* true) "
                       "(set! *unchecked-math* :warn-on-boxed) "
                       "(binding [*compile-path* " (pr-str classes) "] "
                       "(compile 'datalevin.embedded))")]))
    ;; Only javac needs the SDK jars. Native Image supplies its own SDK.
    (run! "javac" "--release" "17" "-d" classes "-cp"
          (str/join File/pathSeparator (cons cp (:classpath-roots sdk)))
          (str src "/datalevin/EmbeddedEntry.java")
          (str src "/datalevin/CheckReachability.java"))
    (apply run! "native-image" "--shared"
           "--features=datalevin.CheckReachability"
           (str "--initialize-at-build-time="
                "datalevin.Embedded,datalevin.embedded__init")
           "-cp" cp "-o" (str out "/libdatalevin")
           (when quick ["-Ob"]))))

(defn- java-api-source-files []
  (->> (.listFiles (File. "src/java/datalevin"))
       (filter #(.isFile ^File %))
       (filter #(str/ends-with? (.getName ^File %) ".java"))
       (remove #(= "DatalevinServer.java" (.getName ^File %)))
       (map #(.getPath ^File %))
       sort
       vec))

(defn javadoc [_]
  (compile-java nil)
  (b/delete {:path javadoc-dir})
  (run-process!
    (into
      ["javadoc"
       "--release" "21"
       "-quiet"
       "-notimestamp"
       "-d" javadoc-dir
       "-classpath" (java-classpath)
       "-sourcepath" "src/java"]
      (java-api-source-files)))
  (println "Generated Javadoc in" javadoc-dir)
  {:javadoc-dir javadoc-dir})

(defn javadoc-jar [_]
  (javadoc nil)
  (b/delete {:path java-javadoc-jar-file})
  (run-process!
    ["jar"
     "--create"
     "--file" java-javadoc-jar-file
     "-C" javadoc-dir
     "."])
  (println "Generated Javadoc jar at" java-javadoc-jar-file)
  {:javadoc-dir javadoc-dir
   :javadoc-jar java-javadoc-jar-file})

(defn- dependency->xml [[lib dep]]
  (when-let [dep-version (:mvn/version dep)]
    (str "    <dependency>\n"
         "      <groupId>" (namespace lib) "</groupId>\n"
         "      <artifactId>" (name lib) "</artifactId>\n"
         "      <version>" dep-version "</version>\n"
         (when-let [exclusions (:exclusions dep)]
           (str "      <exclusions>\n"
                (apply str
                       (for [exclusion exclusions]
                         (str "        <exclusion>\n"
                              "          <groupId>" (namespace exclusion)
                              "</groupId>\n"
                              "          <artifactId>" (name exclusion)
                              "</artifactId>\n"
                              "        </exclusion>\n")))
                "      </exclusions>\n"))
         "    </dependency>\n")))

(defn- developer->xml [{:keys [id name email]}]
  (str "    <developer>\n"
       (when id
         (str "      <id>" id "</id>\n"))
       "      <name>" name "</name>\n"
       (when email
         (str "      <email>" email "</email>\n"))
       "    </developer>\n"))

(defn- pom-xml
  [lib-sym {:keys [title description deps]}]
  (str "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
       "<project xmlns=\"http://maven.apache.org/POM/4.0.0\"\n"
       "         xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"\n"
       (clojure.core/str
         "         xsi:schemaLocation=\"http://maven.apache.org/POM/4.0.0 "
         "https://maven.apache.org/xsd/maven-4.0.0.xsd\">\n")
       "  <modelVersion>4.0.0</modelVersion>\n"
       "  <groupId>" (namespace lib-sym) "</groupId>\n"
       "  <artifactId>" (name lib-sym) "</artifactId>\n"
       "  <version>" version "</version>\n"
       "  <packaging>jar</packaging>\n"
       "  <name>" title "</name>\n"
       "  <description>" description "</description>\n"
       "  <url>https://github.com/datalevin/datalevin</url>\n"
       "  <licenses>\n"
       "    <license>\n"
       "      <name>EPL-2.0</name>\n"
       "      <url>https://www.eclipse.org/legal/epl-2.0/</url>\n"
       "    </license>\n"
       "  </licenses>\n"
       "  <scm>\n"
       "    <url>" (:url scm) "</url>\n"
       "    <connection>" (:connection scm) "</connection>\n"
       "    <developerConnection>" (:developerConnection scm)
       "</developerConnection>\n"
       "    <tag>" (:tag scm) "</tag>\n"
       "  </scm>\n"
       "  <developers>\n"
       (apply str (map developer->xml developers))
       "  </developers>\n"
       "  <dependencies>\n"
       (->> deps
            (sort-by (comp str key))
            (map dependency->xml)
            (apply str))
       "  </dependencies>\n"
       "</project>\n"))

(defn- write-pom-files!
  [artifact-dir lib-sym pom-file {:keys [title description deps]}]
  (let [pom-dir    (format "%s/META-INF/maven/%s/%s"
                           artifact-dir
                           (namespace lib-sym)
                           (name lib-sym))
        pom-path   (str pom-dir "/pom.xml")
        props-file (str pom-dir "/pom.properties")
        pom-xml    (pom-xml lib-sym {:title       title
                                     :description description
                                     :deps        deps})]
    (.mkdirs (File. pom-dir))
    (spit pom-path pom-xml)
    (spit props-file
          (str "groupId=" (namespace lib-sym) "\n"
               "artifactId=" (name lib-sym) "\n"
               "version=" version "\n"))
    (b/delete {:path pom-file})
    (spit pom-file pom-xml)))

(defn- write-java-poms! []
  (write-pom-files!
    java-artifact-dir
    java-lib
    java-pom-file
    {:title       (name java-lib)
     :description "A simple, fast and versatile Datalog database"
     :deps        java-pom-deps}))

(defn- write-java-server-poms! []
  (write-pom-files!
    java-server-artifact-dir
    java-server-lib
    java-server-pom-file
    {:title       (name java-server-lib)
     :description (str "Datalevin Java add-on for embedding an in-process "
                       "Datalevin server")
     :deps        java-server-pom-deps}))

(defn- write-embedded-poms! []
  (write-pom-files!
    embedded-artifact-dir
    embedded-lib
    embedded-pom-file
    {:title       (name embedded-lib)
     :description (str "Embedded-only Datalevin runtime with bundled native "
                       "libraries and remote client support")
     :deps        embedded-pom-deps}))

(defn- native-jar-paths []
  (->> (:classpath-roots basis)
       (filter #(re-find #"/dtlvnative-[^/]+-\d[^/]*\.jar$" %))
       sort))

(defn- copy-bundled-native-payloads!
  [target-dir]
  (doseq [jar-path (native-jar-paths)]
    (copy-jar-prefix! jar-path "datalevin/dtlvnative/" target-dir)))

(defn- prep-trimmed-artifact!
  [target-dir]
  (compile-java nil)
  (b/delete {:path target-dir})
  (b/copy-dir {:src-dirs   (existing-dirs ["resources" class-dir])
               :target-dir target-dir})
  (copy-paths-under-root! "src" target-dir runtime-source-includes)
  ;; Keep release jars free of embedded Java sources.
  (b/delete {:path (str target-dir "/java")})
  ;; Embedded consumers do not need the CLI, pod entrypoint, or HA/server
  ;; runtime.
  (delete-under-root! target-dir release-runtime-source-excludes)
  (delete-under-root! target-dir release-runtime-class-excludes)
  (assert-trimmed-artifact! target-dir))

(defn- prep-java-artifact! []
  (prep-trimmed-artifact! java-artifact-dir)
  (copy-bundled-native-payloads! java-artifact-dir)
  (write-java-poms!))

(defn- prep-java-server-artifact! []
  (compile-java nil)
  (b/delete {:path java-server-artifact-dir})
  (copy-paths-under-root! "src" java-server-artifact-dir
                          java-server-source-includes)
  (copy-paths-under-root! class-dir java-server-artifact-dir
                          java-server-class-includes)
  (copy-paths-under-root! "resources" java-server-artifact-dir [raft-timer-service])
  (write-java-server-poms!))

(defn- prep-embedded-artifact! []
  (prep-trimmed-artifact! embedded-artifact-dir)
  (copy-bundled-native-payloads! embedded-artifact-dir)
  (write-embedded-poms!))

(defn java-jar [_]
  (prep-java-artifact!)
  (b/jar {:class-dir java-artifact-dir
          :jar-file  java-jar-file
          :manifest  {"Automatic-Module-Name" "datalevin"
                      "Implementation-Title"  "Datalevin Java"
                      "Implementation-Version" version}})
  (println "Generated Java jar at" java-jar-file)
  {:jar-file java-jar-file
   :pom-file java-pom-file})

(defn java-source-jar [_]
  (b/delete {:path java-source-dir})
  (b/copy-dir {:src-dirs   (existing-dirs ["resources"])
               :target-dir java-source-dir})
  (copy-paths-under-root! "src" java-source-dir runtime-source-includes)
  (b/copy-dir {:src-dirs   (existing-dirs ["src/java"])
               :target-dir java-source-dir})
  ;; Keep the published sources aligned with the trimmed runtime jar.
  (delete-under-root! java-source-dir release-runtime-source-excludes)
  (delete-under-root! java-source-dir release-runtime-class-excludes)
  (b/jar {:class-dir java-source-dir
          :jar-file  java-source-jar-file})
  (println "Generated Java sources jar at" java-source-jar-file)
  {:source-jar java-source-jar-file})

(defn java-server-jar [_]
  (prep-java-server-artifact!)
  (b/jar {:class-dir java-server-artifact-dir
          :jar-file  java-server-jar-file
          :manifest  {"Automatic-Module-Name" "datalevin.server"
                      "Implementation-Title"  "Datalevin Java Server"
                      "Implementation-Version" version}})
  (println "Generated Java server jar at" java-server-jar-file)
  {:jar-file java-server-jar-file
   :pom-file java-server-pom-file})

(defn java-server-source-jar [_]
  (b/delete {:path java-server-source-dir})
  (copy-paths-under-root! "src" java-server-source-dir
                          java-server-source-includes)
  (copy-paths-under-root! "src/java" java-server-source-dir
                          java-server-java-source-includes)
  (copy-paths-under-root! "resources" java-server-source-dir [raft-timer-service])
  (b/jar {:class-dir java-server-source-dir
          :jar-file  java-server-source-jar-file})
  (println "Generated Java server sources jar at" java-server-source-jar-file)
  {:source-jar java-server-source-jar-file})

(defn java-server-javadoc [_]
  (compile-java nil)
  (b/delete {:path java-server-javadoc-dir})
  (run-process!
    ["javadoc"
     "--release" "21"
     "-quiet"
     "-notimestamp"
     "-d" java-server-javadoc-dir
     "-classpath" (java-classpath)
     "-sourcepath" "src/java"
     "src/java/datalevin/DatalevinServer.java"])
  (println "Generated Java server Javadoc in" java-server-javadoc-dir)
  {:javadoc-dir java-server-javadoc-dir})

(defn java-server-javadoc-jar [_]
  (java-server-javadoc nil)
  (b/delete {:path java-server-javadoc-jar-file})
  (run-process!
    ["jar"
     "--create"
     "--file" java-server-javadoc-jar-file
     "-C" java-server-javadoc-dir
     "."])
  (println "Generated Java server Javadoc jar at" java-server-javadoc-jar-file)
  {:javadoc-dir java-server-javadoc-dir
   :javadoc-jar java-server-javadoc-jar-file})

(defn java-server-release [_]
  (java-server-jar nil)
  (java-server-source-jar nil)
  (java-server-javadoc-jar nil)
  {:jar-file     java-server-jar-file
   :pom-file     java-server-pom-file
   :source-jar   java-server-source-jar-file
   :javadoc-jar  java-server-javadoc-jar-file})

(defn java-release [_]
  (clean-java nil)
  (java-jar nil)
  (java-source-jar nil)
  (javadoc-jar nil)
  {:jar-file     java-jar-file
   :pom-file     java-pom-file
   :source-jar   java-source-jar-file
   :javadoc-jar  java-javadoc-jar-file})

(defn- repo-path
  [local-repo lib-sym]
  (format "%s/%s/%s/%s"
          local-repo
          (str/replace (namespace lib-sym) "." "/")
          (name lib-sym)
          version))

(defn- metadata-path
  [local-repo lib-sym]
  (format "%s/%s/%s/maven-metadata-local.xml"
          local-repo
          (str/replace (namespace lib-sym) "." "/")
          (name lib-sym)))

(defn- install-artifact!
  [local-repo lib-sym src filename]
  (b/copy-file {:src src
                :target (str (repo-path local-repo lib-sym) "/" filename)}))

(defn- write-metadata!
  [local-repo lib-sym]
  (let [artifact-id (name lib-sym)
        group-id    (namespace lib-sym)
        ts          (.format (java.time.format.DateTimeFormatter/ofPattern
                               "yyyyMMddHHmmss")
                             (java.time.LocalDateTime/now))]
    (spit (metadata-path local-repo lib-sym)
          (str "<metadata>\n"
               "  <groupId>" group-id "</groupId>\n"
               "  <artifactId>" artifact-id "</artifactId>\n"
               "  <versioning>\n"
               "    <release>" version "</release>\n"
               "    <versions>\n"
               "      <version>" version "</version>\n"
               "    </versions>\n"
               "    <lastUpdated>" ts "</lastUpdated>\n"
               "  </versioning>\n"
               "</metadata>\n"))))

(defn install-java [_]
  (java-release nil)
  (install-artifact! java-local-repo
                     java-lib
                     java-jar-file
                     (format "datalevin-java-%s.jar" version))
  (install-artifact! java-local-repo
                     java-lib
                     java-pom-file
                     (format "datalevin-java-%s.pom" version))
  (install-artifact! java-local-repo
                     java-lib
                     java-source-jar-file
                     (format "datalevin-java-%s-sources.jar" version))
  (install-artifact! java-local-repo
                     java-lib
                     java-javadoc-jar-file
                     (format "datalevin-java-%s-javadoc.jar" version))
  (write-metadata! java-local-repo java-lib)
  (println "Installed Java release artifacts in" java-local-repo)
  {:jar-file    java-jar-file
   :pom-file    java-pom-file
   :source-jar  java-source-jar-file
   :javadoc-jar java-javadoc-jar-file
   :local-repo  java-local-repo})

(defn install-java-server [_]
  (java-server-release nil)
  (install-artifact! java-server-local-repo
                     java-server-lib
                     java-server-jar-file
                     (format "datalevin-java-server-%s.jar" version))
  (install-artifact! java-server-local-repo
                     java-server-lib
                     java-server-pom-file
                     (format "datalevin-java-server-%s.pom" version))
  (install-artifact! java-server-local-repo
                     java-server-lib
                     java-server-source-jar-file
                     (format "datalevin-java-server-%s-sources.jar" version))
  (install-artifact! java-server-local-repo
                     java-server-lib
                     java-server-javadoc-jar-file
                     (format "datalevin-java-server-%s-javadoc.jar" version))
  (write-metadata! java-server-local-repo java-server-lib)
  (println "Installed Java server release artifacts in" java-server-local-repo)
  {:jar-file    java-server-jar-file
   :pom-file    java-server-pom-file
   :source-jar  java-server-source-jar-file
   :javadoc-jar java-server-javadoc-jar-file
   :local-repo  java-server-local-repo})

(defn embedded-jar [_]
  (prep-embedded-artifact!)
  (b/jar {:class-dir embedded-artifact-dir
          :jar-file  embedded-jar-file
          :manifest  {"Implementation-Title"   "Datalevin Embedded"
                      "Implementation-Version" version}})
  (println "Generated Datalevin embedded jar at" embedded-jar-file)
  {:jar-file embedded-jar-file
   :pom-file embedded-pom-file})

(defn install-embedded [_]
  (embedded-jar nil)
  (install-artifact! embedded-local-repo
                     embedded-lib
                     embedded-jar-file
                     (format "datalevin-embedded-%s.jar" version))
  (install-artifact! embedded-local-repo
                     embedded-lib
                     embedded-pom-file
                     (format "datalevin-embedded-%s.pom" version))
  (write-metadata! embedded-local-repo embedded-lib)
  (println "Installed embedded release artifacts in" embedded-local-repo)
  {:jar-file   embedded-jar-file
   :pom-file   embedded-pom-file
   :local-repo embedded-local-repo})

(defn- prep-runtime-artifact! []
  (prep-trimmed-artifact! runtime-class-dir))

(defn- write-runtime-deps!
  [native-platform]
  (.mkdirs (File. ^String runtime-dir))
  (spit runtime-deps-file
        (pr-str {:paths []
                 :deps  (runtime-deps-for native-platform)})))

(defn- runtime-basis
  [native-platform]
  (write-runtime-deps! native-platform)
  (b/create-basis {:project runtime-deps-file}))

(defn runtime-jar
  [{:keys [native-platform] :as _opts}]
  (prep-runtime-artifact!)
  (b/delete {:path runtime-jar-file})
  (b/uber {:class-dir runtime-class-dir
           :uber-file runtime-jar-file
           :basis     (runtime-basis native-platform)
           :exclude   (runtime-uber-excludes native-platform)})
  (println "Generated Datalevin runtime jar at" runtime-jar-file)
  {:jar-file runtime-jar-file})

(defn- delete-vendored-runtime-jars!
  [jar-dir]
  (when (.exists (File. ^String jar-dir))
    (doseq [existing (file-seq (File. ^String jar-dir))
            :when (and (.isFile ^File existing)
                       (or (str/starts-with? (.getName ^File existing)
                                             "datalevin-java-")
                           (str/starts-with? (.getName ^File existing)
                                             "datalevin-python-runtime-")
                           (str/starts-with? (.getName ^File existing)
                                             "datalevin-runtime-"))
                       (str/ends-with? (.getName ^File existing) ".jar"))]
      (b/delete {:path (.getPath ^File existing)}))))

(defn vendor-jar
  [{:keys [native-platform] :as opts}]
  (runtime-jar opts)
  (doseq [jar-dir binding-jar-dirs]
    (.mkdirs (File. ^String jar-dir))
    (delete-vendored-runtime-jars! jar-dir)
    (let [target (format "%s/datalevin-runtime-%s.jar" jar-dir version)]
      (b/copy-file {:src runtime-jar-file
                    :target target})
      (println "Vendored Datalevin runtime jar at" target)))
  {:jar-file        runtime-jar-file
   :native-platform (normalize-runtime-native-platform native-platform)})

(defn python-runtime-jar
  [opts]
  (runtime-jar opts))

(defn vendor-python-jar
  [opts]
  (vendor-jar opts))

(defn- digest-file
  [algorithm path]
  (let [digest (MessageDigest/getInstance algorithm)
        buffer (byte-array 8192)]
    (with-open [^InputStream in (io/input-stream path)]
      (loop []
        (let [read (.read in buffer)]
          (when (pos? read)
            (.update digest buffer 0 read)
            (recur)))))
    (apply str (map #(format "%02x" (bit-and (long %) 0xff)) (.digest digest)))))

(defn- sign-artifact!
  [artifact]
  (let [signature (str artifact ".asc")
        gpg-home  (System/getenv "JAVA_GPG_HOME")
        key-id    (System/getenv "JAVA_GPG_KEY_ID")
        command   (vec (concat ["gpg" "--batch" "--yes" "--armor"]
                               (when (seq gpg-home)
                                 ["--homedir" gpg-home])
                               (when (seq key-id)
                                 ["--local-user" key-id])
                               ["--detach-sign"
                                "--output" signature
                                artifact]))]
    (run-process! command)
    signature))

(defn- write-checksums!
  [artifact]
  (doseq [[algorithm extension] checksum-algorithms]
    (spit (str artifact "." extension)
          (str (digest-file algorithm artifact) "\n"))))

(defn- central-artifact-dir
  ([]
   (central-artifact-dir java-lib))
  ([lib-sym]
  (str java-central-staging-dir
       "/"
       (str/replace (namespace lib-sym) "." "/")
       "/"
       (name lib-sym)
       "/"
       version)))

(defn- bundle-artifacts!
  [{:keys [sign?]}]
  (java-release nil)
  (java-server-release nil)
  (let [artifact-groups [{:lib       java-lib
                          :artifacts [{:src  java-jar-file
                                       :name (format "datalevin-java-%s.jar"
                                                     version)}
                                      {:src  java-pom-file
                                       :name (format "datalevin-java-%s.pom"
                                                     version)}
                                      {:src  java-source-jar-file
                                       :name (format
                                               "datalevin-java-%s-sources.jar"
                                               version)}
                                      {:src  java-javadoc-jar-file
                                       :name (format
                                               "datalevin-java-%s-javadoc.jar"
                                               version)}]}
                         {:lib       java-server-lib
                          :artifacts [{:src  java-server-jar-file
                                       :name (format
                                               "datalevin-java-server-%s.jar"
                                               version)}
                                      {:src  java-server-pom-file
                                       :name (format
                                               "datalevin-java-server-%s.pom"
                                               version)}
                                      {:src  java-server-source-jar-file
                                       :name
                                         (format (clojure.core/str
                                                   "datalevin-java-server-%s"
                                                   "-sources.jar")
                                                 version)}
                                      {:src  java-server-javadoc-jar-file
                                       :name
                                         (format (clojure.core/str
                                                   "datalevin-java-server-%s"
                                                   "-javadoc.jar")
                                                 version)}]}]]
    (b/delete {:path java-central-dir})
    (let [artifact-paths (vec
                           (mapcat
                             (fn [{:keys [lib artifacts]}]
                               (let [artifact-dir (central-artifact-dir lib)]
                                 (.mkdirs (File. ^String artifact-dir))
                                 (doseq [{:keys [src name]} artifacts]
                                   (b/copy-file {:src    src
                                                 :target (str artifact-dir "/"
                                                              name)}))
                                 (mapv #(str artifact-dir "/" (:name %))
                                       artifacts)))
                             artifact-groups))
          files-to-hash  (if sign?
                           (into artifact-paths
                                 (map sign-artifact! artifact-paths))
                           artifact-paths)]
      (doseq [artifact files-to-hash]
        (write-checksums! artifact))
      {:artifact-dir (central-artifact-dir)
       :artifacts    artifact-paths})))

(defn- zip-directory!
  [^String source-dir ^String zip-file]
  (.mkdirs (.getParentFile (File. zip-file)))
  (with-open [out (ZipOutputStream. (io/output-stream zip-file))]
    (let [root-path (.toPath (File. source-dir))]
      (doseq [^File file (->> (file-seq (File. source-dir))
                              (filter #(.isFile ^File %))
                              (sort-by #(.getPath ^File %)))]
        (let [entry-name (-> (str (.relativize root-path (.toPath file)))
                             (str/replace File/separator "/"))
              entry      (ZipEntry. entry-name)]
          (.putNextEntry out entry)
          (with-open [in (io/input-stream file)]
            (io/copy in out))
          (.closeEntry out))))))

(defn central-java-bundle
  [{:keys [sign]
    :or   {sign true}}]
  (bundle-artifacts! {:sign? sign})
  (b/delete {:path java-central-bundle-file})
  (zip-directory! java-central-staging-dir java-central-bundle-file)
  (println "Generated Maven Central bundle at" java-central-bundle-file)
  {:bundle-file  java-central-bundle-file
   :artifact-dir (central-artifact-dir)
   :signed?      sign})
