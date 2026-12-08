(ns build
  (:require [clojure.tools.build.api :as b]))

(def lib 'io.github.dspiteself/tributary)
(def version "0.1.0-SNAPSHOT")
(def class-dir "target/classes")
(def test-class-dir "target/test-classes")
(def jar-dir "target/jar")
(def jar-file (format "target/%s-%s.jar" (name lib) version))

(def javac-opts ["--release" "21" "-Xlint:all,-serial,-processing" "-Werror"])

(defn- kafka-basis []
  (b/create-basis {:project "deps.edn" :aliases [:kafka]}))

(defn clean [_]
  (b/delete {:path "target"}))

(defn compile-java
  "Compiles the factory resolver and converter classes into target/classes."
  [_]
  (b/delete {:path class-dir})
  (b/javac {:src-dirs   ["java"]
            :class-dir  class-dir
            ;; b/javac compiles against the basis' libs only, so the classes
            ;; compiled above join as a lib
            :basis      (update (kafka-basis) :libs assoc 'local/classes
                                {:paths [(.getPath (b/resolve-path class-dir))]})
            :javac-opts javac-opts}))

(defn prep-tests
  "Compiles the Java classes and the example Java plugins the test suites load."
  [_]
  (compile-java nil)
  (b/delete {:path test-class-dir})
  (b/javac {:src-dirs   ["examples/java"]
            :class-dir  test-class-dir
            ;; b/javac compiles against the basis' libs only, so the classes
            ;; compiled above join as a lib
            :basis      (update (kafka-basis) :libs assoc 'local/classes
                                {:paths [(.getPath (b/resolve-path class-dir))]})
            :javac-opts javac-opts}))

(defn jar
  "Builds target/tributary-<version>.jar with the compiled classes,
  the Clojure sources and an Implementation-Version manifest entry."
  [_]
  (compile-java nil)
  (b/delete {:path jar-dir})
  (b/copy-dir {:src-dirs ["src" "resources" class-dir] :target-dir jar-dir})
  (b/write-pom {:class-dir jar-dir
                :lib       lib
                :version   version
                :basis     (b/create-basis {:project "deps.edn"})
                :src-dirs  ["src"]
                :scm       {:url                 "https://github.com/dspiteself/tributary"
                            :connection          "scm:git:https://github.com/dspiteself/tributary.git"
                            :developerConnection "scm:git:ssh://git@github.com/dspiteself/tributary.git"}
                :pom-data  [[:description "Kafka Connect connectors in Clojure, on delegating-connector."]
                            [:url "https://github.com/dspiteself/tributary"]
                            [:licenses
                             [:license
                              [:name "Apache-2.0"]
                              [:url "https://www.apache.org/licenses/LICENSE-2.0.txt"]]]]})
  (b/jar {:class-dir jar-dir
          :jar-file  jar-file
          :manifest  {"Implementation-Title"   (name lib)
                      "Implementation-Version" version}}))
