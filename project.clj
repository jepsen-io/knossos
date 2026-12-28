(defproject knossos "0.3.18-SNAPSHOT"
  :description "Linearizability checker"
  :url "https://github.com/jepsen-io/knossos"
  :license {:name "Eclipse Public License"
            :url "http://www.eclipse.org/legal/epl-v10.html"}
  :repositories {"sonatype-oss-public"
                 "https://oss.sonatype.org/content/groups/public/"}
  :main knossos.cli
  :dependencies [[org.clojure/math.combinatorics "0.3.2"]
                 [org.clojure/clojure "1.12.8"]
                 [org.clj-commons/slingshot "0.14.23"]
                 [potemkin "0.4.9"]
                 [interval-metrics "1.0.1"]
                 [org.clojure/tools.cli "1.4.256"]
                 [org.clojars.pallix/analemma "1.0.0"
                  :exclusions [org.clojure/clojure]]
                 [org.clojure/tools.logging "1.3.2"]
                 [metametadata/multiset "0.1.1"]]
  ; "-verbose:gc" "-XX:+PrintGCDetails"
  :test-selectors {:default (complement :perf)
                   :perf :perf
                   :focus :focus}
  ; Clojure 1.13.0 is coming up and breaks some of our deps
  :profiles {:dev {:dependencies [[org.clojure/clojure "1.13.0-alpha12"]
                                  [criterium "0.4.6"]]}}
  :jvm-opts ["-Xmx24g"
             "-server"
;             "-XX:-OmitStackTraceInFastThrow"
])
