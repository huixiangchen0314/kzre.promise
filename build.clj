(ns build
  (:require [top.kzre.clj-build-template.simple :as tpl]
            [clojure.tools.build.api :as b]))

(def params {:template (tpl/create-template)
             :artifact "kzre.promise"
             :version "0.1.0-SNAPSHOT"
             :licenses
             [[:license
               [:name "Eclipse Public License 1.0"]
               [:url "https://opensource.org/license/epl-1-0/"]]]})
(def root-pom-path "pom.xml")

(defn clean [_]
      (tpl/clean)
      (b/delete {:path root-pom-path}))

(defn jar [_]
      (tpl/jar* params)
      (b/copy-file {:src
                    "target/classes/META-INF/maven/top.kzre/kzre.promise/pom.xml"
                    :target root-pom-path}))

(defn install [_]
      (tpl/install params))