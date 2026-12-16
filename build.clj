(ns build
  (:require [top.kzre.clj-build-template.simple :as tpl]))

(def params {:template (tpl/create-template)
             :artifact "kzre.promise"
             :version "0.1.0-SNAPSHOT"
             :licenses
             [:license
              [:name "Eclipse Public License 1.0"]
              [:url "https://opensource.org/license/epl-1-0/"]]})

(defn clean [_]
      (tpl/clean))

(defn jar [_]
      (tpl/jar* params))

(defn install [_]
      (tpl/install params))