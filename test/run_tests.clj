;; 测试入口：显式调用 clojure.test/run-tests
(require '[clojure.test :as t]
         'kzre.promise.step-test
         'kzre.promise.macro-test)

(let [{:keys [test pass fail error]}
      (t/run-tests 'kzre.promise.step-test
                   'kzre.promise.macro-test)]
  (println :result (if (zero? (+ fail error)) :PASS :FAIL)
           :tests test
           :assertions (+ pass fail error)
           :pass pass
           :fail fail
           :error error)
  ;; 关掉 *default-executor* 的 ForkJoinPool / 定时调度线程，保证 JVM 干净退出
  (shutdown-agents)
  (System/exit (if (zero? (+ fail error)) 0 1)))