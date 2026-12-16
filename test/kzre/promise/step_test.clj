(ns kzre.promise.step-test
  "单步骤，普通构造流测试"
  (:require [clojure.test :refer :all]
            [kzre.promise.core :as p])
  (:import (clojure.lang ExceptionInfo)
           (java.util.concurrent
             CompletableFuture
             CountDownLatch
             Executors
             ThreadFactory
             TimeUnit
             TimeoutException)))

;; ───────────────────────────────────────────────
;; 工具
;; ───────────────────────────────────────────────

(def ^:private ^long wait-ms 2000)

(defn- boom
  ([] (boom "boom"))
  ([msg] (ex-info msg {:from :step-test})))

(defn- caught
  "捕获表达式抛出的 Throwable；未抛出返回 ::no-throw。"
  [f]
  (try (f) ::no-throw (catch Throwable t t)))

(defn- await-latch
  [^CountDownLatch latch]
  (.await latch wait-ms TimeUnit/MILLISECONDS))

(defn- named-executor
  [name]
  (Executors/newSingleThreadExecutor
    (reify ThreadFactory
      (^Thread newThread [_ ^Runnable r] (Thread. r name)))))

;; ───────────────────────────────────────────────
;; 构造
;; ───────────────────────────────────────────────

(deftest constructors
  (testing "promise 是未完成的空槽"
    (let [q (p/promise)]
      (is (false? (p/done? q)))
      (is (false? (p/failed? q)))
      (is (false? (p/cancelled? q)))
      (is (false? (realized? q)))
      (is (= "#Promise{pending}" (str q)))))

  (testing "resolved 立即完成，await 取到值"
    (let [q (p/resolved 42)]
      (is (true? (p/done? q)))
      (is (false? (p/failed? q)))
      (is (true? (realized? q)))
      (is (= 42 (p/await q)))
      (is (= 42 @q))
      (is (= "#Promise{done}" (str q)))))

  (testing "rejected 立即失败，await 抛原始异常（非 CompletionException）"
    (let [e (boom)
          q (p/rejected e)]
      (is (true? (p/done? q)))
      (is (true? (p/failed? q)))
      (is (= "#Promise{failed}" (str q)))
      (is (identical? e (caught #(p/await q))))
      (is (identical? e (caught #(deref q))))))

  (testing "from-completable-future 包装已有 CompletableFuture"
    (let [cf (CompletableFuture/completedFuture :from-cf)
          q  (p/from-completable-future cf)]
      (is (= :from-cf (p/await q)))
      (is (true? (p/done? q)))))

  (testing "async 在默认执行器上跑无参 f"
    (let [q (p/async (fn [] (+ 1 2)))]
      (is (= 3 (p/await q)))
      (is (true? (p/done? q)))))

  (testing "async 可指定 executor，f 在该线程执行"
    (let [ex (named-executor "step-async")
          t  (atom nil)]
      (try
        (is (= :ran
               (p/await (p/async
                          (fn [] (reset! t (.getName (Thread/currentThread))) :ran)
                          ex))))
        (is (= "step-async" @t))
        (finally (.shutdown ex)))))

  (testing "async 的 f 抛异常 → Promise 失败且携带原始异常"
    (let [e (boom)
          q (p/async (fn [] (throw e)))]
      (is (identical? e (caught #(p/await q))))
      (is (true? (p/failed? q))))))

;; ───────────────────────────────────────────────
;; 手动完成
;; ───────────────────────────────────────────────

(deftest manual-completion
  (testing "resolve! 只生效一次"
    (let [q (p/promise)]
      (is (true? (p/resolve! q :first)))
      (is (false? (p/resolve! q :second)))
      (is (= :first (p/await q)))
      (is (true? (p/done? q)))))

  (testing "reject! 只生效一次"
    (let [e (boom)
          q (p/promise)]
      (is (true? (p/reject! q e)))
      (is (false? (p/reject! q (boom "another"))))
      (is (identical? e (caught #(p/await q))))
      (is (true? (p/failed? q)))))

  (testing "resolve! 与 reject! 竞争时先到者胜"
    (let [q (p/promise)]
      (is (true? (p/reject! q (boom))))
      (is (false? (p/resolve! q :late)))))

  (testing "cancel! → cancelled? / done? / failed? 全为 true"
    (let [q (p/promise)]
      (is (true? (p/cancel! q)))
      ;; JDK 的 CompletableFuture/cancel 重复调用仍返回 true，状态不变
      (is (true? (p/cancel! q)))
      (is (true? (p/cancelled? q)))
      (is (true? (p/done? q)))
      (is (true? (p/failed? q)))
      (is (instance? java.util.concurrent.CancellationException
                     (caught #(p/await q))))))

  (testing "ensure-promise 把普通值提升，Promise 原样返回"
    (let [q (p/resolved 1)]
      (is (= 7 (p/await (p/ensure-promise 7))))
      (is (identical? q (p/ensure-promise q))))))

;; ───────────────────────────────────────────────
;; 单链转换
;; ───────────────────────────────────────────────

(deftest then-and-fmap
  (testing "then 扁平化：f 返回 Promise"
    (is (= 3 (p/await (p/then (p/resolved 1)
                              (fn [v] (p/resolved (+ v 2))))))))

  (testing "then 在完成线程执行（已完成的 CF 即调用线程），不额外调度"
    (let [t (atom nil)]
      (p/await (p/then (p/resolved 1)
                       (fn [v]
                         (reset! t (.getName (Thread/currentThread)))
                         (p/resolved v))))
      (is (= (.getName (Thread/currentThread)) @t))))

  (testing "then 的 f 抛异常 / 上游失败 → 异常传播，f 不被调用"
    (let [e     (boom)
          calls (atom 0)
          q     (p/then (p/rejected e) (fn [_] (swap! calls inc) (p/resolved :x)))]
      (is (identical? e (caught #(p/await q))))
      (is (zero? @calls)))
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/await (p/then (p/resolved 1)
                                                (fn [_] (throw e)))))))))

  (testing "then 约定 f 必须返回 Promise，返回 nil 会以 NPE 失败"
    (is (instance? NullPointerException
                   (caught #(p/await (p/then (p/resolved 1) (fn [_] nil)))))))

  (testing "then-async 在指定 executor 上执行并扁平化"
    (let [ex (named-executor "step-then-async")
          t  (atom nil)]
      (try
        (is (= 4 (p/await (p/then-async (p/resolved 3)
                                        (fn [v]
                                          (reset! t (.getName (Thread/currentThread)))
                                          (p/resolved (inc v)))
                                        ex))))
        (is (= "step-then-async" @t))
        (finally (.shutdown ex)))))

  (testing "then-async 默认执行器也可用"
    (is (= 2 (p/await (p/then-async (p/resolved 1) #(p/resolved (inc %)))))))

  (testing "fmap 映射普通值"
    (is (= 5 (p/await (p/fmap (p/resolved 2) (fn [v] (+ v 3))))))
    (is (= [1 2] (p/await (p/fmap (p/resolved 1) (fn [v] [v (inc v)]))))))

  (testing "fmap 上游失败时 f 不被调用"
    (let [e     (boom)
          calls (atom 0)]
      (is (identical? e
                      (caught #(p/await (p/fmap (p/rejected e)
                                                (fn [v] (swap! calls inc) v))))))
      (is (zero? @calls))))

  (testing "fmap 的 f 抛异常 → 结果失败"
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/await (p/fmap (p/resolved 1) (fn [_] (throw e)))))))))

  (testing "fmap-async 在指定 executor 上执行"
    (let [ex (named-executor "step-fmap-async")
          t  (atom nil)]
      (try
        (is (= 10 (p/await (p/fmap-async (p/resolved 5)
                                         (fn [v]
                                           (reset! t (.getName (Thread/currentThread)))
                                           (* v 2))
                                         ex))))
        (is (= "step-fmap-async" @t))
        (finally (.shutdown ex)))))

  (testing "fmap-async 默认执行器也可用"
    (is (= 4 (p/await (p/fmap-async (p/resolved 2) #(* % 2)))))))

;; ───────────────────────────────────────────────
;; 副作用
;; ───────────────────────────────────────────────

(deftest taps
  (testing "tap 消费值但保持值不变"
    (let [seen (atom [])]
      (is (= 3 (p/await (p/tap (p/resolved 3) #(swap! seen conj %)))))
      (is (= [3] @seen))))

  (testing "tap 失败时不调用 f，异常保持不变"
    (let [e     (boom)
          calls (atom 0)]
      (is (identical? e
                      (caught #(p/await (p/tap (p/rejected e)
                                               (fn [_] (swap! calls inc)))))))
      (is (zero? @calls))))

  (testing "tap-error 成功时不调用；失败时收到原始异常，结果不变"
    (let [e     (boom)
          got   (atom nil)]
      (is (= :ok (p/await (p/tap-error (p/resolved :ok)
                                       (fn [x] (reset! got x))))))
      (is (nil? @got))
      (is (identical? e
                      (caught #(p/await (p/tap-error (p/rejected e)
                                                     (fn [x] (reset! got x)))))))
      (is (identical? e @got))))

  (testing "tap-error 的回调抛异常不改变原 Promise 的结果"
    (let [q (p/resolved :ok)]
      (is (= :ok (p/await (p/tap-error q (fn [_] (throw (boom "tap")))))))))

  (testing "tap-finally 成功/失败都执行，值或异常不变"
    (let [e     (boom)
          latch (CountDownLatch. 2)]
      (is (= 1 (p/await (p/tap-finally (p/resolved 1) #(.countDown latch)))))
      (is (identical? e
                      (caught #(p/await (p/tap-finally (p/rejected e)
                                                       (fn [] (.countDown latch)))))))
      (is (true? (await-latch latch))))))

;; ───────────────────────────────────────────────
;; 错误处理
;; ───────────────────────────────────────────────

(deftest error-handling
  (testing "recover 成功时不调用 f"
    (let [calls (atom 0)]
      (is (= :ok (p/await (p/recover (p/resolved :ok)
                                     (fn [_] (swap! calls inc) :fallback)))))
      (is (zero? @calls))))

  (testing "recover 失败时收到解包后的原始异常，返回替代值"
    (let [e   (boom)
          got (atom nil)]
      (is (= :fallback (p/await (p/recover (p/rejected e)
                                           (fn [x] (reset! got x) :fallback)))))
      (is (identical? e @got))))

  (testing "recover 的 f 抛出的异常成为新失败"
    (let [e (boom "recover-threw")]
      (is (identical? e
                      (caught #(p/await (p/recover (p/rejected (boom))
                                                   (fn [_] (throw e)))))))))

  (testing "recover-with 成功时透传原值，f 不调用"
    (let [calls (atom 0)]
      (is (= :ok (p/await (p/recover-with (p/resolved :ok)
                                          (fn [_] (swap! calls inc) (p/resolved :x))))))
      (is (zero? @calls))))

  (testing "recover-with 失败时收到原始异常并扁平化新 Promise"
    (let [e   (boom)
          got (atom nil)]
      (is (= :rescued
             (p/await (p/recover-with (p/rejected e)
                                      (fn [x] (reset! got x) (p/resolved :rescued))))))
      (is (identical? e @got))))

  (testing "recover-with 的新 Promise 失败 → 传播其异常"
    (let [e2 (boom "inner")]
      (is (identical? e2
                      (caught #(p/await (p/recover-with (p/rejected (boom))
                                                        (fn [_] (p/rejected e2)))))))))

  (testing "recover-with 的 f 本身抛异常 → 结果失败"
    (let [e (boom "f-threw")]
      (is (identical? e
                      (caught #(p/await (p/recover-with (p/rejected (boom))
                                                        (fn [_] (throw e)))))))))

  (testing "handle 成功时 (值, nil)，失败时 (nil, 解包后的异常)"
    (is (= [7 nil] (p/await (p/handle (p/resolved 7) (fn [v e] [v e])))))
    (let [e (boom)
          r (p/await (p/handle (p/rejected e) (fn [v cause] [v cause])))]
      (is (nil? (first r)))
      (is (identical? e (second r)))))

  (testing "handle 的返回值成为新值（可把失败转成成功）"
    (is (= :handled (p/await (p/handle (p/rejected (boom)) (fn [_ _] :handled))))))

  (testing "handle 的 f 抛异常 → 结果失败"
    (let [e (boom "handle-threw")]
      (is (identical? e
                      (caught #(p/await (p/handle (p/resolved 1)
                                                  (fn [_ _] (throw e))))))))))

;; ───────────────────────────────────────────────
;; 组合
;; ───────────────────────────────────────────────

(deftest combinators-all
  (testing "all 等所有完成，按输入顺序返回值的向量"
    (is (= [1 2 3] (p/await (p/all [(p/resolved 1) (p/resolved 2) (p/resolved 3)])))))

  (testing "all 空输入立即返回空向量"
    (is (= [] (p/await (p/all [])))))

  (testing "all 接受惰性序列且只固化一次"
    (is (= [0 1 2] (p/await (p/all (map p/resolved (range 3)))))))

  (testing "KNOWN-ISSUE 哨兵：Java 11 的 allOf 并不快速失败，会等所有节点完成"
    ;; core.clj 的 docstring 声称「任一失败 → 快速失败」，但 allOf 的实现是等
    ;; 全部 CF 完成后才以异常结束；与 all-delay-error 的区别仅在于后者保留全部错误。
    (let [e      (boom)
          slow   (p/promise)
          result (p/all [slow (p/rejected e)])]
      (is (false? (p/done? result)))
      (is (false? (p/cancelled? slow)) "兄弟任务不被取消")
      (p/resolve! slow :slow)
      (is (identical? e (caught #(p/await result))))))

  (testing "all 失败时抛原始异常，而不是 CompletionException"
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/await (p/all [(p/resolved 1) (p/rejected e)])))))))

  (testing "all 与手动完成配合"
    (let [a      (p/promise)
          b      (p/promise)
          result (p/all [a b])]
      (is (false? (p/done? result)))
      (p/resolve! a :a)
      (is (false? (p/done? result)))
      (p/resolve! b :b)
      (is (= [:a :b] (p/await result))))))

(deftest combinators-all-delay-error
  (testing "全部成功时返回值的向量，顺序与输入一致"
    (is (= [1 :two 3]
           (p/await (p/all-delay-error [(p/resolved 1)
                                        (p/resolved :two)
                                        (p/resolved 3)]))))
    (is (= [] (p/await (p/all-delay-error [])))))

  (testing "部分失败 → ex-info，携带按输入顺序的 :errors / :count / :total"
    (let [e1 (boom "e1")
          e2 (boom "e2")
          t  (caught #(p/await (p/all-delay-error
                                 [(p/rejected e1) (p/resolved :ok) (p/rejected e2)])))]
      (is (instance? ExceptionInfo t))
      (is (= "all-delay-error: 2/3 failed" (ex-message t)))
      (is (= 2 (:count (ex-data t))))
      (is (= 3 (:total (ex-data t))))
      (is (= [e1 e2] (:errors (ex-data t))))
      (is (= 1 (count (.getSuppressed ^Throwable t))) "除第一个外都挂在 suppressed 上")
      (is (identical? e2 (first (.getSuppressed ^Throwable t))))))

  (testing "不快速失败：等全部节点跑完才抛，且子任务不被取消"
    (let [a      (p/promise)
          b      (p/promise)
          e      (boom)
          result (p/all-delay-error [a b])]
      (p/reject! a e)
      (Thread/sleep 20)
      (is (false? (p/done? result)) "b 未完成，结果仍 pending")
      (is (false? (p/cancelled? b)))
      (p/resolve! b :b)
      (let [t (caught #(p/await result))]
        (is (= "all-delay-error: 1/2 failed" (ex-message t)))
        (is (= [e] (:errors (ex-data t))))
        (is (= 2 (:total (ex-data t))))))))

(deftest combinators-any-race
  (testing "any 取第一个完成的值"
    (is (= :fast (p/await (p/any [(p/promise) (p/resolved :fast) (p/promise)]))))
    (is (= :first (p/await (p/any [(p/resolved :first) (p/resolved :second)])))))

  (testing "any 的第一个完成若是失败则结果失败"
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/await (p/any [(p/promise) (p/rejected e)])))))))

  (testing "any 空输入 → IllegalArgumentException"
    (is (instance? IllegalArgumentException (caught #(p/await (p/any []))))))

  (testing "race 与 any 语义一致"
    (is (= :fast (p/await (p/race [(p/promise) (p/resolved :fast)]))))
    (is (instance? IllegalArgumentException (caught #(p/await (p/race [])))))))

;; ───────────────────────────────────────────────
;; 超时
;; ───────────────────────────────────────────────

(deftest timeouts
  (testing "timeout：未完成时以 TimeoutException 失败"
    (let [t (caught #(p/await (p/timeout (p/promise) 30)))]
      (is (instance? TimeoutException t))
      (is (= "timeout after 30ms" (ex-message t)))))

  (testing "timeout：按时完成时透传值，且定时器被取消"
    (let [q (p/promise)
          t (p/timeout q 40)]
      (p/resolve! q :ok)
      (is (= :ok (p/await t)))
      (Thread/sleep 70)
      (is (= :ok (p/await t)) "定时器取消后不会覆盖结果")))

  (testing "timeout：上游失败时透传原异常"
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/await (p/timeout (p/rejected e) 200)))))))

  (testing "complete-on-timeout：超时返回 fallback"
    (is (= :fallback (p/await (p/complete-on-timeout (p/promise) 30 :fallback)))))

  (testing "complete-on-timeout：按时完成/失败时 fallback 不生效"
    (is (= :ok (p/await (p/complete-on-timeout (p/resolved :ok) 200 :fallback))))
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/await (p/complete-on-timeout (p/rejected e)
                                                               200 :fallback))))))))

;; ───────────────────────────────────────────────
;; 阻塞访问
;; ───────────────────────────────────────────────

(deftest blocking-access
  (testing "await 成功取值 / 失败抛原始异常"
    (is (= 1 (p/await (p/resolved 1))))
    (let [e (boom)]
      (is (identical? e (caught #(p/await (p/rejected e)))))))

  (testing "await-timeout 成功 / 超时 / 失败"
    (is (= :ok (p/await-timeout (p/resolved :ok) 100 :tv)))
    (is (= :tv (p/await-timeout (p/promise) 30 :tv)))
    (let [e (boom)]
      (is (identical? e (caught #(p/await-timeout (p/rejected e) 100 :tv))))))

  (testing "await-or 超时返回 fallback-fn 的结果"
    (is (= :fb (p/await-or (p/promise) 30 (fn [] :fb))))
    (is (= :ok (p/await-or (p/resolved :ok) 100 (fn [] :fb)))))

  (testing "await-or 的 fallback-fn 在调用处即被求值（应用序，非惰性）"
    (let [calls (atom 0)]
      (p/await-or (p/resolved :ok) 100 #(do (swap! calls inc) :fb))
      (is (= 1 @calls))))

  (testing "deref / deref-with-timeout / realized?"
    (let [q (p/promise)]
      (is (false? (realized? q)))
      (is (= :tv (deref q 30 :tv)))
      (p/resolve! q 9)
      (is (= 9 (deref q 100 :tv)))
      (is (= 9 @q))
      (is (true? (realized? q))))
    (let [e (boom)]
      (is (identical? e (caught #(deref (p/rejected e) 100 :tv)))))))

;; ───────────────────────────────────────────────
;; spawn
;; ───────────────────────────────────────────────

(deftest spawn-flattens
  (testing "spawn 把 f 返回的 Promise 扁平化一层"
    (is (= 5 (p/await (p/spawn (fn [] (p/resolved 5)))))))

  (testing "spawn 对普通值也成立"
    (is (= 6 (p/await (p/spawn (fn [] 6))))))

  (testing "对比 async：f 返回 Promise 时 async 保留嵌套"
    (is (instance? kzre.promise.core.Promise
                   (p/await (p/async (fn [] (p/resolved 5)))))))

  (testing "spawn 可指定 executor"
    (let [ex (named-executor "step-spawn")
          t  (atom nil)]
      (try
        (is (= :spawned
               (p/await (p/spawn
                          (fn [] (reset! t (.getName (Thread/currentThread)))
                            (p/resolved :spawned))
                          ex))))
        (is (= "step-spawn" @t))
        (finally (.shutdown ex)))))

  (testing "spawn 的 f 抛异常 → 结果失败"
    (let [e (boom)]
      (is (identical? e (caught #(p/await (p/spawn (fn [] (throw e))))))))))

;; ───────────────────────────────────────────────
;; 递归标记（普通函数，宏测试会用到）
;; ───────────────────────────────────────────────

(deftest recur-markers
  (testing "precur 返回带标记的数据，:vals 保持顺序"
    (let [m (p/precur 1 (p/resolved 2) 3)]
      (is (true? (p/precur? m)))
      (is (= [1 3] (vec (remove #(instance? kzre.promise.core.Promise %) (:vals m)))))
      (is (= 3 (count (:vals m))))))

  (testing "pprecur 与 precur 互不识别"
    (is (true? (p/pprecur? (p/pprecur 1))))
    (is (= [1] (:vals (p/pprecur 1))))
    (is (false? (boolean (p/precur? (p/pprecur 1)))))
    (is (false? (boolean (p/pprecur? (p/precur 1))))))

  (testing "非标记值一律不识别"
    (is (false? (boolean (p/precur? {}))))
    (is (false? (boolean (p/precur? nil))))
    (is (false? (boolean (p/pprecur? 1))))))
