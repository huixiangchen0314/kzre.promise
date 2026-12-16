(ns kzre.promise.macro-test
  "宏测试"
  (:require [clojure.test :refer :all]
            [kzre.promise.core :as p])
  (:import (clojure.lang ExceptionInfo)
           (java.util.concurrent CompletionException CountDownLatch TimeUnit)))

;; ───────────────────────────────────────────────
;; 工具
;; ───────────────────────────────────────────────

(def ^:private ^long wait-ms 2000)

(defn- boom
  ([] (boom "boom"))
  ([msg] (ex-info msg {:from :macro-test})))

(defn- caught [f]
  (try (f) ::no-throw (catch Throwable t t)))

(defn- await-latch [^CountDownLatch latch]
  (.await latch wait-ms TimeUnit/MILLISECONDS))

(defn- thrown-illegal-arg
  "宏展开期异常会被 Compiler 包装成 CompilerException；沿 cause 链找出
   IllegalArgumentException 并返回，未抛出则返回 nil。"
  [f]
  (loop [t (caught f)]
    (cond
      (= ::no-throw t)               nil
      (instance? IllegalArgumentException t) t
      (.getCause ^Throwable t)       (recur (.getCause ^Throwable t))
      :else                          nil)))

;; ───────────────────────────────────────────────
;; plet —— 顺序 Monad 绑定
;; ───────────────────────────────────────────────

(deftest plet-sequential
  (testing "按序绑定，后绑定可引用前绑定的值"
    (is (= 3 (p/await (p/plet [a (p/resolved 1)
                               b (p/resolved (inc a))]
                              (+ a b))))))

  (testing "绑定右侧可以是普通值（由 ensure-promise 提升）"
    (is (= 2 (p/await (p/plet [a 1] (inc a)))))
    (is (= 2 (p/await (p/plet [a 1 b (p/resolved (inc a))] b)))))

  (testing "body 返回普通值或 Promise 都可以"
    (is (= 2 (p/await (p/plet [a 1] (inc a)))))
    (is (= 2 (p/await (p/plet [a 1] (p/resolved (inc a)))))))

  (testing "无绑定时 body 直接提升"
    (is (= 42 (p/await (p/plet [] 42))))
    (is (= 42 (p/await (p/plet [] (p/resolved 42))))))

  (testing "支持解构绑定，配合 all 实现并行组合"
    (is (= [3 7]
           (p/await (p/plet [a (p/resolved 1)
                             [b c] (p/all [(p/resolved (inc a)) (p/resolved 7)])]
                            [(+ a b) c]))))))

(deftest plet-error-propagation
  (testing "任一绑定失败 → 后续绑定与 body 都不执行，异常传播"
    (let [e     (boom)
          calls (atom 0)]
      (is (identical? e
                      (caught #(p/await (p/plet [a (p/rejected e)
                                                 b (do (swap! calls inc)
                                                       (p/resolved 2))]
                                                [a b])))))
      (is (zero? @calls))))

  (testing "body 返回的 Promise 失败时同样传播"
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/await (p/plet [a (p/resolved 1)]
                                                (p/rejected e))))))))

  (testing "可用 recover / handle 在链尾处理错误"
    (is (= :recovered
           (p/await (p/recover (p/plet [a (p/rejected (boom))] a)
                               (fn [_] :recovered)))))
    (is (= [nil :boom]
           (p/await (p/handle (p/plet [a (p/rejected (boom))] a)
                              (fn [v _] [v :boom])))))))

(deftest plet-binding-validation
  (testing "bindings 必须为偶数个 form（assert-args 在宏展开期报错）"
    (doseq [form ['(kzre.promise.core/plet [a 1 b] a)
                  '(kzre.promise.core/ploop [a 1 b] a)
                  '(kzre.promise.core/pploop [a 1 b] a)]]
      (let [e (thrown-illegal-arg #(macroexpand-1 form))]
        (is (some? e))
        (is (re-find #"bindings must have an even number of forms"
                     (or (ex-message e) "")))))))

;; ───────────────────────────────────────────────
;; plet 内置的 :catch / :finally 关键字分支
;; ───────────────────────────────────────────────

(deftest plet-keyword-handlers
  (testing ":catch 捕获 body 返回的失败 Promise"
    (let [e   (boom)
          got (atom nil)]
      (is (= :recovered
             (p/await (p/plet [:catch (fn [x] (reset! got x) :recovered)]
                              (p/rejected e)))))
      (is (identical? e @got))))

  (testing ":finally 无论成功失败都执行，且不吞掉异常"
    (let [e     (boom)
          latch (CountDownLatch. 2)]
      (is (= :ok (p/await (p/plet [:finally (fn [] (.countDown latch))] :ok))))
      (is (identical? e
                      (caught #(p/await (p/plet [:finally (fn [] (.countDown latch))]
                                                (p/rejected e))))))
      (is (true? (await-latch latch)))))

  (testing "KNOWN-ISSUE 哨兵：:catch / :finally 位于失败绑定之后时不会被注册"
    ;; then 基于 thenCompose，上游失败时 f 不执行，递归展开的 handler 分支也就从不生效。
    ;; 修复宏展开（把 :catch/:finally 提到整条链外侧）后需更新本断言。
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/await (p/plet [a (p/rejected e)
                                                 :catch (fn [_] :recovered)]
                                                :never))))))))

;; ───────────────────────────────────────────────
;; plet> / pplet> —— 推终结（副作用，返回 nil）
;; ───────────────────────────────────────────────

(deftest push-terminators
  (testing "plet> 返回 nil，成功时执行 body 副作用"
    (let [seen (atom [])]
      (is (nil? (p/plet> [a (p/resolved 1)
                          b (p/resolved 2)]
                         (swap! seen conj (+ a b)))))
      (is (= [3] @seen))))

  (testing "plet> 失败时调用 :catch，返回仍为 nil"
    (let [e     (boom)
          got   (atom nil)
          latch (CountDownLatch. 1)]
      (is (nil? (p/plet> [a (p/rejected e)
                          :catch (fn [x] (reset! got x) (.countDown latch))]
                         :never)))
      ;; tap-error 挂载在链式 CF 上，收到的是 CompletionException 包装
      (is (true? (await-latch latch)))
      (is (instance? CompletionException @got))
      (is (identical? e (.getCause ^Throwable @got)))))

  (testing "未指定 :catch 时使用 *default-error-handler*，可用 binding 覆盖"
    (let [latch (CountDownLatch. 1)]
      (binding [p/*default-error-handler* (fn [x] (.countDown latch) x)]
        (is (nil? (p/plet> [a (p/rejected (boom))] :never))))
      (is (true? (await-latch latch)))))

  (testing ":catch 覆盖默认处理器"
    (let [seen (atom [])]
      (binding [p/*default-error-handler* (fn [x] (swap! seen conj :default) x)]
        (is (nil? (p/plet> [a (p/rejected (boom))
                            :catch (fn [_] (swap! seen conj :local))]
                           :never))))
      (Thread/sleep 20)
      (is (= [:local] @seen))))

  (testing "pplet> 返回 nil 且 :catch 生效"
    (let [seen (atom [])
          latch (CountDownLatch. 1)]
      (is (nil? (p/pplet> [a (p/rejected (boom))
                           :catch (fn [_] (swap! seen conj :catch)
                                    (.countDown latch))]
                          :never)))
      (is (true? (await-latch latch)))
      (is (= [:catch] @seen))))

  (testing "pplet> 成功时执行 body 副作用并返回 nil"
    (let [seen (atom [])]
      (is (nil? (p/pplet> [a (p/resolved 1)] (swap! seen conj :body))))
      (Thread/sleep 20)
      (is (= [:body] @seen)))))

(deftest push-terminator-finally-known-issue
  (testing "KNOWN-ISSUE 哨兵：:finally 在内层语法引用里重新 gensym，编译期无法解析"
    ;; 展开结果里 tap-finally 用的是 p__313__auto__，而 let 绑定的是 p__314__auto__。
    ;; 修复：把 (tap-finally p# ~finally) 收进外层语法引用，复用同一个 p#。
    (doseq [form ['(kzre.promise.core/plet>
                     [a (kzre.promise.core/resolved 1) :finally (fn [] nil)]
                     a)
                  '(kzre.promise.core/pplet>
                     [a (kzre.promise.core/resolved 1) :finally (fn [] nil)]
                     a)]]
      (let [t    (caught #(eval form))
            text (str t (when (instance? Throwable t)
                          (some-> t .getCause str)))]
        (is (some? (re-find #"Unable to resolve symbol" text)))))))

(deftest tail-handlers-validation
  (testing ":catch / :finally 作为处理器时各只能出现一次"
    (is (re-find #":catch can only appear once"
                 (ex-message (thrown-illegal-arg
                               #(macroexpand-1 '(kzre.promise.core/plet> [a 1 :catch h1 :catch h2] a))))))
    (is (re-find #":finally can only appear once"
                 (ex-message (thrown-illegal-arg
                               #(macroexpand-1 '(kzre.promise.core/plet> [a 1 :finally f1 :finally f2] a)))))))

  (testing "处理器缺少表达式 / bindings 奇数 → 编译期报错"
    (is (re-find #":catch requires an error handler"
                 (ex-message (thrown-illegal-arg
                               #(macroexpand-1 '(kzre.promise.core/plet> [a 1 :catch] a))))))
    (is (re-find #"bindings must have even number of forms"
                 (ex-message (thrown-illegal-arg
                               #(macroexpand-1 '(kzre.promise.core/plet> [a] a)))))))

  (testing "处理器出现在绑定中间时不按处理器解析（仍作为普通绑定交给 plet）"
    ;; only-handlers? 保证 :catch/:finally 只在所有普通绑定之后才被识别
    (is (some? (macroexpand-1 '(kzre.promise.core/plet> [a 1 :catch h b 2] a))))))

;; ───────────────────────────────────────────────
;; plet< / pplet< —— 拉终结（阻塞取值）
;; ───────────────────────────────────────────────

(deftest pull-terminators
  (testing "plet< 返回普通值"
    (is (= 3 (p/plet< [a (p/resolved 1)
                       b (p/resolved (inc a))]
                      (+ a b)))))

  (testing "plet< 失败时抛原始异常"
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/plet< [a (p/rejected e)] a))))))

  (testing "KNOWN-ISSUE 哨兵：pplet< 当前只解一层，返回的是 Promise 而非值"
    ;; pplet 的 body 用 ensure-promise + fmap(thenApply)，结果嵌套一层；
    ;; pplet< 只 await 一次。修复 pplet 后本断言应改为 (is (= 42 ...))。
    (is (instance? kzre.promise.core.Promise
                   (p/pplet< [] 42)))))

;; ───────────────────────────────────────────────
;; pplet —— 并行 Applicative 绑定
;; ───────────────────────────────────────────────

(deftest pplet-parallel
  (testing "文档推荐的并行写法：plet + all 解构可拿到同序的值"
    (is (= {:a 1 :b 2}
           (p/await (p/plet [[a b] (p/all [(p/resolved 1) (p/resolved 2)])]
                            {:a a :b b})))))

  (testing "pplet 的 expr 会被 ensure-promise 提升，普通值可直接用"
    (is (instance? kzre.promise.core.Promise
                   (p/await (p/pplet [a 1] a)))))

  (testing "pplet 的 all 部分失败时结果失败"
    (let [e (boom)]
      (is (instance? ExceptionInfo
                     (caught #(p/await (p/pplet [a (p/rejected e)] a)))))))

  (testing "KNOWN-ISSUE 哨兵：当前 binding 解构重复 + body 嵌套一层 Promise"
    ;; (vec (interleave symbols symbols)) → [a a b b]，导致 a 取到最后一个值、b 为 nil；
    ;; body 的 ensure-promise 又让 fmap 结果多包一层。修复后需同步更新本断言。
    (is (= {:a 2 :b nil}
           (p/await (p/await (p/pplet [a (p/resolved 1) b (p/resolved 2)]
                                      {:a a :b b})))))
    (is (= 42 (p/await (p/await (p/pplet [] 42)))))))

;; ───────────────────────────────────────────────
;; ploop / pploop
;; ───────────────────────────────────────────────

(deftest ploop-sequential
  (testing "模仿 loop/recur 的累加循环"
    (is (= [0 1 2]
           (p/await (p/ploop [i 0 acc []]
                             (if (< i 3)
                               (p/precur (inc i) (conj acc i))
                               acc))))))

  (testing "precur 的参数在调用点求值，全部使用当前作用域的旧值"
    (is (= [3 5]
           (p/await (p/ploop [a 1 b 2]
                             (if (< a 3)
                               (p/precur (inc a) (+ a b))
                               [a b]))))))

  (testing "初始绑定是顺序的（plet），后者可引用前者"
    (is (= 3 (p/await (p/ploop [a (p/resolved 1)
                                b (p/resolved (inc a))]
                               (+ a b))))))

  (testing "precur 的 :vals 可以是 Promise 或普通值，由 all 并行解析"
    (is (= [0 2 4 6]
           (p/await (p/ploop [i 0 acc []]
                             (if (< i 3)
                               (p/precur (p/resolved (inc i)) (p/resolved (conj acc (* i 2))))
                               (conj acc 6)))))))

  (testing "body 返回失败 Promise 时异常传播并终止循环"
    (let [e (boom)]
      (is (identical? e
                      (caught #(p/await (p/ploop [i 0]
                                                 (p/rejected e))))))))

  (testing "KNOWN-ISSUE 语义：ploop 里误用 pprecur 不会被识别，直接提前返回标记"
    (let [v (p/await (p/ploop [i 0]
                              (if (< i 3) (p/pprecur (inc i)) i)))]
      (is (true? (p/pprecur? v))))))

(deftest pploop-parallel
  (testing "并行初始绑定 + pprecur 循环"
    (is (= [0 1 2]
           (p/await (p/pploop [i 0 acc []]
                              (if (< i 3)
                                (p/pprecur (inc i) (conj acc i))
                                acc))))))

  (testing "初始绑定互相独立（all 并行解析）"
    (is (= 3 (p/await (p/pploop [a (p/resolved 1) b (p/resolved 2)]
                                (+ a b))))))

  (testing "pprecur 的 :vals 支持 Promise"
    (is (= 3 (p/await (p/pploop [i 0]
                                (if (< i 3)
                                  (p/pprecur (p/resolved (inc i)))
                                  i))))))

  (testing "pploop 里误用 precur 不会被识别"
    (let [v (p/await (p/pploop [i 0]
                               (if (< i 3) (p/precur (inc i)) i)))]
      (is (true? (p/precur? v))))))

;; ───────────────────────────────────────────────
;; 修复 core.clj 的 pplet / plet> 后，把下面的断言替换掉上方对应的哨兵
;; ───────────────────────────────────────────────

(comment
  ;; pplet 修复：(vec (interleave symbols symbols)) → (vec symbols)，
  ;;            body 去掉 ensure-promise（或把 fmap 换成 then 并保留扁平化）
  (is (= {:a 1 :b 2}
         (p/await (p/pplet [a (p/resolved 1) b (p/resolved 2)]
                           {:a a :b b}))))
  (is (= 42 (p/pplet< [] 42)))

  ;; plet>/pplet> 修复：把 (tap-finally p# ~finally) 收进外层语法引用，避免 p# 重新 gensym
  (let [seen (atom [])]
    (is (nil? (p/plet> [a (p/rejected (boom))
                        :catch (fn [_] (swap! seen conj :catch))
                        :finally (fn [] (swap! seen conj :finally))]
                       :never)))
    (Thread/sleep 20)
    (is (= [:catch :finally] @seen))))
