# kzre.promise
[![Clojars Project](https://img.shields.io/clojars/v/top.kzre/kzre.promise.svg)](https://clojars.org/top.kzre/kzre.promise)

Promise abstraction for simple async schedule.

A small Clojure library that wraps `CompletableFuture` with a functional API:
construct, transform, compose, time out, and block — plus monadic macros for
sequential / parallel binding and loops. User code never needs `reify`;
the Java functional-interface adapters stay inside the library.

`Promise` is a record implementing `IDeref`, `IBlockingDeref`, and `IPending`,
so `@`, `deref` with timeout, and `realized?` all work out of the box.
Failures are unwrapped: `await`, `@`, and `deref` throw the *original* exception,
not a `CompletionException` / `ExecutionException` wrapper.

## Features

| Group | API |
|---|---|
| Constructors | `promise`, `resolved`, `rejected`, `async`, `from-completable-future` |
| Manual completion | `resolve!`, `reject!`, `cancel!` |
| State | `done?`, `failed?`, `cancelled?`, `realized?`, `toString` (`#Promise{pending}` / `{done}` / `{failed}`) |
| Transform | `then`, `then-async`, `fmap`, `fmap-async` |
| Side effects | `tap`, `tap-error`, `tap-finally` |
| Errors | `recover`, `recover-with`, `handle` |
| Combinators | `all`, `all-delay-error`, `any`, `race` |
| Timeouts | `timeout`, `complete-on-timeout` |
| Blocking access | `await`, `await-timeout`, `await-or`, `deref` |
| Lifting | `ensure-promise`, `spawn` |
| Macros | `plet`, `pplet`, `plet>`, `pplet>`, `plet<`, `pplet<`, `ploop`, `pploop` |
| Recursion markers | `precur`, `pprecur` |

- **Thread-safe**: everything is backed by `CompletableFuture`.
- **Executor-aware**: `async`, `then-async`, `fmap-async`, and `spawn` accept an
  optional `Executor`; the default is the dynamic var `*default-executor*`
  (a `newWorkStealingPool`). Override it with `binding`.
- **Functional**: `then` is `>>=` (flatMap), `fmap` is `map`; both have
  `*-async` variants that dispatch on an executor instead of the completing thread.
- **No hidden cancellation**: combinators do not cancel sibling tasks.

## Get Started

### Dependency

Leiningen / Boot:

```clojure
[top.kzre/kzre.promise "0.1.1"]
```

Clojure CLI / `deps.edn`:

```clojure
top.kzre/kzre.promise {:mvn/version "0.1.1"}
```

Requires Clojure 1.11.1+.

### Require

```clojure
(require '[kzre.promise.core :as p])
```

### Quick start

```clojure
(-> (p/resolved 1)
    (p/fmap inc)                              ; 1 -> 2
    (p/then (fn [v] (p/resolved (* v 10))))   ; flatMap, f must return a Promise
    (p/await))                                ; => 20

(-> (p/rejected (ex-info "boom" {:id 42}))
    (p/recover (fn [e] [:fallback (ex-message e)]))
    (p/await))                                ; => [:fallback "boom"]
```

`await`, `await-timeout`, `await-or`, `@`, and `plet<` / `pplet<` **block**.
Use them on ordinary worker threads, not on UI / GL / event-loop threads.

### Running the tests

```bash
# any runner that calls clojure.test/run-tests on the two test namespaces
java -cp 'lib/*:src:test' clojure.main test/run_tests.clj

# or ad hoc
clojure -M -e "(require 'kzre.promise.step-test 'kzre.promise.macro-test 'clojure.test)(clojure.test/run-tests 'kzre.promise.step-test 'kzre.promise.macro-test)(shutdown-agents)"
```

The suite ends with `shutdown-agents` so the work-stealing pool and the
timeout scheduler do not keep the JVM alive.

## Step Promise

This section walks the plain (non-macro) API as a single-step pipeline.

### 1. Construct and complete

```clojure
(p/await (p/resolved 42))        ; => 42, already done
(p/done? (p/promise))            ; => false
@(p/resolved 42)                 ; => 42 (IDeref)

(def q (p/promise))
(p/resolve! q :ok)               ; => true; second call returns false
(p/await q)                      ; => :ok

(p/await (p/async (fn [] (+ 1 2))))   ; => 3, on *default-executor*

;; bring your own Executor
(p/await (p/async (fn [] :ran) my-executor))

;; wrap an existing CompletableFuture
(p/from-completable-future (java.util.concurrent.CompletableFuture/completedFuture :v))
```

`resolve!` / `reject!` / `cancel!` return `true` when they win the race.
After `cancel!`, `cancelled?`, `done?`, and `failed?` are all `true`.

### 2. Transform

```clojure
(p/await (p/fmap (p/resolved 2) (fn [v] (+ v 3))))        ; => 5
(p/await (p/then (p/resolved 1) #(p/resolved (inc %))))   ; => 2

;; async variants dispatch f on the executor
(p/await (p/fmap-async (p/resolved 2) #(* % 2)))
(p/await (p/then-async (p/resolved 1) #(p/resolved (inc %))))
```

`then` uses `thenCompose`: **its `f` must return a Promise** (returning `nil`
fails with an NPE). `fmap` uses `thenApply` and takes a plain-value function.
On upstream failure, neither `f` runs and the exception propagates unchanged.

Side-effect helpers keep the value / exception intact:

```clojure
(p/tap         p (fn [v] (log v)))        ; success only, value unchanged
(p/tap-error   p (fn [e] (log e)))        ; failure only, receives unwrapped cause
(p/tap-finally p (fn []  (cleanup!)))     ; always, no arguments
```

### 3. Handle errors

```clojure
;; exception -> plain value
(p/await (p/recover (p/rejected (ex-info "x" {})) (fn [e] :fallback)))  ; => :fallback

;; exception -> new Promise (flattened)
(p/await (p/recover-with (p/rejected (ex-info "x" {}))
                         (fn [e] (p/resolved :rescued))))               ; => :rescued

;; unified (value, exception) -> new value
(p/await (p/handle (p/resolved 7) (fn [v e] [v e])))   ; => [7 nil]
```

All three unwrap `CompletionException` before calling `f`, so handlers see the
original exception. A handler that throws makes the resulting Promise fail.

### 4. Compose

```clojure
(p/await (p/all [(p/resolved 1) (p/resolved 2)]))     ; => [1 2], input order
(p/await (p/any [(p/promise) (p/resolved :fast)]))    ; => :fast (first completed)
(p/await (p/race [(p/promise) (p/resolved :fast)]))   ; => :fast, same as any
```

`all` waits for every input (Java's `allOf` semantics) and fails with the
original exception if any input failed. `all-delay-error` also waits for every
input, but collects *all* failures into one `ex-info`:

```clojure
(try
  (p/await (p/all-delay-error [(p/rejected e1) (p/resolved :ok) (p/rejected e2)]))
  (catch clojure.lang.ExceptionInfo t
    [(ex-message t)                       ; "all-delay-error: 2/3 failed"
     (:count (ex-data t))                 ; 2
     (:total (ex-data t))                 ; 3
     (:errors (ex-data t))]))             ; [e1 e2], input order
                                         ; e2 also attached via .addSuppressed
```

Empty `all` / `all-delay-error` give `[]`; empty `any` / `race` reject with
`IllegalArgumentException`.

### 5. Time out

```clojure
(p/await (p/timeout (p/promise) 30))
;; => throws java.util.concurrent.TimeoutException "timeout after 30ms"

(p/await (p/complete-on-timeout (p/promise) 30 :fallback))  ; => :fallback
```

Both cancel their scheduled timer when the upstream completes, so a late timer
never overwrites the result. Upstream failures are passed through unchanged.

### 6. Blocking access

```clojure
(p/await (p/resolved :v))                          ; => :v
(p/await-timeout (p/promise) 30 :tv)              ; => :tv
(p/await-or (p/promise) 30 (fn [] :tv))           ; => :tv

(deref (p/promise) 30 :tv)                        ; => :tv (IBlockingDeref)
@(p/resolved :v)                                  ; => :v
(realized? (p/resolved :v))                       ; => true (IPending)
```

Note `await-or` evaluates its `fallback-fn` at the call site (applicative order),
even when the Promise is already completed.

### 7. spawn — flatten a computation that returns a Promise

```clojure
(p/await (p/spawn (fn [] (p/resolved 5))))   ; => 5   (Promise<5>)
(p/await (p/spawn (fn [] 6)))                ; => 6

;; contrast: async keeps the nesting
(p/await (p/async (fn [] (p/resolved 5))))   ; => a Promise, not 5
```

`ensure-promise` is the lifting primitive: plain values become `resolved`,
Promises pass through unchanged.

## Macros

### plet — sequential Monad binding

```clojure
(p/await
  (p/plet [user    (fetch-user id)             ; each right-hand side -> Promise
           posts   (fetch-posts (:id user))    ; may refer to earlier bindings
           profile (fetch-profile (:id user))]
    {:user user :posts posts :profile profile}))
```

Expands to nested `then` calls wrapped by `ensure-promise`:

```clojure
(then (ensure-promise expr1)
      (fn [sym1] (plet [sym2 expr2 ...] body)))
```

Rules:
- Bindings run **in order**; later ones see earlier values.
- A right-hand side may also be a plain value (`ensure-promise` lifts it).
- The body may return a plain value or a Promise.
- Destructuring is supported — use `all` for parallelism:
  `(p/plet [[a b c] (p/all [pa pb pc])] ...)`.
- Any failure short-circuits the rest of the chain; handle it with
  `recover` / `handle` on the resulting Promise.
- `:catch` and `:finally` keyword forms inside `bindings` are recognized as
  handlers; see the limitations below.

### pplet — parallel Applicative binding

```clojure
(p/await (p/pplet [user (fetch-user id)
                   posts (fetch-posts id)]
           {:user user :posts posts}))
```

All right-hand sides are lifted and resolved together via `all` — independent
requests start in parallel. Semantically `plet` ↔ Monad `(>>=)` / do-notation,
`pplet` ↔ Applicative `(<*>)`.

### Push terminators — `plet>` / `pplet>` (fire-and-forget)

```clojure
(p/plet> [user (fetch-user id)
          :catch   (fn [e] (log-error e))
          :finally (fn [] (release-resources!))]
  (render! user))
;; => nil, immediately
```

They return `nil`, run the body as a side effect, and attach `tap` +
`tap-error` to the chain. `:catch` overrides the dynamic var
`*default-error-handler*` (which prints `[promise] unhandled error: ...` to
`*err*` by default). Override per-scope with `binding`:

```clojure
(binding [p/*default-error-handler* my-handler]
  (p/plet> [x some-promise] (println x)))
```

`:catch` handlers registered this way receive the `CompletionException` wrapper
from the chained future — use `(.getCause e)` to get the original exception.

### Pull terminators — `plet<` / `pplet<` (blocking value)

```clojure
(p/plet< [user  (fetch-user id)
          posts (fetch-posts (:id user))]
  {:user user :posts posts})
;; => a plain map; expands to (await (plet ...))
```

Blocking: only on non-UI / non-GL / non-event-loop threads. Failures throw the
original exception — catch with `try` / `catch`.

### ploop / pploop — async loops

```clojure
(p/await
  (p/ploop [i 0 acc []]
    (if (< i 3)
      (p/precur (inc i) (conj acc i))   ; next iteration's bindings
      acc)))                            ; => [0 1 2]
```

- `ploop`: sequential initial bindings (via `plet`), recursion marker `precur`.
- `pploop`: parallel initial bindings (via `all`), marker `pprecur`.
- `precur` / `pprecur` are plain functions returning marker data
  (`{::precur true, :vals [...]}`), so they can appear in any expression
  position; arguments are evaluated at the call site with current-scope values,
  exactly like `recur`.
- Each `:vals` entry may be a Promise or a plain value; they are resolved in
  parallel with `all` before the next iteration.
- Using the wrong marker (`precur` inside `pploop` or vice versa) is not
  recognized — the loop returns the marker map early.

### Known limitations (0.1.0-SNAPSHOT)

These are current implementation behaviours, not intended semantics; tests
lock them in as `KNOWN-ISSUE` sentinels.

- `pplet` builds its destructuring vector with
  `(vec (interleave symbols symbols))` (`[a a b b]`), so bindings get
  overwritten; its body is wrapped once more via `ensure-promise`, hence
  `pplet<` returns a Promise instead of a value. Prefer `plet` + `all`
  destructuring for now.
- `plet>` / `pplet>` with `:finally` produces an unresolvable gensym in the
  expansion (`p#` is re-gensym'ed inside a nested syntax quote) and fails at
  compile time.
- `plet`'s `:catch` / `:finally` placed *after a failing binding* never get
  registered, because `thenCompose` skips the callback on upstream failure.
- `all`'s docstring says "fast-fail", but `CompletableFuture/allOf` waits for
  every input to complete; the real difference from `all-delay-error` is only
  whether all errors are aggregated.
- `await-or`'s `fallback-fn` is evaluated eagerly (see above).
- `all-delay-error`'s `ex-info` has no cause; the first error lives in
  `:errors` and the rest in `.getSuppressed`.

## License

Eclipse Public License 1.0.
