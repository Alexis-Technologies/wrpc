# `src/worker/` — the threads of a server process

Cross-cutting rules — the protocol revision, no runtime dependencies, commands, the package layout — are in the root `CLAUDE.md`; the layering of `src/` and the hot-path conventions are in `src/CLAUDE.md`. A rule lives in ONE file: add to the file of the folder it is about.

`@alexify/wrpc/worker` and `/worker/piscina`, both Node-only and `@experimental`. `src/rpc/` never requires this folder: the core has three seams, all structural — `run` in a procedure's plan (`#runnerOf` in `src/rpc/router.js`, given by the `workers` option), `streamHost` on `RpcServer` and `observe` of `SseChannels`.

## Who does what

- `workers.js` — `createWorkers()`: the groups by name, in the thread that made them, the OWNER of every queue. It grants tickets and introduces threads to each other (`Thread#share`: a port for the two); a payload never passes through it. Groups that listen come up last and go first; `#fallback` (the group of a procedure that names none) never counts them.
- `pool.js` — a group wRPC runs itself: how its threads (`thread.js`) come, are replaced and go; who gets one and who waits is `queue.js`. `piscina/index.js` — a group over an injected Piscina, whose `links` are a `WorkerPool` with a `spawn` that holds a long task. Both are the contract of `port.js` (`claim() → ticket`), held to it by `runWorkerPoolContract` in `tests/worker/pool-contract.js`: a new kind of group is one more harness there.
- `link.js` — one `MessagePort` between two threads, many channels over it. `host.js`, `entry.js` — the inside of a thread. `remote.js` — the groups as a thread sees them.
- `handlers.js` (the caller's half) and `context.js` (the thread's) — a handler away from its call; the codes of what they say are in `job.js`. `transport.js` — a client of a server in a thread. `shared.js`, `listen.js` — several servers as one application. `metrics.js` stays out of `src/telemetry/server.js`, which is in browser bundles.

## Rules

- **Bytes are copied to a buffer of their own and moved.** `postMessage(view)` sends the whole slab behind a small `Buffer`, the neighbours' bytes with it: `ownBytes` in `src/worker/link.js`, `ownBody` in `src/worker/shared.js`. A buffer of the application's is detached only by `transfer()`.
- **An error crosses as a description** (`describeError`/`restoreError` in `src/worker/errors.js`): structured clone drops the class and the `code`, and with them what the 500 masking goes by.
- **A thread that dies fails its work at once** with a 503 (`unavailable`) and is never retried for the caller. The port's `close` is what tells, within milliseconds of the death; `exit` comes later.
- **The outer deadline is longer than the inner one**, so that the caller hears the reason and not a timeout of the link. A cancelled call is told by its `signal`; its thread is ended only once it is overdue AND answers no ping for `stallTimeout`.
- **A value of the application's is posted alone** and not in a batch, so that a `DataCloneError` is thrown to who sent it.
- **Piscina**: between two tasks its thread stands in `Atomics.wait` and hears nothing, so a `job` lasts until its channels are over, and the end of a task is read ahead of its messages (`drain()` on the link, `onGone` a no-op). A task with a `signal` has its thread to itself and its abort KILLS the thread: only for what does not answer.
- **uWebSockets.js**: a thread that dies with an open app aborts the whole process, which is why `listen` hands no uWS descriptors around. Do not add them without a probe that kills a thread.
- **`reusePort`** is found out by two listeners on one port, never by the platform's name: Node.js 22.0 takes the option and ignores it. The suites of a shared port run in CI (Ubuntu) and by hand in Docker: `docker run --rm -v "$PWD":/w:ro -w /w node:24 node --test tests/worker/listen.test.js`.
- Every test ends its threads through `t.after`: one left alive wedges `node --test`.
