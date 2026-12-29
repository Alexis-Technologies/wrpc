# Worker threads <Badge type="warning" text="experimental" />

A Node.js process runs JavaScript on one thread: a handler that computes for
300 ms holds every other connection for 300 ms. `@alexify/wrpc/worker` gives
a server more threads — described in one place, a group by its name — and the
protocol you already use between them.

::: tip Looking for one connection shared by every tab?
In a browser `@alexify/wrpc/worker` is something else: `WrpcClientProxy` for a
SharedWorker or a Service Worker, and the transport of the pages behind it. See
[Workers in a browser](./browser#workers-service-worker-and-sharedworker). This
page is about the threads of a Node.js server.
:::

```js
// main.js
const { createWorkers } = require('@alexify/wrpc/worker');

const threads = createWorkers({
  cpu: { file: require.resolve('./cpu.js'), size: 3 },
});
await threads.start();
```

```js
// cpu.js: what a thread of the group is
const { serveWorker } = require('@alexify/wrpc/worker');

module.exports = serveWorker({ router: require('./router.js') });
```

`node:worker_threads` is part of Node.js, so there is nothing to install.

## A handler in a group {#handlers}

Mark the procedure, give the server the threads, and its handler runs in one
of them. Nothing changes for the client.

```js
// router.js: loaded by the server and by the threads alike
module.exports = defineRouter({
  images: {
    resize: procedure({
      access: 'session',
      worker: { exclusive: true },
      handler: async (context, { id, width }) => resizeSync(await read(id), width),
    }),
  },
});

// main.js
const server = new Server({ router, workers: threads, protocol: 'http', port: 8000 });
await threads.start();
await server.listen();
```

Everything but the handler stays where the connection is: the session, the
hooks, rights, validation, the procedure's `queue` and `timeout`,
serialization. The thread is asked for one thing, and a file that is loaded
twice is the price: what a module does as it loads — opening a database — it
does in every thread.

| `worker` | |
| --- | --- |
| `true` | In the one group there is, those that [listen](#network) not counted |
| `group` | In that group; needed where there are several |
| `exclusive` | The call has its thread [to itself](#exclusive); default `false`, and refused on a subscription |
| `file`, `name` | In the place of a `handler`: the export of a file only the threads load, by its absolute path or `file:` URL. `name` defaults to the default export |

Sending a handler away costs the thread of the connection some 10 µs a call
(`bench/worker-pool.js`): worth it for one that computes for longer than
that, and for nothing else. What it buys, for forty jobs of 20 ms: the timers
of that thread were up to 801 ms late with the handlers in it, 2 ms with
them in a group.

A group that lacks a procedure somebody means to run in it, holds it as a
subscription where a call is meant, or cannot load the `file` of one, fails
`start()` — not the first call.

### Shared or exclusive {#exclusive}

Calls share a thread, sixty-four at a time by default, as they share any event
loop: right for a handler that waits for a database. One that **computes**
holds up whatever shares the thread with it, and says `exclusive: true`: it
waits for a thread with no other call, and no other call joins it. Forgetting
it is not silent — a thread held for more than 200 ms by calls that share it
logs `worker.blocked` with their names.

Subscriptions are not waited for, since they have no end: a feed stands
still for as long as an exclusive call computes beside it, so keep the two in
different groups. Leaving a feed, or a client that goes, never ends the
computation of another one.

### What a handler finds there {#context}

The context is the call's, as copies: structured clone keeps a `Date`, a
`Map`, a `BigInt` and bytes, and refuses a function. A value that cannot be
cloned fails the call with a `500` that names it in your log. The state of a
session, a proxy, is no such value: wherever it stands — in a result, an event,
`context.state` — it goes as the plain object it stands for.

| `context` in a thread | |
| --- | --- |
| `args`, `callMeta`, `meta`, `state`, `method` | Copies |
| `signal`, `log`, `uuid` | As ever; the call's trace goes on in the thread's span |
| `session.state` | A copy. What you set on it — a key of it, not something inside one — is set on that session before the call is answered. Kept across a sign-in it is still the state of the one before |
| `principal` | As here: `session.state` itself where [`auth`](./auth#who-the-caller-is) admitted the call by its connection's session and no `authenticate` function answered another. Of a function of yours, or of the credential a packet brought, a copy: what you set on it stays in the thread |
| `client.sendEvent()`, `http.setHeader()`, `http.status()` | Done where the client is, in order, before the answer |
| `client.ask()`, `join()`, `leave()`, `startSession()`, …, `context.join()`, `server.to(room).emit()`, `server.sendTo()` | The same, and they answer a **promise** |
| `client.createStream()`, `getStream()` | A promise of the stream; the rest is as ever, backpressure included |
| `client.data` | A frozen copy, without what cannot be cloned |
| `client.on()`, `server.clients`, `request` | Not there: they are the other thread's |

Once a call is answered nothing more can be said for its client, unless a
stream is still open or `context.watch()` holds on to it.

A large result need not be copied. `transfer(value, [buffers])` hands the
buffers over, and they are gone in the thread that made them:

```js
return transfer({ pixels }, [pixels.buffer]);
```

### From code {#run}

A job that no client asked for — a hook, a timer, another handler — runs the
same way:

```js
const report = await threads.pool('cpu').run('reports/build', { year: 2026 }, { timeout: 30_000, exclusive: true });
```

The arguments are checked by the procedure's input, and no hook, right or
queue stands in front of it: `context.client` and `context.session` are
`null`. `run({ file, name }, args)` runs the export of a file. A `signal` or a
`timeout` rejects at once, and the handler hears it. With
[telemetry](./telemetry) its span is part of the trace that is active where
`run()` is called.

## A service in a thread {#service}

A thread with a router is a wRPC server like any other, and a client reaches
it by the name of its group:

```js
const { connect } = require('@alexify/wrpc');
const { ClientWorkerTransport } = require('@alexify/wrpc/worker');

const images = await connect('worker://cpu', { transport: ClientWorkerTransport, workers: threads });
await images.load('images');
await images.api.images.resize({ id: 7, width: 320 });
```

| `mode` | Like | Carries | Which thread |
| --- | --- | --- | --- |
| `'session'` (default) | a WebSocket | the whole protocol: calls, events, subscriptions, streams, cancel | one, until the connection ends; a reconnect finds another |
| `'stateless'` | plain HTTP | calls, batches | the least busy one, for every request |

Nobody is trusted for being in the same process. The thread restores a
session from `headers`, as from any client's, and an `access: 'session'`
procedure refuses a caller without one. A caller you trust is vouched for, in
`'session'` mode, with the state its session is to have:

```js
connect('worker://cpu', { transport: ClientWorkerTransport, workers: threads, session: { id: 'main' } });
```

Such a session goes by its connection: `context.session.token` is the client's
id, another for each client, made by the `generateId` of the thread's server.
It is a name and no credential. What a `'session'` client calls is between it
and its thread, and the group does not see it: work that computes for longer
than `stallTimeout` belongs in a [handler](#handlers) or in [`run()`](#run),
where a group knows better than to take it for a thread that hangs.

| Option | Default | |
| --- | --- | --- |
| `workers` | — | What `createWorkers()` answered, or `host.workers` inside a thread |
| `mode` | `'session'` | See above |
| `session` | — | The state of the session you vouch for; `'session'` mode only |
| `requestTimeout` | `30000` | How long one `'stateless'` request may take, in ms |

### From one thread to another

A function given to `serveWorker()` is handed its `host`, and `host.workers`
are the groups of the process — for any thread, not only the one that made
them. Two threads that talk are given a port between them; what they say does
not pass through a third.

```js
module.exports = serveWorker((host) => ({
  router: routerWith({
    connectToCpu: () => connect('worker://cpu', { transport: ClientWorkerTransport, workers: host.workers }),
  }),
}));
```

`serveWorker(...)` in the place of a group is a group of one: the thread that
created them all. Others call it by its name, and a test runs a service that
way without starting a thread — values are cloned all the same, so one that
cannot be is found there and not in production:

```js
createWorkers({ main: serveWorker({ rpc: server.rpc }), cpu: { file } });
```

## The network in every thread {#network}

A group with `listen` serves connections: every thread has a server of its
own, the thread that created them only watches over them, and the rest of the
machine's cores are put to use without a second process.

```js
// main.js
const threads = createWorkers({
  web: { file: require.resolve('./web.js'), size: 4, listen: { port: 8000 } },
  cpu: { file: require.resolve('./cpu.js'), size: 3 },
});
await threads.start();
process.once('SIGTERM', () => threads.close({ drain: 10_000 }));
```

```js
// web.js
module.exports = serveWorker((host) =>
  new Server({ router, protocol: 'http', workers: host.workers, ...host.listen, ...host.shared }));
```

The function answers anything with `listen()` and `close({ drain })`. A
framework goes in as it is:

```js
module.exports = serveWorker(async (host) => {
  const app = fastify();
  await app.register(wrpcFastify, { router, workers: host.workers, ...host.shared });
  await app.ready();
  return { rpc: app.wrpc, listen: () => app.listen(host.listen), close: () => app.close() };
});
```

[Fastify](./adapters/fastify#worker-threads) has the whole of it: its
authentication, its `drain`, its routes, and handlers in a group beside it.

On four threads a call that does nothing is answered 2.2 times as often as on
one, a call that computes for a millisecond 4.0 times (`bench/worker-listen.js`,
a port for each thread, M3 Max).

A socket cannot be handed to another thread, so each has a listener, and where
several listen depends on the system:

| `listen` | | Where |
| --- | --- | --- |
| `{ port }` | One port: the kernel gives each connection to one of the threads (`SO_REUSEPORT`) | Linux, Node.js 22.12 or later |
| `{ ports: [8001, 8002] }` | One for each thread, behind a balancer of yours | Everywhere |
| `{ port }` with `size: 1` | One thread | Everywhere: a developer's macOS, WebTransport |

Whether a port can be shared is found out by trying, as the groups start: a
`ConfigError` says so where it cannot. `host` is the address, as ever.

- **Nobody is let in early.** The threads listen once every group has loaded
  and can work. `close()` ends the groups that listen first, then the others.
- **`restart('web')`** has a new thread listen before the old one stops, and
  calls that run are given `drain` ms. A connection the kernel had given to
  the old listener, and that it had not taken yet as it closed, is reset
  (`ECONNRESET`), and a call that reaches it as it closes is answered `503`: no
  handler has seen either, and a client makes them again. With a port
  to itself a thread has to let go of it first: the next one is loaded by
  then, and the port is closed for a moment.
- **A thread that dies** takes its connections with it; clients reconnect, to
  another one, and find their session there. One that hangs is found without
  any work being late: it is asked again and again whether it is there, and
  replaced once it has not answered for `stallTimeout`, 30 s for a group that
  listens.
- **Computing stays out.** `worker: true` never means a group that listens, so
  a handler that computes goes to `cpu`, and one that names no group where
  there are several fails the start.

What to know before you count on it:

- The kernel deals connections out by a hash, not by load. Many short requests
  come out even; a few long WebSockets may not.
- Limits are each server's own: `maxChannelsPerAddress`, a procedure's
  `queue`, a limiter in memory allow as much in **each** thread.
- With `reusePort` a second copy of your application, started by mistake on
  the same port, starts too, and takes some of the connections.
- uWebSockets.js: a thread that dies with an open app ends the **process**, not
  the thread. Give it a process of its own instead.

## One application in several threads {#shared}

Two servers in two threads are two instances: a session signed in at one is
unknown to the other, and a room of one ends there. `host.shared` is what
makes them one application — options for the server each thread builds:

| `host.shared` | |
| --- | --- |
| `sessions.store` | One store, in the memory of the thread that created the groups: a cookie is good in every thread, and [`server.rpc.revoke()`](./auth#revocation) ends a session in all of them |
| `backplane` | [Rooms](./rooms), asks, presence and [cluster](./scaling) commands span the threads |
| `instanceId` | Another for every thread that ever starts |

An event stream lives in the thread its `GET` came to, while a `POST` for it
may come to any. It is handed to the thread that holds the stream, which reads
the channel's secret and the cookie itself. A handler finds `context.request`
`null` for one that was handed over: a host's request does not leave its
thread.

A stream that broke is another matter: the `GET` that would take it up again
is answered by the thread it comes to, and one that does not hold the channel
says `409`. The client opens a new channel and subscribes again, a feed of
[tracked](./subscriptions) values from its `lastEventId`; what else waited in
the old channel's replay buffer is not sent. Where that matters, give each
thread a port of its own and have the balancer stick to one.

**The first thread keeps all of it**, so keep that thread free: no handler
that computes, no traffic of its own. It answers some 440,000 session reads a
second, whether for one thread or for eight (`bench/worker-listen.js`, M3
Max), and is full with that. Past it, or where the first thread has work of
its own, put Redis there.

**Identifiers** are made by the `generateId` of yours (cuid, ulid) wherever a
server takes one. A function does not travel between threads, so each gives
its own to the server it builds, and `createWorkers()` takes one for the ids
of the instances:

```js
const { generateId } = require('./ids.js');

// main.js
createWorkers(groups, { generateId });
// web.js
serveWorker((host) => new Server({ router, generateId, ...host.listen, ...host.shared }));
```

Several processes are joined the same way as ever, at one place — where the
groups are described — and once for each process:

```js
const threads = createWorkers(groups, {
  backplane: createRedisAdapter({ pub }),
  sessions: createRedisSessionStore({ client: pub }),
  instanceId: process.env.HOSTNAME,
});
```

| Option of `createWorkers()` | Default | |
| --- | --- | --- |
| `sessions` | memory | The session store of every thread's server |
| `backplane` | these threads | What their rooms span; yours to close |
| `instanceId` | one of `generateId`'s | What the id of each thread's instance begins with; no `.` in it |
| `generateId` | uuid v4 | What makes it. Bring your own (cuid, ulid); see [Identifiers](./production#identifiers) |
| `logger` | the console | `false` silences the groups |
| `telemetry` | — | `{ api }` or `{ meter }`: the [metrics](./telemetry#metrics) of the groups, `wrpc.worker.*` — threads, work, who waits, deaths, refusals |

The options of a session beside its store — the cookie's name, `secure`, a
`generateToken` — are the server's: `sessions: { ...host.shared.sessions,
secure: true }`. A server
of the first thread itself joins the others with `...threads.shared`.

## Over Piscina {#piscina}

If your application has a [Piscina](https://github.com/piscinajs/piscina)
already, a group can run on it. The instance is yours — created by you, sized
by its own options, closed by you — and wRPC is one more user of it:

```js
const { Piscina } = require('piscina');
const { createPiscinaPool } = require('@alexify/wrpc/worker/piscina');

const piscina = new Piscina({ filename: ownTasks, minThreads: 4, maxThreads: 4, maxQueue: 1024 });
const threads = createWorkers({
  reports: createPiscinaPool({ piscina, file: require.resolve('./reports.js'), links: 1 }),
});

await threads.close();   // lets go of its threads
await piscina.close();   // and only then
```

Every call is a task: Piscina gives it a thread, queues it, counts it. What
has no end of its own cannot be one, so subscriptions and `'session'` clients
run on `links` threads, each held for as long as the group is up. Leave at
least one thread that is not a link where there are calls to run.

| | A group of wRPC's | Over Piscina |
| --- | --- | --- |
| Queue, size, limits | the group's options | Piscina's: `maxQueue`, and no limit to how long a call waits in it |
| Calls that share a thread | `concurrency`, 64 | `concurrentTasksPerWorker`, 1 |
| `exclusive: true` | waits for a thread with no other call | a task with a signal: Piscina gives it a thread alone |
| A cancelled call | the handler hears it; its thread stays | the same — Piscina's own abort, which ends the thread, is kept for one that does not answer |
| A full queue, a dead thread | `503` | `503` |
| `context.watch()`, `host.workers` in a handler | yes | on links only: between two tasks a thread of Piscina stands still |
| [Listening](#network) for connections | yes | no |

Set `minThreads`: by default Piscina ends an idle thread above it at once, and
the next call pays for loading your router again. And close the group first:
Piscina waits for its tasks to end, and a link ends when the group does.

## Which one? {#which}

| You have | Then |
| --- | --- |
| Handlers that wait — a database, another service | None of this. One event loop does thousands of them |
| A few handlers that compute for more than a few milliseconds | [`worker: { exclusive: true }`](#handlers) and one group. The rest of the server stays as it is |
| A core that is full with ordinary traffic | [`listen`](#network): the network in every thread. Or more processes, if your platform starts them for you: the two add up |
| Both | A group that listens and a group that computes |
| A part of the application to keep apart: its memory, its crashes, a library that blocks | [A service](#service) in a group of its own |
| A Piscina already | [Its adapter](#piscina) for what computes; the network needs a group of wRPC's |

## The life of a group {#life}

- **`start()`** brings every group up, or none: a file that does not load is a
  `WorkerError` whose `cause` is what the thread said.
- **A thread that dies** fails what it was doing at once — a `503` with
  `details.reason: 'worker-lost'`, never a wait for a timeout. Nothing is
  tried again for you: a handler may have written something already. Another
  thread takes its place: immediately the first time, 100 ms after the second
  death in a row, then twice as long after each next, up to 30 s.
- **A thread that hangs** in a loop hears no signal. Once work it holds is
  overdue or cancelled *and* it has not answered for `stallTimeout`, it is
  ended and replaced. A long computation nobody gave up on is left alone.
- **`restart(name)`** replaces the threads one by one, each only once the next
  is ready: new code, or memory given back.
- **`close({ drain })`** gives the calls, and the streams they left open,
  `drain` ms, runs each thread's `onStop`, and ends them. No thread is left
  once it has answered, one on its way up or out included. `restart()` takes
  the same `drain`; neither waits for subscriptions.

| Option of a group | Default | |
| --- | --- | --- |
| `file` | — | An absolute path or a `file:` URL, CommonJS or an ES module |
| `spawn` | — | Instead of `file`: `(slot) => Worker \| MessagePort`, asked again for every replacement |
| `size` | cores − 1 | How many threads |
| `listen` | — | Its threads [serve connections](#network): `{ port }` or `{ ports }`, and `host` |
| `concurrency` | `64` | How many calls share a thread |
| `queue.size` | `1024` | How many may wait for a thread before the next is a `503` (`worker-queue-full`) |
| `queue.timeout` | `30000` | How long each of them may, in ms, before it is a `503` (`worker-queue-timeout`) — `start()` never called included; `0` for no limit. Longer where exclusive calls queue up behind long ones |
| `maxFeeds` | `256` | How many subscriptions one thread runs, counted apart from its calls |
| `readyTimeout` | `10000` | How long a thread may take to load, in ms |
| `stallTimeout` | `10000` | How long an overdue thread may stay silent, in ms; `30000` for one that listens, overdue or not |
| `restart` | `{ min: 100, max: 30000 }` | The pauses between deaths in a row, in ms |
| `workerData`, `env`, `execArgv`, `resourceLimits` | — | Handed to the `Worker` as they are |

`threads.healthy` is `false` while a group has no thread that stays up — what
a readiness probe asks. A thread that died twice in a row makes it `false`,
until its replacement has worked for `restart.max`. `threads.pool('cpu').stats`
counts its calls, queue and restarts, `threads.pool('cpu').threads` says of
each thread [how busy](./telemetry#worker-utilization) it is, and the events
`'spawn'` and `'lost'` tell of each. A thread's `parentPort` is yours: wRPC
talks over a port of its own.

What `serveWorker()` takes besides a `router` are the options of an
[`RpcServer`](./server), and `onStop` — where a thread closes what it opened.
