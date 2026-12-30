# OpenTelemetry

Spans and metrics, from an OpenTelemetry SDK you own:

```js
const api = require('@opentelemetry/api');
const { Server, connect } = require('@alexify/wrpc');
const { createTelemetry } = require('@alexify/wrpc/telemetry');

const telemetry = createTelemetry({ api });
const server = new Server({ router, telemetry, port: 8000, protocol: 'http' });
const client = await connect(url, { telemetry });
```

One value serves a server, its clients and its [worker threads](./workers). A
client takes nothing else — its writer comes with the import, so a page that
measures nothing does not carry it. A server has a writer of its own, and takes
the bare `{ api }` too.

With it on both ends one trace covers both sides of the wire
— the packet transports (WebSocket, HTTP, SSE, a worker port, WebTransport, a
[WebRTC link](./webrtc#telemetry)), the mapped **REST leg** (context rides real
`traceparent`/`tracestate` headers there), the fastify adapter's declared
routes, a [broker message](./brokers/consumers) (the same two headers on the
message), and the cluster's node-to-node hop (context rides the backplane
envelope).

::: info OpenTelemetry is injected, never depended on
`@alexify/wrpc` has no dependencies and never will. The two constants it would
otherwise need `@opentelemetry/api` for — `SpanStatusCode.ERROR` and the
`SpanKind` values — are frozen by the specification and hardcoded. The
`@opentelemetry/*` packages here are devDependencies, used only by the tests.
:::

## Two injection modes

```js
createTelemetry({ api })                  // the @opentelemetry/api module
createTelemetry({ tracer, meter })        // instances you built
```

With `{ api }`, wRPC derives its own tracer and meter so everything it emits
carries the `@alexify/wrpc` instrumentation scope, and it can reach the
propagator — which is what [trace context](#trace-context) needs.

With instances, either alone is fine: tracer-only gives spans, meter-only
gives metrics. **Propagation is off** in this mode unless you also pass
`propagation` (and `context`), because serializing W3C trace context without a
propagator is not something wRPC will hand-roll.

Without a tracer and without a meter, telemetry is off and every recording
path is a no-op.

## Spans

Span names follow the OpenTelemetry `rpc.*` convention — `$service/$method`,
which is the wire `method` string verbatim — because that is what Jaeger,
Tempo and Datadog group RPC spans by.

| Span | Kind |
| ---- | ---- |
| `{unit}/{method}` | SERVER — one RPC call |
| `{unit}/{method} subscribe` | SERVER — a subscription's whole life |
| `{unit}/{method} event` | CONSUMER — one inbound event |
| `{unit}/{method}` | CLIENT — the calling side |

The call span brackets the **whole** invocation: the session wait, the access
check, input validation and the timeout race. An argument error gets an error
span and a duration sample exactly as a slow handler does.

### Attributes

| Attribute | On |
| --------- | -- |
| `rpc.system` (`'wrpc'`), `rpc.service`, `rpc.method` | every span |
| `rpc.wrpc.status_code` | 400, 403, 404, 408, 499, 500, 503 |
| `wrpc.status` | `ok`, `error`, `cancelled`, `timeout` |
| `error.type` | the error's constructor name |
| `wrpc.packet.type`, `wrpc.packet.id` | every span |
| `wrpc.transport` | `ws`, `http`, `sse`, `event`, `webrtc`, `wt`, `broker` |
| `wrpc.persistent` | whether the connection stays open |
| `wrpc.subscription.values` | values yielded |
| `wrpc.subscription.terminal` | `complete`, `error`, `unsubscribed` |
| `wrpc.subscription.resumed` | whether the subscribe carried a `lastEventId` — a resume, not a first open |
| `network.peer.address` | the peer's address — see below |
| `wrpc.worker.group` | the span of a handler that ran in a [worker thread](./workers): a child of its call's or its subscription's — of whatever is active for a `run()` — from the thread's own SDK |
| `messaging.system`, `messaging.destination.name`, `messaging.operation.type` | a [broker](./brokers) span: the broker's name, the queue or topic, `process` (a consumed message) or `send` (a published one) |
| `messaging.consumer.group.name` | a consumed message's span: the consumer group |
| `wrpc.event.name` | a published message's span: the `unit/event` it carries |

## Privacy

`includeIdentity` defaults to `true`. Setting it to `false` leaves
`network.peer.address` — a remote IP — off every span:

```js
createTelemetry({ api, includeIdentity: false })
```

**A session token is never recorded, at any setting.** A token is a
credential, not an identity, and the two do not share a switch.

## Metrics

| Metric | Type | Unit |
| ------ | ---- | ---- |
| `rpc.server.duration` | Histogram | `ms` |
| `rpc.client.duration` | Histogram | `ms` |
| `wrpc.server.calls` | Counter | `{call}` |
| `wrpc.server.connections` | UpDownCounter | `{connection}` — live connections by `wrpc.transport` and `wrpc.revision` (`1` or `2`, the [protocol revision](../reference/protocol#versioning) the connection speaks): during an upgrade, the `1` series is who is still on 1.0 — or reads no frames. A connection whose revision is settled after it opened (a worker port's first ping, a WebTransport peer's capabilities) moves from one series to the other |
| `wrpc.server.subscriptions` | UpDownCounter | `{subscription}` |
| `wrpc.server.subscription.values` | Counter | `{value}` |
| `wrpc.server.broadcasts` | Counter | `{event}` |
| `wrpc.server.broadcast.recipients` | Histogram | `{client}` |
| `wrpc.server.stream.bytes` | Counter | `By` |
| `wrpc.server.streams` | Counter | `{stream}` — binary streams that ended, by `wrpc.stream.direction`, `wrpc.stream.outcome` and, where one went with it, `rpc.wrpc.status_code` |
| `wrpc.server.backpressure` | Counter | `{event}` |
| `wrpc.server.backplane.gaps` | Counter | `{envelope}` — envelopes a publisher sent that this instance never received, by `wrpc.channel.kind` (`room` or `broadcast`; the room's name is on the `backplane.gap` log line, never a label — a room name is unbounded); see [scaling](./scaling#loss-detection) |
| `wrpc.server.sessions` | Counter | `{operation}` |
| `wrpc.server.encryption` | Counter | `{handshake}` — session handshakes established and refusals, by `wrpc.kind` (`ws`, `wt`, `http`) and `wrpc.outcome` (`established`, or the refusal reason the `encryption.refused` line carries — a closed set) |
| `wrpc.server.sse.channels` | UpDownCounter | `{channel}` |
| `wrpc.server.sse.events` | Counter | `{event}` |
| `wrpc.server.codecs` | Counter | `{connection}` — connections that agreed on a [negotiated packet codec](./protoarray), by `wrpc.transport` (the carrier: `ws`, `sse`, `port`, `wt`, `broker`) and `wrpc.codec` (its form); beside `wrpc.server.connections`, the share of connections that speak it. An HTTP request is not a connection, and is not counted |
| `wrpc.worker.threads` | UpDownCounter | `{thread}` — threads that take work, by `wrpc.worker.group`. The six of [worker threads](./workers) come of `createWorkers(groups, { telemetry })`, not of a server's option |
| `wrpc.worker.active` | UpDownCounter | `{call}` — what the threads of a group have now, by `wrpc.worker.group` and `wrpc.worker.use` (`call`, `feed`, `session`) |
| `wrpc.worker.queue.depth` | UpDownCounter | `{call}` — work that waits for a thread, by `wrpc.worker.group` |
| `wrpc.worker.queue.wait` | Histogram | `ms` — how long what waited did so; what found a thread at once is not in it |
| `wrpc.worker.deaths` | Counter | `{thread}` — threads that died and were replaced, by `wrpc.worker.group` and `wrpc.worker.reason`: `stalled` (it hung, and its group ended it), `memory`, `error` (nobody caught one), `exit`. Alert on it: every one of them failed what it was doing |
| `wrpc.worker.refused` | Counter | `{call}` — work answered `503` for want of a thread, by `wrpc.worker.group` and `wrpc.worker.reason` (`worker-queue-full`, `worker-queue-timeout`, `worker-feeds-full`, `worker-unavailable`, `worker-closed`) |
| `wrpc.cluster.messages` | Counter | `{message}` |
| `wrpc.cluster.requests` | Counter | `{request}` |
| `wrpc.cluster.instances` | UpDownCounter | `{instance}` |
| `wrpc.rtc.links` | UpDownCounter | `{link}` |
| `wrpc.rtc.redials` | Counter | `{attempt}` |
| `wrpc.rtc.ice_restarts` | Counter | `{restart}` |
| `wrpc.rtc.closes` | Counter | `{link}` — peer links closed, by `wrpc.rtc.reason` (`goodbye`, `refused`, `gave-up`, `abandoned`, `unknown`) and `wrpc.rtc.side` (`local` / `remote`) |
| `wrpc.broker.deliveries` | Counter | `{message}` |
| `wrpc.broker.rpc.session.ends` | Counter | `{session}` — broker RPC sessions ended, by `wrpc.broker.reason`: `gap` and `peer_gap` (the broker lost a frame — seen by the server, or reported by the client), `undecodable`, `send_failed`, `idle`, `replaced`, `bye`, `closing`. Open sessions are `wrpc.server.connections` with `wrpc.transport: broker` |
| `wrpc.broker.published` | Counter | `{message}` |
| `wrpc.broker.refused` | Counter | `{message}` |
| `wrpc.client.reconnects` | Counter | `{attempt}` |
| `wrpc.client.refreshes` | Counter | `{run}` |
| `wrpc.client.connections` | UpDownCounter | `{connection}` |
| `wrpc.client.heartbeat.rtt` | Histogram | `ms` |
| `wrpc.client.calls` | Counter | `{call}` |
| `wrpc.server.queue.depth` | UpDownCounter | `{call}` |
| `wrpc.server.queue.wait` | Histogram | `ms` |
| `wrpc.server.rooms` | UpDownCounter | `{room}` |
| `wrpc.server.watches` | UpDownCounter | `{watch}` — live [watches](./auth#what-outlives-the-call) by `wrpc.watch.kind`: `watch` (`context.watch()`), `room` (a hold of the rooms `context.join` joined). A `watch` series that only grows is a `release()` forgotten; `maxSubscriptions` is its end, a `429` |
| `wrpc.server.identity.ends` | Counter | `{end}` — what ended with the identity it was admitted as, by `wrpc.watch.kind` (`feed`, `watch`, `room`) and `wrpc.auth.reason` (`expired`, `revoked`, `invalid`, `forbidden`). A connection that closed is not counted: a rise of `invalid` or `forbidden` is the gate's doing, not the users' |
| `wrpc.server.auth.undecided` | Counter | `{ask}` — [rights](./auth#rights) whose function threw, by `wrpc.auth.stage`: refused with a `503`, and nobody was told no. Alert on it — it is a database of the application's that is away, or a bug — while a rise of `403` is the callers' doing |
| `wrpc.server.hooks.failures` | Counter | `{failure}` — [hooks](./hooks) that only observe and failed at it, by `wrpc.hook.phase` and `wrpc.hook.reason`: `error` (threw), `stalled` (did not settle within [`observerTimeout`](./hooks#observer-timeout)). What they observed went on; a report that is not getting out looks like this |
| `wrpc.server.events.dropped` | Counter | `{event}` — inbound events that found no room behind the hooks of the ones before them ([`eventOrder`](./hooks#event-order) `limit` and `bytes`): a hook is slower than its peers send |
| `wrpc.cluster.verifications` | Counter | `{envelope}` — cluster envelopes refused under `cluster.secret`, by `wrpc.cluster.outcome`: `unsigned`, `badsig`, `error`, and `replay` (signed, but a repeat, on another channel, outside the clock window or uncounted) — and `unsequenced`, an envelope with no counter **accepted** under `replay: 'accept'`: a 1.x node still in the cluster. When that series stays flat, the option can go |
| `wrpc.compression.failures` | Counter | `{message}` — messages a compression codec threw on, by `wrpc.compression.carrier` (`ws`, `http`, `sse`, `wt`, `rooms`, `cluster`, `broker`) and `wrpc.compression.direction` (`encode`: sent plain; `decode`: refused). Recorded on the failure path only |
| `wrpc.rtc.assertions` | Counter | `{assertion}` — trust assertions verified, by `wrpc.rtc.outcome`: `ok`; `missing`, `signature`, `fingerprint`, `subject` are **substitution signals** (a peer presenting no token, another key's, a replayed one, or someone else's); `expired`, `kid`, `issuer`, `malformed` are operational (clock, rotation, configuration) |
| `wrpc.broker.delivery.attempts` | Histogram | `{attempt}` |

The four `wrpc.rtc.*` instruments come from a [WebRTC peer](./webrtc): open
links by `wrpc.rtc.role` (`initiator` / `responder`), redials and knocks
after a link failed by role, ICE restarts by `wrpc.rtc.outcome`
(`requested`, `recovered`, `failed`), and closed links by reason and side —
a `refused` close is a peer a trust policy turned away, a `gave-up` one a
path that never came back. A peer's host half also records the
ordinary server spans and `wrpc.server.connections` under
`wrpc.transport: 'webrtc'`.

The two `wrpc.broker.*` instruments come from the
[message-broker](./brokers) bindings: messages consumed into procedures by
`messaging.system` and `wrpc.broker.outcome` (`ack`, `retry`, `release`,
`dead`), and messages published by outcome (`ok`, `error`).
`wrpc.broker.refused` counts what a [sealed](./encryption#brokers) feed or
consumer could not open, by `messaging.system` and `wrpc.reason` (`unsealed`,
`kid`, `open`, `format`, `replay`) — a rising `kid` series during a rotation
is a fleet that dropped a key before the backlog under it drained. A consumed
message's call span is a `CONSUMER` span carrying `messaging.*` attributes,
parented on the trace context the message arrived with; a published one is a
`PRODUCER` span whose context rides in the message headers.

`wrpc.server.sse.events` labels a closed kind set — `open`, `reattach`,
`replay`, `gap`, `expired` — and the `gap`/`expired` series are **real event
loss**, the signal replay sizing is tuned from. `wrpc.client.reconnects`
counts every *scheduled* attempt (`attempted`) plus the terminal outcomes
(`recovered`, `exhausted`), so its rate is the reconnect pressure and a storm
that keeps recovering stays visible. Early HTTP/SSE refusals that happen
before any client exists (CORS 403, 404, 405, capacity 429/503) are counted
on `wrpc.server.calls` under the `<unknown>` target.

`wrpc.client.heartbeat.rtt` is the client's only true latency signal that
does not need a call to produce it: the app-level ping/pong is an exact round
trip, and it keeps reporting while the application is idle. A heartbeat that
timed out records no sample — there is no round trip to measure, and a value
invented from the timeout would say more about your configuration than about
the network. Nothing is recorded on this instrument for it: a timeout is the
client's `heartbeat.timeout` log line and, because the connection is then
terminated and dialled again, an `attempted` on `wrpc.client.reconnects`.

`wrpc.server.sessions` labels six operations — `create`, `restore`,
`touch`, `destroy`, `evict`, `expire` — where it once only ever said
`restore`. `evict` is the one to alert on: unlike `expire` it discards
sessions that are still live, so it means signed-in users were signed out to
stay under `maxSessions`.

`wrpc.stream.direction` finally has both values. `send` is recorded only by
the server: on the client the counter has nothing to feed and the bytes
would only cost the browser bundle. `receive` counts what **arrived** for a
stream the server holds — kept, refused by a cap, or dropped into a stream
that was already over — so it is the peer's traffic, not the handler's diet.

`wrpc.server.streams` is how each stream ended, and the one place a refusal
shows without debug logs — a `413`, a `429` and a `499` are said at debug,
because any peer can drive them:

| `wrpc.stream.direction` | `wrpc.stream.outcome` | Means |
| --- | --- | --- |
| `receive` | `closed` | Read to its end. |
| `receive` | `failed` + code | Cut short for its reader: `400` (the sender broke its announced size), `413` ([`maxStreamBuffer`](./streams#limits), or a reader too far behind), `408` (nobody read it within `streamIdleTimeout`, or its reader took nothing of what waited for that long while its sender was [held back](./streams#limit)), `499` (its sender terminated it), `503` (the connection closed). |
| `receive` | `terminated` | Its reader let go of it. |
| `receive` | `refused` + `429` | Announced past `maxStreams`. |
| `send` | `refused` + `429` | A handler asked for one more than [`maxOutboundStreams`](./streams#limits): never opened, and its call answered `429`. |
| `send` | `closed` / `terminated` | The handler ended it, or terminated it. |
| `send` | `cancelled` + code | The receiver ended it: `499` (its reader let go), or the code it failed or was refused with there. |
| `send` | `stalled` + `408` | This end stopped it itself: its receiver [held it back](./streams#limit) and went silent, or held it at one limit past `streamHoldTimeout`. |
| `send` | `lost` | The connection closed under it. |

A rising `receive failed 413` is a `maxStreamBuffer` too small for the uploads
that run ahead of their calls — or, on uWebSockets.js, for a sink slower than
its network; `receive failed 408` is uploads whose handlers never read
them, or stopped reading; `send stalled` is receivers that went away without
their connection saying so.

`wrpc.broker.delivery.attempts` is recorded when a message SETTLES — on an
ack or a dead-letter, never on a retry — so it is the distribution of how
many deliveries each message took, not a triangle counting the same message
once per attempt.

### Metric attributes

Every label a series can carry, and what it may say. Each value set is closed
— chosen by this package, never by a peer — except the two that name your own
declarations: the `rpc.service` / `rpc.method` of a procedure and the
`wrpc.event.name` of an event, both from the router (a name that resolves to
nothing is `<unknown>`).

| Attribute | On | Values |
| --------- | -- | ------ |
| `rpc.service`, `rpc.method` | `rpc.server.duration`, `rpc.client.duration`, `wrpc.server.calls`, `wrpc.client.calls`, `wrpc.server.subscriptions`, `wrpc.server.subscription.values` | the procedure; the four call instruments also say `rpc.system` (`wrpc`) |
| `wrpc.status` | the four call instruments | `ok`, `error`, `cancelled`, `timeout` |
| `rpc.wrpc.status_code` | `wrpc.server.calls`, `rpc.server.duration`, `wrpc.server.streams` | the code a call or a stream failed with |
| `wrpc.transport` | `wrpc.server.connections`, `wrpc.server.backpressure` | `ws`, `http`, `sse`, `event`, `webrtc`, `wt`, `broker` |
| `wrpc.revision` | `wrpc.server.connections` | `1`, `2` |
| `wrpc.event.name` | `wrpc.server.broadcasts`, `wrpc.server.broadcast.recipients` | the `unit/event` that was emitted |
| `wrpc.published` | `wrpc.server.broadcasts` | `true` when the emit also went to the backplane |
| `wrpc.stream.direction`, `wrpc.stream.outcome` | `wrpc.server.stream.bytes` (direction only), `wrpc.server.streams` | the table below |
| `wrpc.channel.kind` | `wrpc.server.backplane.gaps` | `room`, `broadcast` |
| `wrpc.compression.carrier`, `wrpc.compression.direction` | `wrpc.compression.failures` | the carrier; `encode`, `decode` |
| `wrpc.session.op` | `wrpc.server.sessions` | `create`, `restore`, `revalidate`, `recheck`, `revoke`, `touch`, `destroy`, `evict`, `expire` |
| `wrpc.session.result` | `wrpc.server.sessions` | `ok`, `error`; for a `restore` and a `revalidate`, `hit`, `miss`, `error` |
| `wrpc.sse.event` | `wrpc.server.sse.events` | `open`, `reattach`, `replay`, `gap`, `expired` |
| `wrpc.codec` | `wrpc.server.codecs` | `pa.t`, `pa.b` — the protoarray codec's text and binary form |
| `wrpc.kind`, `wrpc.outcome` | `wrpc.server.encryption` | `ws`, `wt`, `http`; `established` or the refusal's reason |
| `wrpc.cluster.type` | `wrpc.cluster.messages` | the envelope's type — `hello`, `state`, `digest`, `sync`, `delta`, `bye` (presence), `e`, `q`, `a`, `cmd` (events, asks, answers, commands) — or `<unknown>` for anything else published to the channel |
| `wrpc.cluster.op`, `wrpc.cluster.complete` | `wrpc.cluster.requests` | `fetch`, `emit`, `bask`; `false` when a node did not answer in time |
| `wrpc.cluster.outcome` | `wrpc.cluster.verifications` | `unsigned`, `badsig`, `error`, `replay`, `unsequenced` |
| `wrpc.watch.kind` | `wrpc.server.watches`, `wrpc.server.identity.ends` | `watch`, `room`; and `feed` on the ends |
| `wrpc.auth.reason` | `wrpc.server.identity.ends` | `expired`, `revoked`, `invalid`, `forbidden` |
| `wrpc.auth.stage` | `wrpc.server.auth.undecided` | `preAuthorize`, `authorize` |
| `wrpc.hook.phase`, `wrpc.hook.reason` | `wrpc.server.hooks.failures` | the phase's name; `error`, `stalled` |
| `wrpc.rtc.role`, `wrpc.rtc.outcome`, `wrpc.rtc.reason`, `wrpc.rtc.side` | the `wrpc.rtc.*` instruments | above |
| `messaging.system` | the `wrpc.broker.*` instruments | the broker's `name` |
| `wrpc.broker.outcome` | `wrpc.broker.deliveries`, `wrpc.broker.published` | `ack`, `retry`, `release`, `dead`; `ok`, `error` |
| `wrpc.broker.reason` | `wrpc.broker.rpc.session.ends` | the reason the session ended |
| `wrpc.reason` | `wrpc.broker.refused` | `unsealed`, `kid`, `open`, `format`, `replay` |
| `wrpc.reconnect.outcome` | `wrpc.client.reconnects` | `attempted`, `recovered`, `exhausted` |
| `wrpc.refresh.outcome` | `wrpc.client.refreshes` | `ok`, `failed` |

`wrpc.server.sse.channels`, `wrpc.server.rooms`, `wrpc.cluster.instances`,
`wrpc.client.connections`, `wrpc.client.heartbeat.rtt`,
`wrpc.server.queue.depth` and `wrpc.server.queue.wait` carry no attribute.

Metric attributes deliberately stay low-cardinality: the method, the status,
the transport. Packet ids and peer addresses go on spans, never on a metric
series. `wrpc.server.queue.depth` carries **no** attribute at all, per
procedure or otherwise: one series per procedure is a cardinality bomb, and
the question it answers — "is this server queueing?" — is a whole-process
one.

## Queue saturation

A call that waits for a concurrency slot spends that time inside
`rpc.server.duration`, which makes a saturated queue and a slow handler look
identical on a dashboard. They are opposite problems with opposite fixes:
one wants a bigger `queue`, the other wants the handler looked at.

`wrpc.server.queue.wait` separates them. It is the time between a call
asking for a slot and getting one, sampled per queued call;
`wrpc.server.queue.depth` is how many are waiting right now. A rising
`wait` with a flat `rpc.server.duration` minus the wait is a capacity
problem; the reverse is a handler problem.

Both are recorded only when telemetry is on — with no meter there is not even
a clock read on the path.

## How busy a worker thread is {#worker-utilization}

What a group of [worker threads](./workers) needs next — more threads, or
fewer — is told by how much of its time each one's event loop is at work.
`threads.pool(name).threads` answers that for each of them as `eventLoop`,
counted since the thread started; the share of an interval is the difference
of two readings:

```js
const { performance } = require('node:perf_hooks');

let before = new Map();
meter.createObservableGauge('app.worker.utilization').addCallback((result) => {
  const read = new Map();
  for (const { slot, threadId, eventLoop } of threads.pool('cpu').threads) {
    if (eventLoop === null) continue;
    read.set(threadId, eventLoop);
    const last = before.get(threadId);
    const share = last === undefined ? eventLoop : performance.eventLoopUtilization(eventLoop, last);
    result.observe(share.utilization, { slot });
  }
  before = read;
});
```

Above 0.7 for minutes a thread is full: calls that share it wait for each
other, and exclusive ones in the queue (`wrpc.worker.queue.wait`). `null` is a
thread that is no `Worker` of the group's: one over Piscina, whose own
`threads` say it, or the very thread that created the groups.

## What a worker's proxy holds {#proxy}

A [worker's proxy](./browser#workers-service-worker-and-sharedworker) has no meter of
its own: a worker is a browser's, and its numbers are two readings. `proxy.pages` is how
many pages are connected, `proxy.held` what waits in the worker until a packet says whose
it is — `{ streams, bytes }`, the server's streams on a
[shared connection](./browser#shared-connection) and the pages' uploads beside a
[router](./browser#worker-procedures):

```js
meter.createObservableGauge('app.proxy.pages').addCallback((result) => result.observe(proxy.pages));
meter.createObservableGauge('app.proxy.held', { unit: 'By' }).addCallback((result) => {
  result.observe(proxy.held.bytes);
});
```

Bytes that stay held are a server that writes streams whose ids no packet names; the
proxy says each one it gives up as [`proxy.stream.unclaimed`](./logging).

## Units

`rpc.server.duration` and `rpc.client.duration` are in **milliseconds**,
while current OpenTelemetry semantic conventions specify seconds for RPC
duration histograms. This is a deliberate, documented divergence rather than
an oversight.

Changing the unit under the same metric name is the worst shape a breaking
change can take: nothing errors, no alert fires, and every existing
dashboard silently becomes wrong by a factor of 1000. The `@experimental`
note on the telemetry option covers *additions* to the metric set, not
redefining a series already in use. If wRPC moves to seconds it will be
under new instrument names, at a major version, with both published for one
release.

## A note on the gauges

The seven UpDownCounter-backed gauges (`connections`, `subscriptions`,
`sse.channels`, `rooms`, `rtc.links`, `cluster.instances`, `queue.depth`)
are incremented and decremented at lifecycle edges rather than observed from
a registry. A missed decrement therefore leaks for the life of the process.
The edges are latched where that risk is real, but if you see a gauge that
never returns to zero on an idle server, that is the mechanism — report it
rather than working around it.

## Trace context

wRPC is a wire protocol, so the OpenTelemetry context manager alone cannot
link the two sides — the caller is in another process. `call`, `subscribe` and
`event` packets therefore carry two optional fields:

| Field | Carries |
| ----- | ------- |
| `tp` | W3C `traceparent` |
| `ts` | W3C `tracestate`, omitted when empty |

With `{ api }` on both ends, a client span becomes the parent of the server
span and one trace spans the network hop.

One trace can then follow a call from a page, through the server, across a
broker and into the service that consumes it:

```mermaid
sequenceDiagram
  participant C as client
  participant S as server
  participant MQ as broker
  participant W as consuming service
  Note over C: span chat/send — CLIENT
  C->>S: call { …, tp, ts }
  Note over S: span chat/send — SERVER,<br>its parent the client's span
  S->>MQ: publish, headers traceparent · tracestate
  Note over S: span orders.created publish — PRODUCER
  MQ->>W: delivery
  Note over W: span billing.v1/… — CONSUMER,<br>its parent the producer's span
```

Both fields are optional in both directions. A peer that sends none leaves the
receiver to start a root span; a peer that does not understand them ignores
them like any other unknown field. The context is per **packet**, so each call
in a [batch](./client#batching) keeps its own parent.

wRPC does not parse or serialize the W3C format — it hands the field to your
propagator. The two fields carry exactly the `traceparent` and `tracestate`
keys, so the propagator has to be the W3C one: a B3 or Jaeger propagator's
headers have other names and are not carried. On a broker message the same
context rides under the W3C header names themselves. The full wire
description is in the
[protocol reference](../reference/protocol#trace-context).

### Untrusted peers

`trustRemoteContext` defaults to `true`, as in gRPC and every HTTP
instrumentation: an inbound `traceparent` becomes the server span's parent.

A hostile client can forge trace ids, inflating cardinality or poisoning the
trace graph. The usual mitigation is at ingress, but a server facing untrusted
clients can refuse them outright:

```js
createTelemetry({ api, trustRemoteContext: false })
```

Every trace then starts on your side.

### In a browser

`createTelemetry` is the same import in a page, [2 KB](./browser#what-a-page-adds)
of it, and the client injects trace context the same way. Without a
`ZoneContextManager` or `StackContextManager` from the OpenTelemetry web SDK,
`context.active()` returns the root — so the injected traceparent names the
span wRPC just created. Still correct, just not linked to the surrounding page
interaction. Register a web context manager if you want that link.

## Failures

Telemetry never breaks a call. A broken exporter, a meter that throws, a span
implementation missing half its methods, a tracer that dies before running its
callback — each is contained, and each has a test. What propagates untouched
is an error from your own handler; that is the one thing the wrapper must not
swallow.
