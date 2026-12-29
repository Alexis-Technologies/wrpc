'use strict';

// The server half: spans for calls, subscriptions and inbound events, plus
// the instruments a server has anything to say about. Browser-reachable
// through PeerHost (the webrtc browser entry), so it counts against that
// entry's budget in scripts/size.js.

const {
  SPAN_KIND_SERVER,
  TRACEPARENT,
  GETTER,
  SETTER,
  hasMethod,
  resolvePropagation,
  telemetryOptions,
  resolveTracerAndMeter,
  DISABLED,
  targetAttributes,
  startSpanWith,
  recordSpanError,
  endSpanHandle,
} = require('./shared.js');

// A target is the wire `method` string: 'unit/name' or 'unit.ver/name'. The
// span name is that string verbatim, following the OTel `rpc.*` convention
// ($service/$method) rather than inventing a wrpc-specific scheme — APM
// tools group RPC spans by exactly this.
const buildCallAttributes = (client, packet, target, includeIdentity) => {
  const attributes = {
    'rpc.system': 'wrpc',
    ...targetAttributes(target),
    'wrpc.packet.type': packet.type,
    'wrpc.transport': client.transportKind,
    'wrpc.persistent': client.persistent,
  };
  if (packet.id) attributes['wrpc.packet.id'] = packet.id;
  // `client.source` is a remote address, so it rides behind the PII gate.
  // A session TOKEN never appears at any setting: that is a credential, not
  // an identity, and the two must not share one switch.
  if (includeIdentity && client.source) attributes['network.peer.address'] = client.source;
  // A host-built client (a broker binding) adds its own semantic
  // attributes — `messaging.*` for a consumed message.
  const extra = client.spanAttributes;
  if (extra) for (const key in extra) attributes[key] = extra[key];
  return attributes;
};

const createServerTelemetry = (given) => {
  const telemetry = telemetryOptions(given);
  if (!telemetry || typeof telemetry !== 'object') return DISABLED;

  let tracer = null;
  let meter = null;
  try {
    ({ tracer, meter } = resolveTracerAndMeter(telemetry));
  } catch {
    return DISABLED;
  }
  if (!tracer && !meter) return DISABLED;

  const includeIdentity = telemetry.includeIdentity !== false;
  // Accepting an inbound traceparent means trusting a peer not to forge one.
  // gRPC and every HTTP instrumentation make the same call, and the
  // mitigation belongs at ingress; defaulting to false would mean end-to-end
  // tracing did nothing out of the box.
  const trustRemote = telemetry.trustRemoteContext !== false;
  const propagator = resolvePropagation(telemetry);

  let duration = null;
  let calls = null;
  let connections = null;
  let subscriptions = null;
  let subscriptionValues = null;
  let broadcasts = null;
  let recipients = null;
  let streamBytes = null;
  let streams = null;
  let backpressure = null;
  let backplaneGaps = null;
  let sessions = null;
  let sseChannels = null;
  let clusterMessages = null;
  let clusterRequests = null;
  let clusterInstances = null;
  let sseEvents = null;
  let codecs = null;
  let rtcLinks = null;
  let rtcRedials = null;
  let rtcRestarts = null;
  let rtcCloses = null;
  let brokerDeliveries = null;
  let brokerPublished = null;
  let brokerRefused = null;
  let brokerAttempts = null;
  let brokerSessionEnds = null;
  let queueWait = null;
  let clusterVerifications = null;
  let rtcAssertions = null;
  let encryption = null;
  let compressionFailures = null;
  let rooms = null;
  let queueDepth = null;
  let watches = null;
  let identityEnds = null;
  let undecided = null;
  let hookFailures = null;
  let eventsDropped = null;

  // Checked separately from the others: a meter with counters and histograms
  // but no up/down counter would otherwise disable every instrument here.
  const canCount = hasMethod(meter, 'createCounter') && hasMethod(meter, 'createHistogram');
  const canGauge = hasMethod(meter, 'createUpDownCounter');
  if (canCount) {
    try {
      duration = meter.createHistogram('rpc.server.duration', {
        unit: 'ms',
        description: 'Duration of RPC calls answered by this server',
      });
      calls = meter.createCounter('wrpc.server.calls', {
        unit: '{call}',
        description: 'RPC calls answered, by outcome and status code',
      });
      subscriptionValues = meter.createCounter('wrpc.server.subscription.values', {
        unit: '{value}',
        description: 'Values yielded to subscribers',
      });
      broadcasts = meter.createCounter('wrpc.server.broadcasts', {
        unit: '{event}',
        description: 'Room broadcasts, by whether they also went to the backplane',
      });
      recipients = meter.createHistogram('wrpc.server.broadcast.recipients', {
        unit: '{client}',
        description: 'Local fan-out size of a broadcast',
      });
      streamBytes = meter.createCounter('wrpc.server.stream.bytes', {
        unit: 'By',
        description: 'Binary stream bytes, by direction',
      });
      streams = meter.createCounter('wrpc.server.streams', {
        unit: '{stream}',
        description: 'Binary streams that ended, by direction, outcome and status code',
      });
      backplaneGaps = meter.createCounter('wrpc.server.backplane.gaps', {
        unit: '{envelope}',
        description: 'Backplane envelopes a publisher sent that this instance never received',
      });
      backpressure = meter.createCounter('wrpc.server.backpressure', {
        unit: '{event}',
        description: 'Times a producer parked waiting for the transport to drain',
      });
      sessions = meter.createCounter('wrpc.server.sessions', {
        unit: '{operation}',
        description: 'Session operations, by kind and result',
      });
      identityEnds = meter.createCounter('wrpc.server.identity.ends', {
        unit: '{end}',
        description: 'Feeds, watches and rooms that ended with the identity they were admitted as, by kind and reason',
      });
      undecided = meter.createCounter('wrpc.server.auth.undecided', {
        unit: '{ask}',
        description: 'Rights whose function threw, so that nobody knows: refused with 503, by stage',
      });
      hookFailures = meter.createCounter('wrpc.server.hooks.failures', {
        unit: '{failure}',
        description: 'Observing hooks that threw, or did not settle within observerTimeout, by phase and reason',
      });
      eventsDropped = meter.createCounter('wrpc.server.events.dropped', {
        unit: '{event}',
        description: 'Inbound events that found no room behind the hooks of the ones before them',
      });
      clusterMessages = meter.createCounter('wrpc.cluster.messages', {
        unit: '{message}',
        description: 'Backplane envelopes received, by type',
      });
      clusterRequests = meter.createCounter('wrpc.cluster.requests', {
        unit: '{request}',
        description: 'Cluster requests settled, by op and completeness',
      });
      rtcRedials = meter.createCounter('wrpc.rtc.redials', {
        unit: '{attempt}',
        description: 'Redials (initiator) and knocks (responder) after a peer link failed, by role',
      });
      rtcRestarts = meter.createCounter('wrpc.rtc.ice_restarts', {
        unit: '{restart}',
        description: 'ICE restarts on peer links, by outcome',
      });
      rtcCloses = meter.createCounter('wrpc.rtc.closes', {
        unit: '{link}',
        description: 'Peer links closed, by reason and by which side closed',
      });
      sseEvents = meter.createCounter('wrpc.server.sse.events', {
        unit: '{event}',
        description: 'SSE channel lifecycle events (open/reattach/replay/gap/expired)',
      });
      codecs = meter.createCounter('wrpc.server.codecs', {
        unit: '{connection}',
        description: 'Connections that agreed on a negotiated packet codec, by carrier and by form',
      });
      brokerDeliveries = meter.createCounter('wrpc.broker.deliveries', {
        unit: '{message}',
        description: 'Broker messages consumed into procedures, by broker and settlement',
      });
      brokerPublished = meter.createCounter('wrpc.broker.published', {
        unit: '{message}',
        description: 'Messages published to a broker, by broker and outcome',
      });
      // What a sealed topic refused, by reason: a rising `kid` series during
      // a rotation is a fleet that dropped a key before its backlog drained.
      brokerRefused = meter.createCounter('wrpc.broker.refused', {
        unit: '{message}',
        description: 'Sealed broker messages a feed or a consumer could not open, by broker and reason',
      });
      // A histogram, never an attribute on the delivery counter: the attempt
      // number is unbounded, and a counter series per value is a cardinality
      // bomb. Redelivery depth was unmeasurable — the number was available
      // on every delivery and simply never recorded.
      brokerSessionEnds = meter.createCounter('wrpc.broker.rpc.session.ends', {
        unit: '{session}',
        description: 'Broker RPC sessions ended, by reason',
      });
      brokerAttempts = meter.createHistogram('wrpc.broker.delivery.attempts', {
        unit: '{attempt}',
        description: 'How many deliveries a message took to settle',
      });
      // Time a call spent waiting for a queue slot, which `rpc.server.duration`
      // folds in invisibly — so a saturated queue is indistinguishable from
      // a slow handler, which are opposite problems with opposite fixes.
      queueWait = meter.createHistogram('wrpc.server.queue.wait', {
        unit: 'ms',
        description: 'Time a call waited for a concurrency slot',
      });
      clusterVerifications = meter.createCounter('wrpc.cluster.verifications', {
        unit: '{envelope}',
        description: 'Backplane envelope authentication outcomes',
      });
      rtcAssertions = meter.createCounter('wrpc.rtc.assertions', {
        unit: '{assertion}',
        description: 'Peer trust assertion verification outcomes',
      });
      compressionFailures = meter.createCounter('wrpc.compression.failures', {
        unit: '{message}',
        description: 'Messages a compression codec failed on, by carrier and direction',
      });
      encryption = meter.createCounter('wrpc.server.encryption', {
        unit: '{handshake}',
        description: 'Session handshakes established and sealed requests refused, by kind and outcome',
      });
    } catch {
      duration = null;
      calls = null;
      subscriptionValues = null;
      broadcasts = null;
      recipients = null;
      streamBytes = null;
      streams = null;
      backpressure = null;
      backplaneGaps = null;
      sessions = null;
      clusterMessages = null;
      clusterRequests = null;
      sseEvents = null;
      codecs = null;
      rtcRedials = null;
      rtcRestarts = null;
      brokerDeliveries = null;
      brokerPublished = null;
      brokerRefused = null;
      brokerAttempts = null;
      brokerSessionEnds = null;
      queueWait = null;
      clusterVerifications = null;
      rtcAssertions = null;
      encryption = null;
      compressionFailures = null;
      identityEnds = null;
      undecided = null;
      hookFailures = null;
      eventsDropped = null;
    }
  }
  if (canGauge) {
    try {
      connections = meter.createUpDownCounter('wrpc.server.connections', {
        unit: '{connection}',
        description: 'Live connections, by transport',
      });
      subscriptions = meter.createUpDownCounter('wrpc.server.subscriptions', {
        unit: '{subscription}',
        description: 'Live subscriptions',
      });
      sseChannels = meter.createUpDownCounter('wrpc.server.sse.channels', {
        unit: '{channel}',
        description: 'Live SSE channels',
      });
      rtcLinks = meter.createUpDownCounter('wrpc.rtc.links', {
        unit: '{link}',
        description: 'Open peer links, by role',
      });
      clusterInstances = meter.createUpDownCounter('wrpc.cluster.instances', {
        unit: '{instance}',
        description: 'Peer instances this node currently sees on the backplane',
      });
      rooms = meter.createUpDownCounter('wrpc.server.rooms', {
        unit: '{room}',
        description: 'Rooms with at least one local member',
      });
      // Deliberately carries NO per-procedure attribute: one series per
      // procedure would be a cardinality bomb, and the question this answers
      // — "is the server queueing?" — is a whole-process one.
      queueDepth = meter.createUpDownCounter('wrpc.server.queue.depth', {
        unit: '{call}',
        description: 'Calls waiting for a concurrency slot',
      });
      watches = meter.createUpDownCounter('wrpc.server.watches', {
        unit: '{watch}',
        description: 'Live watches of what outlives a call, and holds of the rooms calls joined, by kind',
      });
    } catch {
      connections = null;
      subscriptions = null;
      sseChannels = null;
      clusterInstances = null;
      rtcLinks = null;
      rooms = null;
      queueDepth = null;
      watches = null;
    }
  }

  // The parent context carried by the packet, or null. Extraction is what
  // links a client span in one process to the server span in another.
  const extract = (packet) => {
    if (!propagator || !trustRemote) return null;
    if (typeof packet?.[TRACEPARENT] !== 'string') return null;
    try {
      const root = propagator.context?.active?.() ?? undefined;
      return propagator.propagation.extract(root, packet, GETTER) ?? null;
    } catch {
      return null;
    }
  };

  return {
    enabled: true,

    /**
     * Opens a span around one packet's whole lifetime and invokes `fn(handle)`
     * exactly once. The handle is mutable — `{ span, error }` — rather than a
     * raw span, because the span is NOT ended here: `endSpan` does that from
     * the caller's `finally`, which is the only place that knows the call
     * actually finished.
     */
    withSpan({ client, packet, target, kind, suffix = '' }, fn) {
      const handle = { span: null, error: false };
      if (!tracer) return fn(handle);
      const attributes = buildCallAttributes(client, packet, target, includeIdentity);
      // An explicit kind wins; otherwise the client's own (a broker consumer
      // binding marks its client CONSUMER), SERVER for everything else.
      const spanKind = kind ?? client.spanKind ?? SPAN_KIND_SERVER;
      return startSpanWith(tracer, `${target}${suffix}`, { kind: spanKind, attributes }, extract(packet), handle, fn);
    },

    /**
     * A span that is not a packet's: a message published to (PRODUCER) or
     * taken from (CONSUMER) a broker outside the dispatcher. `carrier` is the
     * packet-shaped `{ tp, ts }` a consumed message arrived with; `fn`
     * receives the handle and runs with the span active, so an `inject`
     * inside it writes this span's context into the outgoing headers.
     */
    withMessagingSpan({ name, kind, attributes, carrier = null }, fn) {
      const handle = { span: null, error: false };
      if (!tracer) return fn(handle);
      return startSpanWith(tracer, name, { kind, attributes }, carrier ? extract(carrier) : null, handle, fn);
    },

    recordError(handle, error, code) {
      recordSpanError(handle, error, code);
    },

    endSpan(handle, attributes) {
      endSpanHandle(handle, attributes);
    },

    // Fires with or without a tracer: a meter-only configuration is a
    // supported way to run wrpc.
    recordCall(target, status, code, elapsed) {
      try {
        const attributes = { 'rpc.system': 'wrpc', ...targetAttributes(target), 'wrpc.status': status };
        if (code !== undefined) attributes['rpc.wrpc.status_code'] = code;
        calls?.add(1, attributes);
        if (elapsed !== undefined) duration?.record(elapsed, attributes);
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // `revision` is the protocol revision the connection speaks (1 | 2): who
    // is still on 1.0 during an upgrade is a count, not a grep.
    recordConnection(delta, transport, revision) {
      try {
        connections?.add(delta, { 'wrpc.transport': transport, 'wrpc.revision': revision });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordSubscription(delta, target) {
      try {
        subscriptions?.add(delta, targetAttributes(target));
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordSubscriptionValues(count, target) {
      try {
        if (count > 0) subscriptionValues?.add(count, targetAttributes(target));
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordBroadcast(name, local, published) {
      try {
        broadcasts?.add(1, { 'wrpc.event.name': name, 'wrpc.published': Boolean(published) });
        recipients?.record(local, { 'wrpc.event.name': name });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordStreamBytes(direction, bytes) {
      try {
        streamBytes?.add(bytes, { 'wrpc.stream.direction': direction });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // How a stream ended. `outcome` is a closed set — closed, terminated,
    // failed, cancelled, stalled, refused, lost — and `code` the status that went
    // with it, when one did: a 413 or a 429 is said at debug in the log,
    // because any peer can drive it, and was in no metric at all.
    recordStream(direction, outcome, code) {
      try {
        const attributes = { 'wrpc.stream.direction': direction, 'wrpc.stream.outcome': outcome };
        if (code !== undefined) attributes['rpc.wrpc.status_code'] = code;
        streams?.add(1, attributes);
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // `kind` is 'room' or 'broadcast' — a closed set; the channel NAME is a
    // room name, which only the log line carries (cardinality).
    recordBackplaneGap(kind, missed) {
      try {
        backplaneGaps?.add(missed, { 'wrpc.channel.kind': kind });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordBackpressure(transport) {
      try {
        backpressure?.add(1, { 'wrpc.transport': transport });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // A codec that threw — the message left plain, or the frame was refused.
    // Called on the failure path only; nothing is counted per message.
    recordCompressionFailure(carrier, direction) {
      try {
        compressionFailures?.add(1, { 'wrpc.compression.carrier': carrier, 'wrpc.compression.direction': direction });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordSession(operation, result) {
      try {
        sessions?.add(1, { 'wrpc.session.op': operation, 'wrpc.session.result': result });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordSseChannel(delta) {
      try {
        sseChannels?.add(delta);
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordCodec(carrier, form) {
      try {
        // A connection that agreed on a negotiated packet codec, by the
        // carrier it came by and the codec's form (`pa.t`, `pa.b`) — beside
        // wrpc.server.connections, the share of the fleet's connections
        // that speak it. Both closed sets.
        codecs?.add(1, { 'wrpc.transport': carrier, 'wrpc.codec': form });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordSseEvent(kind) {
      try {
        // A closed kind set: open | reattach | replay | gap | expired. The
        // gap and expired series are REAL event loss — what replay sizing
        // is tuned from.
        sseEvents?.add(1, { 'wrpc.sse.event': kind });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordClusterMessage(type) {
      try {
        // The envelope type set is closed (hello/state/delta/bye/e/cmd/q/a)
        // — a bounded label, unlike anything peer-named.
        clusterMessages?.add(1, { 'wrpc.cluster.type': type });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // The WebRTC peer layer. `role` is 'initiator' or 'responder', an
    // ICE restart's outcome is 'requested', 'recovered' or 'failed'.
    recordRtcLink(delta, role) {
      try {
        rtcLinks?.add(delta, { 'wrpc.rtc.role': role });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordRtcRedial(role) {
      try {
        rtcRedials?.add(1, { 'wrpc.rtc.role': role });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordRtcRestart(outcome) {
      try {
        rtcRestarts?.add(1, { 'wrpc.rtc.outcome': outcome });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // A link's end. `reason` is what a goodbye may name (goodbye, refused,
    // gave-up), 'abandoned' for a close this side never sent, or 'unknown'
    // for one a newer peer named — a closed set; `remote` says whose.
    recordRtcClose(reason, remote) {
      try {
        rtcCloses?.add(1, { 'wrpc.rtc.reason': reason, 'wrpc.rtc.side': remote ? 'remote' : 'local' });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // `outcome` is a closed set: ack | retry | release | dead (consumed) and
    // ok | error (published) — bounded labels, never a queue name a peer
    // could multiply.
    recordBrokerDelivery(system, outcome) {
      try {
        brokerDeliveries?.add(1, { 'messaging.system': system, 'wrpc.broker.outcome': outcome });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // `reason` is a closed set (src/broker/rpc/server.js): the sequence
    // numbers of a gap are the log line's, never a label.
    recordBrokerSessionEnd(reason) {
      try {
        brokerSessionEnds?.add(1, { 'wrpc.broker.reason': reason });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordBrokerAttempts(system, attempts) {
      try {
        brokerAttempts?.record(attempts, { 'messaging.system': system });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordQueue(delta, waited) {
      try {
        queueDepth?.add(delta);
        if (waited !== undefined) queueWait?.record(waited);
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordRooms(delta) {
      try {
        rooms?.add(delta);
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // `kind`: `watch` (Context#watch) or `room` (a hold of Context#join).
    recordWatch(delta, kind) {
      try {
        watches?.add(delta, { 'wrpc.watch.kind': kind });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // What ended with its identity — `feed`, `watch`, `room` — and why: the
    // refusal's reason (`expired`, `revoked`, `invalid`, `forbidden`). A
    // closed connection is not counted.
    recordIdentityEnd(kind, reason) {
      try {
        identityEnds?.add(1, { 'wrpc.watch.kind': kind, 'wrpc.auth.reason': reason });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // A right that could not be asked (`preAuthorize`, `authorize`): a 503 on
    // the call's own metrics, which a store that is down is as well.
    recordUndecided(stage) {
      try {
        undecided?.add(1, { 'wrpc.auth.stage': stage });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // `reason`: `error`, or `stalled` — past `observerTimeout`.
    recordHookFailure(phase, reason) {
      try {
        hookFailures?.add(1, { 'wrpc.hook.phase': phase, 'wrpc.hook.reason': reason });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordEventDropped() {
      try {
        eventsDropped?.add(1);
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordClusterVerification(outcome) {
      try {
        clusterVerifications?.add(1, { 'wrpc.cluster.outcome': outcome });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordRtcAssertion(outcome) {
      try {
        rtcAssertions?.add(1, { 'wrpc.rtc.outcome': outcome });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // `outcome` is 'established' or a refusal reason — a closed set the
    // sealing layers spell (plaintext, handshake, protocol, kid, keys,
    // hook, authorize, timeout, queue, crypto; format, open, stale,
    // replay, replay-store on http); `kind` is ws, wt or http.
    recordEncryption(outcome, kind) {
      try {
        encryption?.add(1, { 'wrpc.kind': kind, 'wrpc.outcome': outcome });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordBrokerPublish(system, outcome) {
      try {
        brokerPublished?.add(1, { 'messaging.system': system, 'wrpc.broker.outcome': outcome });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    // `reason` is the sealer's closed set (unsealed | kid | open | format |
    // replay), never a topic or a message id.
    recordBrokerRefusal(system, reason) {
      try {
        brokerRefused?.add(1, { 'messaging.system': system, 'wrpc.reason': reason });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordClusterRequest(op, complete) {
      try {
        clusterRequests?.add(1, { 'wrpc.cluster.op': op, 'wrpc.cluster.complete': complete === true });
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    recordClusterInstances(delta) {
      try {
        clusterInstances?.add(delta);
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },

    /**
     * Writes the active trace context into a node-to-node envelope as
     * tp/ts — the cluster's cross-node hop is where a trace is most
     * valuable and used to be exactly where context was dropped.
     */
    inject(carrier) {
      if (!propagator) return;
      try {
        const active = propagator.context?.active?.();
        propagator.propagation.inject(active, carrier, SETTER);
      } catch {
        // An SDK that throws must not break the call it measures.
      }
    },
  };
};

module.exports = { createServerTelemetry };
