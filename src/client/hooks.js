'use strict';

// @alexify/wrpc/hooks — `defineHooks(phases)`, what the `hooks` option of
// either end takes. A server reads the phases (normalizeHooks in
// src/lifecycle.js) and runs them in a pipeline of its own; for a client the
// value brings the pipeline too: ClientHooks, made per client. A client that
// was handed none carries NO_HOOKS of ./core.js and makes nothing of this.
//
// WrpcClient owns the connection, the calls and the feeds, and hands this a
// small `host`: `client`, `log`, `renewal`, `payloads`, `callTimeout`,
// `codec()` the packet codec of the application's own, `transport()` the
// name of the one in use, `within(pending)` the bound of a connection's
// hooks, `generateId()`, `inject(packet)` the trace, `deadlineOf(bounds)`;
// of its feeds `isLive(record)`, `drop(record)`, `subscribe(record, packet)`,
// `deliver(record, data)`, `end(record)`, `fail(record, error)` and
// `goesOn(record, error)`; of its events and asks `sendUnreliable(packet)`,
// `hear(name, data)`, `responderOf(name)`, `shapeAnswer(name, result)` and
// `escalate(error, event)`.
//
// Browser-budgeted.

const { ConfigError, WrpcError, ClosedError } = require('../errors.js');
const { JSON_FORM, HOOK_PHASES, normalizeHooks, Input, arrivedAs, formOf } = require('../lifecycle.js');
const { readMessage, payloadOf } = require('../raw.js');
const { TYPED_OUT } = require('../wire.js');
const { REQUEST_TIMEOUT_ERROR, CANCELLED_ERROR, now, toWrpcError, noResponder, wireOf } = require('./core.js');
const { OVER, Attempts } = require('./attempts.js');

// What the client's own rights answer for a method the introspected `authz`
// says it may not call: the server's refusal, said locally — nothing
// went on the wire, and no refresh helps it.
const LOCAL_FORBIDDEN = Object.freeze({
  message: 'Forbidden',
  code: 403,
  details: { reason: 'forbidden', local: true },
});

const RIGHTS = ['preAuthorize', 'authorize'];

// The advisory rights of a client, or null for one that has none: the server
// asks its own regardless.
const rightsOf = (options) => {
  const rights = { preAuthorize: options.preAuthorize ?? null, authorize: options.authorize ?? null };
  for (const name of RIGHTS) {
    if (rights[name] === null || typeof rights[name] === 'function') continue;
    throw new ConfigError(`WrpcClient: options.${name} must be a function`);
  }
  return rights.preAuthorize === null && rights.authorize === null ? null : rights;
};

// The args of one attempt: a copy, so that a field a hook puts there is not
// in the caller's own object — nor there twice after a retry.
const ownArgs = (args) => {
  const isPlain = typeof args === 'object' && args !== null && Object.getPrototypeOf(args) === Object.prototype;
  return isPlain ? { ...args } : args;
};

// The data of an ask nobody answers, for whoever is told of it.
const heldBy = (input) => {
  try {
    return input.value;
  } catch {
    // It does not parse: there is nothing to show.
    return undefined;
  }
};

/**
 * The hooks of one client, driven: its calls, feeds, events and asks as
 * attempts, each from its first phase to its last.
 */
class ClientHooks extends Attempts {
  #host;
  #rights;

  constructor(phases, options, host) {
    super(phases, options, host);
    this.#host = host;
    this.#rights = rightsOf(options);
  }

  /** A message with its payload left as text, for the preParsing hooks (src/raw.js). */
  read(text) {
    return readMessage(text, true);
  }

  /** The payload of a packet no attempt waits for, whichever way its message was read. */
  payloadOf(packet, field) {
    return payloadOf(packet, field);
  }

  /**
   * What asks the client's rights of one method, by its introspected
   * `authz`, where an attempt has come to a stage of them — or null for a
   * method that has nothing to ask by. Anything but `true` refuses, as on a
   * server, but for `undefined`: this end may not know the record a call
   * names, and the server does.
   */
  permitOf(authz) {
    const rights = this.#rights;
    if (rights === null || authz === undefined) return null;
    return async (stage, context, extra, args) => {
      const ask = rights[stage];
      if (ask === null) return;
      const { principal } = context;
      const isLast = stage === 'authorize';
      const word = isLast ? ask(context, principal, authz, args, extra) : ask(context, principal, authz, extra);
      const allowed = await word;
      if (allowed !== true && allowed !== undefined) throw toWrpcError(LOCAL_FORBIDDEN);
    };
  }

  // What one of the hooks' phases is to read, off a packet that came in.
  #inputOf(packet, field, letter, name) {
    const keyOf = () => `${letter}:${name}`;
    const { table } = this.#host.payloads;
    const arrived = arrivedAs(packet, field, packet[field], table, keyOf, this.has('preParsing'));
    return arrived ?? Input.parsed(field, (value) => formOf(this.#host.codec(), value), packet[field]);
  }

  // A packet up to its write: its payload what the caller's phases made of
  // it, its credential the one of the moment it leaves in.
  async #prepared(attempt, packet, field, letter, name, plan) {
    packet[field] = await attempt.prepare(plan);
    await this.#sending(attempt, packet, field, letter, name);
    const { credential } = this.#host.renewal;
    if (credential !== null) packet.auth = credential;
  }

  async #sending(attempt, packet, field, letter, name) {
    const { payloads } = this.#host;
    payloads.typed(packet, letter, name, packet[field]);
    const projected = payloads.projected(packet, letter, name, packet[field]);
    const replaced = await attempt.sending(field, packet[field], projected);
    if (replaced === null) return;
    packet[TYPED_OUT] = undefined;
    packet[field] = replaced.value;
  }

  /**
   * One try of a call. What ends it before an answer — its deadline, its
   * caller, the connection — settles its entry with the client, as without
   * hooks; the attempt is told here, and the caller hears of a failure
   * behind it. `dispatch(before)` writes the packet behind what `before`
   * does, and answers `{ packet, generation }`.
   */
  async call(packet, { signal, timeout, plan, number }, dispatch) {
    const { method: target } = packet;
    const attempt = this.open({ ...packet, args: ownArgs(packet.args), attempt: number, signal });
    let answer = null;
    const started = now();
    // The deadline of the answer's own hooks: what the call has left.
    let deadline = null;
    try {
      answer = await dispatch((isWanted) => {
        attempt.isWanted = isWanted;
        return this.#prepared(attempt, packet, 'args', 'a', target, plan);
      });
      const reading = this.#answerOf(attempt, answer, target);
      if (this.has('preParsing')) {
        const left = (timeout > 0 ? timeout : this.#host.callTimeout) - (now() - started);
        deadline = this.#host.deadlineOf({ signal, timeout: Math.max(1, left) });
      }
      const result = await (deadline === null ? reading : deadline.race(reading));
      if (signal?.aborted) throw toWrpcError(CANCELLED_ERROR);
      attempt.answered(result);
      return result;
    } catch (error) {
      if (deadline !== null && error === deadline.expired) await attempt.failed(error);
      else await this.#ended(attempt, error, answer !== null, signal);
      throw error;
    }
  }

  async #answerOf(attempt, { packet, generation }, target) {
    if (!packet.error) return attempt.receive(this.#inputOf(packet, 'result', 'r', target));
    const wire = await attempt.receive(Input.parsed('error', JSON_FORM, packet.error));
    const error = toWrpcError(wire ?? packet.error);
    this.#host.renewal.refused(error, generation);
    throw error;
  }

  // How a try that failed ended: `isAnswered` by the server, or before —
  // then what is not a hook's own is this side's deadline, its caller's
  // signal or a connection that is gone.
  async #ended(attempt, error, isAnswered, signal) {
    const isFailure = isAnswered || this.isOwn(error) || error.code === REQUEST_TIMEOUT_ERROR.code;
    if (signal?.aborted || !isFailure) return void attempt.aborted(error);
    await attempt.failed(error);
  }

  /**
   * One try of a call to an endpoint. A request has no id of its own: the
   * hooks are told one, as a server's are. `request(args, stop, attempt)`
   * makes it.
   */
  async rest(target, args, { options, plan, number }, request) {
    const { signal, meta } = options;
    const id = this.#host.generateId();
    const call = { type: 'call', id, method: target, args: ownArgs(args), meta, signal };
    const attempt = this.open({ ...call, attempt: number, via: 'rest', part: 'body' });
    const deadline = this.#host.deadlineOf(options);
    attempt.isWanted = () => deadline.expired === null && !signal?.aborted;
    const work = async () => {
      const prepared = await attempt.prepare(plan);
      return request(prepared, deadline.signal, attempt);
    };
    try {
      const result = await deadline.race(work());
      if (signal?.aborted) throw toWrpcError(CANCELLED_ERROR);
      attempt.answered(result);
      return result;
    } catch (error) {
      if (error === deadline.expired) await attempt.failed(error);
      else await this.#ended(attempt, error, true, signal);
      throw error;
    }
  }

  /** A feed's try: from its subscribe to its end, or to the close of the connection it was opened on. */
  openFeed(record) {
    const { id, target, args, lastEventId } = record;
    const packet = { type: 'subscribe', id, method: target, args };
    const attempt = this.open({ ...packet, lastEventId, attempt: ++record.attempts, isHeld: true });
    record.attempt = attempt;
    attempt.isWanted = () => record.attempt === attempt && this.#host.isLive(record);
    record.isSent = false;
    const { permit } = record;
    this.#prepared(attempt, packet, 'args', 'a', target, { permit })
      .then(() => {
        if (attempt.isOver || !attempt.isWanted()) return;
        this.#host.subscribe(record, packet);
      })
      .catch((error) => {
        if (error !== OVER && !attempt.isOver) this.#failFeed(record, attempt, error);
      });
  }

  // A feed this side ends: a hook of its own refused it, or more of its
  // values wait than may.
  #failFeed(record, attempt, error) {
    const { client } = this.#host;
    if (!this.#host.isLive(record)) return;
    this.#host.drop(record);
    // The server never heard of one refused before it was sent.
    if (client.active && record.isSent) client.send({ type: 'unsubscribe', id: record.id });
    const told = () => this.#host.fail(record, error);
    attempt.failed(error).then(told, told);
  }

  /** Each value of a feed, and its end, behind the one before it. */
  feed(record, packet, size) {
    const { attempt } = record;
    if (packet.type === 'data') {
      if (packet.eventId !== undefined) record.lastEventId = packet.eventId;
      record.renewedAt = 0;
      record.retries = 0;
    }
    record.values ??= this.values(() => {
      const error = new WrpcError('Too many values wait for the hooks', { code: 413 });
      // The queue outlives a reconnect: the attempt is the one open now.
      this.#failFeed(record, record.attempt, error);
    });
    const turn = (started) => {
      this.#feedTurn(record, attempt, packet)
        .catch((error) => this.#host.escalate(error, 'message'))
        .finally(started);
    };
    record.values.push(record.id, turn, size);
  }

  // A feed has no deadline, and a preParsing hook that never settles held up
  // every value behind it, on the connections to come as well: each of them
  // has the time of a call.
  #inTime(reading) {
    return this.has('preParsing') ? this.#host.deadlineOf({}).race(reading) : reading;
  }

  async #feedTurn(record, attempt, packet) {
    const host = this.#host;
    if (!host.isLive(record)) return;
    if (packet.type === 'data') {
      let data = undefined;
      try {
        data = await this.#inTime(attempt.receive(this.#inputOf(packet, 'data', 'd', record.target)));
      } catch (error) {
        // The attempt that is open now, whichever connection the value is of.
        return void this.#failFeed(record, record.attempt, error);
      }
      if (host.isLive(record)) host.deliver(record, data);
      return;
    }
    if (!packet.error) {
      host.drop(record);
      host.end(record);
      return void attempt.answered();
    }
    let error = null;
    try {
      const reading = attempt.receive(Input.parsed('error', JSON_FORM, packet.error));
      error = toWrpcError((await this.#inTime(reading)) ?? packet.error);
    } catch (thrown) {
      error = thrown;
    }
    await attempt.failed(error);
    // Taken back, or opened again on another connection, meanwhile.
    if (!host.isLive(record) || record.attempt !== attempt) return;
    if (!this.isOwn(error) && host.goesOn(record, error)) return;
    host.drop(record);
    host.fail(record, error);
  }

  sendEvent(name, data, unreliable) {
    const host = this.#host;
    const { client } = host;
    // As without hooks: an event for nobody is its sender's to hear of.
    if (!client.active) throw new ClosedError('Not connected');
    const packet = { type: 'event', name, data };
    const event = { type: 'event', id: null, method: name, args: data, part: 'data', isHeld: true };
    const run = async (started) => {
      // Made in its turn: one that found no room never was.
      const attempt = this.open(event);
      try {
        await this.#prepared(attempt, packet, 'data', 'o', name, undefined);
        host.inject(packet);
        if (!unreliable || !host.sendUnreliable(packet)) client.send(packet);
        started?.();
        attempt.answered();
      } catch (error) {
        if (error === OVER || attempt.isOver) return;
        await attempt.failed(error);
        host.escalate(error, 'event.send');
      }
    };
    // Unordered on the wire, so nothing waits for it here.
    if (unreliable) return void run(null);
    this.outbound(name, (started) => void run(started).finally(started));
  }

  /** An event the server sent, behind the ones of its queue. */
  hear(packet, size) {
    const turn = (started) => {
      this.#heard(packet, started)
        .catch((error) => this.#host.escalate(error, 'message'))
        .finally(started);
    };
    this.inbound(packet.name, turn, size);
  }

  // Through the phases of a handler; its turn ends when its listeners start.
  async #heard(packet, started) {
    const { name } = packet;
    const attempt = this.open({
      type: 'event',
      id: null,
      method: name,
      role: 'handler',
      input: this.#inputOf(packet, 'data', 'e', name),
      isHeld: true,
    });
    try {
      const data = await attempt.accept();
      const heard = this.#host.hear(name, data);
      started();
      await heard;
      attempt.answered();
    } catch (error) {
      if (error === OVER || attempt.isOver) return;
      await attempt.failed(error);
      throw error;
    }
  }

  /** An ask of the server's, through the phases of a handler. */
  async answer(packet) {
    const host = this.#host;
    const { client } = host;
    const { id, name } = packet;
    const responder = host.responderOf(name);
    const input = this.#inputOf(packet, 'data', 'e', name);
    const attempt = this.open({ type: 'event', id, method: name, role: 'handler', input, isHeld: true });
    const callback = { type: 'callback', id };
    try {
      const data = await attempt.accept(responder ? null : toWrpcError(noResponder(name)));
      const result = host.shapeAnswer(name, await attempt.shape(await responder(data)));
      callback.result = result;
      await this.#sending(attempt, callback, 'result', 'q', name);
      if (attempt.isOver) return;
      client.send(callback);
      attempt.answered(result);
    } catch (error) {
      if (error === OVER || attempt.isOver) return;
      const wire = responder ? wireOf(error) : noResponder(name);
      const refuse = (told) => {
        let said = told ?? wire;
        if (told === null) said = { message: 'Responder failed', code: 500 };
        client.send({ type: 'callback', id, error: said });
      };
      await attempt.failed(error, { wire, refuse });
      if (!responder) await client.emit('unhandled-event', { name, data: heldBy(input), id });
    }
  }
}

/**
 * `phases` as the `hooks` of a client, a server or both: `client()` makes
 * the hooks of one client, over the options beside them; a server reads
 * `phases`. One value may be given to any number of either.
 */
const defineHooks = (given = {}) => {
  const lists = normalizeHooks(given, HOOK_PHASES, 'defineHooks');
  const phases = {};
  for (const phase of HOOK_PHASES) {
    if (lists[phase].length > 0) phases[phase] = Object.freeze(lists[phase].slice());
  }
  Object.freeze(phases);
  return Object.freeze({ phases, client: (options, host) => new ClientHooks(phases, options, host) });
};

module.exports = { defineHooks };
