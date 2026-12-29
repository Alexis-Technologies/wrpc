'use strict';

// The attempts of a client's hooks: the lifecycle of a server's invocation
// (src/lifecycle.js), at the end that calls — and, for an ask it answers and
// an event it hears, at the end that handles. One function may serve both:
// `context.role` says which it is called for.
//
//   caller:   onRequest → [preAuthorize] → (onSubscribe) → preValidation →
//             [validation] → [authorize] → preHandler → preSerialization →
//             onSend → [write … answer] → preParsing → [parsing] → onResponse
//   handler:  onRequest → preParsing → [parsing] → preValidation →
//             preHandler → [responder, listeners] → preSerialization →
//             onSend → [write] → onResponse
//
//   a failure: (onTimeout) → onError → onResponse, an answer of this end's
//   passing onSend between them; a caller that took its call back and a
//   connection that closed: onRequestAbort
//
// Every try is an attempt of its own, from onRequest on: a retry, a call
// after its refresh, a feed opened again. ClientHooks (./hooks.js) drives
// them over the connection, the calls and the feeds of its client.
//
// Browser-budgeted.

const {
  INVOCATION_PHASES,
  HOOK_PHASES,
  normalizeHooks,
  Input,
  UNPARSED,
  Invocation,
  formOf,
  runHooks,
  runShaping,
  runParsing,
  runSending,
  OBSERVER_TIMEOUT,
  observersUntil,
  runHooksSafe,
  answerHead,
} = require('../lifecycle.js');
const { decodePayload } = require('../attachments.js');
const { EventOrder, normalizeEventOrder } = require('../event-order.js');
const { ConfigError, WrpcError, statusIn } = require('../errors.js');
const { checkLimit } = require('../utils.js');

const NO_META = Object.freeze({});
// What ends the phases of an attempt that is over already: whatever the
// hook at work answers is nobody's any more.
const OVER = Symbol('over');
// What answers each kind of packet, as the last phases name it.
const ANSWER_OF = { __proto__: null, call: 'callback', subscribe: 'end', event: 'event' };

/** What the hooks of one attempt share: the client's half of a server's Context. */
class ClientContext {
  state = {};
  // A server's, where it stands inside a host framework.
  request = null;
  // Who the client's `principal` option says the user is.
  principal = null;

  constructor(client, log, { role = 'caller', attempt = 1, method, meta, signal = null }) {
    this.client = client;
    this.log = log;
    this.role = role;
    this.attempt = attempt;
    this.method = method;
    this.callMeta = meta ?? NO_META;
    this.signal = signal;
  }
}

/** One try of a call, a feed or an event, as its hooks see it. */
class Attempt {
  #hooks;
  #lists;
  #subscribed = false;
  #sent = false;
  isOver = false;
  /** The client's word on whether anybody still waits for this attempt. */
  isWanted = () => true;

  constructor(hooks, lists, context, call) {
    this.#hooks = hooks;
    this.#lists = lists;
    this.context = context;
    this.call = call;
  }

  #check() {
    if (this.isOver || !this.isWanted()) throw OVER;
  }

  async #run(phase, payload) {
    if (this.#lists[phase].length === 0) return;
    await runHooks(this.#lists[phase], this.context, payload, this.call.extra);
    this.#check();
  }

  #safe(phase, payload, until) {
    return runHooksSafe(this.#lists[phase], this.context, payload, this.#hooks, phase, this.call.extra, until);
  }

  // Runs what is this side's own — a hook, a validator — and marks what it
  // throws: neither a retry nor a new credential helps it.
  async #own(work) {
    try {
      return await work();
    } catch (error) {
      if (error === OVER) throw error;
      throw this.#hooks.owned(error);
    }
  }

  // The client's own word on a right of this attempt, where its method has
  // one to ask about: `permit` rejects where it is refused.
  async #ask(permit, stage, args = undefined) {
    if (permit === null) return;
    await permit(stage, this.context, this.call.extra, args);
    this.#check();
  }

  async #identify() {
    if (!this.#hooks.hasPrincipal) return;
    await this.#hooks.identify(this.context);
    this.#check();
  }

  /** The caller's phases before the write; answers the args to be written. */
  prepare({ permit = null, validate = null } = {}) {
    const { call } = this;
    call.begun = true;
    return this.#own(async () => {
      await this.#identify();
      await this.#run('onRequest', call.head);
      await this.#ask(permit, 'preAuthorize');
      if (call.head.type === 'subscribe') {
        await this.#run('onSubscribe', call.head);
        this.#subscribed = true;
      }
      const args = call.parse();
      await this.#run('preValidation', args);
      validate?.(args);
      await this.#ask(permit, 'authorize', args);
      await this.#run('preHandler', args);
      return this.#shape(args);
    });
  }

  /** The handler's phases before its responder or listeners; answers the data they are handed. */
  accept(refusal = null) {
    const { call } = this;
    call.begun = true;
    return this.#own(async () => {
      await this.#identify();
      await this.#run('onRequest', call.head);
      if (refusal !== null) throw refusal;
      if (this.#lists.preParsing.length > 0) {
        await runParsing(this.#lists.preParsing, this.context, call.input, call.extra);
        this.#check();
      }
      const data = call.parse();
      await this.#run('preValidation', data);
      await this.#run('preHandler', data);
      call.start();
      return data;
    });
  }

  async #shape(value) {
    if (this.#lists.preSerialization.length === 0) return value;
    const shaped = await runShaping(this.#lists.preSerialization, this.context, value, this.call.extra);
    this.#check();
    return shaped;
  }

  /** A responder's result, as the preSerialization hooks shape it. */
  shape(result) {
    this.call.writes('result');
    return this.#own(() => this.#shape(result));
  }

  // What the onSend hooks made of a payload (runSending).
  async #send(field, payload) {
    this.#sent = true;
    const { call } = this;
    const head = answerHead(field === 'result' ? 'callback' : call.head.type, call.head.id);
    const wire = { field, payload, projected: false };
    const sent = await runSending(this.#lists.onSend, this.context, head, wire, call);
    this.#check();
    return sent;
  }

  /**
   * onSend over the payload of a packet: the value to be written in place of
   * `value`, as `{ value }`, or null where the hooks left it alone. `shown`:
   * what the far end will read of it, where that is not all of it.
   */
  async sending(field, value, shown = value) {
    if (this.#lists.onSend.length === 0) return null;
    return this.#own(async () => {
      const payload = shown === undefined ? undefined : formOf(null, shown).encode(shown);
      const sent = await this.#send(field, payload);
      if (sent.replaced !== true) return null;
      return { value: typeof sent.payload === 'string' ? sent.value : decodePayload(sent.payload) };
    });
  }

  /** onSend over the body of an endpoint's request, which leaves as they answer it. */
  async sendingBody(body, format, isBodiless) {
    if (this.#lists.onSend.length === 0) return body;
    const { call } = this;
    return this.#own(async () => {
      this.#sent = true;
      call.writes('body', format);
      const head = answerHead('call', call.head.id);
      let payload = body ?? null;
      for (const hook of this.#lists.onSend) {
        const next = await hook(this.context, head, payload, call.extra);
        if (next !== undefined) payload = next;
      }
      this.#check();
      if (payload === null) return undefined;
      if (isBodiless) throw new WrpcError('onSend answered a body for a request that has none', { code: 500 });
      return payload;
    });
  }

  /**
   * An answer on its way in: its payload behind the preParsing hooks,
   * parsed. Whoever calls says whether anybody still waits for it.
   */
  receive(input) {
    const { call } = this;
    call.input = input;
    call.part = null;
    call.format = null;
    return this.#own(async () => {
      if (this.#lists.preParsing.length > 0) {
        await runParsing(this.#lists.preParsing, this.context, input, call.extra);
      }
      try {
        return input.value;
      } catch (error) {
        throw new WrpcError(`Invalid ${input.format === 'typed' ? 'typed ' : ''}${input.part}`, {
          code: 500,
          cause: error.cause ?? error,
        });
      }
    });
  }

  /**
   * receive() for the body of an endpoint's answer: `raw`, which
   * `parse` reads — or nothing, where the answer has none.
   */
  receiveBody(part, format, parse, raw, isAbsent = false) {
    const form = { format, encode: null, parse };
    return this.receive(isAbsent ? Input.absent(part, form, undefined) : Input.raw(part, form, raw));
  }

  #end() {
    if (this.isOver) return false;
    this.isOver = true;
    this.#hooks.left(this);
    return this.call.end();
  }

  // The last phases: nobody waits for them, but onUnsubscribe for the one
  // before it.
  async #close(phase, code) {
    const { id, type } = this.call.head;
    const until = this.#subscribed ? this.#hooks.until() : null;
    const answer = ANSWER_OF[type === 'event' && id !== null ? 'call' : type];
    await this.#safe(phase, answerHead(answer, id, code), until);
    if (!this.#subscribed) return;
    const terminal = { type: 'end', id };
    const { error } = this.call;
    if (error !== undefined) terminal.error = { message: error.message, code };
    await this.#safe('onUnsubscribe', terminal, until);
  }

  /** Over, and well: the answer was handed on, written, or the feed ended. */
  answered(result = undefined) {
    if (!this.#end()) return;
    this.call.result = result;
    void this.#close('onResponse', undefined);
  }

  /** Taken back by its caller, or by a connection that closed. */
  aborted(error) {
    if (!this.#end()) return;
    this.call.error = error;
    void this.#close('onRequestAbort', error.code);
  }

  /**
   * A failure, observed before anybody hears of it — for `observerTimeout` at
   * most: whoever called waits behind the hooks, its own deadline long past.
   * onTimeout hears of any 408, as on a server: a call's `timeout` runs at
   * both ends, and whose clock was up first is nothing to go by.
   * `refuse(payload)`: where the failure is this end's answer, writes it —
   * `wire` as it is, or the payload an onSend hook made of it.
   */
  async failed(error, { wire = null, refuse = null } = {}) {
    if (this.isOver) return;
    const { call } = this;
    const wasSent = this.#sent;
    const code = statusIn(error) ?? 500;
    // Told from here on as a failure, whatever else comes.
    if (!this.#end()) return void refuse?.(undefined);
    call.error = error;
    call.writes('error');
    const until = this.#hooks.until();
    if (code === 408) await this.#safe('onTimeout', error, until);
    await this.#safe('onError', error, until);
    if (refuse !== null) refuse(await this.#refusal(wire, code, wasSent));
    void this.#close('onResponse', code);
  }

  // What an onSend hook makes of an answer that is an error: undefined for
  // the error as it is, null where the hook threw on it — the error it was
  // handed may be what it refused to let out.
  async #refusal(wire, code, wasSent) {
    if (wasSent || this.#lists.onSend.length === 0) return undefined;
    try {
      const head = answerHead('callback', this.call.head.id, code);
      const payload = { field: 'error', payload: JSON.stringify(wire), projected: false };
      const sent = await runSending(this.#lists.onSend, this.context, head, payload, this.call);
      return sent.replaced === true ? sent.value : undefined;
    } catch (thrown) {
      this.#hooks.hookFailed('onSend', thrown);
      return null;
    }
  }
}

/** What a client's hooks are kept in: the lists, the attempts they are at work on, the order of its events. */
class Attempts {
  #lists;
  #host;
  #order;
  #in = null;
  #out = null;
  #dropped = 0;
  #observerTimeout;
  // Who the user is: a value, or a function asked for every attempt.
  #principal;
  // What a closed connection ends: feeds, events, asks. A call is settled by
  // the client, with everything else that waits for an answer.
  #live = new Set();
  // The errors that are this side's own (Attempt#own).
  #owned = new WeakSet();
  /** Whether any phase of an invocation has a hook: a client asks before it makes an attempt. */
  isOn = false;

  /** `phases` as defineHooks took them, and the client's options beside them. */
  constructor(phases, { eventOrder, observerTimeout = OBSERVER_TIMEOUT, principal = null }, host) {
    this.#principal = principal;
    this.#lists = normalizeHooks(phases, HOOK_PHASES, 'WrpcClient');
    this.#order = normalizeEventOrder(eventOrder, 'WrpcClient');
    this.#observerTimeout = checkLimit('WrpcClient', 'observerTimeout', observerTimeout);
    this.#host = host;
    this.#look();
  }

  /** When the observers of what happens now stop being waited for. */
  until() {
    return observersUntil(this.#observerTimeout);
  }

  get hasPrincipal() {
    return this.#principal !== null;
  }

  async identify(context) {
    const principal = this.#principal;
    context.principal = (typeof principal === 'function' ? await principal() : principal) ?? null;
  }

  hookFailed(phase, error) {
    this.#host.log.warn({ event: 'hook.error', phase, err: error });
  }

  hookStalled(phase) {
    this.#host.log.warn({ event: 'hook.stalled', phase, timeout: this.#observerTimeout });
  }

  #look() {
    this.isOn = false;
    for (const phase of INVOCATION_PHASES) if (this.#lists[phase].length > 0) this.isOn = true;
  }

  add(phase, hook) {
    if (!HOOK_PHASES.includes(phase)) throw new ConfigError(`addHook: unknown hook phase '${phase}'`);
    if (typeof hook !== 'function') throw new ConfigError('addHook: the hook must be a function');
    this.#lists = { ...this.#lists, [phase]: [...this.#lists[phase], hook] };
    this.#look();
  }

  has(phase) {
    return this.#lists[phase].length > 0;
  }

  /**
   * An attempt: `{ type, id, method }`, `args` — or the `input` they arrived
   * as — and `{ role, attempt, meta, signal, via, part }`. `isHeld`: a closed
   * connection ends it (`closed`).
   */
  open({ type, id, method, args, input = null, via = 'packet', part = 'args', lastEventId, isHeld = false, ...rest }) {
    const { client, log } = this.#host;
    const context = new ClientContext(client, log, { method, ...rest });
    const head = { type, id, method, meta: context.callMeta };
    if (type === 'subscribe') head.lastEventId = lastEventId ?? null;
    const given = input ?? Input.parsed(part, (value) => formOf(null, value), args);
    const call = new Invocation(this.#host.transport(), via, {
      head: () => head,
      input: () => given,
      payload: () => UNPARSED,
      source: () => Object.freeze({ ...head, [given.part]: given.value }),
    });
    const attempt = new Attempt(this, this.#lists, context, call);
    if (isHeld) this.#live.add(attempt);
    return attempt;
  }

  left(attempt) {
    this.#live.delete(attempt);
  }

  /** `error` as one of this side's own; what is no object is wrapped, to be known again. */
  owned(error) {
    const known = typeof error === 'object' && error !== null ? error : new WrpcError(String(error), { code: 500 });
    this.#owned.add(known);
    return known;
  }

  isOwn(error) {
    return typeof error === 'object' && error !== null && this.#owned.has(error);
  }

  #queue(order) {
    return new EventOrder(order, {
      limit: this.#order.limit,
      bytes: this.#order.bytes,
      drop: this.#order.drop,
      dropped: (name) => {
        this.#dropped++;
        const { limit, bytes } = this.#order;
        const entry = { event: 'events.dropped', name, dropped: this.#dropped, limit, bytes };
        this.#host.log[this.#dropped === 1 ? 'warn' : 'debug'](entry);
      },
      failed: (name, error) => this.#host.log.warn({ event: 'events.order', name, err: error ?? undefined }),
    });
  }

  /** Runs an event's `task(started)` behind the ones of its direction that came before it. */
  inbound(name, task, size) {
    this.#in ??= this.#queue(this.#order.in);
    this.#in.push(name, task, size);
  }

  outbound(name, task) {
    this.#out ??= this.#queue(this.#order.out);
    this.#out.push(name, task);
  }

  /** The order of one feed's values: `full` is told where more of them wait than may. */
  values(full) {
    const { limit, bytes } = this.#order;
    return new EventOrder('all', { limit, bytes, dropped: full });
  }

  /** The connection is there: `connect()` waits for these, and a reconnect restores its feeds behind them. */
  async connected(info) {
    const { client } = this.#host;
    for (const hook of this.#lists.onConnect) {
      try {
        await this.#host.within(hook(client, info));
      } catch (error) {
        this.hookFailed('onConnect', error);
      }
    }
  }

  disconnected(info) {
    void runHooksSafe(this.#lists.onDisconnect, this.#host.client, info, this, 'onDisconnect');
  }

  /** The connection closed: what it carried is over, what waited behind an event is nobody's. */
  closed(error) {
    this.#in?.clear();
    this.#out?.clear();
    // The next connection's events wait for nothing of this one's: a hook
    // that never settles would hold them for good.
    this.#in = null;
    this.#out = null;
    this.#dropped = 0;
    for (const attempt of Array.from(this.#live)) attempt.aborted(error);
  }
}

module.exports = { OVER, Attempts };
