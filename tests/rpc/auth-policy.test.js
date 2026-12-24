'use strict';

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { normalizeAuth, resolveAuth, isJsonValue, DEFAULT_REVALIDATE } = require('../../src/auth/policy.js');
const { defineRouter, procedure } = require('../../src/rpc/router.js');
const { createAuthGate, gateFor, isAuthGate } = require('../../src/auth/gate.js');

const handler = async () => 'ok';
const allow = async () => true;
const deny = async () => false;

describe('normalizeAuth', () => {
  it('should read true and false as the enabled shorthands', () => {
    assert.equal(normalizeAuth(true, 'procedure', 'p').enabled, true);
    assert.equal(normalizeAuth(false, 'procedure', 'p').enabled, false);
  });

  it('should say nothing for undefined and null', () => {
    assert.equal(normalizeAuth(undefined, 'server', 's'), null);
    assert.equal(normalizeAuth(null, 'server', 's'), null);
  });

  it('should take a function as authenticate and imply the per-call mode', () => {
    const patch = normalizeAuth({ authenticate: handler }, 'router', 'r');
    assert.equal(patch.identity, 'call');
    assert.equal(patch.authenticate, handler);
  });

  it('should take the connection mode without a function', () => {
    const patch = normalizeAuth({ authenticate: 'connection' }, 'unit', 'u');
    assert.equal(patch.identity, 'connection');
    assert.equal(patch.authenticate, null);
  });

  it('should refuse a field of another level by name', () => {
    assert.throws(() => normalizeAuth({ revocation: 'local' }, 'procedure', 'p'), /auth\.revocation is not an option/);
    assert.throws(() => normalizeAuth({ authz: {} }, 'server', 's'), /auth\.authz is not an option/);
    assert.throws(() => normalizeAuth({ identity: 'node' }, 'unit', 'u'), /auth\.identity is not an option/);
  });

  it('should refuse values of the wrong kind', () => {
    assert.throws(() => normalizeAuth({ authenticate: 'always' }, 'router', 'r'), /authenticate must be/);
    assert.throws(
      () => normalizeAuth({ preAuthorize: true }, 'router', 'r'),
      /preAuthorize must be a function or false/,
    );
    assert.throws(() => normalizeAuth({ revalidate: -1 }, 'router', 'r'), /revalidate must be/);
    assert.throws(() => normalizeAuth({ merge: 'append' }, 'router', 'r'), /merge must be/);
    assert.throws(() => normalizeAuth({ challenge: 'Bearer\r\nX: 1' }, 'server', 's'), /challenge must be/);
    assert.throws(() => normalizeAuth('yes', 'router', 'r'), /auth must be true, false or an object/);
  });

  it('should keep the server fields on the server level', () => {
    const patch = normalizeAuth({ revocation: 'local', challenge: 'Bearer', maxCredentialBytes: 1024 }, 'server', 's');
    assert.equal(patch.revocation, 'local');
    assert.equal(patch.challenge, 'Bearer');
    assert.equal(patch.maxCredentialBytes, 1024);
  });
});

describe('resolveAuth', () => {
  const level = (value, name = 'procedure') => normalizeAuth(value, name, name);

  it('should be off with no level at all', () => {
    assert.equal(resolveAuth([]).enabled, false);
  });

  it('should be on as soon as any level spoke, with the defaults', () => {
    const policy = resolveAuth([level({})]);
    assert.equal(policy.enabled, true);
    assert.equal(policy.identity, 'call');
    assert.equal(policy.revalidate, DEFAULT_REVALIDATE);
    assert.deepEqual(policy.preAuthorize, []);
  });

  it('should let the lowest level win a scalar', () => {
    const policy = resolveAuth([level({ revalidate: 5000 }, 'server'), level({ revalidate: 'call' })]);
    assert.equal(policy.revalidate, 'call');
  });

  it('should replace an inherited function by default', () => {
    const policy = resolveAuth([level({ preAuthorize: allow }, 'server'), level({ preAuthorize: deny })]);
    assert.deepEqual(policy.preAuthorize, [deny]);
  });

  it('should chain functions under compose, top first', () => {
    const policy = resolveAuth([
      level({ preAuthorize: allow, merge: 'compose' }, 'server'),
      level({ preAuthorize: deny }),
    ]);
    assert.deepEqual(policy.preAuthorize, [allow, deny]);
  });

  it('should let a lower level take compose back to replace', () => {
    const top = level({ preAuthorize: allow, merge: 'compose' }, 'server');
    const policy = resolveAuth([top, level({ preAuthorize: deny, merge: 'replace' })]);
    assert.deepEqual(policy.preAuthorize, [deny]);
  });

  it('should drop every inherited authorizer on preAuthorize false', () => {
    const policy = resolveAuth([
      level({ preAuthorize: allow, merge: 'compose' }, 'server'),
      level({ preAuthorize: false }),
    ]);
    assert.deepEqual(policy.preAuthorize, []);
  });

  it('should keep opt-in mode off until a lower level enables it', () => {
    const top = level({ enabled: false, preAuthorize: allow }, 'server');
    assert.equal(resolveAuth([top]).enabled, false);
    assert.equal(resolveAuth([top, level(true)]).enabled, true);
  });

  it('should merge a unit authz under the procedure one', () => {
    const unit = level({ authz: { resource: 'patient', action: 'read' } }, 'unit');
    const policy = resolveAuth([unit, level({ authz: { action: 'update' } })]);
    assert.deepEqual(policy.authz, { resource: 'patient', action: 'update' });
  });
});

describe('isJsonValue', () => {
  it('should accept plain data and refuse what JSON cannot carry', () => {
    assert.equal(isJsonValue({ a: [1, 'b', null, { c: true }] }), true);
    assert.equal(isJsonValue({ check: () => true }), false);
    assert.equal(isJsonValue({ n: Number.NaN }), false);
    assert.equal(isJsonValue(new Map()), false);
    const cycle = {};
    cycle.self = cycle;
    assert.equal(isJsonValue(cycle), false);
  });
});

describe('Router auth levels', () => {
  it('should list router, unit and procedure levels top first', () => {
    const update = procedure({ handler, auth: { authz: { action: 'update' } } });
    const router = defineRouter(
      { patient: { auth: { authz: { resource: 'patient' } }, update } },
      { auth: { preAuthorize: allow } },
    );
    const levels = router.authFor(update);
    assert.deepEqual(
      levels.map((entry) => [entry.level, entry.label]),
      [
        ['router', 'defineRouter'],
        ['unit', 'patient.auth'],
        ['procedure', 'patient/update'],
      ],
    );
    assert.equal(router.hasAuth, true);
    assert.deepEqual(createAuthGate({}).authzOf(router, update), { resource: 'patient', action: 'update' });
  });

  it('should say nothing for a router without auth', () => {
    const ping = procedure({ handler });
    const router = defineRouter({ system: { ping } });
    assert.equal(router.hasAuth, false);
    assert.deepEqual(router.authFor(ping), []);
  });

  it('should refuse a method named auth inside a unit', () => {
    assert.throws(
      () => defineRouter({ users: { auth: procedure({ handler }) } }),
      /users\.auth is the unit's auth policy since 4\.0/,
    );
    assert.throws(() => defineRouter({ users: { auth: handler } }), /rename the method/);
  });

  it('should accept a unit NAMED auth at the top level', () => {
    const router = defineRouter({ auth: { signIn: procedure({ access: 'public', handler }) } });
    assert.ok(router.getProcedure('auth', '*', 'signIn'));
  });

  it('should refuse auth on a public procedure', () => {
    assert.throws(() => procedure({ access: 'public', auth: true, handler }), /access: 'public'/);
  });

  it('should keep each router its own levels through merge', () => {
    const first = procedure({ handler });
    const second = procedure({ handler });
    const a = defineRouter({ a: { first } }, { auth: { preAuthorize: allow } });
    const b = defineRouter({ b: { second } });
    const merged = a.merge(b);
    assert.equal(merged.hasAuth, true);
    assert.equal(merged.authFor(first).length, 1);
    assert.deepEqual(merged.authFor(second), []);
  });

  it('should give inbound events and consumers their levels too', () => {
    const moved = procedure({ handler });
    const created = procedure({ handler });
    const router = defineRouter({ cursor: { auth: true, on: { moved }, consumes: { created } } });
    assert.equal(router.authFor(moved).length, 1);
    assert.equal(router.authFor(created).length, 1);
  });

  it('should introspect authz only with a resolver, and refuse one JSON cannot carry', () => {
    const read = procedure({ handler, auth: { authz: { action: 'read' } } });
    const router = defineRouter({ doc: { read } });
    const gate = createAuthGate({});
    assert.equal(router.introspect().doc.read.authz, undefined);
    const described = router.introspect(null, { authz: (proc) => gate.authzOf(router, proc) });
    assert.deepEqual(described.doc.read.authz, { action: 'read' });
    const bad = defineRouter({ doc: { read: procedure({ handler, auth: { authz: { check: allow } } }) } });
    assert.throws(() => gate.checkAuthz(bad), /doc\/read auth\.authz must be JSON/);
  });

  it('should leave the checking of a level to the gate, which refuses a bad one up front', () => {
    const router = defineRouter({ a: { b: procedure({ handler, auth: { revocation: 'local' } }) } });
    assert.throws(
      () => gateFor(undefined, router, {}),
      /a\/b: auth\.revocation is not an option of the procedure level/,
    );
    const unit = defineRouter({ a: { auth: 'yes', b: handler } });
    assert.throws(() => gateFor({}, unit, {}), /a\.auth: auth must be true, false or an object/);
  });
});

describe('gateFor', () => {
  it('should build no gate when nothing set auth', () => {
    assert.equal(gateFor(undefined, defineRouter({ a: { b: handler } }), {}), null);
  });

  it('should build one for a server auth or for any router level', () => {
    assert.ok(isAuthGate(gateFor({}, defineRouter({}), {})));
    const router = defineRouter({ a: { b: procedure({ handler, auth: true }) } });
    assert.ok(isAuthGate(gateFor(undefined, router, {})));
  });

  it('should resolve the server level on top and cache the policy', () => {
    const gate = createAuthGate({ preAuthorize: allow, revalidate: 'call' });
    const b = procedure({ handler, auth: { authenticate: 'connection' } });
    const router = defineRouter({ a: { b } });
    const policy = gate.policyFor(router, b);
    assert.equal(policy.identity, 'connection');
    assert.equal(policy.revalidate, 'call');
    assert.deepEqual(policy.preAuthorize, [allow]);
    assert.equal(gate.policyFor(router, b), policy);
  });

  it('should answer null for a procedure whose policy is off', () => {
    const gate = createAuthGate({ preAuthorize: allow });
    const b = procedure({ handler, auth: false });
    assert.equal(gate.policyFor(defineRouter({ a: { b } }), b), null);
  });
});
