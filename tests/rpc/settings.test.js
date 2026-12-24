'use strict';

// The levels of the validator and serializer settings (src/rpc/settings.js):
// the host's, the router's, the unit's reserved keys, the procedure's own —
// each field from the nearest level that sets it — and the host's hooks in
// front of every other level's.

const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const { defineRouter, procedure } = require('../../src/rpc/router.js');
const { RpcServer } = require('../../src/rpc/core.js');
const { settingsOf, resolveSettings, overlay, EMPTY_SETTINGS } = require('../../src/rpc/settings.js');

// A compiler that says which level's it is: every validator it makes fails
// with that name, so a refusal tells the test whose compiler ran.
const named = (name) => ({
  compile: () => {
    const validate = () => {
      validate.errors = [{ message: name, instancePath: '' }];
      return false;
    };
    return validate;
  },
});

const schemaProc = (options = {}) =>
  procedure({ access: 'public', schema: { body: { type: 'object' } }, handler: async () => 'ok', ...options });

const refusal = async (router, unit, method) => {
  const proc = router.getProcedure(unit, '*', method);
  try {
    await proc.invoke({ signal: null }, { body: {} }, undefined, router.compiledFor(proc));
    return 'passed';
  } catch (error) {
    return error.details.issues[0].message;
  }
};

describe('settings: one level', () => {
  it('should take only its own keys, frozen, and nothing for a bag without them', () => {
    assert.strictEqual(settingsOf({ handler: () => 1 }, 'x'), EMPTY_SETTINGS);
    const settings = settingsOf({ serializer: false, validation: { output: true } }, 'x');
    assert.ok(Object.isFrozen(settings));
    assert.deepStrictEqual(settings, { serializer: false, validation: { input: undefined, output: true } });
  });

  it('should take a compiler as fastify writes it and as ajv is, and refuse anything else', () => {
    const fn =
      ({ schema }) =>
      () =>
        Boolean(schema);
    assert.strictEqual(settingsOf({ validatorCompiler: fn }, 'x').validatorCompiler, fn);
    const ajv = { compile: (schema) => () => schema.ok === true };
    const wrapped = settingsOf({ validatorCompiler: ajv }, 'x').validatorCompiler;
    assert.strictEqual(wrapped({ schema: { ok: true } })(), true);
    assert.strictEqual(settingsOf({ serializerCompiler: null }, 'x').serializerCompiler, null);
    assert.strictEqual(settingsOf({ serializerCompiler: false }, 'x').serializerCompiler, null);
    assert.throws(() => settingsOf({ validatorCompiler: 'ajv' }, 'here'), /here: validatorCompiler must be/);
    assert.throws(() => settingsOf({ serializer: 'no' }, 'here'), /here: serializer must be a boolean/);
  });

  it("should refuse 3.x's validation: { ajv, serializer } by its new names, and unknown switches", () => {
    assert.throws(
      () => defineRouter({}, { validation: { ajv: named('a') } }),
      /validation\.ajv and validation\.serializer are validatorCompiler and serializerCompiler since 4\.0/,
    );
    assert.throws(() => defineRouter({}, { validation: { outputs: true } }), /unknown key validation\.outputs/);
    assert.throws(() => defineRouter({}, { validation: { input: 'yes' } }), /validation\.input must be a boolean/);
  });

  it("should read codec's switches at every level, and refuse what they are not", () => {
    assert.doesNotThrow(() => defineRouter({ u: { codec: { payloads: true } } }, { codec: false }));
    assert.doesNotThrow(() => procedure({ handler: async () => 1, codec: { payloads: { result: true } } }));
    assert.throws(() => defineRouter({}, { codec: 'yes' }), /codec must be a boolean or an object/);
    assert.throws(() => defineRouter({}, { codec: { typed: true } }), /unknown key codec\.typed/);
    assert.throws(() => defineRouter({}, { codec: { payloads: { body: true } } }), /unknown key codec\.payloads\.body/);
    assert.throws(() => defineRouter({}, { codec: { payloads: 1 } }), /codec\.payloads must be a boolean or an object/);
    assert.throws(
      () => defineRouter({}, { codec: { carriers: { smtp: true } } }),
      /unknown carrier codec\.carriers\.smtp/,
    );
    assert.throws(() => defineRouter({}, { codec: { carriers: [] } }), /codec\.carriers must be an object/);
    assert.throws(() => defineRouter({}, { codec: { rest: 'on' } }), /codec\.rest must be a boolean/);
  });

  it("should resolve codec's switches part by part, carrier by carrier, the nearest level winning", () => {
    const resolved = resolveSettings([
      settingsOf({ codec: { payloads: true, carriers: { sse: false } } }, 'host', { codec: true }),
      settingsOf({ codec: { payloads: { args: false }, carriers: { ws: false } } }, 'router'),
      settingsOf({ codec: { rest: true } }, 'unit'),
      settingsOf({ codec: { carriers: { sse: true } } }, 'procedure'),
    ]).codec;
    assert.deepEqual(
      { ...resolved, carriers: { ...resolved.carriers } },
      {
        args: false,
        result: true,
        data: true,
        returns: true,
        carriers: { ws: false, http: true, sse: true, port: true, wt: true, webrtc: true, broker: true },
        rest: true,
        backplane: false,
      },
    );
    const off = resolveSettings([settingsOf({ codec: true }, 'a'), settingsOf({ codec: false }, 'b')]).codec;
    assert.equal(off.result, false);
    assert.equal(resolveSettings([]).codec.args, false, 'nothing is typed unless a level says so');
  });

  it('should refuse a method under a reserved unit key, and take the setting there', () => {
    for (const key of ['validation', 'serializer', 'codec']) {
      assert.throws(
        () => defineRouter({ users: { [key]: procedure(async () => 1) } }),
        new RegExp(`users\\.${key} is a reserved unit key since 4\\.0`),
      );
    }
    const router = defineRouter({ users: { serializer: false, get: async () => 1 } });
    assert.strictEqual(router.settingsFor(router.getProcedure('users', '*', 'get')).serializer, false);
    assert.strictEqual(router.getProcedure('users', '*', 'serializer'), null);
  });
});

describe('settings: the levels', () => {
  it('should read each field from the nearest level that sets it, the defaults beneath', () => {
    const top = settingsOf({ validation: { output: true }, serializer: false }, 'top');
    const near = settingsOf({ validation: { input: false } }, 'near');
    const { codec, ...defaults } = resolveSettings([]);
    assert.deepStrictEqual(defaults, {
      queueBefore: 'preHandler',
      validatorCompiler: null,
      serializerCompiler: null,
      input: true,
      output: false,
      serializer: true,
    });
    assert.equal(codec.result, false);
    const resolved = resolveSettings([top, near]);
    assert.strictEqual(resolved.input, false);
    assert.strictEqual(resolved.output, true, 'a field the nearer level left alone comes from above');
    assert.strictEqual(resolved.serializer, false);
    assert.deepStrictEqual(overlay(top, near).validation, { input: false, output: true });
    assert.strictEqual(overlay(EMPTY_SETTINGS, near), near);
  });

  it('should let the procedure, then the unit, then the router, then the host decide whose compiler runs', async () => {
    const router = defineRouter(
      {
        u: {
          validatorCompiler: named('unit'),
          own: schemaProc({ validatorCompiler: named('procedure') }),
          inherited: schemaProc(),
        },
        v: { plain: schemaProc() },
      },
      { validatorCompiler: named('router') },
    );
    assert.strictEqual(await refusal(router, 'u', 'own'), 'procedure');
    assert.strictEqual(await refusal(router, 'u', 'inherited'), 'unit');
    assert.strictEqual(await refusal(router, 'v', 'plain'), 'router');
    const bare = defineRouter({ v: { plain: schemaProc() } });
    const server = new RpcServer({ router: bare, validatorCompiler: named('host'), logger: false });
    assert.strictEqual(await refusal(server.router, 'v', 'plain'), 'host');
    const over = new RpcServer({ router, validatorCompiler: named('host'), logger: false });
    assert.strictEqual(await refusal(over.router, 'v', 'plain'), 'router', 'the router is nearer than its host');
  });

  it('should take a compiler back with null, and then need none where the check is off', () => {
    const router = defineRouter(
      {
        u: { validatorCompiler: null, unchecked: schemaProc({ validation: { input: false } }), checked: schemaProc() },
      },
      { validatorCompiler: named('router') },
    );
    assert.strictEqual(router.compiledFor(router.getProcedure('u', '*', 'unchecked')).input, null);
    assert.throws(() => router.bindHost(), /u\/checked declares schema validation but no validatorCompiler/);
  });

  it("should run a compiled validator's other answer: { error } refuses, { value } replaces", async () => {
    const compiler = () => (value) =>
      value.n === undefined ? { error: new Error('n is required') } : { value: { n: Number(value.n) } };
    const router = defineRouter(
      { u: { make: procedure({ access: 'public', schema: { body: {} }, handler: async (_c, args) => args }) } },
      { validatorCompiler: compiler },
    );
    const proc = router.getProcedure('u', '*', 'make');
    const plan = router.compiledFor(proc);
    assert.deepStrictEqual(await proc.invoke({ signal: null }, { body: { n: '7' } }, undefined, plan), {
      body: { n: 7 },
    });
    await assert.rejects(proc.invoke({ signal: null }, { body: {} }, undefined, plan), (error) => {
      assert.strictEqual(error.code, 400);
      assert.deepStrictEqual(error.details.issues, [{ message: 'n is required', path: '/body' }]);
      return true;
    });
  });

  it('should wait for a validator that answers a promise, and refuse what it refuses', async () => {
    const invoke = (validatorCompiler, body, options = {}) => {
      const router = defineRouter(
        {
          u: {
            make: procedure({
              access: 'public',
              schema: { body: {}, ...options.schema },
              handler: async (_c, args) => options.result ?? args,
              ...options.procedure,
            }),
          },
        },
        { validatorCompiler },
      );
      const proc = router.getProcedure('u', '*', 'make');
      return proc.invoke({ signal: null }, { body }, undefined, router.compiledFor(proc));
    };
    const later = (answer) => () => async (value) => answer(value);
    // A promise read as a verdict has no `.error`: it let every value through.
    await assert.rejects(
      invoke(
        later(() => ({ error: new Error('no') })),
        {},
      ),
      (error) => {
        assert.strictEqual(error.code, 400);
        assert.deepStrictEqual(error.details.issues, [{ message: 'no', path: '/body' }]);
        return true;
      },
    );
    const ajvLater = () => {
      const validate = async () => {
        validate.errors = [{ message: 'bad', instancePath: '/n' }];
        return false;
      };
      return validate;
    };
    await assert.rejects(invoke(ajvLater, {}), (error) => {
      assert.strictEqual(error.code, 400);
      assert.deepStrictEqual(error.details.issues, [{ message: 'bad', path: '/body/n' }]);
      return true;
    });
    // ajv's `$async` way: a rejection that carries the issues.
    const rejecting = () => async () => {
      throw Object.assign(new Error('validation failed'), { errors: [{ message: 'nope', instancePath: '' }] });
    };
    await assert.rejects(invoke(rejecting, {}), (error) => {
      assert.strictEqual(error.code, 400);
      assert.strictEqual(error.details.issues[0].message, 'nope');
      return true;
    });
    // Any other rejection is the validator's own failure, answered like a validator that throws.
    const failing = () => async () => {
      throw new Error('store down');
    };
    await assert.rejects(invoke(failing, {}), /Invalid arguments: store down/);
    assert.deepStrictEqual(
      await invoke(
        later((value) => ({ value: { n: Number(value.n) } })),
        { n: '7' },
      ),
      {
        body: { n: 7 },
      },
    );
    assert.deepStrictEqual(
      await invoke(
        later(() => true),
        { n: 1 },
      ),
      { body: { n: 1 } },
    );
    // The output check, where a level turned it on, waits the same way.
    const checked = {
      schema: { response: { 200: {} } },
      procedure: { validation: { output: true } },
      result: { x: 1 },
    };
    const outputOnly = () => async (value) => (value.x === 1 ? { error: new Error('x is 1') } : true);
    await assert.rejects(invoke(outputOnly, {}, checked), (error) => {
      assert.strictEqual(error.code, 500);
      assert.match(error.message, /Invalid procedure result/);
      return true;
    });
  });

  it("should wait for an ask's answer check that answers a promise", async () => {
    const router = defineRouter(
      { u: { emits: { poll: { schema: { returns: {} } } } } },
      { validatorCompiler: () => async (value) => (value.ok === true ? { value } : { error: new Error('not ok') }) },
    ).bindHost();
    const check = router.answerValidator('u/poll');
    assert.deepStrictEqual(await check({ ok: true }), { ok: true });
    await assert.rejects(check({ ok: false }), (error) => {
      assert.strictEqual(error.code, 400);
      assert.match(error.message, /Invalid answer: {2}not ok/);
      return true;
    });
  });

  it('should tell a compiler what fastify tells one, and the wire target', () => {
    const seen = [];
    const record = (input) => {
      seen.push(input);
      return () => true;
    };
    defineRouter(
      {
        u: {
          make: procedure({
            access: 'public',
            http: { method: 'POST', path: '/make' },
            schema: { body: { b: 1 }, response: { 201: { r: 1 } } },
            handler: async () => 1,
          }),
        },
      },
      { validatorCompiler: record, serializerCompiler: record, validation: { output: true } },
    );
    const byPart = Object.fromEntries(seen.map((input) => [input.httpPart ?? 'serializer', input]));
    assert.deepStrictEqual(byPart.body, {
      schema: { b: 1 },
      method: 'POST',
      url: '/make',
      target: 'u/make',
      httpPart: 'body',
    });
    assert.strictEqual(byPart.response.httpStatus, 201);
    assert.deepStrictEqual(byPart.serializer, {
      schema: { r: 1 },
      method: 'POST',
      url: '/make',
      target: 'u/make',
      httpStatus: 201,
    });
  });

  it('should keep the levels a merge carried, and bind the host beneath all of them', async () => {
    const theirs = defineRouter({ t: { plain: schemaProc() } }, { validatorCompiler: named('theirs') });
    const ours = defineRouter({ o: { plain: schemaProc() } }, { validatorCompiler: named('ours') });
    const merged = ours.merge(theirs);
    assert.strictEqual(await refusal(merged, 'o', 'plain'), 'ours');
    assert.strictEqual(await refusal(merged, 't', 'plain'), 'theirs');
    const bound = merged.bindHost({ settings: settingsOf({ validatorCompiler: named('host') }, 'host') });
    assert.strictEqual(await refusal(bound, 't', 'plain'), 'theirs');
    assert.notStrictEqual(bound, merged, 'binding makes a copy');
  });
});

describe('settings: the host level', () => {
  it("should run the host's hooks in front of every other level's, the system router's included", () => {
    const seen = [];
    const hook = (name) => async () => void seen.push(name);
    const router = defineRouter(
      { u: { hooks: { onRequest: hook('unit') }, m: procedure({ handler: async () => 1 }) } },
      { hooks: { onRequest: hook('router'), onConnect: hook('router:connect') } },
    );
    const server = new RpcServer({
      router,
      hooks: { onRequest: hook('host'), onConnect: hook('host:connect') },
      logger: false,
    });
    const chain = server.router.hooksFor(server.router.getProcedure('u', '*', 'm'));
    assert.strictEqual(chain.onRequest.length, 3);
    const system = server.router.hooksFor(server.router.getProcedure('system', '*', 'introspect'));
    assert.strictEqual(system.onRequest.length, 2, "the host's and the user router's, merged in");
    assert.strictEqual(server.router.connectionHooks.onConnect.length, 2);
    assert.throws(
      () => new RpcServer({ router, hooks: { onSomething: hook('x') }, logger: false }),
      /unknown hook phase/,
    );
  });

  it('should not change the router it was given', () => {
    const router = defineRouter({ u: { m: async () => 1 } });
    const server = new RpcServer({ router, hooks: { onRequest: async () => undefined }, logger: false });
    assert.strictEqual(router.hooksFor(router.getProcedure('u', '*', 'm')).onRequest.length, 0);
    assert.strictEqual(server.router.hooksFor(server.router.getProcedure('u', '*', 'm')).onRequest.length, 1);
  });
});

describe('settings: strict', () => {
  it('should refuse at defineRouter a schema its own levels cannot compile, and not otherwise', () => {
    const body = { access: 'public', schema: { body: { type: 'object' } }, handler: async () => 1 };
    assert.throws(
      () => defineRouter({ p: { make: procedure(body) } }, { strict: true }),
      /p\/make declares schema validation but no validatorCompiler was given at the router's levels \(strict\)/,
    );
    assert.doesNotThrow(() => defineRouter({ p: { make: procedure(body) } }));
    assert.doesNotThrow(() =>
      defineRouter({ p: { validatorCompiler: named('unit'), make: procedure(body) } }, { strict: true }),
    );
    const strict = defineRouter({}, { strict: true });
    assert.throws(() => strict.addUnit('q', { make: procedure(body) }), /strict/);
    assert.throws(() => defineRouter({}, { strict: 'yes' }), /strict must be a boolean/);
    assert.throws(
      () => defineRouter({}, { strict: true }).merge(defineRouter({ p: { make: procedure(body) } })),
      /strict/,
    );
  });
});
