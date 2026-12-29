'use strict';

// Declarative REST: procedure({ http, schema }) — the option validation, the
// router's per-verb route table, the shell's trie dispatch with plain-result
// bodies, and the client's REST leg over the http transport.

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { Readable } = require('node:stream');

const { defineRouter, procedure, effectiveSchema, ClientHttpTransport } = require('../../index.js');
const { bootServer, connectClient } = require('../helpers/server.js');
const { suiteScope } = require('../helpers/scope.js');

const api = () =>
  defineRouter({
    projects: {
      create: procedure({
        access: 'public',
        http: { method: 'POST', path: '/projects/:orgId', status: 201 },
        handler: async (_ctx, { params, query, body }) => ({ orgId: params.orgId, name: body?.name, q: query }),
      }),
      findById: procedure({
        access: 'public',
        http: { method: 'GET', path: '/projects/:id' },
        handler: async (_ctx, { params, query }) => ({ id: params.id, q: query }),
      }),
      remove: procedure({
        access: 'public',
        http: { method: 'DELETE', path: '/projects/:id', status: 204 },
        handler: async () => ({ discarded: true }),
      }),
      boom: procedure({
        access: 'public',
        http: { method: 'GET', path: '/projects/:id/boom' },
        handler: async () => {
          const error = new Error('gone');
          error.code = 404;
          error.details = { why: 'archived' };
          throw error;
        },
      }),
      plain: procedure({ access: 'public', handler: async (_ctx, args) => ({ plain: true, args }) }),
    },
    misc: {
      // Deliberately outside every trie path: the conventional-mode probe.
      plain: procedure({ access: 'public', handler: async (_ctx, args) => ({ plain: true, args }) }),
    },
  });

describe('procedure({ http }) option validation', () => {
  const handler = async () => 1;

  it('should reject unknown verbs, bad paths and bad statuses', () => {
    assert.throws(() => procedure({ handler, http: { method: 'FETCH', path: '/x' } }), /http\.method/);
    assert.throws(() => procedure({ handler, http: { method: 'GET', path: 'x' } }), /http\.path/);
    assert.throws(() => procedure({ handler, http: { method: 'GET', path: '/a/*' } }), /invalid segment/);
    assert.throws(() => procedure({ handler, http: { method: 'GET', path: '/x', status: 42 } }), /http\.status/);
  });

  it('should be refused on subscriptions', () => {
    assert.throws(
      () => procedure({ handler: async function* () {}, http: { method: 'GET', path: '/x' } }),
      /does not support http/,
    );
  });

  it('should keep schema and input/output mutually exclusive', () => {
    assert.throws(
      () => procedure({ handler, schema: { body: { type: 'object' } }, input: () => {} }),
      /mutually exclusive/,
    );
  });

  it('should accept query and querystring interchangeably and throw on both-and-different', () => {
    const q = { type: 'object' };
    assert.deepStrictEqual(procedure({ handler, schema: { query: q } }).schema, { querystring: q });
    assert.deepStrictEqual(procedure({ handler, schema: { querystring: q } }).schema, { querystring: q });
    assert.strictEqual(procedure({ handler, schema: { query: q, querystring: q } }).schema.querystring, q);
    assert.throws(() => procedure({ handler, schema: { query: q, querystring: { type: 'string' } } }), /use one/);
  });
});

describe('router REST table', () => {
  it('should keep per-verb trees: same position, different param names, different verbs', () => {
    const router = defineRouter({
      projects: {
        create: { access: 'public', http: { method: 'POST', path: '/projects/:orgId' }, handler: async () => 1 },
        findById: { access: 'public', http: { method: 'GET', path: '/projects/:id' }, handler: async () => 2 },
      },
    });
    assert.deepStrictEqual(router.matchRest('POST', ['projects', '7']).params, { orgId: '7' });
    assert.deepStrictEqual(router.matchRest('GET', ['projects', '7']).params, { id: '7' });
  });

  it('should prefer static to param, answer null for an unknown path and the allowed verbs for a wrong verb', () => {
    const router = api();
    assert.strictEqual(router.matchRest('GET', ['projects', 'x']).methodName, 'findById');
    assert.strictEqual(router.matchRest('GET', ['nope']), null);
    assert.deepStrictEqual(router.matchRest('PATCH', ['projects', 'x']).allowed.sort(), ['DELETE', 'GET', 'POST']);
  });

  it('should fall back to the parameter at that place when a name leads nowhere', () => {
    const router = defineRouter({
      users: {
        settings: { http: { method: 'GET', path: '/users/me/settings' }, handler: async () => 1 },
        byId: { http: { method: 'GET', path: '/users/:id' }, handler: async () => 2 },
        posts: { http: { method: 'GET', path: '/users/:id/posts/:post' }, handler: async () => 3 },
        latest: { http: { method: 'GET', path: '/users/me/posts/latest/full' }, handler: async () => 4 },
        replace: { http: { method: 'PUT', path: '/users/:id' }, handler: async () => 5 },
      },
    });
    assert.strictEqual(router.matchRest('GET', ['users', 'me', 'settings']).methodName, 'settings');
    // `me` is a declared name here, but no GET route ends at it: `:id` does.
    // This answered null — and the request went on to the conventional mode.
    const me = router.matchRest('GET', ['users', 'me']);
    assert.strictEqual(me.methodName, 'byId');
    assert.deepStrictEqual(me.params, { id: 'me' });
    assert.strictEqual(router.matchRest('GET', ['users', '42']).methodName, 'byId');
    // Two levels back: `me/posts/latest` has no route, `:id/posts/:post` has.
    const post = router.matchRest('GET', ['users', 'me', 'posts', 'latest']);
    assert.strictEqual(post.methodName, 'posts');
    assert.deepStrictEqual(post.params, { id: 'me', post: 'latest' });
    assert.strictEqual(router.matchRest('GET', ['users', 'me', 'posts', 'latest', 'full']).methodName, 'latest');
    // Nothing continues it under either branch.
    assert.strictEqual(router.matchRest('GET', ['users', 'me', 'nope']), null);
    assert.strictEqual(router.matchRest('GET', ['users', 'me', 'settings', 'more']), null);
    // The other verbs are probed the same way: a 405, not a fall-through.
    assert.deepStrictEqual(router.matchRest('DELETE', ['users', 'me']).allowed.sort(), ['GET', 'PUT']);
  });

  it('should throw at build on a duplicate verb+path and on mixed param names in one verb', () => {
    assert.throws(
      () =>
        defineRouter({
          a: { one: { http: { method: 'GET', path: '/x' }, handler: async () => 1 } },
          b: { two: { http: { method: 'GET', path: '/x' }, handler: async () => 2 } },
        }),
      /declared by both a\/one and b\/two/,
    );
    assert.throws(
      () =>
        defineRouter({
          a: {
            one: { http: { method: 'GET', path: '/x/:id' }, handler: async () => 1 },
            two: { http: { method: 'GET', path: '/x/:key/deep' }, handler: async () => 2 },
          },
        }),
      /same position/,
    );
  });

  it('should carry the REST table through merge()', () => {
    const merged = api().merge(defineRouter({ extra: { ping: { access: 'public', handler: async () => 1 } } }));
    assert.strictEqual(merged.matchRest('POST', ['projects', '1']).methodName, 'create');
  });

  it('should expose the mapping in introspection', () => {
    const info = api().introspect().projects;
    assert.deepStrictEqual(info.create.http, { method: 'POST', path: '/projects/:orgId', status: 201 });
    assert.strictEqual('http' in info.plain, false);
  });
});

describe('effectiveSchema: default wrpc error responses with user override', () => {
  it('should derive them from the procedure options', () => {
    const proc = procedure({
      handler: async () => 1,
      timeout: 50,
      schema: { body: { type: 'object' }, response: { 200: { type: 'object' } } },
    });
    const codes = Object.keys(effectiveSchema(proc).response).sort();
    assert.deepStrictEqual(codes, ['200', '400', '403', '408', '429', '500', '503']);
  });

  it('should document only the always-set for a public, schemaless, untimed call', () => {
    const proc = procedure({ access: 'public', handler: async () => 1 });
    assert.deepStrictEqual(Object.keys(effectiveSchema(proc).response).sort(), ['429', '500', '503']);
  });

  it('should let response[code] override and false remove', () => {
    const mine = { type: 'object', properties: { custom: { type: 'string' } } };
    const proc = procedure({
      access: 'public',
      handler: async () => 1,
      schema: { response: { 500: mine, 503: false } },
    });
    const { response } = effectiveSchema(proc);
    assert.strictEqual(response[500], mine);
    assert.strictEqual('503' in response, false);
  });
});

describe('shell REST dispatch: trie hits answer plain results', () => {
  const scope = suiteScope();
  after(() => scope.close());
  let base = '';
  before(async () => {
    const { server, port } = await bootServer(scope, { router: api() });
    base = `http://127.0.0.1:${port}${server.rpc.basePath}`;
  });

  it('should take a POST with params, query and body, the status from http.status', async () => {
    const res = await fetch(`${base}/projects/42?x=1`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ name: 'Alpha' }),
    });
    assert.strictEqual(res.status, 201);
    assert.deepStrictEqual(await res.json(), { orgId: '42', name: 'Alpha', q: { x: '1' } });
  });

  it('should discard the result body on 204', async () => {
    const res = await fetch(`${base}/projects/42`, { method: 'DELETE' });
    assert.strictEqual(res.status, 204);
    assert.strictEqual(await res.text(), '');
  });

  it('should answer 405 with Allow, in REST shape, for a known path with the wrong verb', async () => {
    const res = await fetch(`${base}/projects/42`, { method: 'PATCH' });
    assert.strictEqual(res.status, 405);
    assert.deepStrictEqual(res.headers.get('allow').split(', ').sort(), ['DELETE', 'GET', 'POST']);
    assert.deepStrictEqual(await res.json(), { message: 'Method Not Allowed', code: 405 });
  });

  it('should answer errors with the wire error object, details included', async () => {
    const res = await fetch(`${base}/projects/1/boom`);
    assert.strictEqual(res.status, 404);
    assert.deepStrictEqual(await res.json(), { message: 'gone', code: 404, details: { why: 'archived' } });
  });

  it('should percent-decode path params and answer 400 on malformed escapes', async () => {
    const res = await fetch(`${base}/projects/a%2Fb`);
    assert.deepStrictEqual((await res.json()).id, 'a/b');
    const bad = await fetch(`${base}/projects/%ZZ`);
    assert.strictEqual(bad.status, 400);
  });

  it('should still answer callback packets in the conventional /:unit/:method mode', async () => {
    const res = await fetch(`${base}/misc/plain?x=1`);
    assert.strictEqual(res.status, 200);
    const packet = await res.json();
    assert.strictEqual(packet.type, 'callback');
    assert.deepStrictEqual(packet.result, { plain: true, args: { x: '1' } });
  });
});

describe('injected querystring codec', () => {
  it('should parse REST queries', async (t) => {
    const seen = [];
    const querystring = {
      parse: (text) => {
        seen.push(text);
        return { parsed: text };
      },
    };
    const { server, port } = await bootServer(t, { router: api(), querystring });
    const base = `http://127.0.0.1:${port}${server.rpc.basePath}`;
    const res = await fetch(`${base}/projects/9?a[0]=1`);
    assert.deepStrictEqual((await res.json()).q, { parsed: 'a[0]=1' });
    assert.ok(seen.length > 0);
  });
});

describe('client REST leg: mapped procedures travel as real REST requests', () => {
  const scope = suiteScope();
  after(() => scope.close());
  let server = null;
  let port = 0;
  let base = '';
  before(async () => {
    ({ server, port } = await bootServer(scope, { router: api() }));
    base = `http://127.0.0.1:${port}${server.rpc.basePath}`;
  });

  it('should keep the same args shape and a plain result, honouring the status', async (t) => {
    const client = await connectClient(t, base, { transport: ClientHttpTransport });
    await client.load('projects');
    const created = await client.api.projects.create({
      params: { orgId: '7' },
      query: { x: '1' },
      body: { name: 'B' },
    });
    assert.deepStrictEqual(created, { orgId: '7', name: 'B', q: { x: '1' } });
    assert.strictEqual(await client.api.projects.remove({ params: { id: '7' } }), undefined);
  });

  it('should reject a wire error with WrpcError carrying code and details', async (t) => {
    const client = await connectClient(t, base, { transport: ClientHttpTransport });
    await client.load('projects');
    await assert.rejects(client.api.projects.boom({ params: { id: '1' } }), (error) => {
      assert.strictEqual(error.code, 404);
      assert.strictEqual(error.message, 'gone');
      assert.deepStrictEqual(error.details, { why: 'archived' });
      return true;
    });
  });

  it('should fail a missing path param locally with 400', async (t) => {
    const client = await connectClient(t, base, { transport: ClientHttpTransport });
    await client.load('projects');
    await assert.rejects(client.api.projects.findById({ query: {} }), (error) => error.code === 400);
  });

  it('should keep packet mode for unmapped procedures', async (t) => {
    const client = await connectClient(t, base, { transport: ClientHttpTransport });
    await client.load('projects');
    assert.deepStrictEqual(await client.api.projects.plain({ n: 1 }), { plain: true, args: { n: 1 } });
  });

  it('should build the query with the injected client querystring serializer', async (t) => {
    const client = await connectClient(t, base, {
      transport: ClientHttpTransport,
      querystring: { stringify: () => 'x=custom' },
    });
    await client.load('projects');
    const found = await client.api.projects.findById({ params: { id: '1' }, query: { anything: true } });
    assert.deepStrictEqual(found.q, { x: 'custom' });
  });

  it('should pass the same shape through packet mode from a ws client', async (t) => {
    const client = await connectClient(t, `ws://127.0.0.1:${port}${server.rpc.basePath}`);
    await client.load('projects');
    const created = await client.api.projects.create({ params: { orgId: '9' }, query: {}, body: { name: 'C' } });
    assert.deepStrictEqual(created, { orgId: '9', name: 'C', q: {} });
  });
});

// ---------------------------------------------------------------------------
// Injected validation compilers (phase: ajv/fjs). Hand-rolled ajv-shaped
// fakes — no schema library enters devDependencies.

const fakeAjv = (log = []) => ({
  compile: (schema) => {
    log.push(schema);
    const validate = (value) => {
      validate.errors = null;
      if (schema.required) {
        for (const key of schema.required) {
          if (value?.[key] === undefined) {
            validate.errors = [{ message: `must have required property '${key}'`, instancePath: '' }];
            return false;
          }
        }
      }
      return true;
    };
    return validate;
  },
});

describe('injected validation: compile-once, per-part issues, details', () => {
  it('should compile each declared part exactly once, at build — the response only where output is checked', () => {
    const definition = () => ({
      p: {
        make: procedure({
          access: 'public',
          schema: { params: { id: 1 }, querystring: { id: 2 }, body: { id: 3 }, response: { 200: { id: 4 } } },
          handler: async () => 1,
        }),
      },
    });
    const compiled = [];
    defineRouter(definition(), { validatorCompiler: fakeAjv(compiled) });
    assert.deepStrictEqual(compiled.map((s) => s.id).sort(), [1, 2, 3]);
    const checked = [];
    defineRouter(definition(), { validatorCompiler: fakeAjv(checked), validation: { output: true } });
    assert.deepStrictEqual(checked.map((s) => s.id).sort(), [1, 2, 3, 4]);
  });

  it('should reject a failing part with 400 and part-prefixed issue paths', async () => {
    const router = defineRouter(
      {
        p: {
          make: procedure({
            access: 'public',
            schema: { body: { required: ['name'] } },
            handler: async (_ctx, args) => args,
          }),
        },
      },
      { validatorCompiler: fakeAjv() },
    );
    const proc = router.getProcedure('p', '*', 'make');
    await assert.rejects(proc.invoke({ signal: null }, { body: {} }, undefined, router.compiledFor(proc)), (error) => {
      assert.strictEqual(error.code, 400);
      assert.deepStrictEqual(error.details, {
        issues: [{ message: "must have required property 'name'", path: '/body' }],
      });
      return true;
    });
  });

  it('should validate the CONNECTION headers with schema.headers, issues prefixed /headers', async () => {
    const router = defineRouter(
      {
        p: {
          make: procedure({
            access: 'public',
            schema: { headers: { required: ['x-app-version'] } },
            handler: async (ctx) => ctx.meta.headers['x-app-version'],
          }),
        },
      },
      { validatorCompiler: fakeAjv() },
    );
    const proc = router.getProcedure('p', '*', 'make');
    const compiled = router.compiledFor(proc);
    // A connection that presented no such header: refused 400, same issue
    // shape as every other part, under its own /headers prefix.
    await assert.rejects(proc.invoke({ signal: null, meta: { headers: {} } }, {}, undefined, compiled), (error) => {
      assert.strictEqual(error.code, 400);
      assert.deepStrictEqual(error.details, {
        issues: [{ message: "must have required property 'x-app-version'", path: '/headers' }],
      });
      return true;
    });
    const ok = { signal: null, meta: { headers: Object.freeze({ 'x-app-version': '3' }) } };
    assert.strictEqual(await proc.invoke(ok, {}, undefined, compiled), '3');
  });

  it('should not let a coercing ajv corrupt the frozen headers snapshot', async () => {
    // An ajv compiled with coerceTypes writes coerced values back into the
    // object it validates — compiled validators are strict-mode code, so on
    // the frozen client.meta.headers that write would THROW. The router
    // therefore validates a copy; this fake mutates to prove it got one.
    const coercingAjv = {
      compile: () => {
        const validate = (value) => {
          value.coerced = 'yes';
          validate.errors = null;
          return true;
        };
        return validate;
      },
    };
    const router = defineRouter(
      { p: { make: procedure({ access: 'public', schema: { headers: {} }, handler: async () => 'ok' }) } },
      { validatorCompiler: coercingAjv },
    );
    const proc = router.getProcedure('p', '*', 'make');
    const headers = Object.freeze({ a: '1' });
    const context = { signal: null, meta: { headers } };
    assert.strictEqual(await proc.invoke(context, {}, undefined, router.compiledFor(proc)), 'ok');
    assert.strictEqual(headers.coerced, undefined, 'the frozen snapshot stayed untouched');
  });

  it('should refuse at the host, naming the procedure, a schema with parts no level can compile', () => {
    const { RpcServer } = require('../../src/rpc/core.js');
    const body = () =>
      defineRouter({ p: { make: procedure({ access: 'public', schema: { body: {} }, handler: async () => 1 }) } });
    assert.throws(() => new RpcServer({ router: body(), logger: false }), /p\/make declares schema validation/);
    // headers is an input part like any other: declaring it demands the
    // same injected compiler, loudly, at build.
    assert.throws(
      () =>
        new RpcServer({
          router: defineRouter({
            p: { make: procedure({ access: 'public', schema: { headers: {} }, handler: async () => 1 }) },
          }),
          logger: false,
        }),
      /p\/make declares schema validation/,
    );
    // The host's own level gives one: nothing is missing then.
    const compiled = [];
    const server = new RpcServer({ router: body(), validatorCompiler: fakeAjv(compiled), logger: false });
    assert.notStrictEqual(server.router.compiledFor(server.router.getProcedure('p', '*', 'make')).input, null);
    assert.strictEqual(compiled.length, 1);
    // And a schema whose checks are switched off needs no compiler.
    assert.doesNotThrow(
      () =>
        new RpcServer({
          router: defineRouter({
            p: {
              validation: { input: false },
              make: procedure({ access: 'public', schema: { body: {} }, handler: async () => 1 }),
            },
          }),
          logger: false,
        }),
    );
  });

  it("should compile each procedure on merge with its own router's compiler, the merged one filling in", () => {
    const mine = [];
    const theirs = [];
    const withAjv = defineRouter({}, { validatorCompiler: fakeAjv(mine) });
    const bare = defineRouter({});
    bare.addUnit('p', { make: procedure({ access: 'public', schema: { body: {} }, handler: async () => 1 }) });
    const merged = withAjv.merge(bare);
    assert.notStrictEqual(merged.compiledFor(merged.getProcedure('p', '*', 'make')).input, null);
    assert.strictEqual(mine.length, 1, "the receiver's compiler filled in for a router that had none");
    const own = defineRouter({}, { validatorCompiler: fakeAjv(theirs) });
    own.addUnit('q', { make: procedure({ access: 'public', schema: { body: {} }, handler: async () => 1 }) });
    const counted = mine.length;
    withAjv.merge(own);
    assert.strictEqual(mine.length, counted, 'a router that had its own compiler keeps it');
    assert.strictEqual(theirs.length, 2, 'compiled when defined, and again in the merged router');
  });
});

describe('injected serializer: the compiled fast path feeds the wire', () => {
  const serializer = {
    compile: (schema) => (value) => JSON.stringify({ ...value, serialized: true }),
  };
  const router = defineRouter(
    {
      p: {
        make: procedure({
          access: 'public',
          schema: { response: { 200: { type: 'object' } } },
          handler: async () => ({ n: 1 }),
        }),
        hooked: procedure({
          access: 'public',
          schema: { response: { 200: { type: 'object' } } },
          handler: async () => ({ n: 2 }),
        }),
      },
      // onSend disables the fast path — the hook may reshape the packet.
      q: {
        hooks: { onSend: async () => {} },
        make: procedure({
          access: 'public',
          schema: { response: { 200: { type: 'object' } } },
          handler: async () => ({ n: 3 }),
        }),
      },
    },
    { validatorCompiler: fakeAjv(), serializerCompiler: serializer },
  );

  const { bootServer: boot } = require('../helpers/server.js');
  const scope = suiteScope();
  after(() => scope.close());
  let base = '';
  before(async () => {
    assert.strictEqual(router.hasSerializers, true);
    const { server, port } = await boot(scope, { router });
    base = `http://127.0.0.1:${port}${server.rpc.basePath}`;
  });

  it('should deliver the serialized text', async () => {
    const res = await fetch(`${base}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ type: 'call', id: '1', method: 'p/make', args: {} }),
    });
    const packet = await res.json();
    assert.deepStrictEqual(packet.result, { n: 1, serialized: true });
  });

  it("should hand an onSend hook the serializer's payload — the projection holds there too", async () => {
    const res = await fetch(`${base}`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ type: 'call', id: '1', method: 'q/make', args: {} }),
    });
    const packet = await res.json();
    assert.deepStrictEqual(packet.result, { n: 3, serialized: true });
  });
});

describe('introspection carries input schema parts; client prevalidates with injected ajv', () => {
  const routerWithSchemas = () =>
    defineRouter(
      {
        p: {
          make: procedure({
            access: 'public',
            schema: { body: { required: ['name'] }, response: { 200: { type: 'object' } } },
            handler: async (_ctx, { body }) => ({ made: body.name }),
          }),
        },
      },
      { validatorCompiler: fakeAjv() },
    );

  it('should hold the input parts only in info.schema', () => {
    const info = routerWithSchemas().introspect().p.make;
    assert.deepStrictEqual(info.schema, { body: { required: ['name'] } });
  });

  it('should strip them with the introspection option { schemas: false }', () => {
    const info = routerWithSchemas().introspect(null, { schemas: false }).p.make;
    assert.strictEqual('schema' in info, false);
  });

  it('should reject locally in the client, no request made', async (t) => {
    const { server, port } = await bootServer(t, { router: routerWithSchemas() });
    const client = await connectClient(t, `ws://127.0.0.1:${port}${server.rpc.basePath}`, {
      validatorCompiler: fakeAjv(),
    });
    await client.load('p');
    let requests = 0;
    for (const peer of server.rpc.clients) peer.on('close', () => {});
    server.rpc.router.addHook?.('onRequest', async () => void requests++);
    await assert.rejects(client.api.p.make({ body: {} }), (error) => {
      assert.strictEqual(error.code, 400);
      assert.deepStrictEqual(error.details, {
        issues: [{ message: "must have required property 'name'", path: '/body' }],
      });
      return true;
    });
    assert.strictEqual(requests, 0, 'the doomed call never left the client');
    assert.deepStrictEqual(await client.api.p.make({ body: { name: 'x' } }), { made: 'x' });
  });

  it("should send a doomed call on to the server where the client's validation.input is off", async (t) => {
    const { server, port } = await bootServer(t, { router: routerWithSchemas() });
    let compiled = 0;
    const counting = {
      compile: (schema) => {
        compiled++;
        return fakeAjv().compile(schema);
      },
    };
    const client = await connectClient(t, `ws://127.0.0.1:${port}${server.rpc.basePath}`, {
      validatorCompiler: counting,
      validation: { input: false },
    });
    await client.load('p');
    await assert.rejects(client.api.p.make({ body: {} }), (error) => error.code === 400);
    assert.strictEqual(compiled, 0, 'nothing compiled on the client');
  });

  it('should send from the client and answer 400 from the server without injected ajv', async (t) => {
    const { server, port } = await bootServer(t, { router: routerWithSchemas() });
    const client = await connectClient(t, `ws://127.0.0.1:${port}${server.rpc.basePath}`);
    await client.load('p');
    await assert.rejects(client.api.p.make({ body: {} }), (error) => error.code === 400);
  });
});

// ---------------------------------------------------------------------------
// rest.version: 'auth.v1' + '/auth/signIn' -> '/v1/auth/signIn'

const versionedApi = (rest = { version: 'path' }) =>
  defineRouter(
    {
      auth: {
        signIn: procedure({
          access: 'public',
          http: { method: 'POST', path: '/auth/signIn' },
          handler: async () => ({ version: 'default' }),
        }),
      },
      'auth.v1': {
        signIn: procedure({
          access: 'public',
          http: { method: 'POST', path: '/auth/signIn' },
          handler: async () => ({ version: 'v1' }),
        }),
        root: procedure({
          access: 'public',
          http: { method: 'GET', path: '/' },
          handler: async () => ({ root: 'v1' }),
        }),
      },
    },
    { rest },
  );

describe('rest.version', () => {
  it('should validate the option', () => {
    assert.throws(() => defineRouter({}, { rest: 'path' }), /rest must be an options object/);
    assert.throws(
      () => defineRouter({}, { rest: { version: 'header' } }),
      /rest\.version must be 'path' or a function/,
    );
    assert.ok(defineRouter({}, { rest: {} }) instanceof Object, 'an empty rest object configures nothing');
    assert.throws(
      () => versionedApi({ version: () => 'no-slash' }).restRoutes(),
      /must produce a path starting with '\/'/,
    );
  });

  describe('at the router: trie, restRoutes, introspection', () => {
    it('should diverge the same declared path by version before the conflict check', () => {
      const router = versionedApi();
      assert.deepStrictEqual(
        router
          .restRoutes()
          .map((route) => `${route.http.method} ${route.http.path}`)
          .sort(),
        ['GET /v1', 'POST /auth/signIn', 'POST /v1/auth/signIn'],
      );
    });

    it('should keep proc.http as the declaration, never mutated', () => {
      const router = versionedApi();
      router.restRoutes();
      router.introspect();
      assert.strictEqual(router.getProcedure('auth', 'v1', 'signIn').http.path, '/auth/signIn');
    });

    it('should pass the vN token and the declared path to the function form', () => {
      const seen = [];
      const router = versionedApi({
        version: (version, path) => {
          seen.push([version, path]);
          return `/${version}-api${path === '/' ? '' : path}`;
        },
      });
      const paths = router
        .restRoutes()
        .map((route) => route.http.path)
        .sort();
      assert.deepStrictEqual(paths, ['/auth/signIn', '/v1-api', '/v1-api/auth/signIn']);
      assert.ok(seen.every(([version]) => version === 'v1'));
    });

    it('should let the declared paths collide loudly without the option, as before', () => {
      assert.throws(() => versionedApi({}).restRoutes(), /REST route conflict/);
    });

    it('should carry the strategy through merge either way (receiver wins)', () => {
      const carried = versionedApi().merge(defineRouter({}));
      assert.ok(carried.restRoutes().some((route) => route.http.path === '/v1/auth/signIn'));
      const adopted = defineRouter({}).merge(versionedApi());
      assert.ok(adopted.restRoutes().some((route) => route.http.path === '/v1/auth/signIn'));
    });
  });

  describe('end to end: shell dispatch, introspection, client REST leg', () => {
    const router = versionedApi();
    const scope = suiteScope();
    after(() => scope.close());
    let server = null;
    let base = '';
    before(async () => {
      const booted = await bootServer(scope, { router });
      server = booted.server;
      base = `http://127.0.0.1:${booted.port}${server.rpc.basePath}`;
    });

    it('should dispatch both versions of one declared path to their own procedure', async () => {
      // The server's router is the MERGED one (#withIntrospection), so this
      // also proves the strategy survived the merge every boot performs.
      const v1 = await fetch(`${base}/v1/auth/signIn`, { method: 'POST' });
      assert.strictEqual(v1.status, 200);
      assert.deepStrictEqual(await v1.json(), { version: 'v1' });
      const def = await fetch(`${base}/auth/signIn`, { method: 'POST' });
      assert.deepStrictEqual(await def.json(), { version: 'default' });
    });

    it("should turn a versioned path '/' into /v1", async () => {
      const res = await fetch(`${base}/v1`);
      assert.deepStrictEqual(await res.json(), { root: 'v1' });
    });

    it('should still answer packets in the conventional /auth.v1/signIn mode', async () => {
      const res = await fetch(`${base}/auth.v1/signIn`, { method: 'POST', body: '' });
      assert.strictEqual(res.status, 200);
      const packet = await res.json();
      assert.strictEqual(packet.type, 'callback');
      assert.deepStrictEqual(packet.result, { version: 'v1' });
    });

    it('should ship the prefixed path in introspection, so the client REST leg calls it', async (t) => {
      const info = server.rpc.router.introspect()['auth.v1'];
      assert.strictEqual(info.signIn.http.method, 'POST');
      assert.strictEqual(info.signIn.http.path, '/v1/auth/signIn');
      const client = await connectClient(t, base, { transport: ClientHttpTransport });
      await client.load('auth.v1');
      // Hitting the UNprefixed path would answer { version: 'default' } — the
      // assertion below is exactly the versioned-URL proof.
      assert.deepStrictEqual(await client.api['auth.v1'].signIn({}), { version: 'v1' });
    });
  });
});

describe('withMeta', () => {
  it('should reach callMeta over the mapped REST leg, in both metaFormats', async (t) => {
    const router = defineRouter({
      orders: {
        create: procedure({
          access: 'public',
          http: { method: 'POST', path: '/orders' },
          handler: async (context) => ({ ...context.callMeta }),
        }),
      },
    });
    const { origin } = await bootServer(t, { router });

    const over = async (metaFormat) => {
      const client = await connectClient(t, `${origin}/api`, {
        transport: [ClientHttpTransport],
        metaFormat,
        meta: { tenant: 'acme', traceId: 'connection' },
      });
      await client.load('orders');
      return client.api.orders.create;
    };

    for (const metaFormat of ['json', 'prefixed']) {
      const create = await over(metaFormat);

      // The gap this closes: #restCall used to destructure `signal` only, so
      // withMeta on a mapped procedure was silently dropped.
      const stamped = await create.withMeta({ idem: '9f3c' })({ body: {} });
      assert.strictEqual(stamped.idem, '9f3c', `withMeta was dropped in ${metaFormat} mode`);

      // On REST there is no packet, so the two channels are one: connection
      // meta rides every request and the per-call half is layered over it.
      assert.strictEqual(stamped.tenant, 'acme', 'connection meta must survive alongside the call meta');

      // ...and wins a key collision, because it is the more specific of the two.
      const shadowed = await create.withMeta({ traceId: 'per-call' })({ body: {} });
      assert.strictEqual(shadowed['trace-id'], 'per-call', `per-call meta lost the collision in ${metaFormat} mode`);

      // A call with no meta of its own still sees the connection bag.
      assert.deepStrictEqual(await create({ body: {} }), { tenant: 'acme', 'trace-id': 'connection' });
    }
  });
});

// --- Response headers, context.http and the cache policy (phase 2) ---------

const cacheApi = () =>
  defineRouter({
    pages: {
      // Static headers + the dynamic seam, on a public GET.
      show: procedure({
        access: 'public',
        http: { method: 'GET', path: '/pages/:id', headers: { 'X-Static': 'yes' } },
        handler: async (ctx, { params }) => {
          ctx.http.setHeader('X-Dynamic', ctx.http.method);
          ctx.http.status(202);
          return { id: params.id, seam: ctx.http !== null, url: ctx.http.url };
        },
      }),
      // The same procedure over ws sees no seam.
      seam: procedure({ access: 'public', handler: async (ctx) => ({ http: ctx.http }) }),
      reserved: procedure({
        access: 'public',
        http: { method: 'GET', path: '/pages/reserved' },
        handler: async (ctx) => {
          ctx.http.setHeader('Set-Cookie', 'x=1');
          return 1;
        },
      }),
      // A value that would split the response, and a name that is no token.
      split: procedure({
        access: 'public',
        http: { method: 'GET', path: '/pages/split' },
        handler: async (ctx, { query }) => {
          if (query.name === 'bad') ctx.http.setHeader('X Bad', 'x');
          else ctx.http.setHeader('X-Note', 'a\r\nX-Injected: 1');
          return 1;
        },
      }),
      // Cacheable public read.
      catalog: procedure({
        access: 'public',
        http: { method: 'GET', path: '/catalog', cache: { maxAge: 60, public: true, staleWhileRevalidate: 30 } },
        handler: async () => ({ items: [1, 2, 3] }),
      }),
      noEtag: procedure({
        access: 'public',
        http: { method: 'GET', path: '/catalog/plain', cache: { maxAge: 5, etag: false } },
        handler: async () => ({ v: 1 }),
      }),
      // Cache declared, but session-bearing: downgraded.
      mine: procedure({
        access: 'session',
        http: { method: 'GET', path: '/mine', cache: { maxAge: 60, public: true } },
        handler: async (ctx) => ({ user: ctx.session.state.user }),
      }),
      // A public read that starts a session mid-request: Set-Cookie → no-store.
      greet: procedure({
        access: 'public',
        http: { method: 'GET', path: '/greet', cache: { maxAge: 60, public: true } },
        handler: async (ctx) => {
          ctx.client.startSession(undefined, { user: 'ada' });
          return { hi: true };
        },
      }),
      login: procedure({
        access: 'public',
        http: { method: 'POST', path: '/login' },
        handler: async (ctx) => {
          ctx.client.startSession(undefined, { user: 'grace' });
          return { ok: true };
        },
      }),
    },
  });

describe('http.headers and http.cache', () => {
  it('should validate http.headers and http.cache when the procedure is built', () => {
    const handler = async () => 1;
    assert.throws(
      () => procedure({ handler, http: { method: 'GET', path: '/x', headers: { 'Content-Length': '3' } } }),
      /the transport owns it/,
    );
    assert.throws(
      () => procedure({ handler, http: { method: 'GET', path: '/x', headers: { 'X-A': 1 } } }),
      /must be a string/,
    );
    assert.throws(
      () => procedure({ handler, http: { method: 'POST', path: '/x', cache: { maxAge: 1 } } }),
      /only valid on GET and HEAD/,
    );
    assert.throws(
      () => procedure({ handler, http: { method: 'GET', path: '/x', cache: { maxAge: -1 } } }),
      /maxAge must be an integer/,
    );
    assert.throws(
      () => procedure({ handler, http: { method: 'GET', path: '/x', cache: {} } }),
      /maxAge must be an integer/,
    );
    const proc = procedure({
      handler,
      http: { method: 'GET', path: '/x', cache: { maxAge: 10 }, headers: { 'X-A': 'b' } },
    });
    assert.deepStrictEqual(proc.http.cache, { maxAge: 10, public: false, staleWhileRevalidate: null, etag: true });
    assert.deepStrictEqual(proc.http.headers, { 'X-A': 'b' });
  });

  it('should give the REST response seam static headers, context.http, status(), and null off HTTP', async (t) => {
    const { server, port, url } = await bootServer(t, { router: cacheApi() });
    const base = `http://127.0.0.1:${port}${server.rpc.basePath}`;
    const res = await fetch(`${base}/pages/7`);
    assert.strictEqual(res.status, 202);
    assert.strictEqual(res.headers.get('x-static'), 'yes');
    assert.strictEqual(res.headers.get('x-dynamic'), 'GET');
    assert.deepStrictEqual(await res.json(), { id: '7', seam: true, url: `${server.rpc.basePath}/pages/7` });

    const reserved = await fetch(`${base}/pages/reserved`);
    assert.strictEqual(reserved.status, 500, 'a reserved header name is a handler error');
    // A value with a line break would split the response on an engine that
    // writes what it is given, and hang the request on node, which refuses
    // to write it: refused at the seam instead, as a handler error.
    const split = await fetch(`${base}/pages/split`);
    assert.strictEqual(split.status, 500, 'a header value with CR/LF is a handler error');
    assert.strictEqual(split.headers.get('x-injected'), null);
    assert.strictEqual(split.headers.get('x-note'), null);
    const badName = await fetch(`${base}/pages/split?name=bad`);
    assert.strictEqual(badName.status, 500, 'a header name that is no token is a handler error');
    // And at definition time, for a static header.
    const declared = (headers) =>
      defineRouter({
        p: { x: procedure({ access: 'public', http: { method: 'GET', path: '/x', headers }, handler: async () => 1 }) },
      });
    assert.throws(() => declared({ 'X-A': 'a\nb' }), /holds a character a header cannot carry/);
    assert.throws(() => declared({ 'X A': 'a' }), /is not a header name/);

    const client = await connectClient(t, url);
    await client.load('pages');
    assert.deepStrictEqual(await client.api.pages.seam(), { http: null });

    const introspection = server.rpc.router.introspect();
    assert.deepStrictEqual(introspection.pages.catalog.http.cache, {
      maxAge: 60,
      public: true,
      staleWhileRevalidate: 30,
      etag: true,
    });
    assert.deepStrictEqual(introspection.pages.show.http.headers, { 'X-Static': 'yes' });
  });

  it('should answer http.cache with Cache-Control, a weak ETag, 304 on If-None-Match, HEAD parity', async (t) => {
    const { server, port } = await bootServer(t, { router: cacheApi() });
    const base = `http://127.0.0.1:${port}${server.rpc.basePath}`;
    const first = await fetch(`${base}/catalog`);
    assert.strictEqual(first.status, 200);
    assert.strictEqual(first.headers.get('cache-control'), 'public, max-age=60, stale-while-revalidate=30');
    const etag = first.headers.get('etag');
    assert.match(etag, /^W\/"[A-Za-z0-9_-]+"$/);
    assert.deepStrictEqual(await first.json(), { items: [1, 2, 3] });

    const again = await fetch(`${base}/catalog`, { headers: { 'If-None-Match': etag } });
    assert.strictEqual(again.status, 304);
    assert.strictEqual(again.headers.get('etag'), etag);
    assert.strictEqual(again.headers.get('cache-control'), 'public, max-age=60, stale-while-revalidate=30');
    assert.strictEqual((await again.text()).length, 0);

    const strong = await fetch(`${base}/catalog`, { headers: { 'If-None-Match': `"other", ${etag.slice(2)}` } });
    assert.strictEqual(strong.status, 304, 'a list with the bare tag matches too');

    const head = await fetch(`${base}/catalog`, { method: 'HEAD' });
    assert.strictEqual(head.status, 200);
    assert.strictEqual(head.headers.get('etag'), etag);

    const plain = await fetch(`${base}/catalog/plain`);
    assert.strictEqual(plain.headers.get('cache-control'), 'private, max-age=5');
    assert.strictEqual(plain.headers.get('etag'), null, 'etag: false');
  });

  it('should make a session-bearing http.cache response private, no-store whatever the route asked', async (t) => {
    const { server, port } = await bootServer(t, { router: cacheApi() });
    const base = `http://127.0.0.1:${port}${server.rpc.basePath}`;
    // A public read that starts a session sets a cookie: never cacheable.
    const greet = await fetch(`${base}/greet`);
    assert.strictEqual(greet.status, 200);
    assert.ok(greet.headers.get('set-cookie'));
    assert.strictEqual(greet.headers.get('cache-control'), 'private, no-store');
    assert.strictEqual(greet.headers.get('etag'), null);

    const login = await fetch(`${base}/login`, { method: 'POST' });
    const cookie = login.headers.get('set-cookie').split(';')[0];
    const mine = await fetch(`${base}/mine`, { headers: { cookie } });
    assert.strictEqual(mine.status, 200);
    assert.deepStrictEqual(await mine.json(), { user: 'grace' });
    assert.strictEqual(mine.headers.get('cache-control'), 'private, no-store');

    // The same public catalog, requested WITH a session: no public caching.
    const catalog = await fetch(`${base}/catalog`, { headers: { cookie } });
    assert.strictEqual(catalog.headers.get('cache-control'), 'private, no-store');
    // Errors carry no cache policy at all.
    const missing = await fetch(`${base}/mine`);
    assert.strictEqual(missing.status, 403);
    assert.strictEqual(missing.headers.get('cache-control'), null);
  });
});

describe('what an endpoint reads', () => {
  const boot = async (t, options = {}) => {
    const runs = [];
    const router = defineRouter({
      items: {
        create: procedure({
          access: 'public',
          http: { method: 'POST', path: '/items' },
          handler: async (_context, { query, body }) => {
            runs.push(body);
            return { query, body: body === undefined ? 'none' : body };
          },
        }),
      },
    });
    const { origin } = await bootServer(t, { router, ...options });
    const post = async (path, body) => {
      const res = await fetch(`${origin}/api${path}`, { method: 'POST', body });
      return { status: res.status, body: await res.json() };
    };
    return { post, runs };
  };

  it('should answer 400 to a body that is not JSON, declared or conventional, and run nothing', async (t) => {
    const { post, runs } = await boot(t);
    const wire = { message: 'Bad Request', code: 400 };
    assert.deepStrictEqual(await post('/items', '{"n":'), { status: 400, body: wire });
    const conventional = await post('/items/create', 'plain text');
    assert.strictEqual(conventional.status, 400);
    assert.deepStrictEqual(conventional.body.error, wire);
    assert.deepStrictEqual(runs, [], 'a handler ran on a body nobody could read');
  });

  it('should take no body, an empty one and the literal null for nothing said', async (t) => {
    const { post } = await boot(t);
    for (const body of [undefined, '', 'null']) {
      assert.deepStrictEqual(await post('/items', body), { status: 200, body: { query: {}, body: 'none' } });
    }
  });

  it('should read a query name that comes twice as a list, and no prototype out of one', async (t) => {
    const { post } = await boot(t);
    const { body } = await post('/items?tag=a&one=1&tag=b&tag=c', '{}');
    assert.deepStrictEqual(body.query, { tag: ['a', 'b', 'c'], one: '1' });
    const hostile = await post('/items?__proto__=x&__proto__=y', '{}');
    assert.ok(Object.hasOwn(hostile.body.query, '__proto__'));
    assert.strictEqual({}.x, undefined);
  });
});

describe('what an endpoint answers that is no JSON', () => {
  const PUBLIC = Object.freeze({ access: 'public' });
  const endpoint = (path, handler, headers = undefined) =>
    procedure({ ...PUBLIC, http: { method: 'GET', path, ...(headers ? { headers } : {}) }, handler });
  const router = (hooks = {}) =>
    defineRouter(
      {
        files: {
          csv: endpoint('/csv', async () => 'a,b', { 'content-type': 'text/csv' }),
          font: endpoint('/font', async () => Uint8Array.of(0, 1, 0, 0), { 'Content-Type': 'font/ttf' }),
          bare: endpoint('/bare', async () => Uint8Array.of(1)),
          stream: endpoint('/stream', async () => Readable.from(['x']), { 'content-type': 'text/plain' }),
          text: endpoint('/text', async () => 'plain'),
          failed: endpoint(
            '/failed',
            async () => {
              throw Object.assign(new Error('No rows'), { code: 404 });
            },
            { 'content-type': 'text/csv' },
          ),
        },
      },
      { hooks },
    );
  const answer = async (origin, path) => {
    const res = await fetch(`${origin}/api/${path}`);
    return [res.status, res.headers.get('content-type'), Buffer.from(await res.arrayBuffer()).toString('latin1')];
  };

  it('should leave as the handler made it under a type of its own, and be refused where it could only break', async (t) => {
    const { origin } = await bootServer(t, { router: router() });
    assert.deepEqual(await answer(origin, 'csv'), [200, 'text/csv', 'a,b']);
    // A font begins as an attachments frame does, and is none.
    assert.deepEqual(await answer(origin, 'font'), [200, 'font/ttf', '\u0000\u0001\u0000\u0000']);
    assert.deepEqual(await answer(origin, 'text'), [200, 'application/json', '"plain"']);
    const [status, type, body] = await answer(origin, 'failed');
    assert.deepEqual([status, type, JSON.parse(body).message], [404, 'application/json; charset=utf-8', 'No rows']);
    // Bytes nobody named, a stream no host of the core's sends: said, where a stream used to be the JSON of its fields.
    for (const path of ['bare', 'stream']) assert.equal((await answer(origin, path))[0], 501, path);
  });

  it('should be handed to onSend as it leaves, and read by the client as the same result', async (t) => {
    const seen = [];
    const onSend = async (_context, head, payload, extra) => {
      if (head.error) return undefined;
      seen.push([typeof payload === 'string' ? payload : payload?.length, extra.format]);
      return payload === 'a,b' ? 'a,b,c' : undefined;
    };
    const { origin } = await bootServer(t, { router: router({ onSend }) });
    const client = await connectClient(t, `${origin}/api`);
    client.use({
      files: { csv: { http: { method: 'GET', path: '/csv' } }, font: { http: { method: 'GET', path: '/font' } } },
    });
    assert.equal(await client.api.files.csv(), 'a,b,c');
    assert.deepEqual(await client.api.files.font(), Uint8Array.of(0, 1, 0, 0));
    assert.deepEqual(seen, [
      ['a,b', 'raw'],
      [4, 'raw'],
    ]);
  });
});
