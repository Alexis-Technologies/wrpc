'use strict';

// Every option object of a host, a router and a procedure refuses a key that
// nobody reads (src/options.js, since 4.0). Its list of keys is therefore part
// of the API: held here to the typings, both ways — a key the typings have and
// the list has not would refuse a documented option.

const fs = require('node:fs');
const path = require('node:path');
const { describe, it } = require('node:test');
const assert = require('node:assert/strict');

const { defineRouter, procedure, RpcServer, Server } = require('../../index.js');
const { createUwsEngine } = require('../../src/adapters/uws.js');
const { createWrpc } = require('../../src/adapters/express.js');
const { wrpcFastify } = require('../../src/adapters/fastify.js');
const { UWS_ENGINE_KEYS } = require('../../src/adapters/common.js');
const { SETTING_KEYS } = require('../../src/rpc/settings.js');
const { INVOCATION_PHASES } = require('../../src/lifecycle.js');
const { PeerHost } = require('../../src/webrtc/host.js');
const { WrpcPeer } = require('../../src/webrtc/peer.js');

const read = (file) => fs.readFileSync(path.join(__dirname, '../..', file), 'utf8');

// The members an interface declares itself, by its two-space indent.
const declared = (file, name) => {
  const text = read(file);
  const start = text.search(new RegExp(`^export interface ${name}\\b`, 'm'));
  assert.ok(start >= 0, `${name} in ${file}`);
  const body = text.slice(text.indexOf('{\n', start), text.indexOf('\n}', start));
  return [...body.matchAll(/^ {2}(\w+)\??[:(]/gm)].map((match) => match[1]);
};
// The strings of `const NAME = new Set([...])`.
const listed = (file, name) => {
  const text = read(file);
  const start = text.indexOf(`const ${name} = new Set([`);
  assert.ok(start >= 0, `${name} in ${file}`);
  return [...text.slice(start, text.indexOf(']', start)).matchAll(/'(\w+)'/g)].map((match) => match[1]);
};
const same = (actual, expected, label) =>
  assert.deepEqual([...new Set(actual)].sort(), [...new Set(expected)].sort(), label);

const core = 'src/rpc/core.js';
const settings = (codec) => SETTING_KEYS.filter((key) => codec || key !== 'codec');

describe('the keys an option object takes', () => {
  it('should be the ones the typings declare', () => {
    const rpc = [...declared('index.d.ts', 'RpcServerOptions'), ...settings(false), 'queueBefore'];
    same(listed(core, 'RPC_OPTION_KEYS'), rpc, 'RpcServerOptions');
    const bags = {
      CLUSTER_OPTION_KEYS: ['index.d.ts', 'ClusterOptions'],
      CORS_OPTION_KEYS: ['index.d.ts', 'CorsOptions'],
      ROOMS_OPTION_KEYS: ['index.d.ts', 'RoomsOptions'],
      SESSIONS_OPTION_KEYS: ['src/rpc.d.ts', 'SessionsOptions'],
      COOKIE_OPTION_KEYS: ['src/rpc.d.ts', 'CookieOptions'],
      SSE_OPTION_KEYS: ['src/sse/index.d.ts', 'SseOptions'],
    };
    for (const [list, [file, name]] of Object.entries(bags)) same(listed(core, list), declared(file, name), name);
    same(listed('src/server.js', 'SERVER_KEYS'), declared('index.d.ts', 'ServerOptions'), 'ServerOptions');
    const wrpc = declared('src/adapters/express.d.ts', 'CreateWrpcOptions');
    same(listed('src/adapters/express.js', 'WRPC_KEYS'), wrpc, 'CreateWrpcOptions');
    const plugin = declared('src/adapters/fastify.d.ts', 'WrpcFastifyOptions');
    const register = ['prefix', 'logLevel', 'logSerializers'];
    same(listed('src/adapters/fastify.js', 'PLUGIN_KEYS'), [...plugin, ...register], 'WrpcFastifyOptions');
    same(UWS_ENGINE_KEYS, declared('src/adapters/uws.d.ts', 'UwsEngineOptions'), 'UwsEngineOptions');
    const router = [...declared('src/rpc.d.ts', 'RouterOptions'), 'queueBefore'];
    same(listed('src/rpc/router.js', 'ROUTER_KEYS'), router, 'RouterOptions');
    same(
      listed('src/rpc/router.js', 'PROCEDURE_KEYS'),
      declared('src/rpc.d.ts', 'ProcedureOptions'),
      'ProcedureOptions',
    );
    same(listed('src/rpc/router.js', 'QUEUE_KEYS'), declared('src/rpc.d.ts', 'QueueOptions'), 'QueueOptions');
  });

  it('should let every phase and setting of a procedure through', () => {
    const phases = Object.fromEntries(INVOCATION_PHASES.map((phase) => [phase, async () => {}]));
    assert.doesNotThrow(() => procedure({ ...phases, handler: async () => 1 }));
    // A key set to undefined says nothing: options are built by spreading.
    assert.doesNotThrow(() => procedure({ handler: async () => 1, authorise: undefined }));
  });
});

describe('a key nobody reads', () => {
  const handler = async () => 1;
  const deny = async () => false;
  const router = defineRouter({ p: { a: handler } });
  const quiet = { router, logger: false };
  const rtc = { signaler: { send() {}, on() {}, off() {}, close() {}, start() {} } };
  const builds = {
    // Checks that looked made, and were not.
    'procedure({ hooks })': [
      () => procedure({ handler, hooks: { preValidation: deny } }),
      "procedure(): unknown option 'hooks' — a procedure takes each phase as a key of its own, beside its handler",
    ],
    'procedure({ authorize })': [
      () => procedure({ handler, authorize: deny }),
      "procedure(): unknown option 'authorize' — it goes into auth: { authorize }",
    ],
    'procedure({ subscription })': [
      () => procedure({ handler, subscription: true }),
      "procedure(): unknown option 'subscription' — a feed is an async generator, or procedure.subscription()",
    ],
    'procedure({ queue })': [
      () => procedure({ handler, queue: { concurrency: 1, sise: 5 } }),
      "procedure() queue: unknown option 'sise'",
    ],
    'defineRouter(units, { preValidation })': [
      () => defineRouter({ p: { a: handler } }, { preValidation: deny }),
      "defineRouter: unknown option 'preValidation' — it goes into hooks: { preValidation }",
    ],
    'new RpcServer({ preAuthorize })': [
      () => new RpcServer({ ...quiet, preAuthorize: deny }),
      "RpcServer: options: unknown option 'preAuthorize' — it goes into auth: { preAuthorize }",
    ],
    'new RpcServer({ onRequest })': [
      () => new RpcServer({ ...quiet, onRequest: deny }),
      "RpcServer: options: unknown option 'onRequest' — it goes into hooks: { onRequest }",
    ],
    'cluster.secrt': [
      () => new RpcServer({ ...quiet, cluster: { secrt: 'x' } }),
      "RpcServer: options.cluster: unknown option 'secrt'",
    ],
    'sessions.cookie.httponly': [
      () => new RpcServer({ ...quiet, sessions: { cookie: { httponly: true } } }),
      "RpcServer: options.sessions.cookie: unknown option 'httponly'",
    ],
    'sessions.cookies': [
      () => new RpcServer({ ...quiet, sessions: { cookies: {} } }),
      "RpcServer: options.sessions: unknown option 'cookies'",
    ],
    'sse.maxChanels': [
      () => new RpcServer({ ...quiet, sse: { maxChanels: 1 } }),
      "RpcServer: options.sse: unknown option 'maxChanels'",
    ],
    'http.compresion': [
      () => new RpcServer({ ...quiet, http: { compresion: true } }),
      "RpcServer: options.http: unknown option 'compresion'",
    ],
    'introspection.schema': [
      () => new RpcServer({ ...quiet, introspection: { schema: false } }),
      "RpcServer: options.introspection: unknown option 'schema'",
    ],
    'cors.credential': [
      () => new RpcServer({ ...quiet, cors: { origins: '*', credential: true } }),
      "RpcServer: options.cors: unknown option 'credential'",
    ],
    'new Server({ requestCert })': [
      () => new Server({ ...quiet, protocol: 'http', requestCert: true }),
      "Server: options: unknown option 'requestCert'",
    ],
    'timeouts.request': [
      () => new Server({ ...quiet, protocol: 'http', timeouts: { request: 1 } }),
      "Server: options.timeouts: unknown option 'request'",
    ],
    'createWrpc({ authorize })': [
      () => createWrpc({ ...quiet, authorize: deny }),
      "createWrpc: options: unknown option 'authorize' — it goes into auth: { authorize }",
    ],
    'createUwsEngine({ idleTimout })': [
      () => createUwsEngine({ idleTimout: 1 }),
      "createUwsEngine: options: unknown option 'idleTimout'",
    ],
    'new PeerHost({ authorize })': [
      () => new PeerHost({ ...quiet, authorize: deny }),
      "PeerHost: options: unknown option 'authorize' — it goes into auth: { authorize }",
    ],
    'new WrpcPeer({ auth })': [
      () => new WrpcPeer({ ...quiet, ...rtc, auth: {} }),
      "WrpcPeer: options: unknown option 'auth'",
    ],
  };
  for (const [name, [build, message]] of Object.entries(builds)) {
    it(`should be refused where it is given: ${name}`, () => {
      assert.throws(build, (error) => {
        assert.deepEqual([error.name, error.code, error.message], ['ConfigError', 'ALX_ERR_CONFIG', message]);
        return true;
      });
    });
  }

  it('should be refused by the fastify plugin when it is registered, and not what fastify reads', async () => {
    const register = (options) => wrpcFastify({ log: { child: () => ({}) } }, { ...quiet, ...options });
    await assert.rejects(register({ preValidation: deny }), {
      message: "wrpcFastify: options: unknown option 'preValidation' — it goes into hooks: { preValidation }",
    });
    // Past the keys, this is no fastify.
    await assert.rejects(register({ prefix: '/x', logLevel: 'warn', logSerializers: {} }), (error) => {
      assert.doesNotMatch(error.message, /unknown option/);
      return true;
    });
  });
});
