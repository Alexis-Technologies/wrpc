# Accounts and tenants

An application that lets one person work in several **accounts** at once — a
personal and a work login, two customers' admin — and that serves several
**tenants** — organizations, workspaces, projects — meets two different
boundaries, and wRPC draws each one with a different tool:

| | What it is | Where it lives |
| --- | --- | --- |
| **Account** | who you are: a token, a sign-out, an expiry, a local database | **one connection** — one `WrpcClient` — per account |
| **Tenant** | where you may go: an organization of that account | inside the connection: [`authz`](./auth#levels), rooms, sync scopes |

## One connection per account

Give every account its own client, its own token store key and, if it syncs,
its own local database:

```js
import { connect } from '@alexify/wrpc';
import { bearerAuth, webStorage } from '@alexify/wrpc/auth';

const clients = new Map(); // userId -> Promise<WrpcClient>

const clientOf = (userId) => {
  if (!clients.has(userId)) {
    const auth = bearerAuth({
      store: webStorage(localStorage),
      key: `tokens:${userId}`, // one pair per account, never a shared slot
      signIn: (client) => client.call('auth/signIn', credentialsOf(userId)),
      refresh: (client, tokens) => client.call('auth/refresh', { token: tokens.refresh }),
    });
    clients.set(userId, connect(apiUrl, auth));
  }
  return clients.get(userId);
};
```

Switching accounts changes which client the interface reads from; it does not
reconnect anything, and the other accounts keep their feeds. Signing one
account out closes its client and leaves the others alone.

The reason is what a connection holds **once**, whoever its packets speak for:

- **A room event names no recipient.** Every member of a room gets the same
  `event` packet; on a connection shared by two accounts, both see it.
- **`client.data`, and what a router keeps on the connection** (a sync's
  greeting, presence), is one per connection.
- **A client has one credential and one sign-out.** A revoked token signs the
  whole client out; its refresh renews one pair.
- **A worker relays to all its pages.** `WrpcClientProxy` hands every event to
  every page behind it.

What a per-call [`auth` gate](./auth#per-call-checks) does keep apart on one
connection — calls, feeds and their revocation, each by its own credential —
is what a **backend** needs when it calls on behalf of many users through one
connection (an edge service, a BFF): a packet `auth` per call, and no rooms or
`client.data` of a user's. For a browser that shows several accounts, it is
one connection each.

## Many tabs: one worker per account

A tab per account per connection multiplies quickly. A `SharedWorker` holds
one connection for every tab of the same account — name it after the account,
so that two accounts never share one:

```js
// the page
import { ClientEventTransport } from '@alexify/wrpc/worker';

const worker = new SharedWorker('/wrpc-worker.js', { name: `wrpc:${userId}` });
const auth = bearerAuth({ store: webStorage(localStorage), key: `tokens:${userId}`, signIn, refresh, perCall: true });
const client = await connect(apiUrl, { transport: ClientEventTransport, worker, ...auth });
```

```js
// /wrpc-worker.js — the same file for every account; the name keeps them apart
import { WrpcClientProxy } from '@alexify/wrpc/worker';

new WrpcClientProxy({ url: 'wss://api.example.com/api' }).open();
```

A worker with work of its own on the server
[shares its client](./browser#shared-connection) with the pages instead
(`new WrpcClientProxy({ client })`). The session is then one for all of them: a page
that signs the connection in, or out, does it for the worker too.

Behind a worker the connection is the worker's, so each page presents its
credential in every packet (`perCall: true`): the server checks it per call,
and [what outlives a call](./auth#what-outlives-the-call) — a watch, a room a
call joined — follows it. A browser without `SharedWorker` opens a connection
per tab instead; nothing else changes.

## Tenants inside the connection

An organization is a right and a set of rooms, not a connection:

```js
const router = defineRouter({
  org: {
    auth: {
      authz: { resource: 'org' },
      // Asked for the call, and again for as long as the room lasts.
      authorize: (context, principal, authz, { orgId }) => members.has(principal.id, orgId, authz.action),
    },
    enter: procedure({
      auth: { authz: { action: 'read' } },
      handler: async (context, { orgId }) => {
        context.join(`org:${orgId}`);
        return { ok: true };
      },
    }),
  },
});
```

`context.join` (not `client.join`) makes the room end with the user who
entered it: a sign-out, a `revoke()`, an expiry, a right a look at
`revalidate` or a [`recheck`](./auth#revocation) found taken away — of that
organization, and of no other the user is in — and the
client is told with [`'rooms-left'`](./rooms#joining-and-leaving). A tenant
that lives on another server — another region, another deployment — is
another backend, and gets a client of its own
([Multiple backends](./multiple-backends)).

## Local data and background accounts

- **A local database per account.** A sync engine's database, a cache, the
  IndexedDB of a query client: name each after the account, so that a sign-out
  can delete that account's data and nothing else, and so that a sync node
  stands for exactly one user.
- **A background account needs little.** Keep one light feed for it — its
  notifications, its unread counts — and open the rest when the user switches
  to it; close a client that has been idle for long.
