# Worker threads

Two threads with a server each, two that compute, and a main thread that only
watches over them.

```bash
node examples/workers/main.js
```

Ask for something that takes a second, and for something that does not while
it runs:

```bash
curl -s localhost:8000/api -H 'content-type: application/json' \
  -d '{"type":"call","id":"1","method":"primes/count","args":{"to":10000000}}' &
curl -s localhost:8000/api -H 'content-type: application/json' \
  -d '{"type":"call","id":"2","method":"primes/ping","args":{}}'
```

- `main.js` describes the groups. On Linux both threads of `web` share port
  8000; elsewhere they take 8000 and 8001.
- `web.js` is a `Server` built with `...host.listen` and `...host.shared`.
- `cpu.js` holds the same router, and runs the handlers marked `worker`.

Stop it with Ctrl+C: what runs is given five seconds to finish. The guide is
[Worker threads](https://wrpc.vercel.app/guide/workers).
