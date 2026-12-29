# `src/telemetry/` — the injected-OpenTelemetry writers

Cross-cutting rules — the protocol revision, no runtime dependencies, commands, the package layout — are in the root `CLAUDE.md`; the layering of `src/` and the hot-path conventions are in `src/CLAUDE.md`. A rule lives in ONE file: add to the file of the folder it is about.

`src/telemetry/` — the injected-OpenTelemetry writers (`shared.js` with the `tp`/`ts` W3C propagation fields, `server.js`, `client.js`); everything duck-typed, `@opentelemetry/*` only ever a devDependency.

`client.js` is `@alexify/wrpc/telemetry` (since 5.0), one file for a page and for Node: `createTelemetry(options)` answers `{ options, client() }`, and a client asks `client()` for its writer (`hasTelemetry` in `src/client/core.js`; without one it reports to `NO_TELEMETRY` there, so a method the core calls on a writer that is off belongs in both). A server brings its own writer and reads the `options` — or the bare ones, which it has always taken: `telemetryOptions` in `src/telemetry/shared.js` is the one place that tells them apart, called wherever the option is read (`createServerTelemetry`, `src/worker/metrics.js`). `index.js` is for the tests: it would pull the server half into a page.
