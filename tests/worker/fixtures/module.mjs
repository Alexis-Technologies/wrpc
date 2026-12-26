import { serveWorker } from '../../../src/worker/index.js';
import wrpc from '../../../index.js';

const router = wrpc.defineRouter({ esm: { ok: wrpc.procedure({ access: 'public', handler: async () => 'ok' }) } });

export default serveWorker({ router, logger: false });
