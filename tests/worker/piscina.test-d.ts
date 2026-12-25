import { expectError, expectType } from 'tsd';
import { Piscina } from 'piscina';

import { createWorkers } from '../../src/worker/index.js';
import type { WorkerPool } from '../../src/worker/index.js';
import { createPiscinaPool } from '../../src/worker/piscina/index.js';

const piscina = new Piscina({ maxThreads: 4 });
const pool = createPiscinaPool({ piscina, file: new URL('file:///reports.js'), links: 1, stallTimeout: 5000 });
expectType<WorkerPool>(pool);
void createWorkers({ reports: pool, files: createPiscinaPool({ piscina, logger: false }) }).start();
expectError(createPiscinaPool({ piscina: Piscina }));
expectError(createPiscinaPool({ piscina, link: 1 }));
expectError(createPiscinaPool({}));
