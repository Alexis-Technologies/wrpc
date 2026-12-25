'use strict';

// What the groups of a process have to say to a meter. Beside
// src/telemetry/server.js and not in it: that file is in the browser's
// bundles, and no browser has these.

const { hasMethod, resolveTracerAndMeter } = require('../telemetry/shared.js');

const noop = () => {};
const OFF = Object.freeze({ threads: noop, active: noop, queued: noop, waited: noop, died: noop, refused: noop });

// An SDK that throws must not break the work it measures.
const guarded = (record) => {
  try {
    record();
  } catch {
    // Said once for all of them: see above.
  }
};

const meterOf = (telemetry) => {
  if (typeof telemetry !== 'object' || telemetry === null) return null;
  try {
    return resolveTracerAndMeter(telemetry).meter;
  } catch {
    // An api that does not answer as it should leaves the groups unmeasured.
    return null;
  }
};

/** By the name of a group, what counts it. Off without a meter, and every word a no-op. */
const createWorkerMetrics = (telemetry) => {
  const meter = meterOf(telemetry);
  if (!hasMethod(meter, 'createCounter') || !hasMethod(meter, 'createHistogram')) return () => OFF;
  const deaths = meter.createCounter('wrpc.worker.deaths', {
    unit: '{thread}',
    description: 'Threads of a group that died and were replaced',
  });
  const refusals = meter.createCounter('wrpc.worker.refused', {
    unit: '{call}',
    description: 'Work a group had no thread for',
  });
  const wait = meter.createHistogram('wrpc.worker.queue.wait', {
    unit: 'ms',
    description: 'How long work waited for a thread of a group',
  });
  let threads = null;
  let active = null;
  let depth = null;
  if (hasMethod(meter, 'createUpDownCounter')) {
    threads = meter.createUpDownCounter('wrpc.worker.threads', {
      unit: '{thread}',
      description: 'Threads of a group that take work',
    });
    active = meter.createUpDownCounter('wrpc.worker.active', {
      unit: '{call}',
      description: 'Work the threads of a group have now',
    });
    depth = meter.createUpDownCounter('wrpc.worker.queue.depth', {
      unit: '{call}',
      description: 'Work that waits for a thread of a group',
    });
  }
  return (group) => {
    const labels = { 'wrpc.worker.group': group };
    return {
      threads: (change) => guarded(() => threads?.add(change, labels)),
      active: (use, change) => guarded(() => active?.add(change, { ...labels, 'wrpc.worker.use': use })),
      queued: (change) => guarded(() => depth?.add(change, labels)),
      waited: (since) => guarded(() => wait.record(performance.now() - since, labels)),
      died: () => guarded(() => deaths.add(1, labels)),
      refused: (reason) => guarded(() => refusals.add(1, { ...labels, 'wrpc.worker.reason': reason })),
    };
  };
};

module.exports = { OFF, createWorkerMetrics };
