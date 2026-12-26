'use strict';

// How a failure crosses a thread. Structured clone keeps an Error's name,
// message, stack and cause, and drops its class and every other field: a
// handler's 403 arrived in the other thread as an Error with no code, and
// was answered 500. So an error travels as a description and is an error
// again on the other side — a WrpcError as one, any other under its name —
// and what the peer is told of it is decided there, by the same rules as for
// a handler of that thread's own (src/rpc/errors.js).

const { WrpcError } = require('../errors.js');
const { plainOf } = require('./values.js');

// A cause of a cause of a cause: past it a chain is history nobody reads.
const MAX_CAUSES = 3;
// How many of the errors behind one (AggregateError) are told of.
const MAX_ERRORS = 10;

// The threads of a group that could not start: its file does not load, its
// factory threw, it was not ready in time.
class WorkerError extends Error {
  constructor(message, options = {}) {
    super(message, options);
    this.name = 'WorkerError';
    this.code = 'ALX_ERR_WORKER_START';
  }
}

// `details` are whatever the application put there, and one that cannot be
// cloned would take the answer it belongs to with it.
const cloneable = (value) => {
  try {
    return structuredClone(plainOf(value));
  } catch {
    return undefined;
  }
};

// Texts, whatever the application made of them: a description goes in a batch
// with the frames of others, and what cannot be cloned there took the thread
// down with all it was doing.
const textOf = (value) => {
  if (typeof value === 'string') return value;
  try {
    return String(value);
  } catch {
    // Neither is it a text, nor does it make one.
    return '';
  }
};

const describeError = (error, depth = 0) => {
  if (!(error instanceof Error) && typeof error?.message !== 'string') {
    return { name: 'Error', message: textOf(error), stack: '' };
  }
  const { code, details, expose, statusCode, cause } = error;
  const said = { name: textOf(error.name), message: textOf(error.message), stack: textOf(error.stack ?? '') };
  if (typeof code === 'number' || typeof code === 'string') said.code = code;
  if (details !== undefined) said.details = cloneable(details);
  if (typeof expose === 'boolean') said.expose = expose;
  if (typeof statusCode === 'number') said.statusCode = statusCode;
  if (cause !== undefined && depth < MAX_CAUSES) said.cause = describeError(cause, depth + 1);
  if (error instanceof AggregateError && depth < MAX_CAUSES) said.errors = describeAll(error.errors, depth + 1);
  return said;
};

const describeAll = (errors, depth) => {
  const all = [];
  const count = Math.min(errors.length, MAX_ERRORS);
  for (let i = 0; i < count; i++) all.push(describeError(errors[i], depth));
  return all;
};

const restoreAll = ({ message, errors }, options) => {
  const all = [];
  for (let i = 0; i < errors.length; i++) all.push(restoreError(errors[i]));
  return new AggregateError(all, message, options);
};

const restoreError = (said) => {
  const { name, message, stack, code, details, expose, statusCode } = said;
  const options = {};
  if (said.cause !== undefined) options.cause = restoreError(said.cause);
  if (name === 'WrpcError') {
    const error = new WrpcError(message, { ...options, code, details, expose, statusCode });
    error.stack = stack;
    return error;
  }
  const error = said.errors === undefined ? new Error(message, options) : restoreAll(said, options);
  error.name = name;
  error.stack = stack;
  if (code !== undefined) error.code = code;
  if (details !== undefined) error.details = details;
  if (expose !== undefined) error.expose = expose;
  if (statusCode !== undefined) error.statusCode = statusCode;
  return error;
};

// What a caller is told when no thread can do its work, `reason` in the
// details for whoever retries: `worker-lost` (the thread died under it),
// `worker-queue-full`, `worker-queue-timeout`, `worker-feeds-full`,
// `worker-unavailable` (no thread stays up), `worker-closed`.
const REASONS = {
  'worker-lost': 'Worker thread is gone',
  'worker-queue-full': 'Worker queue is full',
  'worker-queue-timeout': 'No worker thread came free in time',
  'worker-feeds-full': 'Too many subscriptions in the worker group',
  'worker-unavailable': 'No worker thread is available',
  'worker-closed': 'Worker group is closed',
};

const unavailable = (reason, cause = undefined) => {
  const options = { code: 503, expose: true, details: { reason } };
  if (cause !== undefined) options.cause = cause;
  return new WrpcError(REASONS[reason], options);
};

module.exports = { WorkerError, describeError, restoreError, unavailable };
