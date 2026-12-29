'use strict';

// The node-side barrel, for the tests: the subpath @alexify/wrpc/telemetry is
// ./client.js itself, because requiring the barrel would pull the server half
// into every browser bundle.

const { createServerTelemetry } = require('./server.js');
const { createTelemetry } = require('./client.js');
const {
  SCOPE_NAME,
  SPAN_STATUS_ERROR,
  SPAN_KIND_SERVER,
  SPAN_KIND_CLIENT,
  SPAN_KIND_CONSUMER,
  TRACEPARENT,
  TRACESTATE,
} = require('./shared.js');

module.exports = {
  createServerTelemetry,
  createTelemetry,
  SCOPE_NAME,
  SPAN_STATUS_ERROR,
  SPAN_KIND_SERVER,
  SPAN_KIND_CLIENT,
  SPAN_KIND_CONSUMER,
  TRACEPARENT,
  TRACESTATE,
};
