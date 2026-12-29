'use strict';

const { Emitter, createEventStream, EventStream, isCodec, isNegotiatedCodec } = require('./utils.js');
const { isCompressor } = require('./compression/index.js');
const {
  WrpcClient,
  ClientWsTransport,
  ClientHttpTransport,
  WrpcClientProxy,
  WrpcError,
  connect,
} = require('./client.js');
const { ConfigError, ArgumentError, ClosedError, ProtocolError, TransportError } = require('./errors.js');
const { WrpcReadable, WrpcWritable } = require('./streams.js');
const { chunkEncode, chunkDecode } = require('./chunks.browser.js');

module.exports = {
  isCodec,
  isNegotiatedCodec,
  Emitter,
  createEventStream,
  EventStream,
  isCompressor,
  WrpcClient,
  ClientWsTransport,
  ClientHttpTransport,
  WrpcClientProxy,
  WrpcError,
  connect,
  ConfigError,
  ArgumentError,
  ClosedError,
  ProtocolError,
  TransportError,
  WrpcReadable,
  WrpcWritable,
  chunkEncode,
  chunkDecode,
};
