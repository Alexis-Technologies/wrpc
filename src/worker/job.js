'use strict';

// What a handler that runs in another thread and whoever called it say to
// each other, over one channel ('job') and — for the bytes of a stream — a
// channel each ('down', 'up'), so that a stream its reader holds back holds
// nothing else. handlers.js is the caller's end, context.js the handler's.

// From the caller.
const CANCEL = 1; // the call is over for its caller: the reason, described
const ANSWER = 2; // [id, whether it is one, the value or the described error]
const WATCHED = 3; // [id, principal]: the gate looked at a watch, and let it be
const UNWATCHED = 4; // [id, the described reason]

// From the handler.
const RESULT = 10;
const FAILURE = 11; // the described error
const VALUE = 12; // [event id | null, value] of a feed
const END = 13;
const SAY = 14; // [name, args]: something to do for it, unanswered
const ASK = 15; // [id, name, args]

// On the channel of a stream.
const BYTES = 20;
const FINISH = 21;
const TERMINATE = 22;

module.exports = {
  CANCEL,
  ANSWER,
  WATCHED,
  UNWATCHED,
  RESULT,
  FAILURE,
  VALUE,
  END,
  SAY,
  ASK,
  BYTES,
  FINISH,
  TERMINATE,
};
