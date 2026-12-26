'use strict';

// What a thread of a group runs: it waits for its link and lets host.js
// answer it. The application's file is loaded from there, when the group asks
// for it, so that a file that does not load is an answer with an error in it
// and not a thread that died for a reason nobody hears.

const { parentPort } = require('node:worker_threads');

const { answerGroup } = require('./host.js');

answerGroup(parentPort);
