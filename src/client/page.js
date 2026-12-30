'use strict';

// A page behind a worker's proxy (WrpcClientProxy): its port, and what the
// proxy keeps of it. What a page has is found by the page — its calls and its
// feeds by their ids here — where it used to be looked for by its port in
// every map of the proxy.
//
// Browser-budgeted.

class Page {
  constructor(port) {
    this.port = port;
    // It reads framed messages: it said revision 2 on its first ping
    // (protocol.md#versioning). One that did not is a 1.0 page, or one that
    // opted out: a frame from upstream reaches it as JSON.
    this.isModern = false;
    // What it said of itself with its connect, kept for a router that runs
    // beside the proxy, and its half of that router, once it has one.
    this.about = null;
    this.half = null;
    // The ids of its calls in flight — what a lost upstream answers — and of
    // its open subscriptions: what its release unsubscribes upstream, where a
    // call is cancelled.
    this.calls = new Set();
    this.feeds = new Set();
    // Its pacing ping waits for the worker's socket to drain.
    this.isWaiting = false;
    // Released: its port said goodbye, or closed.
    this.isGone = false;
    // Let go of because it said nothing for too long (`pages.idleTimeout`), its
    // port left listened to: its next message brings it back. And when it was
    // last heard, where that is asked.
    this.isAway = false;
    this.heardAt = 0;
    // What the proxy listens to its port with, kept to be taken off.
    this.onMessage = null;
    this.onClose = null;
  }

  post(message) {
    this.port.postMessage(message);
  }
}

module.exports = { Page };
