# Changelog

All notable changes to this project are documented in this file.

## 0.4.0 - 2026-06-30

### Added

- WS application `PING`/`PONG` link quality on an open WebSocket. The SDK sends
  plain-text `PING`; the perimeter answers `PONG`. RTT is measured only in the
  client (`linkQuality().lastRttMs`, `medianRttMs` over a sliding window).
- `pingIntervalSec(1|3|5)` on the WebSocket builder. Omit it to disable WS
  ping. At most one in-flight ping is kept; the next ping waits for `PONG` or a
  timeout.
- `client.linkQuality(windowSec?)` and WebSocket event
  `{ type: "rttMeasured", rttMs }`.
- Publish frame v2 when `publishWithOptions` sets `delivery` to
  `deliverOneLowLatency` or `deliverOneRandom`: byte `0x02`, delivery mode,
  tenant, channel, payload. `broadcast` and `publish()` keep the legacy v1 frame.

### Changed

- `publishWithOptions` encodes `options.delivery` on the wire instead of sending
  broadcast-only v1 frames.

### Documentation

- README status list and new sections for WS link quality and publish delivery
  modes; HTTP `/ping` (edge selection) vs WS `PING`/`PONG` (active connection
  RTT).

### Notes

- `deliverOneLowLatency` routes to one overlay node with the lowest reported
  inter-node latency among nodes that have subscribers. On the local perimeter
  edge it delivers to one random subscribed connection.
- `deliverOneRandom` picks one random overlay node and one random local
  subscribed connection. No subscribers means silent no-op.
- Delivery routing requires an updated perimeter. WS `PONG` replies work with
  existing perimeter builds.

## 0.3.0 - 2026-06-22

### Added

- `session.webSocket(token).build()` and `session.webTransport(token).build()`
  now resolve an edge automatically when the session has not selected one yet.
- Added `session.createAccessToken(masterToken, request)`, which resolves an
  edge automatically before calling the token API for trusted backend use.
- Added fast edge selection options: bounded candidate probes, a short
  post-success selection window, and per-probe timeouts.
- Added optional `resolveEdge({ cache: "prefer" })` fast path. In browser
  windows it persists the validated selection in `localStorage`; applications
  and Web Workers can provide an `EdgeSelectionCache` implementation.
- Added `MemoryEdgeSelectionCache` for Node.js, workers, and tests.

### Changed

- Edge probing no longer waits for every candidate timeout. It aborts remaining
  pings after the selection window and chooses the fastest successful result.
- One unavailable edge no longer makes `pingMany` fail when other edges answer.

## 0.2.1 - 2026-06-17

### Added

- Added `LatestOnlyFilter` for routes where only the newest message per client
  should be delivered. Outbound payloads get a `clientId` and monotonic counter
  prefix; inbound payloads with an older or equal counter are dropped.
- Added `FilterNotice` and `FilterNoticeLevel` so filters can emit informational
  and warning events (for example when a stale message is dropped).
- Added `WebSocketEvent` type `filterNotice` so filter notices can be read from
  the WebSocket event loop.
- Added tree-shakable subpath export `./filters/latest-only`.

### Changed

- Renamed the published npm package to `@fastpubsub-sdk/client`.

## 0.2.1 - 2026-06-15

Initial TypeScript SDK port for FastPubSubNetwork contract v0.1.

### Added

- REST helpers for discovery, ping, and access token creation.
- WebSocket transport for Node.js and browsers.
- Binary WebSocket publish/deliver protocol codec.
- Subscription registry and async message queue.
- Metadata format with SDK message wrappers.
- Filter pipeline with Rust-compatible inbound and outbound order.
- Timer support for filters.
- Overlap deduplication during WebSocket reconnect.
- Compression, encryption, fragmentation, delta, channel batching, send-rate, and bandwidth limiter filters.
- Latest message receiver and latest state sync helpers.
- Tree-shakable ESM filter subpath exports.
- README examples for users and AI-assisted usage.
- TSDoc/JSDoc examples on public filter and transport APIs.

### Notes

- WebTransport is present as a contract v0.1 stub.
- HTTP configuration is intentionally simpler than the Rust SDK.
- Source files are included in the npm package so source maps and declaration maps resolve correctly.
