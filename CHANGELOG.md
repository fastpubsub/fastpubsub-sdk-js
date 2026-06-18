# Changelog

All notable changes to this project are documented in this file.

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
