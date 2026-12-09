# WebSocket counter mutation proof

The TypeScript and Rust peers reuse the trusted IPv4 WebSocket binding and the HTTP proof's file-backed SQLite counter. Either peer can call the single-response increment API. The sample mutation listener owns the counter service for its connections. A peer connected with the sample read service continues to serve reads. [WebSocket read matrix](websocket-interop.md) · [HTTP gate](http-gate.md)

## Run the proof

From the repository root, use Node.js 24 and Rust 1.93.1 or later.

```sh
npm --prefix implementations/typescript ci --ignore-scripts
npm --prefix implementations/typescript run build
cargo build --locked --manifest-path implementations/rust/Cargo.toml --example websocket_interop
node --test tests/websocket-mutation.test.mjs
cargo test --locked --manifest-path implementations/rust/Cargo.toml --lib shutdown_drains_admitted_counter_work_after_socket_loss
```

Set `POEM_RUST_WS_PEER` if Cargo places the example executable outside the default target directory.

TypeScript uses `listenWebSocketMutationServer(store)` and `connectWebSocketPeer(port, lookup)`. Call `peer.incrementCounter()` for the mutation and `peer.readKey('counter')` for the current revision. Close the listener before closing the caller-owned store. Rust uses `websocket::listen_mutation(store)`, `websocket::connect(port, lookup)`, `peer.increment_counter(DEFAULT_DEADLINE)`, and `peer.read_key("counter", DEFAULT_DEADLINE)`. The Rust listener serves counter work while peer notifications are unread. Call `accept()` if the application needs handles to initiate interactions. When the notification queue fills, the listener continues serving incoming counter work and can skip new notifications. The Rust listener owns its store and drains admitted counter operations during shutdown, including operations whose sockets already disconnected.

## Commit and settlement

- Send one complete binary Telex message under `poem.single.v1` carrying a single `StringLiteral` at `$.operation` with value `increment`. The listener checks the canonical representation, policy, role, UUID and per-session inbound history before application dispatch. An unsupported operation body yields an application error at `$.error` with value `invalid-mutation`.
- A successful commit returns a correlated application terminal with `$.status = "committed"` and the exact revision as a `NumberLiteral` at `$.revision`. The store uses a rollback journal, `synchronous = EXTRA`, and `fullfsync`. The application returns a committed revision after SQLite's `COMMIT` succeeds. A storage failure closes the connection and sends no committed terminal. [Shared wire fixtures](../vectors/http/manifest.json)
- A valid terminal settles the originating interaction before its deadline. Connection loss before settlement reports an unknown transport outcome. The library makes one send attempt and does not reconnect or retry the mutation. The receiver tracks duplicates within the originating connection and initiator direction. Reconnecting creates a fresh scope and gives no application-level deduplication guarantee.

## What the tests observe

- Two concurrent native mutation calls over one connection produce distinct committed revisions. A read on that connection and a separate SQLite connection observe the resulting counter. The matrix runs both mixed-language pairings and both same-language controls. A separate relay returns two committed terminals in reverse order and checks the revision received by each original call.
- A scripted relay receives the exact canonical initiation, forwards it to the counter, and receives the corresponding committed terminal. A separate SQLite connection observes revision 1. The relay then closes the caller's socket without forwarding the result. The caller reports unknown, and a new listener reopened on the same file still returns revision 1.
- Additional checks cover wrong policy, invalid representation, wrong role, invalid operation, duplicate initiation, an unfinished WebSocket message containing valid Telex, and a forced commit failure. A new increment succeeds after rollback. A Rust test holds a counter operation across disconnect and observes its completion before shutdown returns.

The SQLite evidence covers a visible commit and reopening the file. Power-loss recovery and deployment beyond trusted IPv4 loopback are outside the proof. One-way queue handoff has a separate proof. The full persistent gate remains open. [WebSocket handoff proof](websocket-one-way.md) ADTP stays on hold.
