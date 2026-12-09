# TypeScript and Rust WebSocket read interoperability

The read matrix opens direct WebSocket connections on IPv4 loopback. It runs TypeScript and Rust in both connector/listener orientations, with TypeScript-to-TypeScript and Rust-to-Rust controls. Either endpoint can initiate or serve reads on its connection. [TypeScript binding](typescript-websocket.md) · [Rust binding](rust-websocket.md)

## Run the matrix

From the repository root, use Node.js 24 and Rust 1.93.1 or later.

```sh
npm --prefix implementations/typescript ci --ignore-scripts
npm --prefix implementations/typescript run build
cargo build --locked --manifest-path implementations/rust/Cargo.toml --example websocket_interop
node --test tests/websocket-interop.test.mjs
```

Set `POEM_RUST_WS_PEER` to the executable path if Cargo uses a custom target directory. The Rust example drives the library's public adapter. The test runner coordinates lookup completion and records outcomes through the example's standard input and output. [Matrix](../tests/websocket-interop.test.mjs) · [Rust test peer](../implementations/rust/examples/websocket_interop.rs)

## What the tests verify

- Each of the four native pairings holds two reads from each direction open on a single connection. The peers use the same UUIDs in opposite directions and the harness releases the later results first. It checks both application values and the outstanding earlier reads.
- Each pairing closes a connection with reads pending in both directions. Both waiters report unknown transport outcomes. An explicit reconnect keeps the same connector process and listener and reuses the IDs on the new connection. Old lookup results complete while the fresh reads are still live, and the fresh reads return their own results.
- Four additional scripted peer cases check wire bytes independently at each language's connector and listener. They compare the shared Telex read initiation and application terminal byte for byte, check a correlated protocol-error terminal, and exercise fragmented input, unrelated interaction IDs, stale terminals, and abrupt disconnect with a complete Telex document inside an unfinished WebSocket message. The listener cases also send a matching ID to the wrong socket. [Shared vectors](../vectors/http/manifest.json)

The harness checks early rejection of an oversized incomplete event and cleanup of an HTTP socket still waiting to upgrade. The native matrix covers single-response reads. The wire fixtures are exercised through separate scripted peers. The counter mutation has a separate proof. One-way queue handoff has a separate proof. The full persistent gate remains open. [WebSocket mutation proof](websocket-mutation.md) · [WebSocket handoff proof](websocket-one-way.md) ADTP stays on hold.
