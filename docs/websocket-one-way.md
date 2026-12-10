# WebSocket one-way queue handoff

The TypeScript and Rust bindings use the same IPv4 loopback upgrade and bounded FIFO queue as the other proofs. The sender waits for a WebSocket binding acknowledgement after queue admission. The acknowledgement describes handoff to the in-memory queue. Delivery, application execution, and durability are outside that acknowledgement's guarantee. [One-way binding contract](one-way-binding.md) · [Policy state machine](policy-lifecycle.md#one-way)

## Binding

- Send a complete binary canonical Telex document with the existing `aes.complete.v1` profile and `aeon.document.v1` projection. Require `poem.oneway.v1`, role `initiation`, a lowercase UUIDv4 in the POEM interaction field, and one `StringLiteral` at `$.message`. HTTP's one-way mapping continues to allow an omitted ID. The WebSocket mapping requires the ID for correlation. [Shared WebSocket one-way fixture](../vectors/websocket/one-way-request.telex)
- After admission, the receiver sends the exact ASCII text message `poem.handoff.v1 <id> accepted`. When the bounded queue has no slot, it sends `poem.handoff.v1 <id> full`. Both contain two single ASCII spaces and end after the status. The result uses the initiation's UUID. The binding uses ordinary WebSocket text messages for these acknowledgements and sends zero POEM terminal messages for one-way interactions. Ping, Pong, and local send completion remain transport signals.
- A valid acknowledgement settles only a pending one-way send on the same socket, in the originating direction, with the same ID. A single-response terminal can settle only a single-response interaction. Invalid or unsupported initiations and duplicates get silence. Stale, mismatched, and malformed acknowledgements have no effect. An absent acknowledgement before timeout or disconnect leaves handoff unknown. An admitted job can still run after acknowledgement loss. The sender performs one attempt and reconnects only on explicit caller action. A fresh socket has a fresh ID history.
- The queue holds 1 to 64 jobs, counting the active job. The TypeScript default is 16. Each listener shares one FIFO across its sockets and can start paused. Pause stops new jobs from starting and resume drains them in order. Listener shutdown discards queued work and allows an active consumer to finish. The bindings retain their existing message, pending-interaction, ID-history and send-buffer limits. [TypeScript binding limits](typescript-websocket.md#limits) · [Rust binding limits](rust-websocket.md#limits)

## Run the matrix

From the repository root, use Node.js 24 and Rust 1.93.1 or later.

```sh
npm --prefix implementations/typescript ci --ignore-scripts
npm --prefix implementations/typescript run build
cargo build --locked --manifest-path implementations/rust/Cargo.toml --example websocket_interop
node --test tests/websocket-one-way.test.mjs
```

Set `POEM_RUST_WS_PEER` if Cargo puts the example executable outside the default target directory.

TypeScript uses `listenWebSocketOneWayServer(consume, { capacity, startPaused })` and `connectWebSocketPeer(port, lookup)`. Send with `peer.sendOneWay(message)`. Rust uses `websocket::listen_one_way(consume, capacity, start_paused)` and `websocket::connect(port, lookup)`. Send with `peer.send_one_way(message, DEFAULT_DEADLINE)`. The listener's pause and resume methods control the shared queue. Calling Rust `accept()` is optional for receiving one-way traffic.

All four native language pairings check concurrent submissions and saturation with both waiting and active jobs. The relay captures a valid admission acknowledgement, observes a full queue, and drops the sender's socket before delivering the acknowledgement. A FIFO marker checks that the original job is consumed once. Separate scripted cases check exact bytes, reversed acknowledgements, wrong socket or policy, replay, and a parseable unfinished WebSocket message. [Persistent WebSocket binding gate](websocket-gate.md)
