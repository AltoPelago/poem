# Rust WebSocket read proof

Rust peers exchange single-response POEM reads on one bidirectional WebSocket connection over trusted IPv4 loopback. The binding uses HTTP/1.1 upgrade at `/poem`, WebSocket version 13, the listener's exact loopback authority, and the `poem.telex.v1` subprotocol. Each complete binary message carries one canonical Telex document using the `aes.complete.v1` profile and `aeon.document.v1` projection. HTTP `Connection` accepts a case-insensitive `Upgrade` option in a comma-separated list or across repeated fields. The server sends an HTTP `426` with the supported version for a version mismatch. The peers negotiate no extensions. [TypeScript binding](typescript-websocket.md) · [Tokio Tungstenite 0.30.0](https://docs.rs/crate/tokio-tungstenite/0.30.0)

## Run the proof

From the repository root, use Rust 1.93.1 or later.

```sh
cargo test --locked --manifest-path implementations/rust/Cargo.toml --test websocket_read
```

On a Tokio runtime, `websocket::listen(lookup)` binds a listener at `127.0.0.1` with an ephemeral port and `websocket::connect(port, lookup)` creates a connected peer. Use `listener.accept().await` to get the other peer. Either peer can call `read_key(key, DEFAULT_DEADLINE)` and serve reads using its own async lookup. The read-body validation and application result match the HTTP sample service. The tests compare the shared read fixtures byte for byte and verify inputs over real sockets. [Loopback tests](../implementations/rust/tests/websocket_read.rs)

## Correlation and lifecycle

- Either peer can start overlapping reads with UUIDv4 IDs. A terminal settles only a live read that originated on that socket with the matching ID under `poem.single.v1`. Identical IDs can be live in both directions. Duplicate initiations, stale or unsolicited terminals, invalid Telex, and unsupported policies produce no reply. Ping and Pong stay at the transport layer.
- Pass a monotonic read duration from 1 ms to 60 s. The supplied default is three seconds. A validated terminal can settle the read before its deadline even if the transport ends immediately afterward. A terminal at or after the deadline gives an unknown timeout. A local close or observed socket loss settles outstanding reads with an unknown transport outcome. The binding sends no automatic retry.
- Reconnect explicitly using `connect` to get a fresh peer and ID history. An admitted lookup can finish after disconnect and keeps its original work permit until it finishes. Its result belongs to the socket that admitted it. `Listener::shutdown` stops admission and drains its transports. Each close exchange is bounded to one second.

## Limits

Each endpoint reads at most 4 KiB in total before completing the upgrade, including any informational responses. Hyper also caps each individual HTTP head. Both handshakes have a three-second deadline. The listener has up to 16 connection slots across pending upgrades and live sessions, and a separate queue of up to 16 accepted peer notifications. The provider caps frames and reassembled messages at 16 KiB. The binding also caps fresh wire input at 32 KiB between complete binary or text messages. Frame headers and control frames consume that allowance. It applies alongside up to one 4 KiB read-ahead chunk already buffered by the provider. This bounds reassembly work even when fragments carry little payload. Telex uses the same bounds as in the HTTP proof. [Tungstenite configuration](https://docs.rs/tungstenite/0.30.0/tungstenite/protocol/struct.WebSocketConfig.html)

Each peer has up to 16 queued local reads and 16 pending reads. Each direction retains up to 256 IDs per socket. The listener shares 16 lookup permits across sockets, including work that outlives its socket. Each connecting peer has its own 16 lookup permits. A saturated responder drops additional initiations. Up to three application messages wait for the writer, with one message being written. The provider has a 64 KiB write-buffer limit. A full write queue, an unrepresentable lookup value, or a write failure closes the socket.

This stage verifies the Rust single-response read on loopback. The read matrix runs this Rust binding with the TypeScript adapter. [WebSocket interoperability tests](websocket-interop.md) · [Counter mutation proof](websocket-mutation.md) · [WebSocket handoff proof](websocket-one-way.md) ADTP stays on hold.
