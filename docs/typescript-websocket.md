# TypeScript WebSocket read proof

The TypeScript peers exchange single-response POEM reads over one bidirectional WebSocket connection on trusted IPv4 loopback. The HTTP and WebSocket adapters share the sample read validation and application payload. The binding uses RFC 6455 and the locked `ws` 8.23.1 provider. [RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html) · [TypeScript lockfile](../implementations/typescript/package-lock.json)

## Run the proof

From the repository root, run with Node.js 24.

```sh
npm --prefix implementations/typescript ci --ignore-scripts
npm --prefix implementations/typescript run build
node --test implementations/typescript/dist/websocket.test.js
```

The full TypeScript test command also runs this suite. The live tests cover simultaneous initiations with identical UUIDs in opposite directions, out-of-order completion, invalid and stale terminals, fragmentation, disconnect, reconnect, and admission limits. [Loopback tests](../implementations/typescript/src/websocket.test.ts)

## Binding and session behavior

- Upgrade HTTP/1.1 at `/poem` with WebSocket version 13, the listener's IPv4 host and port, and subprotocol `poem.telex.v1`. The listener advertises version 13 in a `426` response for an unsupported version. Each complete binary message carries one canonical Telex document with the existing `aes.complete.v1` profile and `aeon.document.v1` projection. Both sides disable compression. Invalid Telex or an unsupported policy receives silence. Ping and Pong stay at the transport layer.
- Either peer can initiate a read. Its pending map belongs to this socket and this initiating direction. An inbound initiation goes to the responder even when its UUID equals a local pending ID. An application or protocol-error terminal can settle only the local pending read on that socket. Duplicate initiations, duplicate terminals, and unsolicited terminals are discarded. The receiver starts application lookups after representation and policy validation.
- Local reads generate fresh UUIDv4 IDs by default. A deterministic ID factory lets the tests exercise collisions. Each direction remembers its used IDs for the socket's lifetime. At the local history or pending limit, a new read reports an unknown capacity outcome before sending. The listener drops initiations at its lookup limit and closes a connection that exceeds the inbound ID history limit.
- Each read has a monotonic deadline, defaulting to three seconds. A valid terminal delivered before the cutoff and before local settlement can complete the read, including when the transport is closing. At or after the cutoff a valid terminal settles as an unknown timeout. Local close or observed socket loss ends pending waits with an unknown transport outcome. Each initiation gets one outbound attempt. A caller reconnects explicitly and gets a fresh peer with its own pending state and ID history. An admitted lookup on an earlier socket may finish after disconnect, with its result confined to the earlier peer.

## Limits

The listener binds to `127.0.0.1`, configures a 4 KiB upgrade header setting and caps established sessions at 16. It also permits at most 16 outstanding connection notifications, including asynchronous callbacks from peers that disconnected. Both sides configure a 16 KiB reassembled message limit, 64 fragments, and 64 buffered receive chunks in the WebSocket parser. Telex retains its HTTP proof limits. Each direction retains up to 256 IDs per session, with up to 16 pending local reads. The server permits up to 16 active lookups across its sessions, including lookups that outlive a disconnect. A connecting peer has its own 16-lookup budget. Before sending data or Pong, the peer checks queued outbound bytes and the next frame against a 64 KiB limit. Send pressure aborts the connection.

This stage covers the TypeScript single-response read. The read matrix runs this TypeScript binding with the Rust adapter. [WebSocket interoperability tests](websocket-interop.md) · [Counter mutation proof](websocket-mutation.md) · [WebSocket handoff proof](websocket-one-way.md) Public deployment and authenticated peer identity are outside the loopback proof. ADTP stays on hold.
