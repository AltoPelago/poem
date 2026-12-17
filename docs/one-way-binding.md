# One-way binding contract

`poem.oneway.v1` sends a single initiation and uses a binding acknowledgement to report queue admission. The admitted payload is one string in an in-memory FIFO. The acknowledgement confirms the insertion decision. A worker can run before the sender receives it, or a waiting job can be discarded during shutdown. The policy emits zero POEM application-response or protocol-error terminals. [One-way state machine](policy-lifecycle.md#one-way)

## Initiation

Send one canonical UTF-8 Telex document with explicit `aes.complete.v1` and `aeon.document.v1`. The ordered `aeon:poem` fields carry `poem.v1`, `poem.oneway.v1`, role `initiation`, and the interaction UUID where required. The reference queue service accepts exactly one `StringLiteral` at `$.message`. An empty string is permitted by the service. The codec validates the whole document, including any other fields on that body record. Only its string value is queued. [Header contract](wire-v1.md#ordered-header)

| Property | HTTP/1.1 | WebSocket |
| --- | --- | --- |
| Entry point | One `POST /poem` with `Content-Type: application/vnd.aeon.poem-experiment+telex` and no `Content-Encoding`. | Upgrade HTTP/1.1 at `/poem` to version 13 with subprotocol `poem.telex.v1`. Send one complete binary message, which may be fragmented by WebSocket. |
| UUID | Optional. Both native senders omit it. If present, it must be a valid lowercase UUIDv4. Its value carries no replay or admission authority. | Required lowercase UUIDv4. The same ID must appear in the acknowledgement. Both native senders generate one by default. |
| Correlation | Acknowledgement must be on the originating HTTP exchange. Each native sender opens a fresh exchange. | Same socket, originating direction, pending one-way policy and exact UUID. An acknowledgement on another connection has no effect on the wait. |
| Replays | A valid repeated request on a new exchange can admit new work. | A previously recorded inbound UUID is silent. A full decision consumes that ID too. Another connection starts with fresh history. |
| Admission | Insert before sending an empty `204`. | Insert before attempting to write the text acknowledgement `poem.handoff.v1 <id> accepted`. |
| Saturation | Empty `503`. The sender's outcome is unknown with an HTTP-status reason. | Text acknowledgement `poem.handoff.v1 <id> full`. The sender reports queue-full rejection if it accepts that acknowledgement before its deadline. |

The bindings run on trusted IPv4 loopback. Canonical metadata and correlation checks establish the scope for a result. Authentication and authenticated integrity remain separate. [HTTP limits](reference-implementation.md#shared-transport-limits) · [WebSocket limits](websocket-gate.md#limits)

## HTTP acknowledgements and failures

The sender accepts HTTP/1.1 status `204` with no response body and none of `Content-Type`, `Content-Encoding`, `Content-Length`, or `Transfer-Encoding`. The parser and deadline checks must also succeed on the originating exchange. TypeScript returns `{ kind: 'handed-off' }` and Rust returns `OneWayOutcome::HandedOff`. A response carrying POEM content cannot acknowledge a handoff, even if it has the correct UUID.

A responding handler uses empty HTTP rejections. For requests it can parse, the handler can use `505` for an unsupported HTTP version, `404` for the wrong target, `405` for the wrong method, `415` for the wrong media type or content coding, and `400` for invalid Telex, POEM input or sample body. A reached receiver admission cutoff can yield `408`. Incomplete, malformed or excessive wire input can also be rejected by the carrier or cause the exchange to close. A closed or saturated queue cannot admit new jobs. When the handler can report that closed or full decision it sends `503`. Interim informational responses such as `100` and `103` leave the sender waiting for the final HTTP response. An unexpected final status, a `101` upgrade, an invalid `204`, a framing failure or loss of the reply leaves the handoff unknown, with the available status, representation, transport or timeout reason. [TypeScript client and handler](../implementations/typescript/src/http.ts) · [Rust client](../implementations/rust/src/http/client.rs) · [Rust handler](../implementations/rust/src/http/server.rs)

## WebSocket acknowledgements and failures

The acknowledgement is an ordinary WebSocket **text message**. It contains the ASCII prefix `poem.handoff.v1`, one space, the exact 36-character UUID, one space, and either `accepted` or `full`. It ends after the status, with no trailing LF or whitespace. Binary messages carry Telex. Ping, Pong, and local send completion have no admission semantics.

For a valid in-scope `accepted`, TypeScript reports `{ kind: 'handed-off' }` and Rust reports `HandoffOutcome::HandedOff`. For a valid in-scope `full`, TypeScript reports `{ kind: 'rejected', reason: 'full' }` and Rust reports `HandoffOutcome::QueueFull`. Binding input rejected during message validation produces silence. A malformed, unrelated or stale acknowledgement is ignored, leaving a live waiter pending. A POEM terminal, including a protocol error for the same UUID, cannot settle that waiter. History exhaustion and carrier failures can close the socket. A live wait that expires or loses the connection ends unknown. [Shared WebSocket vectors](../vectors/websocket/README.md) · [TypeScript session](../implementations/typescript/src/websocket.ts) · [Rust session](../implementations/rust/src/websocket/session.rs)

## Queue contract

Each configured listener owns one FIFO across its connections. Capacity counts all waiting jobs plus its one active job. The configured range is 1–64. TypeScript defaults to 16 and Rust requires the caller to provide a capacity. When paused, the queue can still admit jobs up to its bound. An active job continues. Resume lets the idle worker take the next queued job. The single consumer slot processes jobs in admission order, and a consumer failure releases the slot so later jobs can run.

A lost acknowledgement does not roll back insertion. Listener shutdown prevents further admissions and starts, discards jobs that are still waiting, and permits an active consumer to finish independently. Handed off does not promise consumption, retention after shutdown, or durable storage. Neither transport automatically retries after a rejection, timeout or disconnect. [TypeScript queue](../implementations/typescript/src/one-way-queue.ts) · [Rust queue](../implementations/rust/src/queue.rs)

The same-language and mixed-language tests cover handoff before execution, capacity including active work, and acknowledgement loss. The lost-acknowledgement case observes initial admission, withholds the reply, and uses a FIFO marker to check the original work was consumed once while the sender reports unknown. [HTTP matrix](../tests/http-interop.test.mjs) · [WebSocket one-way matrix](../tests/websocket-one-way.test.mjs)
