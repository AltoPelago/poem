# POEM interaction state machines

This contract covers the experimental TypeScript and Rust Telex bindings on trusted IPv4 loopback. POEM owns policy, role, correlation, and logical terminal semantics. The binding selects the carrier and handles transport failure. The application owns the meaning of its results. The `aeon:poem` assignment remains experimental. ADTP stays on hold. [Header qualification](header-qualification.md) · [HTTP gate](http-gate.md) · [WebSocket gate](websocket-gate.md)

## Shared rules

- A local operation selects a policy before sending. The receiver validates the complete bounded carrier and canonical Telex representation before interpreting the ordered POEM headers. Unsupported protocol, policy, role, and ambiguous or invalid metadata confer no admission authority. The checks below apply after the carrier has delivered a complete message. Carrier-level limits can close an exchange earlier. [Wire contract](../README.md#experimental-wire-contract)
- The correlation scope is the originating HTTP request/response exchange, or the WebSocket connection and initiating direction. Single-response uses a lowercase UUIDv4 in both carriers. WebSocket one-way uses the same UUID grammar. HTTP one-way binds its acknowledgement directly to its request. A WebSocket peer can initiate and respond concurrently. A valid inbound initiation with the same UUID as a local waiter belongs to the opposite direction.
- Local outcomes settle once. Delivery of bytes, admission, application completion, and storage commitment are separate observations. An application terminal reports the result defined by that service, which can include a domain failure. A protocol error reports a protocol rejection. Silence, timeout or disconnect leave remote effects unknown. Where a local check declines a send before any bytes are sent, that call made no wire attempt even if its API returns `unknown`.
- Each interaction gets at most one send attempt. The caller must explicitly reconnect or start a new exchange. The bindings provide no cross-exchange business-operation deduplication or cancellation. Response loss after application work has been admitted can leave work running or a mutation committed. A binding relays claims on trusted loopback. Peer authentication and authenticated integrity and confidentiality require a separate contract. [Integrity scope](../README.md#integrity-scope)

## Single-response

### Initiator

| State | Event and guard | Transition and result |
| --- | --- | --- |
| Ready | Local input fails validation or encoding | Finish with a local input error before a send attempt. |
| Ready | WebSocket transport is closed or cannot reserve local work | Finish as unknown transport or capacity, respectively. An already used ID in this direction is a local input error when the send reaches the reuse check. |
| Ready | Prepare a canonical initiation and start the exchange | Enter Waiting for one terminal. HTTP opens a fresh exchange. WebSocket reserves the ID and records pending policy and deadline before queuing the outbound message. Rust can hold a prepared command before entering the pending map. |
| Waiting | A complete application terminal matches representation, policy, role, scope and UUID, and settles before the deadline | Finish with the application body. A valid empty application body is allowed. |
| Waiting | A complete protocol-error terminal passes the same checks and settles before the deadline | Finish with the error identifier. Send no follow-up protocol error. |
| Waiting | HTTP delivers an interim informational response such as `100` or `103` | Continue waiting for the final HTTP response. An HTTP `101` upgrade instead fails the status check. |
| Waiting | HTTP fails final status, framing, representation, role, policy or correlation checks | Finish unknown with the binding's available diagnostic. A duplicate or conflicting second Telex terminal appended in the same HTTP body invalidates the body instead of settling the first terminal. |
| Waiting | WebSocket receives unrelated, stale, malformed or wrong-policy input or an unmatched terminal | Keep the pending interaction. An independently valid inbound initiation takes the responder path. A one-way acknowledgement cannot settle a single-response wait. |
| Waiting | Deadline wins, or a matching terminal reaches settlement at or after the deadline | Finish unknown timeout. Release pending state. |
| Waiting | Local close, observed transport loss or send failure ends the exchange first | Finish unknown transport. Release pending state. |
| Finished | Duplicate, conflicting, unsolicited or late terminal | Keep the original result. WebSocket discards messages with no matching live waiter. HTTP exchanges are separate and a later exchange must validate its own UUID. |

HTTP single-response requires HTTP/1.1 `200`, the Telex media type without content coding, and one canonical terminal body. An unexpected final status or `101` upgrade gives an HTTP-status reason under unknown if that response reaches the status check. The TypeScript client checks a parser error observed on the originating request before reporting success. Rust drives the same connection through settlement and rejects parser failure or unread buffered bytes. [TypeScript HTTP client](../implementations/typescript/src/http.ts) · [Rust HTTP client](../implementations/rust/src/http/client.rs)

### Responder

Each incoming exchange starts in Validating. On WebSocket this is a validation step for each complete message, alongside other live interactions on that connection.

| State | Event and guard | Transition and output |
| --- | --- | --- |
| Validating | Envelope, representation, policy or role is invalid, or the listener has no matching service | Finish without protected work. HTTP can send an empty transport rejection or close. WebSocket discards the POEM input. An incoming terminal is never a request to execute or emit a protocol error. |
| Validating | A complete, otherwise validated single-response initiation has extra header records, and the HTTP listener opted into disclosure and permits the reply before its deadline | Finish without application work. Send at most one HTTP `200` protocol-error terminal with the validated UUID, empty application body, and `poem.message.invalid-metadata`. |
| Validating | A valid HTTP initiation reaches admission at or after the receiver cutoff | Finish without protected work. Return an empty `408` where a response is available. Framing and earlier input failures have their own transport outcomes. |
| Validating | A valid WebSocket initiation repeats an inbound ID, has no responder work slot, or would exceed inbound ID history | Finish without protected work. Duplicate and work-budget cases receive silence. An exhausted inbound ID history closes the connection. A fresh ID is recorded before checking the work budget. |
| Validating | A valid initiation passes binding checks and is admitted | Enter Processing under that service's rules. |
| Processing | The service supplies an application result and the carrier can send its terminal | Attempt one `application-response` with the same policy and UUID. Send it in an HTTP `200` Telex body or a complete binary WebSocket message. Enter Finished. A sample read returns its lookup result or application error. A sample increment returns its revision as committed only after SQLite `COMMIT` succeeds. |
| Processing | An internal service or encoding error prevents a terminal | Enter Finished. HTTP can send an empty `500` or close. WebSocket ends the connection. |
| Processing | The exchange disappears or can no longer send | Application work already admitted can settle independently. Any result remains confined to that exchange. Making a new connection does not move the result or undo the work. |
| Finished | Transport reports send failure or a later message reuses the exchange or ID | No second terminal attempt for the same admitted interaction. |

WebSocket responders in these builds emit no POEM protocol-error terminals. Their initiators can receive one from a scripted or other compatible peer when it matches the single-response rules. HTTP listeners send the fixed error only in the opt-in rejection path described above. Body or handler failures that are represented as application results keep the application-response role. [TypeScript HTTP responder](../implementations/typescript/src/http.ts) · [Rust HTTP responder](../implementations/rust/src/http/server.rs) · [WebSocket mutation proof](websocket-mutation.md)

## One-way

### Initiator

| State | Event and guard | Transition and result |
| --- | --- | --- |
| Ready | Local input, encoding, connection, ID reuse or capacity check fails | Finish before a wire attempt where the local check prevents sending. Invalid input or ID reuse reports a local error when reached. WebSocket can report unknown transport or capacity. |
| Ready | Prepare a canonical one-way initiation and start the exchange | Enter Waiting for the binding acknowledgement. A WebSocket waiter is registered before the outbound frame is queued. There are zero POEM terminals for this policy. |
| Waiting | Valid HTTP `204` or matching WebSocket `accepted` reaches settlement before the deadline | Finish handed off to the receiver's in-memory queue. |
| Waiting | Matching WebSocket `full` reaches settlement before the deadline | Finish with explicit queue-full rejection. The receiver did not insert that attempt. |
| Waiting | HTTP delivers an interim informational response such as `100` or `103` | Continue waiting for the final HTTP response. An HTTP `101` upgrade instead fails the status check. |
| Waiting | HTTP returns an unexpected final status, an upgrade or an invalid acknowledgement | Finish unknown with an HTTP-status, representation or transport reason as applicable. This includes HTTP `503`. |
| Waiting | WebSocket receives a malformed or unrelated acknowledgement, or a POEM terminal | Keep waiting. A POEM terminal with the same UUID still cannot settle a one-way wait. |
| Waiting | Deadline wins or a matching valid acknowledgement reaches settlement at or after the deadline | Finish unknown timeout. |
| Waiting | Send failure, local close or observed transport loss ends the exchange first | Finish unknown transport. A worker may still consume a job already admitted. |
| Finished | Late or duplicate acknowledgement | Keep the original outcome. Perform no automatic retry or follow-up POEM message. |

### Responder and queue

| State | Event and guard | Transition and output |
| --- | --- | --- |
| Validating | Complete input fails carrier, policy, initiation, body or required UUID checks | Finish without admission. HTTP can use a transport rejection. A WebSocket policy or message rejection is silent. |
| Validating | An otherwise valid HTTP initiation reaches admission at or after the receiver cutoff | Finish without queue insertion. Return an empty `408` where a response is available. |
| Validating | WebSocket receives an already recorded inbound UUID or a new UUID beyond its history bound | Finish without admission. A replay is silent. History exhaustion closes the connection. |
| Validating | The initiation passes binding checks and the open queue has capacity after counting waiting jobs and active work | Append to the FIFO and enter Admitted. Attempt the binding's admission acknowledgement. WebSocket remembers the ID before queue admission. |
| Validating | The queue is full or closing | Finish without admission. HTTP can reply with an empty `503` if it can still respond. WebSocket sends `full` for saturation on an active queue. Shutdown can close the socket instead of sending an acknowledgement. |
| Admitted | The carrier drops or cannot write the acknowledgement | Keep the queue state. Transport failure may end the sender's wait. It does not undo admission. |
| Admitted | Worker is idle, unpaused and chooses the head | Dequeue and enter Active. An acknowledgement can already be sent while the worker is paused. |
| Admitted | Shutdown closes the queue before work starts | Discard the waiting job. The prior admission result remains valid. |
| Active | Consumption succeeds or fails | Release the active slot. When the queue is open and resumed, continue with the next job. Consumption emits no binding acknowledgement or POEM result. |
| Active | Pause or shutdown | Already active work can settle. Pause prevents more starts until resume. Shutdown discards waiting jobs and prevents further starts. |

The responder's admission decision and acknowledgement transmission are separate steps. The client need not receive an acknowledgement for admitted work to run. [One-way binding contract](one-way-binding.md) · [HTTP matrix](../tests/http-interop.test.mjs) · [WebSocket handoff matrix](../tests/websocket-one-way.test.mjs)

## Clock, replay and shutdown details

The initiator duration is 1 ms through 60 s, with a three-second default in TypeScript and an explicit duration in Rust. Local preparation and encoding are outside the wait. Rust's WebSocket duration includes time spent waiting in its local command queue after the command has been prepared. If a Rust WebSocket caller drops its operation before the session starts the queued command, the session can discard that unsent command. After the session queues the frame, dropping the caller future gives no peer cancellation. HTTP uses a separate receiver admission clock of three seconds started in the request handler, alongside the provider's header and socket controls. WebSocket carries no application deadline to its peer. It checks the local cutoff during settlement. In a disconnect or close race, the first executed settlement path wins. WebSocket close can end a still-pending wait as transport even after its nominal deadline if expiry or a matching message has not settled it. HTTP checks the elapsed deadline before reporting success and can classify parser or transport failures observed at or after the cutoff as timeout. [HTTP limits](../README.md#shared-transport-limits) · [WebSocket limits](websocket-gate.md#limits)

WebSocket peers retain up to 256 IDs per initiating direction for the life of the socket. Both policies share the same inbound history and the same outgoing history within a peer. An admitted UUID stays recorded after completion, timeout, or queue-full rejection. Up to 16 local calls can wait per peer, with a separate Rust command queue of 16. When the connection ends, pending state and ID history are abandoned. A new connection starts fresh. An optional HTTP one-way UUID does not change the HTTP exchange scope or provide replay suppression. [TypeScript session](../implementations/typescript/src/websocket.ts) · [Rust session](../implementations/rust/src/websocket/session.rs)

For single-response work, Rust HTTP retains an in-flight slot for admitted blocking work and drains it on shutdown. Rust WebSocket counter listeners drain admitted counter work, including work whose socket disappeared. A lost WebSocket peer can leave a lookup running with its existing permit. TypeScript WebSocket listener closure waits for transport teardown; an admitted async lookup can outlive its socket. For one-way work, a consumer that was already active can finish after transport or listener shutdown returns. [Rust HTTP listener](../implementations/rust/src/http/server.rs) · [Rust WebSocket listener](../implementations/rust/src/websocket/mod.rs) · [TypeScript WebSocket listener](../implementations/typescript/src/websocket.ts)

## Verification

| Transition | Evidence |
| --- | --- |
| Before, at, and after the HTTP settlement and admission cutoffs, malformed or duplicate terminal bodies, and protocol-error loop suppression | [TypeScript HTTP lifecycle](../implementations/typescript/src/http.test.ts) · [Rust HTTP lifecycle](../implementations/rust/tests/http_lifecycle.rs) |
| Same UUID in both directions, out-of-order settlement, wrong socket and stale messages, disconnect and reconnect | [WebSocket read matrix](../tests/websocket-interop.test.mjs) · [Rust WebSocket lifecycle](../implementations/rust/tests/websocket_read.rs) |
| A lost terminal after visible commit, followed by opening the database again, and failed commit rollback | [HTTP matrix](../tests/http-interop.test.mjs) · [WebSocket mutation matrix](../tests/websocket-mutation.test.mjs) |
| Admission before execution, full queues, lost acknowledgements, concurrent handoffs, and discarded waiting jobs at shutdown | [TypeScript one-way HTTP tests](../implementations/typescript/src/one-way.test.ts) · [Rust HTTP lifecycle](../implementations/rust/tests/http_lifecycle.rs) · [WebSocket handoff matrix](../tests/websocket-one-way.test.mjs) |

These are the observed experimental state machines. Formal name assignment, a frozen error registry, authenticated deployment and publication of a normative conformance suite are separate work.
