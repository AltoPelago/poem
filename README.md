# POEM

The experimental TypeScript and Rust implementations support single-response reads and mutations and one-way queue handoff over HTTP/1.1. Both use pinned AEON AES providers and run the shared wire vectors over IPv4 loopback.

The gate record includes the verified revisions, reproduction commands, and recommended next transport. [HTTP interoperability gate](docs/http-gate.md)

The WebSocket read matrix exercises overlapping reads initiated by either peer on a single connection, with mixed-language pairings and same-language controls. [WebSocket interoperability tests](docs/websocket-interop.md) · [TypeScript binding](docs/typescript-websocket.md) · [Rust binding](docs/rust-websocket.md)

The WebSocket mutation matrix checks durable counter revisions and an unknown sender outcome when the reply is lost after commit. [WebSocket mutation proof](docs/websocket-mutation.md)

The one-way WebSocket matrix verifies correlated queue admission, saturation, and acknowledgement loss. [WebSocket handoff proof](docs/websocket-one-way.md)

The persistent WebSocket gate records the combined results, exact inputs, shared vectors, commands and limits. [Persistent WebSocket binding gate](docs/websocket-gate.md)

The experimental POEM header mapping is qualified against the pinned AEON and AES contracts and both Telex providers. [Header qualification and provider pins](docs/header-qualification.md)

The policy state machines define validation, admission, settlement, timeout, and disconnect behavior. The one-way contract specifies the different HTTP and WebSocket acknowledgements. [Policy state machines](docs/policy-lifecycle.md) · [One-way binding contract](docs/one-way-binding.md)

## Run the TypeScript proof

From the repository root, install the locked dependencies, build and run the tests.

```sh
npm --prefix implementations/typescript ci
npm --prefix implementations/typescript test
```

The mutation cases run on Node.js 24 or later with built-in SQLite. Earlier supported Node versions run the read and one-way tests. [Node.js SQLite API](https://nodejs.org/download/release/v24.22.2/docs/api/sqlite.html)

The built client and server are available from `implementations/typescript/dist/http.js`.

```js
import { listenReadServer, readKey } from './implementations/typescript/dist/http.js';

const entries = new Map([['welcome', 'café']]);
const server = await listenReadServer(key => entries.get(key));
try {
    console.log(await readKey(server.address().port, 'welcome'));
} finally {
    server.close();
}
```

## Run the Rust HTTP proof

From the repository root, run the Rust checks with Rust 1.93.1 or later.

```sh
cargo test --locked --manifest-path implementations/rust/Cargo.toml
```

The [Rust lockfile](implementations/rust/Cargo.lock) pins the registry graph. The [manifest](implementations/rust/Cargo.toml) pins `altopelago-aes-telex` 0.4.1, Hyper 1.13.1 with its HTTP/1 client and server features, Tokio 1.54.1, `hyper-util` 0.1.21, and `http-body-util` 0.1.5.

The Rust tests read the [shared vector manifest](vectors/http/manifest.json) directly. They verify all twelve file digests, independently write the six accepted messages byte for byte, and match the rejection reason and optional initiation ID for all six negative fixtures. They also run all ten manifest cases over real HTTP and compare exact responses, lookup calls, queued deliveries, and revisions after reopening SQLite.

On a Tokio runtime, `http::listen_read_server` takes a lookup and a protocol-error disclosure flag. It returns a loopback listener with `local_addr()` and `shutdown()`. `http::read_key` takes the port, key and timeout, and distinguishes application, protocol-error, and unknown outcomes. Local input failures return `ClientInputError` before sending. `http::listen_mutation_server` takes a file-backed `counter::CounterStore`. `http::listen_one_way_server` takes an asynchronous consumer, capacity and initial pause state. Its pause and resume methods control queued work. `http::increment_counter` and `http::send_one_way` use the same connection scope as reads.

Rust uses a fresh HTTP/1.1 connection per call. Hyper caps input headers at 4 KiB and the loopback listener admits up to sixteen in-flight connections or detached, admitted application operations. The three-second header and body admission deadlines bound input. The client checks its absolute deadline again at settlement and never retries. Rust checks parser errors and buffered extra bytes on the originating connection before reporting success. Queue shutdown discards waiting work and allows an active job to settle. Read and mutation callbacks run on blocking workers, whose admitted work can finish after the connection is lost. The listener waits for admitted blocking work on shutdown.

The Rust counter uses the locked, bundled SQLite provider with the same rollback journal, `synchronous = EXTRA`, and `fullfsync` settings. The staged suite uses relay connections to drop the acknowledgement after queue admission and the terminal after a separately visible commit. It also checks replay, error-loop suppression, invalid framing, deadlines, capacity and rollback.

## Run the TypeScript and Rust HTTP interoperability tests

From the repository root, use Node 24 and Rust 1.93.1 or later.

```sh
npm --prefix implementations/typescript ci
npm --prefix implementations/typescript run build
cargo build --locked --manifest-path implementations/rust/Cargo.toml --example http_interop
node --test tests/http-interop.test.mjs
```

The suite runs seven scenarios for each of the four TypeScript and Rust client/server pairings. Set `POEM_RUST_PEER` to the executable path if Cargo uses a custom target directory. The native clients connect directly for successful reads, commits and handoffs. The suite uses IPv4 loopback relays to compare canonical Telex bytes, deliver rejected messages and lose replies on purpose. The mutation loss test reads revision 1 from a separate SQLite connection before dropping the reply, then reads the same revision through a reopened listener. The one-way loss test verifies admission before dropping the acknowledgement, then waits for a FIFO marker to detect any extra deliveries.

## Experimental wire contract

- Send one canonical UTF-8 Telex document in one HTTP/1.1 `POST /poem` with `Content-Type: application/vnd.aeon.poem-experiment+telex` and no `Content-Encoding`. Require the explicit `aes.complete.v1` profile and `aeon.document.v1` projection. The HTTP adapter uses its runtime's framing parser and waits for the complete bounded body.
- Use the following header records in order, with no additional header records or attributes. The application owns the Telex body plane.

| AES v1 header address | Kind | Value |
| --- | --- | --- |
| `$.["aeon:poem"]` | `ObjectNode` | Absent |
| `$.["aeon:poem"].protocol` | `StringLiteral` | `poem.v1` |
| `$.["aeon:poem"].policy` | `StringLiteral` | `poem.single.v1` or `poem.oneway.v1` |
| `$.["aeon:poem"].role` | `StringLiteral` | `initiation`, `application-response`, or `protocol-error`. One-way messages use `initiation`. |
| `$.["aeon:poem"].interaction` | `StringLiteral` | Lowercase UUIDv4. Required for single-response and optional for one-way. |
| `$.["aeon:poem"].error` | `StringLiteral` | Required only for `protocol-error`. Up to 64 ASCII characters, starting with a lowercase letter, with lowercase alphanumeric segments separated by one dot or hyphen. The error identifier remains opaque to the client. |

In the next AEON Core target, both header spellings place the POEM member at `$.<"aeon">.poem`. Under `aeon.document.v1` it projects to the wire addresses above. A quoted body key named `"aeon:poem"` projects to a separate `path` record. POEM checks the required `header` records during admission. AEON source clones and pointers can only occur in the body and can only target body bindings. [Core header candidate](https://github.com/aeonite-org/aeonite-specs/blob/b548e41b490b704332ac87dfc8e2fa47350d7509/sources/aeon/v1/header-address-space-candidate.aeon) · [Header qualification](docs/header-qualification.md#next-core-compatibility-check)

### Single-response read

- For the sample read service, send one `StringLiteral` at `$.key`. A valid key starts with a lowercase ASCII letter and has up to 64 lowercase ASCII letters, digits, or hyphens. The service uses the string value for lookup and ignores other validated AES record fields. The application response contains a `StringLiteral` at `$.value` or at `$.error` with `not-found` or `invalid-read`. The read contract reports a lookup outcome and has no mutation or durability guarantee.
- Only an admitted `initiation` can enter the server read handler. The server returns an `application-response` under HTTP `200` with the request ID. The client accepts a validated application terminal even with an empty body plane, or a protocol error with an empty body plane and a valid error ID.
- The server defaults to HTTP-only rejection. A trusted loopback server can opt in with `listenReadServer(lookup, { discloseProtocolErrors: true })`. The opt-in permits one HTTP `200` POEM `protocol-error` with ID `poem.message.invalid-metadata` when a complete canonical AES document has the five required header records in order, including a supported single-response initiation and valid interaction ID, followed by extra header records. This initiation is rejected before application dispatch. The reply carries the interaction ID and fixed error ID with an empty application body. Additional metadata, error details, and application content are omitted from the reply.
- Unusable framing, invalid Telex, invalid or ambiguous required metadata, unsupported policies or versions, and incoming terminal messages keep their HTTP-only rejection or close behavior even with disclosure enabled. A correlated rejection detected at or after the admission deadline receives HTTP `408` if the connection is usable. Backend failures and application errors keep their own outcomes.
- The peer is the configured loopback port. Node binds each response to its initiating HTTP request. Within that exchange the client also checks the POEM version, policy, terminal role and exact interaction ID. Each call creates a fresh ID. A deadline expires at or after the monotonic deadline instant. An invalid terminal, transport failure or deadline leaves the outcome unknown. The client sends a single request, follows zero redirects and sends no reply to a rejected terminal.
- The server returns an empty HTTP rejection for bad routing or method (`404`/`405`), unsupported version of HTTP (`505`), unsupported HTTP representation (`415`), and invalid POEM/Telex input (`400`) when the connection remains usable. A post-decode admission deadline yields `408` if the connection is still open. The server may close for an over-limit, timed-out or incomplete upload. Unexpected backend failures return a bodyless `500` when possible. All non-200 statuses are HTTP outcomes only.

### HTTP lifecycle checks

The deadline tests hold the final byte of a request or response while advancing a controlled monotonic clock. Completion just before the deadline can admit work or settle a read. At the deadline and after it, the receiver rejects late admission and the initiator reports an unknown timeout outcome.

An HTTP response body carries one canonical Telex terminal. Appending a duplicate or conflicting terminal invalidates that response. Replaying a previously accepted terminal on a later exchange fails correlation and leaves the original result intact. A protocol error ends its own exchange when valid. A rejected protocol error triggers no follow-up POEM message, and echoing an error to a listener yields an empty HTTP rejection.

### Single-response counter mutation

- `listenMutationServer(store)` uses the same single-response HTTP binding. `incrementCounter(port)` sends one `StringLiteral` with `$.operation = "increment"`. Each admitted operation increments the file-backed counter from its initial value of zero. The integer counter is also its revision.
- Under HTTP `200`, the correlated application response carries a `StringLiteral` with `$.status = "committed"` and a `NumberLiteral` at `$.revision`. The SQLite store takes the revision inside the write transaction and returns it after `COMMIT` succeeds. The proof uses a rollback journal, `synchronous = EXTRA`, and `fullfsync` on the file-backed connection. [SQLite durability settings](https://www.sqlite.org/pragma.html#pragma_synchronous)
- `readKey(port, "counter")` on the mutation listener reads the currently committed counter as a decimal string at `$.value`. Invalid operation bodies give an application error. Storage failures surface as HTTP `500` when a response is possible.
- Losing the terminal after commit leaves the initiator with an unknown outcome. The client sends one request and performs no automatic retry. A new read can observe the persisted counter. The test drops the connection before writing the terminal, then opens a new connection and listener to verify exactly one increment.

In TypeScript, the caller owns the store connection and closes it after the listener drains. Rust's `listen_mutation_server` takes ownership of the store and releases it after admitted work drains.

```js
import { CounterStore } from './implementations/typescript/dist/counter-store.js';
import { incrementCounter, listenMutationServer, readKey } from './implementations/typescript/dist/http.js';

const store = new CounterStore('counter.sqlite');
try {
    const server = await listenMutationServer(store);
    try {
        const port = server.address().port;
        console.log(await incrementCounter(port));
        console.log(await readKey(port, 'counter'));
    } finally {
        await new Promise(resolve => server.close(resolve));
    }
} finally {
    store.close();
}
```

### One-way queue handoff

- `listenOneWayServer(consume, { capacity, startPaused })` installs a one-way listener at `POST /poem`. Each listener accepts its configured policy. `sendOneWay(port, message)` sends one `StringLiteral` at `$.message` and omits the optional interaction ID. If supplied by a peer, the ID is a claim with no deduplication or admission authority.
- The receiver validates the complete initiation and inserts the string into its bounded in-memory FIFO before sending a bodyless HTTP `204`. A full queue, including the active job, yields empty HTTP `503`. Invalid messages and wrong policies yield empty HTTP `400`. Other HTTP checks and resource limits are shared with the read binding. One-way never produces a POEM terminal, even when admission fails.
- A valid HTTP/1.1 `204` on the originating request with no content type, content coding, content length, or transfer encoding gives `{ kind: 'handed-off' }`. It confirms queue admission. The sender reports an unknown outcome for another reply, a timeout, or a transport error observed before settlement. It sends no retry. An unobserved acknowledgement can leave admitted work queued.
- Capacity defaults to 16 and can be set from 1 to 64. The worker handles one job at a time in FIFO order. `pause()` keeps waiting jobs from starting, and `resume()` restarts delivery. A worker failure drops that job so delivery can continue. Once shutdown stops the HTTP server listening, the queue admits no new jobs and starts no waiting jobs, even while existing HTTP connections drain. Shutdown discards waiting jobs and lets active work settle independently. Queue admission guarantees neither execution nor durability.

### Shared transport limits

All listeners bind IPv4 loopback with up to 16 connections and a 4 KiB Node HTTP header limit. The three-second admission deadline starts when Node delivers the parsed HTTP request to the handler. Node checks its header and request timers periodically and applies a separate three-second socket inactivity limit. The client default is three seconds. Each document is limited to 16 KiB on the wire, 8 KiB decoded payload, 4 KiB per line, 64 records and path depth 16, with other structural limits from the AES codec. Local values longer than 4,090 UTF-16 code units fail before encoding. The AES codec enforces the exact encoded line length, including multibyte characters and escaping.

The input checks use complete, malformed, and incomplete HTTP exchanges over loopback. They cover strict UTF-8, explicit AES profile and projection, complete Telex and HTTP framing, and the application dispatch boundary. Resource tests distinguish the wire byte cap from the decoded limits and verify that an invalid message leaves a queue slot available. Across the diagnostic boundary, a valid correlated initiation with extra metadata can receive the fixed POEM error. An oversized record receives an empty HTTP rejection even with disclosure enabled.

### Integrity scope

This profile assumes a trusted local peer and uses no authenticated integrity or confidentiality. The scope test hashes canonical body-only Telex bytes with SHA-256. Changes to protocol, policy, role or correlation leave those bytes and the digest unchanged. POEM validates metadata independently on each exchange and rejects a body-only document where its required metadata is absent. Binding metadata and application content to an authenticated peer is a requirement for a future security-enabled binding.

## Fixtures

The [shared HTTP vector manifest](vectors/http/manifest.json) records exact bytes, decoded values, HTTP responses, and application effects. The [Rust handoff notes](vectors/http/README.md) explain the fields and transport scenarios. The [TypeScript gate record](docs/typescript-http-gate.md) pins the verified implementation and runtime.

- [Read request](vectors/http/read-request.telex) and [expected terminal](vectors/http/read-response.telex) read `welcome` and return `café` with the same interaction ID. The test compares the actual HTTP response bytes with the terminal fixture and verifies one dispatch.
- [Missing projection](vectors/http/read-missing-projection.telex) removes the projection line. The expected result is HTTP `400`, an empty response and zero application dispatches.
- [Extra initiation metadata](vectors/http/read-extra-metadata.telex) yields HTTP `400` by default. With disclosure enabled, the same request yields the [correlated protocol-error terminal](vectors/http/read-invalid-metadata-error.telex) under HTTP `200`. Both cases leave the application undispatched.
- [One-way initiation](vectors/http/one-way-request.telex) queues `café` on the one-way listener and receives a bodyless HTTP `204`. The paused-worker test verifies the acknowledgement before execution.
- [Increment request](vectors/http/increment-request.telex) advances a fresh counter to revision 1 and returns the [committed terminal](vectors/http/increment-committed-response.telex).

The tests also exercise unsupported metadata, misrouted terminals, an alternate-peer redirect and attempted delivery after timeout. The header mapping is an experimental assignment for this proof.
