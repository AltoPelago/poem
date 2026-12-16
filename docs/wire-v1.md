# POEM v1 wire contract

This freeze defines the `poem.v1` envelope, the `poem.single.v1` and `poem.oneway.v1` policies, and their Telex bindings over HTTP/1.1 and WebSocket. It uses the TypeScript and Rust implementation baseline at `cf5c4449fb72714baafd79d8d02328cdb42d8f32`. ADTP stays on hold. Publication and immutable conformance-suite adoption are separate decisions. [POEM-0004 acceptance criteria](https://github.com/AltoPelago/roadmap/blob/51c8f3344c7ef03cfc418f29fe88cb41b00adef7/poem/proposals/poem-0004-interaction-core.md#10-delivery-and-acceptance-criteria)

## Header assignment and representation

The project maintainer confirmed the `aeon:poem` assignment in the POEM project chat on 16 December 2026. The canonical assignment draft is pinned to specifications merge `a2ccd9f60e70ab653f078f9e25c2295d65f7b308`. The initial AEON shorthand `aeon:poem` and the initial structured `aeon:header` member `poem` identify the same header member. Its next Core v1 address is `$.<"aeon">.poem`. The existing AES projection serializes it as `header=$.["aeon:poem"]`. A quoted body key with the same text is application data in the `path` plane and cannot supply POEM metadata. The next Core target confines source clones and pointers to body bindings. [Merged assignment](https://github.com/aeonite-org/aeonite-specs/blob/a2ccd9f60e70ab653f078f9e25c2295d65f7b308/sources/contracts/v1/poem-header-name-v1.aeon) · [Core header candidate](https://github.com/aeonite-org/aeonite-specs/blob/b548e41b490b704332ac87dfc8e2fa47350d7509/sources/aeon/v1/header-address-space-candidate.aeon) · [Header qualification](header-qualification.md)

Each POEM message is one canonical UTF-8 Telex v1 document with explicit `profile=aes.complete.v1` and `projection=aeon.document.v1`. Validate the complete bounded carrier and the canonical Telex document before interpreting the POEM header. The Telex header records precede the application body records. The common ceilings are 16,384 wire bytes, 8,192 decoded payload bytes, 4,096 bytes per line, 64 records and path depth 16. The binding and the pinned AES providers can apply additional limits. [HTTP limits](../README.md#shared-transport-limits) · [WebSocket limits](websocket-gate.md#limits)

## Ordered header

Use the records below in order. The root contains only `header` and `kind`. Each included child contains only `header`, `kind` and `value`.

| `header` address | Kind | Value and presence |
| --- | --- | --- |
| `$.["aeon:poem"]` | `ObjectNode` | Required root. |
| `$.["aeon:poem"].protocol` | `StringLiteral` | Required. `poem.v1`. |
| `$.["aeon:poem"].policy` | `StringLiteral` | Required. `poem.single.v1` or `poem.oneway.v1`. |
| `$.["aeon:poem"].role` | `StringLiteral` | Required. Single-response permits `initiation`, `application-response` and `protocol-error`. One-way permits `initiation`. |
| `$.["aeon:poem"].interaction` | `StringLiteral` | Lowercase UUIDv4. Required for all single-response messages and for WebSocket one-way. Optional for HTTP one-way. |
| `$.["aeon:poem"].error` | `StringLiteral` | Present only for `protocol-error`, where it is required. |

The interaction ID matches the entire ASCII pattern `[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}`. A protocol error has an empty body and an error ID of 1–64 ASCII characters matching the entire pattern `[a-z][a-z0-9]*(?:[.-][a-z0-9]+)*`. `poem.message.invalid-metadata` identifies the HTTP disclosure case below. Initiators treat valid error IDs as opaque identifiers. Application error values in the body belong to the application contract.

Reject unsupported protocol or policy values without fallback. Reject missing, reordered, additional or malformed POEM header records and invalid role combinations before application dispatch. For the opt-in HTTP disclosure case, the extra records still cause rejection. The receiver may report that rejection as one correlated `protocol-error` only when the full canonical document begins with the five required single-response initiation records, the interaction ID is valid, the listener permits disclosure, and the receiver is before its admission cutoff. An incoming terminal never triggers another terminal.

## Bindings and settlement

| Boundary | HTTP/1.1 | WebSocket |
| --- | --- | --- |
| Initiation carrier | One `POST /poem` with `Content-Type: application/vnd.aeon.poem-experiment+telex` and no `Content-Encoding`. | HTTP/1.1 upgrade at `/poem`. Send one `Host` field with the exact `127.0.0.1:<port>` authority, one `Sec-WebSocket-Version` field with `13`, and one `Sec-WebSocket-Protocol` field offering only `poem.telex.v1`. The binding negotiates no extensions. Each complete binary message carries one Telex document. |
| Single-response terminal | One HTTP/1.1 `200` with the same Telex media type, no content coding, and one canonical POEM terminal. Correlate on the originating exchange, policy and exact UUID. | One canonical POEM terminal in a complete binary message. Correlate on the originating socket, initiating direction, policy and exact UUID. Opposite directions can use the same UUID. |
| One-way acknowledgement | An empty HTTP/1.1 `204` on the originating exchange with no `Content-Type`, `Content-Encoding`, `Content-Length` or `Transfer-Encoding`. Empty `503` reports receiver saturation or closing when a reply is possible. The sender classifies `503` as unknown. | A text message `poem.handoff.v1 <id> accepted` or `poem.handoff.v1 <id> full`, with exactly one ASCII space between fields and no trailing bytes. Correlate on the originating socket, initiating direction, one-way policy and exact UUID. A valid `full` settles as queue-full rejection. |

A valid single-response terminal can settle a live wait once. The application response body can be empty. A valid one-way acknowledgement confirms in-memory queue admission when accepted. One-way emits zero POEM terminals. Its acknowledgement does not report consumption, durability or storage commitment.

At or after the local settlement deadline, a valid matching result yields an unknown timeout. A lost reply or connection can leave a remote operation admitted or committed. The bindings make one attempt per interaction and perform no automatic retries. Reconnect starts a fresh WebSocket scope. The linked state machines specify the invalid, duplicate and late input behavior, deadline races and shutdown. Service results certify only the conditions defined by the service. [Interaction state machines](policy-lifecycle.md) · [One-way binding](one-way-binding.md) · [HTTP reference services](../README.md#experimental-wire-contract) · [WebSocket mutation proof](websocket-mutation.md)

## Compatibility and deployment scope

The v1 identifiers, canonical header order, rejection and correlation rules, payload representation, and binding acknowledgements define the compatibility baseline. An incompatible change requires a new version for the affected protocol, policy or binding. The HTTP media type is the literal identifier in the table, including `-experiment`. The shared manifests pin positive and negative wire bytes. [HTTP vectors](../vectors/http/manifest.json) · [WebSocket vectors](../vectors/websocket/manifest.json)

The qualified deployment is trusted IPv4 loopback. Body-only integrity omits the POEM header. The binding checks metadata on every exchange and assigns no authentication or authorization authority to the header. Authenticated integrity, confidentiality and other encodings or transports require their own binding contracts. [Integrity scope](../README.md#integrity-scope) · [HTTP gate](http-gate.md) · [WebSocket gate](websocket-gate.md)
