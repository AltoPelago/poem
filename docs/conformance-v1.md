# POEM v1 conformance qualification

> Historical revision labels record the original evidence. POEM source links use the
> corresponding commits in the current repository. [History and CTS receipts](public-cts.md)

The suite qualifies the frozen POEM v1 Telex binding over HTTP/1.1 and WebSocket on trusted IPv4 loopback. Its wire-contract baseline is merge [`fee7d72`](https://github.com/AltoPelago/poem/commit/bf4287648506c850ffb233c78823911659630bbb). The TypeScript and Rust peers exercise both mixed-language directions and both same-language controls. Publication and immutable CTS adoption remain separate decisions. ADTP stays on hold. [Wire contract](wire-v1.md)

## Portable fixture package

Take `vectors/` from the conformance suite checkout and preserve the files as bytes. The HTTP manifest lists twelve fixtures, their decoder outcomes, and ten request cases with status, media type, exact response bytes and application effects. The WebSocket manifest lists ten fixture entries, including six shared HTTP files. Its vector guide identifies the frame type and expected use of each file. Verify the lengths and SHA-256 hashes before running cases. The verification command also pins the manifest bytes, so a changed expectation fails even if every fixture still matches its own digest. [HTTP manifest](../vectors/http/manifest.json) · [HTTP case instructions](../vectors/http/README.md) · [WebSocket manifest](../vectors/websocket/manifest.json) · [WebSocket frame expectations](../vectors/websocket/README.md)

```sh
node tests/verify-conformance-v1.mjs
```

This command uses only Node built-ins. It verifies the package, while an implementation must exercise the decoder, transport, and application observations below to qualify.

### Running the cases in another implementation

1. For each HTTP case, configure the reference read, counter or paused FIFO service as described in the vector guide. Send the named request bytes, compare the HTTP result and exact response bytes, then check lookup calls, delivered jobs or the reopened revision as applicable. Feed every HTTP fixture through the decoder and compare its normalized message or rejection fields. [HTTP case instructions](../vectors/http/README.md)
2. For WebSocket, run the positive and negative fixtures with the indicated binary or text opcode. With a staged peer, vary the connection, initiating direction, order, or delivery of a message one condition at a time. Check the initiating outcome and the service's observable effects. Use the existing scripted tests as executable scenarios. [Read scenarios](../tests/websocket-interop.test.mjs) · [Mutation scenarios](../tests/websocket-mutation.test.mjs) · [Handoff scenarios](../tests/websocket-one-way.test.mjs)
3. Generate fresh IDs for new interactions unless a scenario deliberately repeats or collides them. When substituting a fixture UUID for a specific interaction, retain the rest of the canonical message and correlate the corresponding expected terminal or acknowledgement. Check that rejected inputs leave protected work untouched. For loss cases, observe the commit or queue admission before dropping the reply. [Interaction state machines](policy-lifecycle.md)

The HTTP and WebSocket manifests define the static corpus. Clock changes, framing and connection loss require live scenarios because the same bytes can have different outcomes depending on when and where they arrive. The reference runner always builds the checked-in Rust peers. An external implementation can use the fixtures and scenarios with its own network and effect-observation harness.

## Requirement coverage

| v1 requirement | Qualification evidence and expected observation |
| --- | --- |
| Header identity and projection | The two initial AEON spellings produce the same Telex request. A same-spelling body key survives independently, and a body-only lookalike fails metadata admission. [TypeScript projection checks](../implementations/typescript/src/header-qualification.test.ts) · [Rust portable checks](../implementations/rust/tests/header_qualification.rs) |
| Canonical Telex, explicit profile and projection, ordered metadata, known roles and policies | The HTTP fixture decoders agree on accepted records and rejection categories. Native malformed-metadata controls cover unsupported protocol, wrong policy or role, invalid or ambiguous IDs, canonical escaping and framing. Rejected requests can have zero dispatch and an empty transport response. [HTTP manifest](../vectors/http/manifest.json) · [TypeScript HTTP controls](../implementations/typescript/src/http.test.ts) · [Rust codec and fixture checks](../implementations/rust/tests/shared_telex.rs) |
| Transport envelope and pre-dispatch bounds | Native checks vary HTTP heads, truncated bodies, wire and Telex ceilings, upgrade fields, fragmentation and message sizes. The WebSocket matrix exercises the exact IPv4 authority and singleton subprotocol offer in both listeners, including alternate Host, mixed and duplicate offers as lists or repeated fields, and an accepted upgrade with no negotiated extension. [TypeScript HTTP limits](../implementations/typescript/src/http.test.ts) · [Rust HTTP limits](../implementations/rust/tests/http_lifecycle.rs) · [WebSocket upgrade matrix](../tests/websocket-interop.test.mjs) · [WebSocket provider limits](websocket-gate.md#limits) |
| Single-response service result and correlation | A lookup returns `café` with the correct UUID. A later HTTP exchange rejects a replay. WebSocket peers can use the same UUID in opposite directions, complete out of order and ignore stale or wrong-socket terminals. A replay cannot change an already settled result. [HTTP matrix](../tests/http-interop.test.mjs) · [WebSocket read matrix](../tests/websocket-interop.test.mjs) |
| Deadline and disconnect semantics | HTTP admission and settlement have before, at and after cutoff controls. Duplicate or conflicting Telex documents in one HTTP response fail representation. WebSocket late terminals and disconnects leave remote effects unknown where the wait did not settle, and reconnect isolates old results and resets history. [TypeScript HTTP deadline controls](../implementations/typescript/src/http.test.ts) · [Rust HTTP lifecycle](../implementations/rust/tests/http_lifecycle.rs) · [Rust WebSocket lifecycle](../implementations/rust/tests/websocket_read.rs) · [WebSocket read matrix](../tests/websocket-interop.test.mjs) |
| Protocol errors and integrity scope | Opt-in HTTP disclosure of extra metadata yields the fixed correlated protocol error with zero dispatch. Echoing the error produces an empty rejection and a received error triggers no follow-up. The body-only digest omits POEM header bytes, and a body-only document cannot be admitted. [HTTP matrix](../tests/http-interop.test.mjs) · [TypeScript protocol error and digest tests](../implementations/typescript/src/http.test.ts) · [Integrity scope](reference-implementation.md#integrity-scope) |
| One-way admission, rejection and acknowledgement loss | The paused FIFO receives `café` once after admission, including when the sender loses the acknowledgement. An empty HTTP `204` or correlated WebSocket `accepted` establishes handoff. HTTP `503` leaves the sender unknown, and WebSocket `full` reports queue-full rejection. Malformed, wrong-socket or wrong-policy WebSocket acknowledgements leave a live waiter pending. [One-way binding](one-way-binding.md) · [HTTP matrix](../tests/http-interop.test.mjs) · [WebSocket handoff matrix](../tests/websocket-one-way.test.mjs) |
| Mutation outcomes and no automatic retry | Inspect revision `1` through a separate SQLite connection before losing the terminal, then reopen and observe the same revision. The sender reports unknown after loss. A return of `committed` comes from the reference store's successful commit. WebSocket checks out-of-order terminals and rollback as separate cases. [HTTP matrix](../tests/http-interop.test.mjs) · [WebSocket mutation matrix](../tests/websocket-mutation.test.mjs) |

### Remaining qualification gaps

- The Rust header qualification starts from portable AES records. The next-Core compatibility check separately recorded both source projections. This runner does not build or qualify an AEON source parser for Rust. [Header qualification](header-qualification.md#next-core-compatibility-check)
- Exact before/at/after cutoff assertions cover HTTP. WebSocket checks cover late input, timeout, disconnect and reconnect, with no controlled three-boundary test for every WebSocket policy and role. Some Telex, provider and carrier limits are exercised in native tests only and do not have portable boundary fixtures for every dimension. [HTTP lifecycle](policy-lifecycle.md#clock-replay-and-shutdown-details) · [WebSocket limits](websocket-gate.md#limits)
- The store check covers an observable commit and reopening a local database. Power-loss recovery, authentication, authenticated integrity, production deployment, other encodings and other transports are outside this qualification. [Deployment scope](wire-v1.md#compatibility-and-deployment-scope)

## Run the reference qualification

Use a POSIX shell and IPv4 loopback. The qualification uses Node.js 24.22.2, npm 11.19.1 and Rust/Cargo 1.93.1, with providers pinned by the checked-in lockfiles. From a clean checkout, install the TypeScript dependencies and run the single reference command.

```sh
npm --prefix implementations/typescript ci --ignore-scripts --no-audit --no-fund
sh tests/run-conformance-v1.sh
```

The command verifies the portable package, builds and tests TypeScript, runs the locked native Rust tests, builds both Rust peer examples for the host, and runs all four interoperability test files. It exits nonzero on failure. A populated cache can be used with `npm ci --offline` and `CARGO_NET_OFFLINE=true`. `CARGO_TARGET_DIR` can point at an alternate build directory. The runner selects the peer executables it built there.
