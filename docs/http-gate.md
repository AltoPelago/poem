# POEM HTTP interoperability gate

> Historical revision labels record the original evidence. POEM source links use the
> corresponding commits in the current repository. [History and CTS receipts](public-cts.md)

**Passed on 9 December 2026.** TypeScript and Rust reproduced the experimental HTTP/1.1 binding in both directions over trusted IPv4 loopback. The native suites also ran all ten shared HTTP cases against each implementation. [Experimental binding](reference-implementation.md#experimental-wire-contract) · [Shared vectors](../vectors/http/README.md)

## Verified revisions

| Milestone | Exact revision |
| --- | --- |
| TypeScript gate baseline, merge of PR #6 | [`1bd711a98b0a896176041af2543238c64a9b3693`](https://github.com/AltoPelago/poem/commit/ad57673a7bcec193910d3031cf177bb392804062) |
| Shared vectors and TypeScript gate record, merge of PR #7 | [`e255d678f3cee4b1215d486b713a16c72b54dbe5`](https://github.com/AltoPelago/poem/commit/52e16598a4fe7c814b0288b85daac21181c10cb7) |
| Rust Telex baseline, merge of PR #8 | [`a11ab2d5941785c529e50d4859f037b97a0999c8`](https://github.com/AltoPelago/poem/commit/ccf6a3fa3f5b7ecd69165bd912e0ca950a338f71) |
| Rust HTTP baseline, merge of PR #9 | [`4c422dc7bb3b4d432a2c08514c977981a5e049f3`](https://github.com/AltoPelago/poem/commit/a96ad49511d32745a7163e2c7f2a9b8855163a68) |
| Independently reviewed PR #10 head | [`26efacc86b005587fec5bb9056a29229f044edec`](https://github.com/AltoPelago/poem/commit/4276645ce7310fd0ddb72c2ca3a4af91a13dd398) |
| HTTP interoperability gate rerun, merge of PR #10 | [`aa12d40b298e2c5ad4f035f5b34b01bfbc4fbcc7`](https://github.com/AltoPelago/poem/commit/8bd33bca71b80145c6e02e568a2ae3c3fad75cd6) |

The PR #10 merge tree matches its reviewed head. The gate rerun used the merge revision. The earlier Node 20.0.0 results, including its one-way parser difference, are recorded against the TypeScript-only baseline. [Earlier TypeScript gate](typescript-http-gate.md)

| Gate input | SHA-256 |
| --- | --- |
| [TypeScript lockfile](../implementations/typescript/package-lock.json) | `3edf680d44074553e72c4ab232d09a375e375dfc5806a9a2ade45fe1abb6e98e` |
| [Rust lockfile](../implementations/rust/Cargo.lock) | `c969b44112f9f0e13feabf62bf6dfc2e63af2149d5d1289d2021a9ab1f617619` |
| [Shared manifest v1](../vectors/http/manifest.json) | `f4d97933ef7c9dde41c92be6dc52147a00b0b387639840ebed0061ea26e17345` |

The rerun used macOS 26.3.1 (a), build `25D771280a`, on arm64. The TypeScript side ran Node.js 24.22.2, npm 11.19.1, TypeScript 7.0.2, `@altopelago/aeon-aes` 0.18.2, and Node's built-in SQLite 3.53.4. The Rust side ran rustc and Cargo 1.93.1 with `altopelago-aes-telex` 0.4.1, Hyper 1.13.1, Tokio 1.54.1, and rusqlite 0.43.0 with bundled SQLite 3.54.1. [TypeScript dependencies](../implementations/typescript/package-lock.json) · [Rust dependencies](../implementations/rust/Cargo.lock)

## Reproduce the rerun

Use Node.js 24.22.2 and Rust 1.93.1. Run this block from a clone containing the gate revision. It builds and tests a clean archive using that archive's Rust executable. This run used prepopulated npm and Cargo caches. Set `npm_cache` if your populated npm cache is outside npm's configured location. For a fresh cache, omit `--offline` from the install and Cargo commands to retrieve the locked dependencies.

```sh
(
    set -eu
    revision=8bd33bca71b80145c6e02e568a2ae3c3fad75cd6
    archive_dir=$(mktemp -d)
    git archive --output="$archive_dir/gate.tar" "$revision"
    tar -xf "$archive_dir/gate.tar" -C "$archive_dir"
    cd "$archive_dir"

    rustc_info=$(rustc -vV)
    rust_host=$(printf '%s\n' "$rustc_info" | sed -n 's/^host: //p')
    test -n "$rust_host"
    case "$rust_host" in
        *-windows-*) peer_name=http_interop.exe ;;
        *) peer_name=http_interop ;;
    esac
    export CARGO_TARGET_DIR="$PWD/implementations/rust/target"

    npm_cache=${npm_cache:-$(npm config get cache)}
    npm --prefix implementations/typescript ci --offline --ignore-scripts --no-audit --no-fund --cache "$npm_cache"
    npm --prefix implementations/typescript test
    cargo fmt --manifest-path implementations/rust/Cargo.toml --check
    cargo test --locked --offline --target "$rust_host" --manifest-path implementations/rust/Cargo.toml
    cargo clippy --locked --offline --target "$rust_host" --manifest-path implementations/rust/Cargo.toml --all-targets -- -D warnings
    cargo build --locked --offline --target "$rust_host" --manifest-path implementations/rust/Cargo.toml --example http_interop
    POEM_RUST_PEER="$CARGO_TARGET_DIR/$rust_host/debug/examples/$peer_name" node --test tests/http-interop.test.mjs
)
```

## Observed results

| Suite or pairing | Passed | Failed | Skipped |
| --- | ---: | ---: | ---: |
| TypeScript native suite | 101 | 0 | 0 |
| Rust native suite | 24 | 0 | 0 |
| TypeScript client → Rust server | 7 | 0 | 0 |
| Rust client → TypeScript server | 7 | 0 | 0 |
| TypeScript client → TypeScript server | 7 | 0 | 0 |
| Rust client → Rust server | 7 | 0 | 0 |

The 28 matrix cases are in addition to the native suites. Rust formatting, Clippy, and the locked example build also passed. The positive matrix cases connect the native client directly to the native server. Relayed cases inspect wire bytes or inject specific faults. The native suites each exercise the ten HTTP cases in the shared manifest. [Matrix](../tests/http-interop.test.mjs) · [TypeScript fixture tests](../implementations/typescript/src/vectors.test.ts) · [Rust fixture tests](../implementations/rust/tests/shared_telex.rs)

| Behavior | Observation |
| --- | --- |
| Telex and read correlation | Telex v1 with `aes.complete.v1` and `aeon.document.v1` preserved the projected header and body. Read request and terminal bytes matched the shared fixtures after substituting the live UUID. The read reported `café` and dispatched one lookup on its exchange. Wrong role, wrong policy, replay and duplicate or conflicting terminals left the client outcome unknown. |
| Rejection and disclosure | Malformed representation and the wrong policy were rejected ahead of lookup. Extra correlatable metadata produced an empty HTTP 400 by default or a fixed, correlated POEM protocol error under HTTP 200 with opt-in. Echoing that terminal to the listener yielded HTTP 400 with zero lookup effects. |
| One-way handoff | The paused capacity-one queue admitted `café` and produced a bodyless HTTP 204. After the relay captured the 204, an independent request observed an empty HTTP 503 before the relay disconnected the initiator. The initiator reported unknown after one request. Resuming the queue delivered one `café` before the FIFO marker. |
| Mutation and response loss | A truncated increment left the revision at zero. A complete increment returned a correlated `committed` terminal with revision 1. During response loss, a separate SQLite connection saw revision 1 before the relay dropped the reply. The initiator reported unknown after one request. A read through a newly opened listener and a separate SQLite read both returned revision 1. |
| Native deadlines and limits | Native suites exercised completion before, at, and after the monotonic cutoff, incomplete framing, resource rejection, and suppression of follow-up traffic after a protocol error. Rust's codec suite verified the twelve fixture digests, reproduced six accepted encodings byte for byte, and checked six rejection outcomes. |

## Scope and limits

- The proof used one HTTP/1.1 exchange per connection on trusted IPv4 loopback. Each single-response terminal had to match the originating exchange and its fresh UUID. Tests used local callbacks, an in-memory FIFO and file-backed SQLite. The durability observation covers SQLite commit visibility and reopening. Power-loss testing, remote deployment, TLS, and peer authentication are outside this gate.
- Both listeners configure a 4 KiB request header bound and a 16-connection bound. Rust also retains a slot for admitted blocking work after disconnect. The TypeScript client defaults to three seconds. The Rust client requires a timeout argument and the gate supplies three seconds. Both listeners start a three-second admission window in the request handler, with separate HTTP head or socket timing from each runtime. At or after the monotonic cutoff the client reports an unknown timeout outcome and the listener declines late admission.
- The adapters cap Telex at 16 KiB on the wire, 8 KiB of decoded payload, 4 KiB per line, 64 events and a path depth of 16. The one-way queue counts waiting and active work toward capacity and accepts configured capacities from 1 through 64. HTTP 204 confirms admission to this in-memory queue. Application execution and durability are separate outcomes. [TypeScript HTTP adapter](../implementations/typescript/src/http.ts) · [Rust HTTP adapter](../implementations/rust/src/http/mod.rs)
- POEM policy, role, and correlation remain independently validated header metadata. The existing TypeScript integrity control shows that metadata can change while a body-only digest stays equal. Authentication and integrity protection for the full exchange remain a binding design requirement. [TypeScript gate and integrity control](typescript-http-gate.md#gate-results)
- The proposal's remaining work includes the persistent binding, header and projection qualification with the owning contracts, and full state-machine and registry publication. This gate is experimental evidence for the pinned bindings and providers.

## Recommended next transport

Try **WebSocket with an HTTP/1.1 upgrade on IPv4 loopback**, starting with TypeScript and then an independent Rust adapter. WebSocket gives the next proof message boundaries and lets either peer initiate an interaction while other interactions remain pending on the same connection. HTTP/2 can multiplex the present HTTP mapping through request/response streams. Raw TCP would require defining message framing over the byte stream. [WebSocket opening handshake and framing](https://www.rfc-editor.org/rfc/rfc6455.html#section-1.3) · [HTTP/2 streams](https://www.rfc-editor.org/rfc/rfc9113.html#section-5) · [TCP overview](https://www.rfc-editor.org/rfc/rfc9293.html#section-2)

1. Start with one complete canonical Telex document per WebSocket **binary message**, including fragments that reassemble within the limit. Keep the 16 KiB message limit, apply it during assembly, and reuse the Telex and POEM checks before admission. Reserve WebSocket control frames for transport operations. Define bounded buffering and send backpressure for a slow peer. [WebSocket fragmentation and implementation limits](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.4) · [Implementation-specific limits](https://www.rfc-editor.org/rfc/rfc6455.html#section-10.4)
2. Run overlapping reads on one session, with out-of-order application completion and identical interaction IDs initiated in opposite directions. Key pending work by the established connection scope, initiator direction and ID. Test a wrong-connection terminal, a late or replayed terminal, and reconnect while requests are pending. Bound the pending state and settle each outstanding exchange as unknown on connection loss, with one attempt.
3. Extend the slice to the same counter and bounded one-way queue. Preserve queue admission as the handoff boundary and define a binding-level acknowledgement and correlation token for concurrent one-way sends. Treat WebSocket send completion and Ping/Pong as transport signals. Repeat the lost-acknowledgement and post-commit loss cases without HTTP status codes. [WebSocket Ping and Pong](https://www.rfc-editor.org/rfc/rfc6455.html#section-5.5.2)
4. Run both mixed-language directions and the two same-language controls. Reuse the canonical fixture bytes and record new binding expectations for correlation, truncation, close, and pressure limits.

The recommendation is for a follow-up experiment. ADTP remains on hold.
