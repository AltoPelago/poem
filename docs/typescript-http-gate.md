# TypeScript HTTP gate

> Historical revision labels record the original evidence. POEM source links use the
> corresponding commits in the current repository. [History and CTS receipts](public-cts.md)

**Passed on 9 December 2026.** The TypeScript implementation completed the POEM HTTP/1.1 proof over trusted IPv4 loopback. The baseline is the [merge of PR #6](https://github.com/AltoPelago/poem/commit/ad57673a7bcec193910d3031cf177bb392804062), `1bd711a98b0a896176041af2543238c64a9b3693`.

## Reproduce the baseline

Run these commands in a clean checkout of the baseline. The recorded run used `git archive` and a prepopulated npm cache with `npm ci --offline --ignore-scripts --no-audit --no-fund`.

```sh
npm --prefix implementations/typescript ci --ignore-scripts
npm --prefix implementations/typescript test
```

The runtime was Node.js 24.22.2 on macOS arm64, with built-in SQLite 3.53.4 and npm 11.19.1. The [lockfile](../implementations/typescript/package-lock.json) pins TypeScript 7.0.2 and `@altopelago/aeon-aes` 0.18.2. Its SHA-256 is `3edf680d44074553e72c4ab232d09a375e375dfc5806a9a2ade45fe1abb6e98e`.

The run passed **78 tests** with zero failures and skips. The separate Node.js 20.0.0 check passed all 58 read tests. It passed 11 of 12 one-way tests. The native HTTP parser accepted the fixture used by `an HTTP parser error after the acknowledgement headers prevents handoff`, so that version reported `handed-off` where the test expected `unknown`. The mutation proof uses Node.js 24 or later.

A separate loopback probe on the same baseline dropped the HTTP 204 after admitting `café`. It observed one sender request with an unknown transport result. A subsequent capacity check returned 503, and releasing the worker delivered `café` once. [One-way handoff source](https://github.com/AltoPelago/poem/commit/450575cbb6a13ddba59aad0bda7b002844df3081)

## Gate results

| Check | Observed result |
| --- | --- |
| Single-response read | Real HTTP returned the exact canonical terminal for `welcome`, preserved its interaction ID, and dispatched one lookup. Invalid request metadata never dispatched and wrong-correlation replies could not settle a read. |
| Protocol-error disclosure | A correlatable extra metadata record produced an empty HTTP 400 by default or the exact fixed POEM protocol-error terminal with disclosure enabled. Both paths left the lookup undispatched. Received protocol errors triggered no follow-up exchange. |
| One-way handoff | The paused listener admitted `café`, returned a bodyless HTTP 204, and ran the job after resume. Saturation rejected a new job. Dropped acknowledgement left the sender with an unknown outcome and one request. |
| Mutation and response loss | A real SQLite commit returned exact revision `1`. A second connection observed the commit before response loss. The initiator reported unknown and sent one request. Reopening the store still showed revision `1`. An incomplete upload left the counter at zero. |
| Lifecycle | Complete terminals and initial requests crossed controlled cuts before, at, and after the deadline. Abort won against a held terminal. A duplicate or conflicting terminal in one body failed representation, and replay against a fresh interaction failed correlation. |
| Input, integrity scope and limits | Strict UTF-8, required projection and metadata, framed completion, bounded wire/decoded input, connection and queue pressure, exact admission timeout and bounded diagnostics were exercised. The body-only digest comparison demonstrated that separate POEM metadata can change while that digest stays equal. |

[Mutation source](https://github.com/AltoPelago/poem/commit/f2cc8449160e01bf18cd98daa51e1b289b1aefe2) · [Lifecycle source](https://github.com/AltoPelago/poem/commit/e33574ea146c5c37b2c575fd0bd04b68408b393d) · [Input and limits source](https://github.com/AltoPelago/poem/commit/d0473eab3562b4e10a1a861ed2fba16180fc0fdb)

## Rust handoff

The [manifest](../vectors/http/manifest.json) preserves the eight original wire fixtures and adds four negative fixtures drawn from the TypeScript input tests. It pins the byte lengths and SHA-256 digests, supplies logical decode values or rejection reasons, and records ten HTTP exchanges and their effects. The [vector instructions](../vectors/http/README.md) define the representation and the additional staged transport scenarios. The regular TypeScript test command also runs these manifest cases.

The gate covers the current experimental HTTP binding and the pinned AES provider. Rust provider qualification, Rust HTTP execution, mixed-language exchange, and a persistent binding are subsequent gates.
