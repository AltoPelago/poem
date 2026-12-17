# Shared POEM HTTP vectors

Use [manifest.json](manifest.json) with the [experimental binding](../../docs/reference-implementation.md#experimental-wire-contract). Version `1` describes the byte fixtures and the expected results for an independent HTTP implementation.

## Byte and codec checks

- `binding` declares the HTTP method, path, version and content type, plus the required Telex version, profile and projection. Send the fixture unchanged with the declared request content type and no content encoding.
- `files` maps a file name relative to this directory to its byte length, lowercase SHA-256 and `decoder` result. Read every file as bytes. Keep LF and the final LF in Telex files and preserve the invalid bytes in `.bin` files. The digest pins the fixture bytes for comparison.
- `decoder.message` contains the normalized POEM policy, role, optional `interactionId`, and either the application body records or `errorId`. Body records preserve the expected path, kind and string value. Telex numeric values use their decimal spelling in JSON.
- `decoder.rejection.reason` names the POEM rejection category. A rejection includes an `interactionId` only when the valid initiation prefix permits a correlated protocol-error reply. Compare decoded values or rejection data as well as the fixture bytes.

## HTTP checks

Each `cases` entry selects a listener and its `discloseProtocolErrors` setting. Use a fresh listener per case. The read lookup maps `welcome` to `café`. The mutation listener starts with a fresh file-backed counter at revision zero. Start the one-way listener paused with capacity one.

Send `request` as the raw HTTP body. Compare `response.status`, `response.contentType` and the exact bytes named by `response.body`. The response omits `Content-Encoding`, so HTTP libraries that transparently decompress bodies can compare the Telex bytes directly. A `null` content type means the header is absent. A `null` body means an empty HTTP payload. A `204` also omits `Content-Length` and `Transfer-Encoding`.

Compare `effects.lookups` with the keys sent to the protected lookup. For a one-way `204`, verify the worker stayed idle before the acknowledgement, then release it. After the first delivery, enqueue a distinct marker and let it run. Compare `effects.jobs` with the messages delivered before the marker, in order. For a rejected one-way request, the marker must fit while the queue is still paused. Resume the worker and verify only the marker runs. For a mutation listener, close the listener and writer, reopen the store, and compare the persisted decimal revision with `effects.revision`. A `null` revision applies to listeners without a counter.

## Staged transport scenarios

Use live HTTP for cases that depend on delivery order or loss. The TypeScript [read and lifecycle](../../implementations/typescript/src/http.test.ts), [one-way](../../implementations/typescript/src/one-way.test.ts), and [mutation](../../implementations/typescript/src/mutation.test.ts) suites provide the controls. The [gate record](../../docs/typescript-http-gate.md#reproduce-the-baseline) also records the one-way probe that drops a real acknowledgement. The case IDs below identify the starting byte fixtures and effects in the manifest.

| Scenario | Sequence and expected observations |
| --- | --- |
| Correlation and duplicate terminals | Start with `single-read`. Preserve the originating interaction ID for the positive control. For replay, answer a fresh exchange with the earlier response bytes. The new call reports unknown with a correlation rejection. For duplicate or conflicting terminals, concatenate two complete Telex documents inside one response body. The client reports unknown with a representation rejection. |
| Deadline and incomplete framing | Hold the last byte of `single-read` at the receiver or initiator. Advance a controlled monotonic clock to just before, exactly at, and just after the configured deadline. Before the cutoff, the complete input can dispatch or settle. At and after it, the receiver performs zero lookups and sends empty HTTP 408 if the connection is usable, or the initiator reports unknown timeout. For a truncated mutation, send the `committed-increment` request bytes with one more byte declared, then disconnect. The counter remains zero. |
| Handoff with lost acknowledgement | Start with `one-way-handoff`. Pause the worker and drop the acknowledgement after queue admission. The sender reports unknown and issues one request. Resuming the worker delivers `café` once. A full queue responds with empty HTTP 503. |
| Response lost after commit | Start with `committed-increment`. Confirm revision `1` from a separate store connection before dropping the HTTP terminal. The sender reports unknown with one request. Reopen the store and verify revision `1`. |
| Protocol-error loop suppression | Start with `extra-metadata-disclosed`. Echo its emitted protocol-error terminal to the listener and require an empty HTTP 400 and zero lookup effects. Deliver a correlated error to an initiating client and check it settles with that error and sends no follow-up. |

The ready-to-use vectors exercise the experimental trusted-loopback binding. The [TypeScript gate record](../../docs/typescript-http-gate.md) provides the implementation and runtime pins.
