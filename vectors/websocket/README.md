# Shared WebSocket wire vectors

[The manifest](manifest.json) pins lengths and SHA-256 digests for ten files, with paths relative to `vectors/`. The TypeScript and Rust matrix harness uses one byte verifier before running each WebSocket suite. The same bytes serve as outbound or inbound expectations for native peers through scripted endpoints. These fixtures record this experimental binding.

| Files | WebSocket carrier and expectation |
| --- | --- |
| `http/read-request.telex`, `http/read-response.telex`, `http/read-invalid-metadata-error.telex` | Binary Telex. Canonical initiation, correlated application terminal and correlated protocol-error terminal. |
| `http/increment-request.telex`, `http/increment-committed-response.telex` | Binary Telex. Canonical increment initiation and correlated commit with SQLite revision 1. |
| `http/one-way-request.telex` | Binary Telex. This valid HTTP one-way specimen has no interaction ID and must receive zero handoff acknowledgements or queue admissions over WebSocket. |
| `websocket/one-way-request.telex` | Binary Telex. Valid one-way initiation for UUID `574f9552-ccce-4611-a742-5adaed4acb9f` and value `café`. |
| `websocket/handoff-accepted.txt`, `websocket/handoff-full.txt` | Exact ASCII text messages for the fixture UUID and status `accepted` or `full`. Each has two single spaces and no final newline. A valid `full` payload in a binary message must have no effect on a pending send. |
| `websocket/handoff-full-trailing-lf.txt` | Invalid ASCII text acknowledgement for the fixture UUID. The single trailing LF makes the message invalid. |

The scripted cases substitute UUIDs or body values when exercising correlation and queue order. The native cases assert public results and observable effects, including loss after commit or after handoff admission. The original HTTP manifest and fixtures remain independently checked by the HTTP proof. [Read assertions](../../tests/websocket-interop.test.mjs) · [Mutation assertions](../../tests/websocket-mutation.test.mjs) · [Handoff assertions](../../tests/websocket-one-way.test.mjs)

Run the byte verifier from the repository root.

```sh
node tests/support/websocket-vectors.mjs
```
