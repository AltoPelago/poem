# Binding 2 candidate

The TypeScript [Binding](../typescript/src/binding.ts) and Rust [Binding](src/lib.rs)
APIs handle a complete message on a configured HTTP or WebSocket route. Both
reuse binding 1's ordered envelope and limits. Select one version using the
route configuration and the peer's actual selection before processing bytes.

| Version | HTTP media type | WebSocket subprotocol | Payload |
| --- | --- | --- | --- |
| 1 | `application/vnd.aeon.poem-experiment+telex` | `poem.telex.v1` | Telex 1 |
| 2 | `application/vnd.aeon.poem-experiment.v2+telex` | `poem.telex.v2` | Telex 2 with indexed node heads |

The caller enforces transport framing, one content type without parameters or
content coding, and the WebSocket offer and selection rules. A version mismatch
ends the exchange. The APIs never retry another codec. The existing network
clients, servers, handoff queues and playground continue using binding 1.
No deployment or migration of stored data is enabled here.

## Validate and deliver

For binding 2, pass the candidate AES module to TypeScript explicitly. Build
the Rust candidate against the matching local AES crate. Both validate the
complete bounded carrier, explicit profile and document projection, then
check canonical bytes and the ordered envelope. The protocol remains
`poem.v1`. All envelope scalars must be ordinary strings. HTTP one-way
initiation allows an absent interaction, while WebSocket requires a UUIDv4.

- `decode` returns the checked envelope for a single-response or one-way
  exchange. The caller still checks policy, direction and correlation before
  settlement. `encode` accepts a typed message.
- `receive` restricts delivery to a one-way initiation with exactly one body
  record. The reference FIFO accepts `StringLiteral` at `$.message`. The
  article application accepts established `ProseLiteral` at `$.article` and
  preserves its descriptor, including absence. Delivery eligibility is
  separate from queue admission.
- `encodeDocument` in TypeScript and `encode_document` in Rust accept ordered
  AES document records for binding 2. Supply the application to check the
  one-way body before returning bytes. No AEON reconstruction is required.

These AEON inputs produce identical records and HTTP bytes.

~~~aeon
:poem = { protocol = "poem.v1", policy = "poem.oneway.v1", role = "initiation" }
article = >`  Hello`
~~~

~~~aeon
:aeon = { poem = { protocol = "poem.v1", policy = "poem.oneway.v1", role = "initiation" } }
article = >`Hello`
~~~

## Reproduce the candidate checks

Run from the POEM repository root with `AEON_ROOT` and `AES_ROOT` pointing to
the candidate source checkouts. Build the AEON TypeScript workspace first.
Set `CTS_ROOT` to the CTS repository and `AEONITE_SPECS_ROOT` to the matching
specification checkout. Use the C3 `poem-header-prose-cts-v1-snapshot-0.1`
lane. The original binding 1 lockfiles stay unchanged. Candidate version
numbers alone cannot distinguish these providers from registry releases.

~~~sh
npm --prefix implementations/typescript ci
npm --prefix implementations/typescript run build
node --test implementations/binding2/binding.test.mjs
python3 -B implementations/binding2/build.py test
python3 -B implementations/binding2/build.py clippy
python3 -B implementations/binding2/build.py adapter
python3 -B "$CTS_ROOT/runners/run_downstream.py" --lane poem --specs-root "$AEONITE_SPECS_ROOT" --sut node implementations/binding2/poem-cts.mjs
python3 -B "$CTS_ROOT/runners/run_downstream.py" --lane poem --specs-root "$AEONITE_SPECS_ROOT" --sut implementations/binding2/target/debug/examples/poem_cts
python3 -B implementations/binding2/smoke.py
~~~

The smoke test packs five AEON TypeScript packages, installs them into a
temporary directory with the existing POEM dependency lock, and runs the
generated JavaScript against installed package exports. When `CTS_ROOT` is
set, it repeats the POEM lane there. The Rust adapter is a generated executable
linked to the selected local crates. Its AEON input bridge covers the scalar
applications here and rejects tagged nodes. The message APIs operate directly
on indexed AES and canonical Telex.
