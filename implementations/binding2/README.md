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

Pass `@altopelago/aeon-aes` 0.22.0-rc.1 as the fourth argument to
`Binding.select` for TypeScript binding 2. Rust uses the packaged
`altopelago-aes-telex` 0.6.0-rc.1 crate. The two Rust builds compile the
[same envelope](../rust/src/envelope.rs) separately so each uses its own
pinned AES types. Import `Message` and `Rejection` from `poem_binding2`
for the candidate. Both implementations validate the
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

Run from the POEM root. Set `CTS_ROOT` and `AEONITE_SPECS_ROOT` to the
matching CTS and specification trees for `poem-cts-v1-snapshot-0.3`.
Before public packages are available, point `CARGO_HOME` at a staged registry
configuration with AES 0.6.0-rc.1, AEON Core 0.22.0-rc.1 and their locked
dependencies. Set
`AEON_NPM_ARCHIVES` to the directory of packed AEON 0.22.0-rc.1 tarballs
and `SANSA_NPM_ARCHIVE` to the SANSA 0.18.0-rc.1 tarball.

~~~sh
set -e
npm --prefix implementations/typescript ci
python3 -B implementations/binding2/smoke.py
python3 -B implementations/binding2/build.py test
python3 -B implementations/binding2/build.py clippy
python3 -B implementations/binding2/build.py adapter
target_dir=$(cd implementations/binding2 && cargo metadata --locked --no-deps --format-version 1 | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
python3 -B "$CTS_ROOT/runners/run_downstream.py" --lane poem --snapshot poem-cts-v1-snapshot-0.3 --specs-root "$AEONITE_SPECS_ROOT" --sut "$target_dir/debug/examples/poem_cts"
~~~

The smoke test builds the TypeScript runtime and keeps its binding 1 lock
separate from the five AEON packages and SANSA used by the adapter.
It sets `POEM_PROVIDER=installed` for the tests and, when `CTS_ROOT` is
set, the POEM lane. The Rust adapter's AEON input bridge covers the scalar
applications here and rejects tagged nodes. The message APIs operate directly
on indexed AES and canonical Telex.

The 44 cases exercise HTTP encode and receive, and WebSocket receive.
WebSocket send, network service deployment and persistent queue migration
remain outside these checks.
