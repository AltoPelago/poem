# POEM v1 specification draft

The import candidate is a single AEON specification source with an AND v2 body. Its document ID is `poem-wire-v1`, its lifecycle is `draft`, and its publication flag is `false`. It retains the POEM source's MIT license and copyright notice. The specification owner decides whether to adopt the draft and when to publish it. [AEON source](../specification/poem/v1/poem-wire-v1.aeon) · [MIT license](../LICENSE) · [Specification authority](https://github.com/aeonite-org/aeonite-specs/blob/a2ccd9f60e70ab653f078f9e25c2295d65f7b308/AUTHORITY.md)

## Source revisions

| Revision | Role in this draft |
| --- | --- |
| [POEM `fee7d72bf32d4fa9fe129099706099ecff776851`](https://github.com/AltoPelago/poem/tree/fee7d72bf32d4fa9fe129099706099ecff776851/docs) | Frozen envelope, policy state machines and transport bindings. |
| [POEM `623587ab19daa4c7188f56ae1d53ee79098c3938`](https://github.com/AltoPelago/poem/blob/623587ab19daa4c7188f56ae1d53ee79098c3938/docs/conformance-v1.md) | Qualified TypeScript and Rust reference peers, vectors and live scenarios. |
| [POEM `1801375c8479b9a10872b94f70a52d483213c791`](https://github.com/AltoPelago/poem/blob/1801375c8479b9a10872b94f70a52d483213c791/docs/cts-candidate-v1.md) | Merged private CTS intake candidate and outstanding owner decisions. |
| [aeonite-specs `a2ccd9f60e70ab653f078f9e25c2295d65f7b308`](https://github.com/aeonite-org/aeonite-specs/tree/a2ccd9f60e70ab653f078f9e25c2295d65f7b308) | Import rehearsal baseline containing the assigned `aeon:poem` name, header address space, AES and Telex. |
| [aeonite-website `18138c7398caa2530e80ec23b2bf6231ddaa8717`](https://github.com/aeonite-org/aeonite-website/tree/18138c7398caa2530e80ec23b2bf6231ddaa8717) | Publisher used for the import rehearsal. |

The qualified POEM revision passed 120 TypeScript tests, 42 Rust tests, 28 HTTP interoperability cases, and 44 WebSocket suite checks. The WebSocket total covers 14 read and upgrade cases, 16 mutation cases, 12 one-way cases, and two harness checks. The package verifies two manifests and all 22 fixture entries. These results cover the trusted IPv4 loopback proof and the cases and limits in the qualification record. [Reference run](cts-candidate-v1.md#reference-qualification-at-capture) · [Requirement coverage and gaps](conformance-v1.md#requirement-coverage)

## Rehearse the import

Use a disposable Git checkout of the pinned `aeonite-specs` revision. Copy the AEON source to `sources/poem/v1/poem-wire-v1.aeon` with LF line endings. Preserve the POEM copyright notice when importing. At that baseline, update the expected specification source count in `scripts/check-aeon-sources.mjs` from 112 to 113 in the condition and diagnostic. Stage the draft in the disposable checkout so the tracked-file check includes it, then run the specification repository's checks.

```sh
git add sources/poem/v1/poem-wire-v1.aeon
bash scripts/pre-commit-check.sh
```

From the pinned website publisher checkout with its locked dependencies installed, set `candidate_specs` to the disposable specification checkout. The release CLI pins its input to `specs.lock.json`. For the import rehearsal, call the same builder with the candidate input and a temporary output directory.

```sh
publication_output=$(mktemp -d)
node --input-type=module - "$candidate_specs" "$publication_output" <<'JS'
import assert from 'node:assert/strict';
import { buildPublication } from './src/build.mjs';

const [specsRoot, outputDir] = process.argv.slice(2);
const result = await buildPublication({ specsRoot, outputDir });
const verification = await buildPublication({ specsRoot, outputDir, check: true });
assert.equal(result.documents, 113);
assert.equal(result.published, 92);
assert.equal(verification.checked, true);
JS
```

The draft should appear in the validated source inventory and stay out of the published document set. The reference rehearsal expects 113 source documents and 92 published documents. The `related` metadata records the unpublished header contracts. The body links to the published AES and Telex documents. [Source checks](https://github.com/aeonite-org/aeonite-specs/blob/a2ccd9f60e70ab653f078f9e25c2295d65f7b308/scripts/pre-commit-check.sh) · [Publication metadata](https://github.com/aeonite-org/aeonite-specs/tree/a2ccd9f60e70ab653f078f9e25c2295d65f7b308/publication)

## Owner handoff

The owner-approved full wire document supplies the exact specification revision for official CTS intake. The merged header assignment supplies the header name and address mapping. The CTS owners still need to approve the fixture and license import and choose how to run the live carrier and service-effect checks. ADTP remains on hold. [CTS owner decisions](cts-candidate-v1.md#decisions-for-the-owners)
