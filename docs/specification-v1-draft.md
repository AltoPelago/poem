# POEM v1 specification draft

> Historical revision labels record the original evidence. POEM source links use the
> corresponding commits in the current repository. [History and CTS receipts](public-cts.md)

This page records the original import rehearsal. The local draft now includes the [breaking header change](wire-v1.md) and differs from that historical input. The [canonical draft](https://github.com/aeonite-org/aeonite-specs/blob/7949e346e83a3ba7d378664ef2444c69ef12b3ae/sources/poem/v1/poem-wire-v1.aeon) and [stable CTS](public-cts.md) have since been adopted.

The import candidate is a single AEON specification source with an AND v2 body. Its document ID is `poem-wire-v1`, its lifecycle is `draft`, and its publication flag is `false`. The source includes POEM's full MIT license and copyright notice. The specification owner decides whether to adopt the draft and when to publish it. [AEON source](../specification/poem/v1/poem-wire-v1.aeon) · [MIT license](../LICENSE) · [Specification authority](https://github.com/aeonite-org/aeonite-specs/blob/a2ccd9f60e70ab653f078f9e25c2295d65f7b308/AUTHORITY.md)

## Source revisions

| Revision | Role in this draft |
| --- | --- |
| [POEM `fee7d72bf32d4fa9fe129099706099ecff776851`](https://github.com/AltoPelago/poem/tree/bf4287648506c850ffb233c78823911659630bbb/docs) | Frozen envelope, policy state machines and transport bindings. |
| [POEM `623587ab19daa4c7188f56ae1d53ee79098c3938`](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/docs/conformance-v1.md) | Qualified TypeScript and Rust reference peers, vectors and live scenarios. |
| [POEM `1801375c8479b9a10872b94f70a52d483213c791`](https://github.com/AltoPelago/poem/blob/942ee3e48ca281dd3c80639285c02149c79a6a30/docs/cts-candidate-v1.md) | Merged private CTS intake candidate and outstanding owner decisions. |
| [aeonite-specs `a2ccd9f60e70ab653f078f9e25c2295d65f7b308`](https://github.com/aeonite-org/aeonite-specs/tree/a2ccd9f60e70ab653f078f9e25c2295d65f7b308) | Import rehearsal baseline containing the assigned `aeon:poem` name, header address space, AES and Telex. |
| Website publisher `0bf4572d8088a28208a0d5d4bf4cf821fc3e472a` | Publisher used for the import rehearsal. |
| [and-core `1df3b3c94fefaf11704df3d93ec1cfb01ec85042`](https://github.com/AltoPelago/and-core/tree/1df3b3c94fefaf11704df3d93ec1cfb01ec85042) | AND parser and renderer used by the publisher. |
| [AEON SDK `0.18.1`](https://www.npmjs.com/package/@altopelago/aeon-sdk/v/0.18.1) and [AEOS `0.18.1`](https://www.npmjs.com/package/@altopelago/aeos-core/v/0.18.1) | Published, version-pinned AEON modules used by the publisher. |

The qualified POEM revision passed 120 TypeScript tests, 42 Rust tests, 28 HTTP interoperability cases, and 44 WebSocket suite checks. The WebSocket total covers 14 read and upgrade cases, 16 mutation cases, 12 one-way cases, and two harness checks. The package verifies two manifests and all 22 fixture entries. These results cover the trusted IPv4 loopback proof and the cases and limits in the qualification record. [Reference run](cts-candidate-v1.md#reference-qualification-at-capture) · [Requirement coverage and gaps](conformance-v1.md#requirement-coverage)

## Rehearse the import

Use a disposable Git checkout of the pinned `aeonite-specs` revision. Copy the AEON source to `sources/poem/v1/poem-wire-v1.aeon` with LF line endings. Preserve the POEM copyright notice when importing. At that baseline, update the expected specification source count in `scripts/check-aeon-sources.mjs` from 112 to 113 in the condition and diagnostic. Stage the draft in the disposable checkout so the tracked-file check includes it, then run the specification repository's checks.

```sh
git add sources/poem/v1/poem-wire-v1.aeon &&
    bash scripts/pre-commit-check.sh
```

From the pinned website publisher checkout, set `candidate_specs` to the absolute path of the disposable specification checkout and `poem_and_core_checkout` to the absolute path of the pinned AND checkout. Install the publisher's locked dependencies and the pinned language packages with Node.js 24.22.2 and npm 11.19.1. The release CLI pins its input to `specs.lock.json`. The rehearsal calls the same builder with the staged input and explicitly selects its language modules.

```sh
(
    set -eu
    npm ci --ignore-scripts --no-audit --no-fund
    poem_language_deps=$(mktemp -d)
    npm install --prefix "${poem_language_deps:?}" --ignore-scripts --no-audit --no-fund \
        --save-exact @altopelago/aeon-sdk@0.18.1 @altopelago/aeos-core@0.18.1
    publication_output=$(mktemp -d)
    AEON_SDK_MODULE="$poem_language_deps/node_modules/@altopelago/aeon-sdk/dist/index.js" \
    AEOS_MODULE="$poem_language_deps/node_modules/@altopelago/aeos-core/dist/index.js" \
    AEON_AND_CORE_MODULE="${poem_and_core_checkout:?}/index.mjs" \
    node --input-type=module - "${candidate_specs:?}" "${publication_output:?}" <<'JS'
import assert from 'node:assert/strict';
import { buildPublication } from './src/build.mjs';

const [specsRoot, outputDir] = process.argv.slice(2);
const result = await buildPublication({ specsRoot, outputDir });
const verification = await buildPublication({ specsRoot, outputDir, check: true });
assert.equal(result.documents, 113);
assert.equal(result.published, 92);
assert.equal(verification.checked, true);
JS
)
```

The draft should appear in the validated source inventory and stay out of the published document set. The reference rehearsal expects 113 source documents and 92 published documents. The `related` metadata records the unpublished header contracts. The body links to the published AES and Telex documents. [Source checks](https://github.com/aeonite-org/aeonite-specs/blob/a2ccd9f60e70ab653f078f9e25c2295d65f7b308/scripts/pre-commit-check.sh) · [Publication metadata](https://github.com/aeonite-org/aeonite-specs/tree/a2ccd9f60e70ab653f078f9e25c2295d65f7b308/publication)

## Owner handoff at import

The owner-approved full wire document supplies the exact specification revision for official CTS intake. The merged header assignment supplies the header name and address mapping. The CTS owners still need to approve the fixture and license import and choose how to run the live carrier and service-effect checks. ADTP remains on hold. [CTS owner decisions](cts-candidate-v1.md#owner-decisions-at-intake)
