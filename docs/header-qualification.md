# TS-02 · POEM header qualification

> Historical evidence only. For current addresses and provider versions see the [wire contract](wire-v1.md) and [implementation guide](reference-implementation.md).

**Qualification recorded on 10 December 2026.** The pinned TypeScript source pipeline and both Telex codecs qualified the candidate `aeon:poem` header mapping. The owner confirmation and resulting versioned contract are recorded in the [POEM v1 wire contract](wire-v1.md). ADTP stays on hold.

## Contract ownership

This qualification starts from POEM merge `d1021512725b3828faca55f887fe08d3bc4fbbf5`. It applies POEM-0004 §4.1 and Stage 1, whose proposal text at review had SHA-256 `12111a5fef29b338145effe73c95ed09e722320c38e2bbf0d71bf16b7776141a`. The owning AEON and AES sources below are pinned to `aeonite-org/aeonite-specs` revision `3da569c14843d8c4fc21f06e32fcdfb98d25cdd5`. [Specification authority](https://github.com/aeonite-org/aeonite-specs/blob/3da569c14843d8c4fc21f06e32fcdfb98d25cdd5/AUTHORITY.md)

| Owner | Rule used in this qualification | Pinned source |
| --- | --- | --- |
| AEON Core | Initial shorthand and structured header placement are Core syntax. A structured header after a body binding is invalid. Meaning is assigned by an explicitly selected consumer contract. | [Core §10, normative draft](https://github.com/aeonite-org/aeonite-specs/blob/3da569c14843d8c4fc21f06e32fcdfb98d25cdd5/sources/aeon/v1/AEON-spec-v1.aeon) · [Compliance §§2–3, normative draft](https://github.com/aeonite-org/aeonite-specs/blob/3da569c14843d8c4fc21f06e32fcdfb98d25cdd5/sources/aeon/v1/AEON-v1-compliance.aeon) |
| Portable AES | Default projection is body-only. The explicit `aeon.document.v1` projection carries a separate header plane rooted at quoted `aeon:` members, normalizes both source forms, and preserves declaration order and descendant preorder. The header plane has independent completeness and unique addresses. | [AES Events §§9–10, published](https://github.com/aeonite-org/aeonite-specs/blob/3da569c14843d8c4fc21f06e32fcdfb98d25cdd5/sources/aes/v1/aes-events-v1.aeon) |
| Telex | The v1 codec carries explicit profile and projection declarations and uses `header=` and `path=` for the two planes. Header records precede body records. Syntactically readable input still requires semantic validation. | [Telex §§4.2–4.3, published](https://github.com/aeonite-org/aeonite-specs/blob/3da569c14843d8c4fc21f06e32fcdfb98d25cdd5/sources/aes/v1/telex-aes-v1.aeon) |
| POEM | The experiment selects explicit `aes.complete.v1` and `aeon.document.v1`, then requires the exact ordered `aeon:poem` object and plain string child records. Policy, role, identifier, known fields and disclosure rules belong to POEM. | [POEM v1 wire contract](wire-v1.md) |

The cited Core drafts and published AES and Telex rules support carrying the candidate address `$.["aeon:poem"]`. The pinned owning sources and contract registry contain no formal assignment for `aeon:poem`. Generic recognition leaves the name and POEM semantics experimental. POEM binds the metadata only after the representation checks and its own admission rules. [Pinned contract registry](https://github.com/aeonite-org/aeonite-specs/blob/3da569c14843d8c4fc21f06e32fcdfb98d25cdd5/resources/contracts/v1/registry.json)

Body-only hashes exclude header records. The published AES Events contract identifies the broader coverage of document signatures. The integrity draft specifies `aes.scope.document.v1`. This loopback experiment uses header values as untrusted claims and exercises no authenticated binding. [AES Integrity §3, normative draft](https://github.com/aeonite-org/aeonite-specs/blob/3da569c14843d8c4fc21f06e32fcdfb98d25cdd5/sources/aes/v1/aes-integrity-v1.aeon)

## Provider baseline

| Provider | Pinned input | Exercised boundary |
| --- | --- | --- |
| TypeScript | Node.js `24.22.2`, npm `11.19.1`, TypeScript `7.0.2`, `@altopelago/aeon-aes` `0.18.2`. The source test declares `@altopelago/aeon-lexer` and `@altopelago/aeon-parser` at `0.18.2` as exact dev dependencies. | Lexing, parsing, path resolution, event emission, portable projection, Telex encoding and validation, and POEM admission. |
| Rust | rustc and Cargo `1.93.1` for `aarch64-apple-darwin`, registry `altopelago-aes-telex` `0.4.1` with Cargo checksum `91ca8c4b4c0c3a1726e965952ec6ac51c369847158f7bded5435ee915a8ae99f`. | Already projected AES records in Telex, followed by POEM admission. Rust AEON source parsing is outside this baseline. |

The verification host was macOS 26.3.1 (a), build 25D771280a, arm64. The [TypeScript lockfile](../implementations/typescript/package-lock.json) identifies the exact npm artifacts and their SRI values. Its SHA-256 is `dd7f34e929a844807d67b1e7a3764d95ee397d6f6cc40d3921fb00b8f63d63fe`. The [Rust lockfile](../implementations/rust/Cargo.lock) pins the registry graph and has SHA-256 `e56142e51711081df8e2d1cb7e7f4f8ffb4759b9b069fa804e3892cbf161fbfc`.

## Qualification checks

- The TypeScript lexer, parser and path resolver project initial `aeon:poem = { … }` and `aeon:header = { poem = { … } }` to exactly the existing read fixture bytes. Rust validates and independently encodes those bytes and reads the same interaction ID and body value. [Shared read initiation](../vectors/http/read-request.telex)
- Default body-only projection omits the header. A quoted application key with the decoded text `aeon:poem` is a body key. In the document projection it can coexist with a header at the same textual address because the two planes are disjoint. A body lookalike alone fails POEM admission.
- On the pinned TypeScript source path, late structured header syntax yields a parser error. Combining the two spellings for the same header field yields a duplicate canonical path during resolution, with no emitted events. The probes consume normalized events with their source-plane information.
- Generic AES validation accepts the extra-metadata fixture and POEM rejects that initiation. Both providers reject a header-bearing stream without the explicit document projection. Rust also checks a repeated header address and a header after the body. [Extra metadata](../vectors/http/read-extra-metadata.telex) · [Missing projection](../vectors/http/read-missing-projection.telex)

Run from the repository root with the pinned toolchains and populated package caches.

```sh
npm --prefix implementations/typescript ci --offline --ignore-scripts --no-audit --no-fund
npm --prefix implementations/typescript run build
node --test implementations/typescript/dist/header-qualification.test.js
cargo test --locked --offline --manifest-path implementations/rust/Cargo.toml --test header_qualification
```

The four TypeScript and two Rust qualification tests are also included in the full native suites. This record qualifies the experimental Telex path. Film, alternate source providers, published name assignment, immutable CTS adoption, and the remaining policy state machines are outside this qualification.

## Next Core compatibility check

The canonical specifications draft assigns `aeon:poem` to POEM. The next Core candidate places the normalized member at `$.<"aeon">.poem`, with descendants such as `$.<"aeon">.poem.protocol`. AES document projection translates that address to `header=$.["aeon:poem"].protocol`. The projected header and body remain distinct even when their address text matches. [Name assignment](https://github.com/aeonite-org/aeonite-specs/pull/89) · [Core header candidate](https://github.com/aeonite-org/aeonite-specs/pull/92) · [Next Core CTS](https://github.com/aeonite-org/aeonite-cts/pull/103)

The TypeScript and Rust Core projection APIs at [AEON revision `07aee1f`](https://github.com/AltoPelago/aeon/commit/07aee1f2711b8f905d0b60d7b01e4215ba5346e4) produced the existing read initiation fixture byte for byte for both shorthand and structured AEON headers with explicit `aes.complete.v1` and `aeon.document.v1`. The TypeScript probe also checked that a colliding body key stays in the body, that a body lookalike alone fails POEM admission, and that clones and pointers using alternate body paths cannot reach POEM metadata. [Shared read initiation](../vectors/http/read-request.telex)

The compatibility check used the AEON implementation PR and the existing POEM fixture. The wire freeze uses the dependency pins above. The assignment follow-up records the native Core address and its existing portable AES spelling. [Core implementation PR](https://github.com/AltoPelago/aeon/pull/277) · [Merged assignment follow-up](https://github.com/aeonite-org/aeonite-specs/pull/94)
