# POEM v1 CTS intake candidate

> Historical revision labels record the original evidence. POEM source links use the
> corresponding commits in the current repository. [History and CTS receipts](public-cts.md)

This records the intake candidate for `poem-cts-v1-snapshot-0.1` and the original loopback qualification. The official snapshot has since been adopted. See the [current public qualification instructions](public-cts.md) for the stable gate. ADTP stays on hold. [CTS snapshot versioning](https://github.com/aeonite-org/aeonite-cts/blob/9be97779da31eea9d5c7263f25de9f1671d75e95/docs/cts-snapshot-versioning.md)

## Authority and source pins

| Item | Exact authority or input |
| --- | --- |
| POEM wire requirements | The POEM repository froze the v1 envelope, policies and bindings at [`fee7d72`](https://github.com/AltoPelago/poem/tree/bf4287648506c850ffb233c78823911659630bbb). [Frozen wire contract](https://github.com/AltoPelago/poem/blob/bf4287648506c850ffb233c78823911659630bbb/docs/wire-v1.md) · [Policy state machines](https://github.com/AltoPelago/poem/blob/bf4287648506c850ffb233c78823911659630bbb/docs/policy-lifecycle.md) · [One-way binding](https://github.com/AltoPelago/poem/blob/bf4287648506c850ffb233c78823911659630bbb/docs/one-way-binding.md) |
| AEON header assignment | The owning assignment draft at [`a2ccd9f`](https://github.com/aeonite-org/aeonite-specs/blob/a2ccd9f60e70ab653f078f9e25c2295d65f7b308/sources/contracts/v1/poem-header-name-v1.aeon) specifies `aeon:poem`, the next Core v1 address and its existing AES document projection. Its scope is the header name and mapping. |
| Qualified source | The PR #22 merge [`623587a`](https://github.com/AltoPelago/poem/commit/a8077c3487584eda509e35e635ed8918f9e0c05f) and independently reviewed head `5c77b4c9840d65beab465cb245108aa42543d7ac` have the same Git tree `861cd3c6f30ce691c5ff12f781969b6a905626a2`. [Conformance qualification at the merge](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/docs/conformance-v1.md) |
| Official CTS intake | `aeonite-org/aeonite-cts` owns official CTS snapshots and runner surfaces. The proposed identifier follows its versioning convention. [CTS authority](https://github.com/aeonite-org/aeonite-cts/blob/9be97779da31eea9d5c7263f25de9f1671d75e95/AUTHORITY.md) |

## Portable corpus selection

The proposed import contains 19 files. The 22 manifest entries resolve to 16 distinct fixtures. The selection also includes both manifests and the MIT license. The HTTP manifest carries the decoder expectations and ten request cases, including status, media type, response bytes and application effects. The WebSocket manifest pins bytes. Its frame opcodes, correlations and effects come from the separately pinned scenario instructions and live tests. Preserve both manifests and their relative paths so shared HTTP bytes can also be selected by the WebSocket suite. [Corpus checksums](cts-candidate-v1.sha256) · [HTTP manifest](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/vectors/http/manifest.json) · [WebSocket manifest](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/vectors/websocket/manifest.json) · [WebSocket scenario instructions](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/vectors/websocket/README.md)

### Export and verify the proposed import

Run from the root of a POEM checkout containing the qualified revision and this candidate. The command validates the SHA-256 list, verifies the archive inventory and all raw bytes, then prints the extracted package path.

```sh
(
    set -eu
    source_revision=a8077c3487584eda509e35e635ed8918f9e0c05f
    checksums="$PWD/docs/cts-candidate-v1.sha256"

    if ! LC_ALL=C awk '
        NF != 2 || length($1) != 64 || $1 ~ /[^0-9a-f]/ || $0 != $1 "  " $2 { exit 1 }
        END { if (NR != 19) exit 1 }
    ' "$checksums"; then
        printf '%s\n' 'Invalid candidate SHA-256 list' >&2
        exit 1
    fi

    scratch=$(mktemp -d)
    mkdir "$scratch/payload"

    set --
    while read -r digest member; do
        set -- "$@" "$member"
    done < "$checksums"
    test "$#" -eq 19
    git -c core.autocrlf=false -c core.eol=lf archive \
        --format=tar --output="$scratch/payload.tar" "$source_revision" -- "$@"
    tar -tf "$scratch/payload.tar" > "$scratch/archive-paths"
    sed '/\/$/d' "$scratch/archive-paths" > "$scratch/archive-files"
    LC_ALL=C sort "$scratch/archive-files" > "$scratch/actual-files"
    awk '{ print $2 }' "$checksums" > "$scratch/expected-files"
    diff -u "$scratch/expected-files" "$scratch/actual-files"
    tar -xf "$scratch/payload.tar" -C "$scratch/payload"
    (cd "$scratch/payload" && shasum -a 256 --strict -c "$checksums")
    printf 'Verified payload at %s\n' "$scratch/payload"
)
```

## Reference qualification at capture

On 16 December 2026, a clean archive of `623587ab19daa4c7188f56ae1d53ee79098c3938` passed the reference command on ARM64 macOS 26.3.1 (a), build `25D771280a`. It used Node.js `24.22.2`, npm `11.19.1` and Rust/Cargo `1.93.1`. The checked-in [TypeScript lockfile](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/implementations/typescript/package-lock.json) and [Rust lockfile](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/implementations/rust/Cargo.lock) pin the providers.

| Check | Result |
| --- | --- |
| Manifest and fixture bytes | 2 manifests and all 22 fixture entries verified |
| TypeScript native | 120 passed, zero skipped |
| Rust native | 42 passed, zero ignored |
| HTTP interoperability | 28 passed |
| WebSocket interoperability | 44 passed, comprising 14 read/upgrade cases, 16 mutation cases, 12 one-way cases and 2 harness controls |

From the root of the qualified source archive, run the following with populated dependency caches. The interoperability command builds the two reference peers and executes both same-language and mixed-language cases. [Pinned runner](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/tests/run-conformance-v1.sh) · [Qualification scope and gaps](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/docs/conformance-v1.md#remaining-qualification-gaps)

```sh
npm --prefix implementations/typescript ci --offline --ignore-scripts --no-audit --no-fund
CARGO_NET_OFFLINE=true sh tests/run-conformance-v1.sh
```

## Owner decisions at intake

1. Establish the canonical normative POEM v1 document in `aeonite-specs` and record the exact approved revision for the CTS. The header assignment draft covers the header member. The wire freeze in POEM supplies the envelope and bindings for that specification decision. [Specification authority](https://github.com/aeonite-org/aeonite-specs/blob/a2ccd9f60e70ab653f078f9e25c2295d65f7b308/AUTHORITY.md)
2. Approve the proposed import and its license notice, and choose how the official CTS expresses live transport and effect assertions. The portable payload pins the raw input and expectations available today. Read and mutation terminals, one-way acknowledgements, deadlines and disconnects also require their staged transport scenarios. [Conformance coverage](https://github.com/AltoPelago/poem/blob/a8077c3487584eda509e35e635ed8918f9e0c05f/docs/conformance-v1.md#requirement-coverage)
3. Qualify the official candidate against the pinned canonical specification and both reference peers before promotion. Record the official manifest and selected runner at promotion so the released expectation is reproducible. [CTS snapshot versioning](https://github.com/aeonite-org/aeonite-cts/blob/9be97779da31eea9d5c7263f25de9f1671d75e95/docs/cts-snapshot-versioning.md)
