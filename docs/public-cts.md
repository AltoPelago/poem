# Reproduce the public POEM CTS 0.1 results

TypeScript and Rust each passed the 59 required public HTTP and WebSocket
cases with zero skips. The receipts record the exact POEM implementation
revision. [TypeScript receipt](cts-0.1-receipts/typescript-0.1.json) ·
[Rust receipt](cts-0.1-receipts/rust-0.1.json) ·
[Public qualification guide](https://github.com/aeonite-org/aeonite-cts/blob/6158eec1aa6545d4902f343704d90cc4700e3259/docs/protocol/v1/poem-qualification-0.1.md)

## Run the gate

Use Python 3.12 or later on POSIX, Node.js 24, Rust and Cargo 1.93.1 or
later, a C toolchain for SQLite, and trusted IPv4 loopback. Clone
`aeonite-cts` and `aeonite-specs` beside this checkout. From this
repository's root, use a new receipt directory.

```sh
git -C ../aeonite-cts switch --detach 6158eec1aa6545d4902f343704d90cc4700e3259
python3 -m pip install -r ../aeonite-cts/runners/requirements-poem-websocket.txt
python3 tools/cts-0.1/verify.py --cts-root ../aeonite-cts \
  --specs-root ../aeonite-specs --receipts ./poem-cts-0.1-receipts
```

The verifier builds the committed TypeScript and Rust sources from
`33b2809f9eaead478a3eb6f3040c4555710c1134` in a temporary directory.
It uses the checked dependency locks and verifies the adapter hashes before
execution. The Rust test driver adds a development-only base64 dependency.
The staged HTTP and WebSocket cases use test-only clock and expiry controls.
The CTS reads the specification Git object
`7949e346e83a3ba7d378664ef2444c69ef12b3ae`. The verifier exits zero after both
gates pass. The [native conformance replay](conformance-v1.md) covers the
same-language and mixed-language reference matrix separately.

## Source history and receipt revisions

POEM's retained commit history was copied with GitHub noreply author metadata.
Each copied commit keeps the original files and parent relationships.

| Source | Original commit | Commit in this repository |
| --- | --- | --- |
| Snapshot 0.1 reference | `623587ab19daa4c7188f56ae1d53ee79098c3938` | [`a8077c3`](https://github.com/AltoPelago/poem/commit/a8077c3487584eda509e35e635ed8918f9e0c05f) |
| Reference checkout qualified by these receipts | `7bab598eda258fe558ffcb69ea3c7d60dd80e583` | [`33b2809`](https://github.com/AltoPelago/poem/commit/33b2809f9eaead478a3eb6f3040c4555710c1134) |

Each receipt's `referenceRevision` is the original baseline named in the
immutable 0.1 snapshot. The `implementationRevision` identifies the source
actually built and tested for that receipt. Snapshot 0.1 and the earlier
qualification receipts remain part of the [public CTS record](https://github.com/aeonite-org/aeonite-cts/blob/main/docs/protocol/v1/poem-qualification-results-0.1.md).
