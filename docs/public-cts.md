# Reproduce the public POEM CTS 0.1 results

Both native references passed the 59 required public HTTP and WebSocket
cases with zero skips. The
[public qualification guide](https://github.com/aeonite-org/aeonite-cts/blob/6158eec1aa6545d4902f343704d90cc4700e3259/docs/protocol/v1/poem-qualification-0.1.md)
defines the scopes, case IDs and receipt fields.

Use Python 3.12 or later on POSIX, Node.js 24, Rust and Cargo 1.93.1 or
later, a C toolchain for SQLite, and trusted IPv4 loopback. Use clean
Git checkouts of this repository, `aeonite-cts`, and `aeonite-specs`.
The CTS gate reads the pinned specification Git object directly. Install
the WebSocket runner dependency from the CTS checkout.

```sh
python3 -m pip install -r ../aeonite-cts/runners/requirements-poem-websocket.txt
python3 tools/cts-0.1/verify.py --cts-root ../aeonite-cts \
  --specs-root ../aeonite-specs --receipts ./poem-cts-0.1-receipts
```

Run from the POEM repository root. Choose a new receipt directory. The
tool builds the two references from the Git blobs at
`623587ab19daa4c7188f56ae1d53ee79098c3938` in a disposable directory.
It uses the checked dependency locks and writes native build products and
service scratch data inside that disposable directory. The Rust fixture driver adds a
development-only base64 dependency, and the staged HTTP and WebSocket
tests have test-only clock and scheduled-expiry controls. The adapter
drivers exercise the native wire and service paths and check their
inputs against the recorded adapter hashes.

For the original runner source fingerprint, use CTS merge
`6158eec1aa6545d4902f343704d90cc4700e3259` and the pinned specification
object `7949e346e83a3ba7d378664ef2444c69ef12b3ae`. The two JSON receipts
include the runner fingerprint so a later compatible CTS checkout can
be identified separately. The tool exits zero after both gates pass.

The [native conformance replay](conformance-v1.md) covers its own
TypeScript, Rust and interoperability matrix.
