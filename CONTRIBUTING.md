# Contributing to POEM

Run commands from the repository root. Use Node.js 24 and npm for TypeScript
and the playground. Use Rust and Cargo 1.93.1 or later and a C toolchain for
the bundled SQLite build.

```sh
npm --prefix implementations/typescript ci
npm --prefix implementations/typescript test
npm --prefix implementations/typescript run test:playground
cargo test --locked --manifest-path implementations/rust/Cargo.toml
```

Run `bash tests/run-conformance-v1.sh` to check both languages and the mixed-language
HTTP and WebSocket pairings. Use the [public CTS guide](docs/public-cts.md) to
reproduce the pinned snapshot 0.1 qualification.

When changing a binding, include coverage for the affected policy and transport.
The [wire contract](docs/wire-v1.md) describes the shared requirements.
[Shared fixtures](vectors/http/README.md) and
[WebSocket vectors](vectors/websocket/README.md) describe the executable cases.
