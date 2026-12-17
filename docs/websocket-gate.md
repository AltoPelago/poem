# Persistent WebSocket binding gate

> Historical revision labels record the original evidence. POEM source links use the
> corresponding commits in the current repository. [History and CTS receipts](public-cts.md)

**Passed on 9 December 2026** on trusted IPv4 loopback. TypeScript and Rust interoperated over a persistent HTTP/1.1 WebSocket upgrade for bidirectional reads, counter mutations, and one-way queue handoff. The same-language controls passed in both runtimes. ADTP stays on hold.

## Revisions and inputs

The tested merge was `6b6ed0b43a628218722eb3d038a6142a588423b7`. Its source tree, `3566a58900d2f23528011b6ecd4633757175472b`, is identical to the reviewed PR #16 head. [Merged source](https://github.com/AltoPelago/poem/tree/f9cfa010fe23b5442c158f9ce2fabb5688c4bea0)

| Milestone | Merged revision | Reviewed PR head |
| --- | --- | --- |
| TypeScript bidirectional read [#12](https://github.com/AltoPelago/poem/commit/ce42b9b07e13bbdd9b4c7d2ad40b4224f41690fe) | `81b340563e7b2bea379e128fb86e40170cb0a661` | `605fe2f9ba6847bce7ce23f3c511c7dc094c894f` |
| Rust bidirectional read [#13](https://github.com/AltoPelago/poem/commit/3cf6621b11169b38b001edb71586b85955822531) | `11eee3418f4a512da7ee86a9a517c7f496a1095e` | `40d4c817eb97a8ccff39a08c41ea3acc517e46fa` |
| Read interoperability [#14](https://github.com/AltoPelago/poem/commit/71a14c498cc21c6332c2a88914151431d9c3d18f) | `39097cde9fc41522100fe47d441f2a07dbc04820` | `7dc5ae35f203a3c5bd3e184610b69ffd9563a402` |
| Counter mutation [#15](https://github.com/AltoPelago/poem/commit/64f191e02c86ed84f27f48eb543b165053d6794b) | `d7a71f4df09c05d8bbdfc726f20ce8c2e1c9b161` | `38965116f3fb87ac60d01439886efdf0b52958e4` |
| One-way queue handoff [#16](https://github.com/AltoPelago/poem/commit/fcee86e906422dfbab9ab06b2cc1d504d081d58f) | `6b6ed0b43a628218722eb3d038a6142a588423b7` | `bd499a08f12b774d658af2b4de874c6b827dd096` |

The gate used macOS 26.3.1 (a), build 25D771280a, on arm64. The TypeScript runtime was Node.js 24.22.2 with npm 11.19.1, TypeScript 7.0.2, `ws` 8.23.1, `@altopelago/aeon-aes` 0.18.2 and Node's SQLite 3.53.4. Rust used rustc and Cargo 1.93.1 on `aarch64-apple-darwin`, `altopelago-aes-telex` 0.4.1, Hyper 1.13.1, Tokio 1.54.1, Tokio Tungstenite and Tungstenite 0.30.0, and rusqlite 0.43.0 with bundled SQLite 3.54.1.

| Input | SHA-256 |
| --- | --- |
| [TypeScript package lock](../implementations/typescript/package-lock.json) | `2f20f03b9a2e7f46ae646049fbcbaa0df6c0189d18f5446c48d57cf2d113d3f8` |
| [Rust Cargo lock](../implementations/rust/Cargo.lock) | `e56142e51711081df8e2d1cb7e7f4f8ffb4759b9b069fa804e3892cbf161fbfc` |
| [HTTP vector manifest](../vectors/http/manifest.json) | `f4d97933ef7c9dde41c92be6dc52147a00b0b387639840ebed0061ea26e17345` |
| [WebSocket vector manifest](../vectors/websocket/manifest.json) | `18ae10c301e208a4305f66ddd98c9f5e3f261a6c3550342d3f4a3bf7a3be06a8` |

The WebSocket manifest records byte lengths and SHA-256 digests for ten shared vectors. It reuses six HTTP fixture files and adds a UUID-bearing one-way initiation and three text acknowledgement fixtures. The gate record connects the three WebSocket suites to this manifest. [Fixture inventory and assertions](../vectors/websocket/README.md)

## Results

| Connector → listener | Read | Mutation | One-way |
| --- | ---: | ---: | ---: |
| TypeScript → Rust | 2 | 3 | 2 |
| Rust → TypeScript | 2 | 3 | 2 |
| TypeScript → TypeScript | 2 | 3 | 2 |
| Rust → Rust | 2 | 3 | 2 |
| Separate scripted peer and harness checks | 6 | 4 | 4 |
| **Passed** | **14** | **16** | **12** |

All 42 matrix cases passed with zero skipped. The 116 native TypeScript tests, 40 native Rust tests, 28 HTTP matrix cases, Cargo formatting, Clippy and both Rust peer example builds also passed.

- **Read.** The native peers initiate overlapping reads in both directions on the same socket. Correlation is checked with out-of-order results, the same UUID used in opposite directions by scripted peers, and a forged terminal on a separate connection. A disconnect leaves pending reads unknown. Explicit reconnect creates a fresh session. [Read matrix and scripted checks](websocket-interop.md)
- **Mutation.** Concurrent native increments commit distinct revisions. A scripted peer reverses terminal order and checks correlation. In each connector/listener pairing, a separate SQLite connection observes revision 1 before the relay withholds the committed terminal and closes the initiating socket. The initiating call settles unknown. A reopened listener still sees revision 1. A separate fault case checks rollback and a subsequent successful increment. [Mutation proof](websocket-mutation.md)
- **One-way.** Concurrent sends exercise queue admission and saturation with active and waiting jobs. The binding uses a text acknowledgement correlated by socket, direction, policy and UUID. A relay observes admission and capacity before losing an acknowledgement. The sender settles unknown and does not retry. A subsequent FIFO marker checks that the admitted job ran once. Scripted checks exercise malformed, wrong-socket and wrong-policy acknowledgements and duplicate initiations. [Handoff proof](websocket-one-way.md)

A supplemental Node.js 20.0.0 run on the same merged source passed all 15 native WebSocket tests and 11 of 12 HTTP one-way tests. The HTTP parser case `an HTTP parser error after the acknowledgement headers prevents handoff` reproduced the previously recorded Node 20 failure. The gate result uses Node.js 24.22.2. [HTTP runtime coverage](http-gate.md)

## Reproduce

Run from the repository root with the above toolchains, populated npm and Cargo caches, and IPv4 loopback available. The default revision reproduces the merged baseline. To repeat with the checked-in WebSocket manifest and its assertions, set `revision` to the commit containing this gate record before running the block. The shell below prints the temporary archive path before building and removes that directory after a successful run or an ordinary command failure. An interruption during allocation or deletion can leave scratch files.

```sh
(
  set -eu
  revision=${revision:-f9cfa010fe23b5442c158f9ce2fabb5688c4bea0}
  archive_dir=$(mktemp -d)
  case "$archive_dir" in
      /*) ;;
      *) archive_dir="$PWD/$archive_dir" ;;
  esac
  cleanup() {
      result=$?
      trap '' HUP INT TERM
      if ! cd / || ! rm -rf -- "$archive_dir"; then
          if [ "$result" -eq 0 ]; then
              result=1
          fi
      fi
      exit "$result"
  }
  trap cleanup 0
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
  printf 'Proof scratch directory %s\n' "$archive_dir"
  git archive --output="$archive_dir/gate.tar" "$revision"
  tar -xf "$archive_dir/gate.tar" -C "$archive_dir"
  cd "$archive_dir"
  rustc_info=$(rustc -vV)
  rust_host=$(printf '%s\n' "$rustc_info" | sed -n 's/^host: //p')
  test -n "$rust_host"
  case "$rust_host" in
      *-windows-*) executable_suffix=.exe ;;
      *) executable_suffix= ;;
  esac
  export CARGO_TARGET_DIR="$PWD/implementations/rust/target"
  npm_cache=${npm_cache:-$(npm config get cache)}
  npm --prefix implementations/typescript ci --offline --ignore-scripts --no-audit --no-fund --cache "$npm_cache"
  npm --prefix implementations/typescript test
  cargo fmt --manifest-path implementations/rust/Cargo.toml --check
  cargo test --locked --offline --target "$rust_host" --manifest-path implementations/rust/Cargo.toml
  cargo clippy --locked --offline --target "$rust_host" --manifest-path implementations/rust/Cargo.toml --all-targets -- -D warnings
  cargo build --locked --offline --target "$rust_host" --manifest-path implementations/rust/Cargo.toml --example http_interop --example websocket_interop
  export POEM_RUST_PEER="$CARGO_TARGET_DIR/$rust_host/debug/examples/http_interop$executable_suffix"
  export POEM_RUST_WS_PEER="$CARGO_TARGET_DIR/$rust_host/debug/examples/websocket_interop$executable_suffix"
  node --test tests/http-interop.test.mjs
  node --test tests/websocket-interop.test.mjs
  node --test tests/websocket-mutation.test.mjs
  node --test tests/websocket-one-way.test.mjs
  if [ -f tests/support/websocket-vectors.mjs ]; then
      node tests/support/websocket-vectors.mjs
  fi
)
```

## Limits

| Boundary | Limit in the pinned implementations |
| --- | --- |
| Upgrade | Trusted IPv4 loopback. The TypeScript listener sets a 4 KiB HTTP head limit and Node checks its three-second header and request timers at one-second intervals. The TypeScript connector uses Node's default 16 KiB HTTP head limit and a three-second socket inactivity timeout configured through `ws`. Rust applies a three-second timeout to each complete handshake and bounds the upgrade input to 4 KiB on both paths. |
| WebSocket assembly | One complete binary message per Telex document, with a 16 KiB reassembled message limit. TypeScript also caps buffering at 64 chunks and 64 fragments. Rust caps each frame at 16 KiB and each fresh read interval at 32 KiB, with up to 4 KiB of read-ahead. |
| Telex | Canonical UTF-8, explicit `aes.complete.v1` and `aeon.document.v1`, up to 8 KiB decoded payload, 4 KiB per line, 64 records and path depth 16. |
| Lifetime and memory | Sixteen connection slots and up to sixteen pending peer notifications per listener. Each peer has up to sixteen pending interactions and 256 remembered IDs in each initiating direction. Rust also caps the command queue at sixteen. TypeScript checks a 64 KiB outbound buffered byte bound against the next message and frame overhead. Rust caps its outgoing queue at three items plus the writer and configures a 64 KiB WebSocket write buffer. |
| Work and time | Each read or mutation listener shares sixteen work permits across its connections. Each connecting peer has sixteen lookup permits. The one-way FIFO supports 1–64 jobs including active work, with a TypeScript default of sixteen. Interaction deadlines range from 1 ms to 60 s. TypeScript defaults to three seconds and Rust accepts a caller-specified duration. |

Detailed shutdown and admission behavior is recorded with each binding. [TypeScript limits](typescript-websocket.md#limits) · [Rust limits](rust-websocket.md#limits)

Queue acknowledgements cover in-memory admission. The counter evidence covers a visible commit and reopening a SQLite file. Correlation and duplicate handling are scoped to the connection and initiation direction. This gate covers the pinned environments and controlled loopback cases. Public deployment, TLS and peer authentication, power-loss recovery, sustained load, cross-encoding conformance, and final publication of the binding remain outside its scope.
