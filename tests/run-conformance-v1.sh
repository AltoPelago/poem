#!/bin/sh
set -eu

CDPATH= cd "$(dirname "$0")/.."
node -e 'if (Number(process.versions.node.split(".")[0]) < 24) throw new Error("POEM v1 reference qualification requires Node.js 24 or later")'
node tests/verify-conformance-v1.mjs

rustc_info=$(rustc -vV)
rust_host=$(printf '%s\n' "$rustc_info" | sed -n 's/^host: //p')
test -n "$rust_host"
case "$rust_host" in
    *-windows-*) suffix=.exe ;;
    *) suffix= ;;
esac

default_target=$PWD/implementations/rust/target
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$default_target}
case "$CARGO_TARGET_DIR" in
    /*) ;;
    *) CARGO_TARGET_DIR=$PWD/$CARGO_TARGET_DIR ;;
esac

npm --prefix implementations/typescript test
cargo test --locked --target "$rust_host" --manifest-path implementations/rust/Cargo.toml
cargo build --locked --target "$rust_host" --manifest-path implementations/rust/Cargo.toml \
    --example http_interop --example websocket_interop

examples=$CARGO_TARGET_DIR/$rust_host/debug/examples
export POEM_RUST_PEER=$examples/http_interop$suffix
export POEM_RUST_WS_PEER=$examples/websocket_interop$suffix
node --test --test-concurrency=1 \
    tests/http-interop.test.mjs \
    tests/websocket-interop.test.mjs \
    tests/websocket-mutation.test.mjs \
    tests/websocket-one-way.test.mjs
