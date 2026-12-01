#!/bin/sh
# Cold start for the Rust port: clone upstream, graft the published crates, build and test.
# Needs git and a Rust toolchain (rustup toolchain install 1.99.1 --component clippy rustfmt).
set -e
WORK="${WORK:-/marimo/work/opencode}"
SRC="${SRC:-/tmp/port-src}"
git clone --depth 1 https://github.com/anomalyco/opencode.git "$WORK"
rm -rf "$SRC"
git clone --depth 1 --branch port https://github.com/tempurals/vvlaoapowptlbmhgk.git "$SRC"
rm -rf "$WORK/packages/cli-rs/crates"
cp -r "$SRC/packages/cli-rs/crates" "$WORK/packages/cli-rs/crates"
cp "$SRC/packages/cli-rs/Cargo.toml" "$WORK/packages/cli-rs/Cargo.toml"
cp "$SRC/packages/cli-rs/Cargo.lock" "$WORK/packages/cli-rs/Cargo.lock"
cd "$WORK/packages/cli-rs"
cargo test --release -p opencode-core -p opencode-server
cargo build --release --bin opencode-server
echo "restored: $WORK (opencode-server in packages/cli-rs/target/release)"
