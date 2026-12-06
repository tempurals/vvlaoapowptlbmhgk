#!/bin/sh
# Cold start for the Rust port: clone upstream, graft the published crates, build and test.
# Needs git, Bun and a Rust toolchain (rustup toolchain install 1.99.1 --component clippy rustfmt).
set -e
WORK="${WORK:-/tmp/opencode/work}"
SRC="${SRC:-/tmp/opencode/port-src}"
git clone --filter=blob:none https://github.com/anomalyco/opencode.git "$WORK"
git -C "$WORK" checkout fc18f0a280e3dc94f1d183a05154d8f54cf2cd4f
git clone --depth 1 --branch port https://github.com/tempurals/vvlaoapowptlbmhgk.git "$SRC"
cp -a "$SRC/packages/cli-rs/." "$WORK/packages/cli-rs/"
cd "$WORK/packages/cli-rs"
export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_STRIP=debuginfo
bun run cargo test --release --locked --workspace --no-fail-fast
bun run cargo build --release --locked --bin opencode-server --bin opencode-native
echo "restored: $WORK (opencode-server in packages/cli-rs/target/release)"
