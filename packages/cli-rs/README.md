# OpenCode native CLI and server

The OpenCode CLI, TUI, server and agent core in Rust. The binaries are `opencode-native` and
`opencode-server`. The port is in progress; [port status](docs/port-status.md) records remaining
TypeScript dependencies and functional gaps.

## Build and run

```sh
export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_STRIP=debuginfo
cd packages/cli-rs
bun run cargo build --release --locked --bin opencode-native --bin opencode-server
```

Always run Cargo through `bun run cargo`: it installs OpenTUI's native library first. Run it inside
`packages/cli-rs` so Cargo reads `.cargo/config.toml`.

Run `target/release/opencode-native` in a project directory to open the TUI, or add `-c` to continue
the last session there. Use `opencode-native serve` to run the native server in the foreground.

## Server

The client selects `OPENCODE_SERVER_BIN`, then an `opencode-server` beside its own executable,
then `opencode-server` on `PATH`. `OPENCODE_TS_BIN` does not select the server. Sessions, the
background service and `cli.json` use the same paths as the TypeScript client.

Remote access setup and managed-server tunnel attachment run in Rust. Validation uses loopback fixtures and synthetic certificates; see [port status](docs/port-status.md) for public-service, platform and storage limits.

## Editor

rust-analyzer finds no project at the repository root. Open `packages/cli-rs`, or set
`"rust-analyzer.linkedProjects": ["packages/cli-rs/Cargo.toml"]`.

## Plugins

The optional `ts` feature runs TypeScript TUI plugins in a separate JavaScript host. The `script`
feature runs script plugins in the embedded interpreter. External server plugin loading and package
management remain incomplete; see [port status](docs/port-status.md).

- [Plugin guide](docs/plugins.md)
- [Plugin contract](docs/plugin-abi.md)

## More

- [Architecture](docs/architecture.md)
- [Testing and parity checks](docs/testing.md)
