# opencode-rust-port

The Rust server + core for OpenCode, ported from `packages/core` and `packages/server` of
[anomalyco/opencode](https://github.com/anomalyco/opencode).

Upstream already ships the Rust **client** (`packages/cli-rs`: CLI, TUI, plugins, parity harness). What is missing
there — and what lives here — is the **server** and the **agent core**: the HTTP surface, the session store, the
provider stream, the tools, and the permission round-trip, all in Rust.

## What is in this branch

`packages/cli-rs/crates/` only:

| crate | what it is |
|---|---|
| `core` | config (JSONC), sessions, sqlite store, message model, event model, provider SSE stream, tools |
| `server` | `opencode-server`: the HTTP surface, the agent loop, permissions, SSE bus |

## Grafting it onto upstream

```sh
git clone --depth 1 https://github.com/anomalyco/opencode.git work
cd work
git checkout -b port
git --git-dir=/path/to/this/repo/.git --work-tree=. checkout port -- packages/cli-rs
cd packages/cli-rs
cargo test -p opencode-core -p opencode-server
cargo build --release --bin opencode-server
```

The server registers itself at `<state>/opencode/service.json` (mode 0600) and answers the same `/api/info` probe the
TypeScript server does, so `opencode-native` discovers it unchanged.

## Status

- 186 endpoints in the client's API; 29 implemented
- streaming (`session.text.delta`, `session.reasoning.delta`), interrupt, tools (`read`, `list`, `glob`, `grep`,
  `write`, `edit`, `bash`, `webfetch`), `permission.asked` / `permission.replied`
- sqlite store with keyset-paged transcripts
- 19 tests
