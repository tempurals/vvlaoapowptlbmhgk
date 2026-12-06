# opencode-rust-port

The Rust server + core for OpenCode, ported from `packages/core` and `packages/server` of
[anomalyco/opencode](https://github.com/anomalyco/opencode).

Upstream already ships the Rust **client** (`packages/cli-rs`: CLI, TUI, plugins, parity harness). What is missing
there — and what lives here — is the **server** and the **agent core**: the HTTP surface, the session store, the
provider stream, the tools, and the permission round-trip, all in Rust.

## What is in this branch

`packages/cli-rs/` contains the Rust crates and their workspace/parity changes:

| crate | what it is |
|---|---|
| `core` | config (JSONC), sessions, sqlite store, message model, event model, provider SSE stream, tools |
| `server` | `opencode-server`: the HTTP surface, the agent loop, permissions, SSE bus |

## Grafting it onto upstream

```sh
git clone https://github.com/anomalyco/opencode.git work
cd work
git checkout -b port fc18f0a280e3dc94f1d183a05154d8f54cf2cd4f
git --git-dir=/path/to/this/repo/.git --work-tree=. checkout port -- packages/cli-rs
cd packages/cli-rs
CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_STRIP=debuginfo bun run cargo test --release --locked --workspace --no-fail-fast
CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_STRIP=debuginfo bun run cargo build --release --locked --bin opencode-server --bin opencode-native
```

CLI/TUI startup, `serve` and ACP use `OPENCODE_SERVER_BIN`, a sibling `opencode-server`, or `opencode-server`
on PATH. `OPENCODE_TS_BIN` cannot select the server. Managed startup registers the server in the channel's
state file (mode 0600); standalone startup uses a readiness line and an stdin lease. Authentication preserves
the API's single-use connection tickets. EOF, SIGINT and SIGTERM clean up owned registrations.

## Status

- 195/195 generated endpoints have registered routes; route coverage does not prove functional parity.
- streaming (`session.text.delta`, `session.reasoning.delta`), interrupt, tools (`read`, `list`, `glob`, `grep`,
  `write`, `edit`, `bash`, `webfetch`), `permission.asked` / `permission.replied`
- sqlite store with keyset-paged transcripts
- Release workspace tests, clippy and parity harnesses cover the Rust implementation; exact commands, results,
  binary hashes and remote log locations are recorded in [verification evidence](verification/native-followup.json).
- Capability coverage and known remaining gaps: [port status](packages/cli-rs/docs/port-status.md).
- Bedrock Converse supports SigV4 and bearer authentication, text/tool streams, binary CRC validation,
  post-stop usage and cancellation. Configured API keys take precedence over `AWS_BEARER_TOKEN_BEDROCK`;
  explicit `sigv4` mode ignores the ambient bearer token. All Anthropic/Bedrock system messages retain order.
  Rich media, cache hints, structured inference options, reasoning replay and the full AWS credential chain remain incomplete.
- Transcript refreshes defer delayed assistant/model rows with unknown positions against a fetched page;
  reconnects invalidate in-flight overlays. Both formerly ignored ordering models pass 5,000 cases each.
- Browser requests enforce upstream request-site/CORS rules and ticket-origin checks; configured CORS origins
  extend the defaults. Plugin runtime detection evaluates `Bun.version` to distinguish the Rust server from Bun.
- Optional TypeScript plugin hosts, delegated package-management/uninstall and remote-tunnel commands remain;
  the complete Rust-only port is unfinished.
