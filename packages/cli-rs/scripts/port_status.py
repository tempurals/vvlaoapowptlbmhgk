"""Regenerate docs/port-status.md from the routes `crates/server` actually serves."""

import collections
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parents[1]
METHODS = (ROOT / "crates/api/src/generated/methods.rs").read_text()
MAIN = (ROOT / "crates/server/src/main.rs").read_text()

ENTRY = re.compile(r"endpoint!\(\s*\n?\s*\"\s*`(?P<method>[A-Z]+) (?P<path>[^`]+)`[^\"]*\"", re.S)
endpoints = [(m.group("method"), m.group("path").strip()) for m in ENTRY.finditer(METHODS)]

# router lines look like `.route("/api/thing/{id}", get(handler).post(other))`
served = set()
# Routes may wrap after `.route(`, so scan to the matching close paren instead of reading a line.
at = 0
while True:
    start = MAIN.find(".route(", at)
    if start == -1:
        break
    index = start + len(".route(")
    depth = 1
    while index < len(MAIN) and depth:
        if MAIN[index] == "(":
            depth += 1
        elif MAIN[index] == ")":
            depth -= 1
        index += 1
    call = MAIN[start:index]
    at = index
    route = re.search(r'\.route\(\s*"([^"]+)"', call)
    if not route:
        continue
    path = route.group(1)
    for method in re.findall(r"\b(get|post|patch|put|delete)\(", call):
        served.add((method.upper(), path))


def norm(path: str) -> str:
    path = re.sub(r":\w+", "*", path)
    path = re.sub(r"\{\*?\w+\}", "*", path)
    return path.rstrip("/") or "/"


normalized = {(m, norm(p)) for m, p in served}

groups = collections.defaultdict(list)
done = 0
for method, path in endpoints:
    key = path.strip("/").split("/")[1] if path.strip("/").count("/") else path.strip("/")
    registered = (method, norm(path)) in normalized
    done += registered
    groups[key].append((method, path, registered))

lines = [
    "# Rust server port status",
    "",
    "Generated from `crates/api/src/generated/methods.rs` and the routes `crates/server` serves.",
    "",
    f"**{done} / {len(endpoints)} generated endpoints have registered routes.**",
    "",
    "Checkboxes below measure route registration only, not functional or semantic completeness.",
    "The server and agent core run in Rust and embed static skill/command text. Plugin removal edits server and TUI configuration natively; plugin listing combines server inventory with configured and discovered TUI packages in Rust, including accepted cache generations and Git revision display. Uninstall runs natively, preserving data/config/state while stopping services, removing the shared cache and invoking the installation's package manager where supported. Remote access setup and managed-server attachment run natively through opencode-tunnel. Loopback and synthetic-certificate fixtures cover the protocol; public-service and Windows validation remain pending, and storage lacks cross-process writer exclusion. The architecture guide records the remaining tunnel limits. A complete Rust-only CLI/TUI claim is not yet supported: optional TypeScript plugin hosts and delegated plugin add/update/package-check commands still depend on TypeScript. The native server does not load external plugins; plugin inventory/check/update routes remain incomplete. The TypeScript server is also used as a comparison oracle.",
    "",
    "Native integration discovery covers 17 integrations and 26 key/environment methods; 14 builtin OAuth/external methods remain unimplemented and unadvertised. Selected stored keys take precedence over environment and configured keys, and supported provider metadata resolves request endpoints. Credential saving and rollback after failed saves are serialized within one App. Coordination across Apps or processes remains unverified. Fixture coverage does not establish full integration or Rust parity.",
    "",
    "Session environment uploads validate and replace process-local snapshots used by shell children; empty uploads clear inherited variables, agent bash adds the upstream agent markers, and deletion or process restart clears snapshots. Pending form listings include only pending forms at the requested location or session, including global forms in their creation directory; detail reads retain answered and cancelled state. Known server stubs still discard view acknowledgements, return no workspace usage limits, and provide no persistent-PTY handoff ticket. Native PTY vault recovery does not implement upstream's ticketed handoff protocol.",
    "The legacy `scripts/parity.py` compares filtered shapes, now rejects one-sided empty collections and labels empty fixtures; its counts are not proof of parity.",
    "`scripts/plugin_list_parity.ts` compares 14 CLI cases against the TypeScript CLI: successful output and requests match exactly; error cases compare exit status, empty output, requests and nonempty diagnostics. The existing O50 deviation for non-ASCII collation still applies.",
    "`scripts/uninstall_parity.ts` compares 15 isolated CLI cases, including dry runs, noninteractive refusal, cache cleanup, curl shell edits, five package managers and package-removal failure. Fixture files outside the shared cache are checked for preservation.",
    "`scripts/media_parity.py` uses identical isolated configuration and a mock provider, compares successful image responses and requests exactly, and checks structured error fields without requiring identical diagnostic wording.",
    "",
    "## Functional limitations",
    "",
    "- Native startup: CLI/TUI service discovery, standalone startup, `serve` and ACP resolve `OPENCODE_SERVER_BIN`, then a sibling or PATH `opencode-server`; `OPENCODE_TS_BIN` cannot select the server. The Rust server implements managed/stdio readiness, stdin leases, channel registration, Basic authentication with ticket redemption, and graceful shutdown.",
    "- Browser HTTP policy: cross-site API navigations and disallowed fetch origins are rejected, configured CORS origins extend upstream defaults, preflight requests work before authentication, and terminal/MCP tickets require the custom request header and an allowed origin. JS plugin runtime detection evaluates `Bun.version` so a native server's numeric version cannot select it as a JavaScript host.",
    "- Image generation: OpenAI/compatible generation and multipart edits, xAI (image/images references), Google `generateContent` with candidate/usage mapping, Z.ai exact sizing, Alibaba messages plus choice images, MiniMax presets and inline/URL results, Meta size hints and output-format MIME, and Cloudflare Workers AI JSON, multipart FLUX.2 and raw-body responses. Inline/URL results, MIME detection, token usage, variants and active keys are shared.",
    "- Chat protocols: OpenAI Chat Completions, OpenAI Responses (`/responses`, text, reasoning summaries, function calls and usage), Anthropic Messages, Gemini `generateContent`, and Amazon Bedrock Converse (`/model/{id}/converse-stream`) text/tool-calling streams. Failed tool calls retain error status in Anthropic and Converse follow-up requests. Converse merges consecutive user text and tool-result blocks in transcript order, strips empty keys recursively from outbound tool inputs while preserving stored history, and validates binary event-stream CRCs, lengths, headers and JSON; partial frames, missing `messageStop`, and service exceptions fail the turn. Usage arriving after `messageStop` is retained, including cache read/write tokens. Bedrock rich-media lowering, cache hints, structured inference options and reasoning-signature/redaction replay remain incomplete.",
    "- Provider transports: bearer tokens for OpenAI-compatible, xAI and Meta endpoints, `x-api-key` for Anthropic and `x-goog-api-key` for Gemini. Azure supports resource/deployment URLs, `api-version`/`queryParams`, `api-key` auth, and Anthropic Foundry `x-api-key`. Bedrock supports bearer tokens from `apiKey` or `AWS_BEARER_TOKEN_BEDROCK`, explicit `bearer`/`sigv4` modes, and SigV4 from configured or environment AWS credentials, regional endpoints and `baseURL` overrides; the full AWS profile/default credential chain remains unported. Google Vertex supports project/location endpoints, OAuth access tokens, cached service-account/authorized-user ADC, and Express-mode `x-goog-api-key`. Other cloud signing transports are not implemented.",
    "- Provider/model overlays: provider and model headers merge case-insensitively, bodies merge deeply and a model's `package` overrides its provider's; the merged values apply to chat, decision, image and video requests. Merged transport settings support whole-request `timeout`, `headerTimeout` (300 s, 600 s for `gemini`/`deepseek` families), `chunkTimeout` (900 s), query parameters, gzip/zstd request encoding, and PEM/file-based mutual TLS. Cancellation interrupts a stalled stream with or without a chunk timeout, including a final cancellation sent before the sender closes; a closed channel without cancellation leaves the response readable. Anthropic and Bedrock preserve all system-message text, including appended session instructions.",
    "- Models: the bundled models.dev v2 catalog supplies opencode's public free chat models and any provider whose environment key is set. Configured providers inherit catalog metadata for models they leave at defaults, and an empty configured model map falls back to the catalog's models; explicit config fields win. The live catalog is fetched at startup, cached with an ETag and refreshed hourly; the bundled snapshot is the fallback, and `/api/model` returns newest-release first.",
    "- Video generation: xAI, OpenRouter, MiniMax H3 and Hailuo (with its file retrieve step), Google Interactions (inline or URI results) and Seedance/Ark job submission, polling and download; completed videos become stored blobs. Requests and polls carry each provider's own body shape, auth header and status mapping.",
    "- Voice sessions: OpenAI live/realtime, xAI realtime and Gemini live engines with WebRTC and WebSocket transports. Configured realtime models are offered when a stored key, configured key or environment variable exists; providers without one list the models.dev voice catalog marked unavailable, fetched once and cached in the data directory with ETag revalidation.",
    "- Browser tunnel: live attachment registration over `/api/experimental/browser/attachment`, ticket issuance through `experimental.browser/tunnel.ticket`, and the single-use header-authenticated binary relay. This registration socket is a Rust extension because the desktop attachment runs out of process; the tunnel route matches upstream.",
    "- Persistent terminals survive server restarts: a vault process holds duplicated PTY masters over a Unix socket with SCM_RIGHTS passing, and the restarted server reclaims them, rebuilding screen/replay from the snapshot; child processes keep running and respond to input after the restart.",
    "- Plugin RPCs: external plugin hosts connect to the server's `rpc-bridge.sock` (in `data`), register an id with the methods they handle, and `POST /api/rpc/{id}/{method}` forwards calls to them; registrations stack per id, so the newest wins and unregistering falls back to the previous host. TUI package-cache resolution skips generations marked rejected after an update rollback.",
    "- The goal command is implemented (`/goal <objective>`, pause, resume, clear) with a round-limited continuation loop and `opencode.goal/get`; interrupted turns pause the goal.",
    "- Credentials, OAuth attempts, automations, shell records (output file and pid included) and goal state persist as owner-only JSON and reload at startup; a shell that outlives the server is watched by pid and reported killed when it exits, and an active goal resumes its round loop.",
    "- LSP has mock tests plus a real rust-analyzer test in the normal suite. Install `rustup component add rust-analyzer` for the pinned toolchain; the test skips when the binary is unavailable.",
    "- Client transcript ordering: delayed assistant-step/model-selection events with unknown positions against a fetched page are deferred until a fresh read establishes server order. Reconnects invalidate in-flight head overlays. Both formerly ignored ordering models pass 5,000 cases and run unignored at their normal 200-case default; the guard can cause conservative extra reads and other creation-event kinds remain unaudited.",
    "- Snapshots copy the transcript and the workspace files of that step (regular files at most 1 MiB, 500 per snapshot; VCS, dependency, build and server state skipped); restoring writes the captured files back, leaving later files alone.",
    "",
    "A turn streams `session.text.delta` / `session.reasoning.delta`, runs tools (`read`, `list`, `glob`, `grep`,",
    "`write`, `edit`, `bash`, `webfetch`) with `permission.asked` for anything not read-only, and settles with",
    "`session.idle` across OpenAI, Anthropic, and Gemini tool-calling protocols, with live `/api/session/active` tracking",
    "and queued compaction that waits for a running turn. Storage is sqlite with keyset-paged transcripts; MCP servers run over stdio, streamable HTTP (with OAuth discovery/PKCE), legacy SSE, and client WebSocket (`/api/experimental/client-mcp`); persistent LSP",
    "servers back edit diagnostics, project diagnostics, hover, definitions, symbols (`lsp` tool + `/api/experimental/lsp/*`). Built-in skills and commands (`opencode`, `report`, `codemode-agents`, `browser`; `init`, `review`, `automation`) and the personal-workspace reference are served from embedded TypeScript text.",
    "",
    "Terminal sockets redeem single-use tickets: `/api/pty/{pty}/connect` carries raw chunks with a cursor meta frame,",
    "and `/api/experimental/persistent-pty/{pty}/connect` carries replay, framed input, resize and exit frames.",
    "",
    "A port extension, outside the generated client: each assistant turn persists a transcript snapshot at step",
    "boundaries under `GET /api/session/{id}/snapshot`, and `POST …/snapshot/{snapshot}/restore` reloads one.",
    "",
]
for group in sorted(groups, key=lambda g: (-len(groups[g]), g)):
    rows = groups[group]
    count = sum(1 for row in rows if row[2])
    lines.append(f"## {group} routes ({count}/{len(rows)})")
    lines.append("")
    for method, path, registered in rows:
        lines.append(f"- [{'x' if registered else ' '}] `{method} {path}`")
    lines.append("")

(ROOT / "docs/port-status.md").write_text("\n".join(lines))
print(f"{done} / {len(endpoints)} routes registered; functional completeness is not implied")
