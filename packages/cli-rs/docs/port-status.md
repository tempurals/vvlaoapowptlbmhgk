# Rust server port status

Generated from `crates/api/src/generated/methods.rs` and the routes `crates/server` serves.

**195 / 195 generated endpoints have registered routes.**

Checkboxes below measure route registration only, not functional or semantic completeness.
The server and agent core run in Rust and embed static skill/command text. Plugin removal edits server and TUI configuration natively; plugin listing combines server inventory with configured and discovered TUI packages in Rust, including accepted cache generations and Git revision display. Uninstall runs natively, preserving data/config/state while stopping services, removing the shared cache and invoking the installation's package manager where supported. Remote access setup and managed-server attachment run natively through opencode-tunnel. Loopback and synthetic-certificate fixtures cover the protocol; public-service and Windows validation remain pending, and storage lacks cross-process writer exclusion. The architecture guide records the remaining tunnel limits. A complete Rust-only CLI/TUI claim is not yet supported: optional TypeScript plugin hosts and delegated plugin add/update/package-check commands still depend on TypeScript. The native server does not load external plugins; plugin inventory/check/update routes remain incomplete. The TypeScript server is also used as a comparison oracle.

Native integration discovery covers 17 integrations and 26 key/environment methods; 14 builtin OAuth/external methods remain unimplemented and unadvertised. Selected stored keys take precedence over environment and configured keys, and supported provider metadata resolves request endpoints. Credential saving and rollback after failed saves are serialized within one App. Coordination across Apps or processes remains unverified. Fixture coverage does not establish full integration or Rust parity.

Session environment uploads validate and replace process-local snapshots used by shell children; empty uploads clear inherited variables, agent bash adds the upstream agent markers, and deletion or process restart clears snapshots. Pending form listings include only pending forms at the requested location or session, including global forms in their creation directory; detail reads retain answered and cancelled state. Known server stubs still discard view acknowledgements, return no workspace usage limits, and provide no persistent-PTY handoff ticket. Native PTY vault recovery does not implement upstream's ticketed handoff protocol.
The legacy `scripts/parity.py` compares filtered shapes, now rejects one-sided empty collections and labels empty fixtures; its counts are not proof of parity.
`scripts/plugin_list_parity.ts` compares 14 CLI cases against the TypeScript CLI: successful output and requests match exactly; error cases compare exit status, empty output, requests and nonempty diagnostics. The existing O50 deviation for non-ASCII collation still applies.
`scripts/uninstall_parity.ts` compares 15 isolated CLI cases, including dry runs, noninteractive refusal, cache cleanup, curl shell edits, five package managers and package-removal failure. Fixture files outside the shared cache are checked for preservation.
`scripts/media_parity.py` uses identical isolated configuration and a mock provider, compares successful image responses and requests exactly, and checks structured error fields without requiring identical diagnostic wording.

## Functional limitations

- Native startup: CLI/TUI service discovery, standalone startup, `serve` and ACP resolve `OPENCODE_SERVER_BIN`, then a sibling or PATH `opencode-server`; `OPENCODE_TS_BIN` cannot select the server. The Rust server implements managed/stdio readiness, stdin leases, channel registration, Basic authentication with ticket redemption, and graceful shutdown.
- Browser HTTP policy: cross-site API navigations and disallowed fetch origins are rejected, configured CORS origins extend upstream defaults, preflight requests work before authentication, and terminal/MCP tickets require the custom request header and an allowed origin. JS plugin runtime detection evaluates `Bun.version` so a native server's numeric version cannot select it as a JavaScript host.
- Image generation: OpenAI/compatible generation and multipart edits, xAI (image/images references), Google `generateContent` with candidate/usage mapping, Z.ai exact sizing, Alibaba messages plus choice images, MiniMax presets and inline/URL results, Meta size hints and output-format MIME, and Cloudflare Workers AI JSON, multipart FLUX.2 and raw-body responses. Inline/URL results, MIME detection, token usage, variants and active keys are shared.
- Chat protocols: OpenAI Chat Completions, OpenAI Responses (`/responses`, text, reasoning summaries, function calls and usage), Anthropic Messages, Gemini `generateContent`, and Amazon Bedrock Converse (`/model/{id}/converse-stream`) text/tool-calling streams. Failed tool calls retain error status in Anthropic and Converse follow-up requests. Converse merges consecutive user text and tool-result blocks in transcript order, strips empty keys recursively from outbound tool inputs while preserving stored history, and validates binary event-stream CRCs, lengths, headers and JSON; partial frames, missing `messageStop`, and service exceptions fail the turn. Usage arriving after `messageStop` is retained, including cache read/write tokens. Bedrock rich-media lowering, cache hints, structured inference options and reasoning-signature/redaction replay remain incomplete.
- Provider transports: bearer tokens for OpenAI-compatible, xAI and Meta endpoints, `x-api-key` for Anthropic and `x-goog-api-key` for Gemini. Azure supports resource/deployment URLs, `api-version`/`queryParams`, `api-key` auth, and Anthropic Foundry `x-api-key`. Bedrock supports bearer tokens from `apiKey` or `AWS_BEARER_TOKEN_BEDROCK`, explicit `bearer`/`sigv4` modes, and SigV4 from configured or environment AWS credentials, regional endpoints and `baseURL` overrides; the full AWS profile/default credential chain remains unported. Google Vertex supports project/location endpoints, OAuth access tokens, cached service-account/authorized-user ADC, and Express-mode `x-goog-api-key`. Other cloud signing transports are not implemented.
- Provider/model overlays: provider and model headers merge case-insensitively, bodies merge deeply and a model's `package` overrides its provider's; the merged values apply to chat, decision, image and video requests. Merged transport settings support whole-request `timeout`, `headerTimeout` (300 s, 600 s for `gemini`/`deepseek` families), `chunkTimeout` (900 s), query parameters, gzip/zstd request encoding, and PEM/file-based mutual TLS. Cancellation interrupts a stalled stream with or without a chunk timeout, including a final cancellation sent before the sender closes; a closed channel without cancellation leaves the response readable. Anthropic and Bedrock preserve all system-message text, including appended session instructions.
- Models: the bundled models.dev v2 catalog supplies opencode's public free chat models and any provider whose environment key is set. Configured providers inherit catalog metadata for models they leave at defaults, and an empty configured model map falls back to the catalog's models; explicit config fields win. The live catalog is fetched at startup, cached with an ETag and refreshed hourly; the bundled snapshot is the fallback, and `/api/model` returns newest-release first.
- Video generation: xAI, OpenRouter, MiniMax H3 and Hailuo (with its file retrieve step), Google Interactions (inline or URI results) and Seedance/Ark job submission, polling and download; completed videos become stored blobs. Requests and polls carry each provider's own body shape, auth header and status mapping.
- Voice sessions: OpenAI live/realtime, xAI realtime and Gemini live engines with WebRTC and WebSocket transports. Configured realtime models are offered when a stored key, configured key or environment variable exists; providers without one list the models.dev voice catalog marked unavailable, fetched once and cached in the data directory with ETag revalidation.
- Browser tunnel: live attachment registration over `/api/experimental/browser/attachment`, ticket issuance through `experimental.browser/tunnel.ticket`, and the single-use header-authenticated binary relay. This registration socket is a Rust extension because the desktop attachment runs out of process; the tunnel route matches upstream.
- Persistent terminals survive server restarts: a vault process holds duplicated PTY masters over a Unix socket with SCM_RIGHTS passing, and the restarted server reclaims them, rebuilding screen/replay from the snapshot; child processes keep running and respond to input after the restart.
- Plugin RPCs: external plugin hosts connect to the server's `rpc-bridge.sock` (in `data`), register an id with the methods they handle, and `POST /api/rpc/{id}/{method}` forwards calls to them; registrations stack per id, so the newest wins and unregistering falls back to the previous host. TUI package-cache resolution skips generations marked rejected after an update rollback.
- The goal command is implemented (`/goal <objective>`, pause, resume, clear) with a round-limited continuation loop and `opencode.goal/get`; interrupted turns pause the goal.
- Credentials, OAuth attempts, automations, shell records (output file and pid included) and goal state persist as owner-only JSON and reload at startup; a shell that outlives the server is watched by pid and reported killed when it exits, and an active goal resumes its round loop.
- LSP has mock tests plus a real rust-analyzer test in the normal suite. Install `rustup component add rust-analyzer` for the pinned toolchain; the test skips when the binary is unavailable.
- Client transcript ordering: delayed assistant-step/model-selection events with unknown positions against a fetched page are deferred until a fresh read establishes server order. Reconnects invalidate in-flight head overlays. Both formerly ignored ordering models pass 5,000 cases and run unignored at their normal 200-case default; the guard can cause conservative extra reads and other creation-event kinds remain unaudited.
- Snapshots copy the transcript and the workspace files of that step (regular files at most 1 MiB, 500 per snapshot; VCS, dependency, build and server state skipped); restoring writes the captured files back, leaving later files alone.

A turn streams `session.text.delta` / `session.reasoning.delta`, runs tools (`read`, `list`, `glob`, `grep`,
`write`, `edit`, `bash`, `webfetch`) with `permission.asked` for anything not read-only, and settles with
`session.idle` across OpenAI, Anthropic, and Gemini tool-calling protocols, with live `/api/session/active` tracking
and queued compaction that waits for a running turn. Storage is sqlite with keyset-paged transcripts; MCP servers run over stdio, streamable HTTP (with OAuth discovery/PKCE), legacy SSE, and client WebSocket (`/api/experimental/client-mcp`); persistent LSP
servers back edit diagnostics, project diagnostics, hover, definitions, symbols (`lsp` tool + `/api/experimental/lsp/*`). Built-in skills and commands (`opencode`, `report`, `codemode-agents`, `browser`; `init`, `review`, `automation`) and the personal-workspace reference are served from embedded TypeScript text.

Terminal sockets redeem single-use tickets: `/api/pty/{pty}/connect` carries raw chunks with a cursor meta frame,
and `/api/experimental/persistent-pty/{pty}/connect` carries replay, framed input, resize and exit frames.

A port extension, outside the generated client: each assistant turn persists a transcript snapshot at step
boundaries under `GET /api/session/{id}/snapshot`, and `POST …/snapshot/{snapshot}/restore` reloads one.

## experimental routes (80/80)

- [x] `GET /api/experimental/session/stats`
- [x] `POST /api/experimental/session/import`
- [x] `GET /api/experimental/session/:sessionID/export`
- [x] `POST /api/experimental/session/:sessionID/skill`
- [x] `POST /api/experimental/session/:sessionID/wait`
- [x] `GET /api/experimental/session/:sessionID/instructions/entries`
- [x] `PUT /api/experimental/session/:sessionID/instructions/entries/:key`
- [x] `DELETE /api/experimental/session/:sessionID/instructions/entries/:key`
- [x] `GET /api/experimental/session/:sessionID/log`
- [x] `POST /api/experimental/generate/text`
- [x] `POST /api/experimental/generate/image`
- [x] `POST /api/experimental/generate/video`
- [x] `GET /api/experimental/generate/video/:id`
- [x] `POST /api/experimental/generate/decisions`
- [x] `GET /api/experimental/voice/models`
- [x] `POST /api/experimental/voice/session`
- [x] `POST /api/experimental/integration/wellknown`
- [x] `PUT /api/experimental/mcp/:server`
- [x] `DELETE /api/experimental/mcp/:server`
- [x] `POST /api/experimental/mcp/:server/connect`
- [x] `POST /api/experimental/mcp/:server/disconnect`
- [x] `POST /api/experimental/client-mcp/token`
- [x] `POST /api/experimental/fs/write`
- [x] `POST /api/experimental/fs/watch`
- [x] `DELETE /api/experimental/fs/watch`
- [x] `GET /api/experimental/skill/:skillID/file/*`
- [x] `GET /api/experimental/session/:sessionID/terminal/read`
- [x] `GET /api/experimental/session/:sessionID/terminal`
- [x] `POST /api/experimental/session/:sessionID/terminal`
- [x] `POST /api/experimental/persistent-pty/shutdown`
- [x] `POST /api/experimental/persistent-pty/handoff`
- [x] `GET /api/experimental/persistent-pty/:ptyID`
- [x] `PUT /api/experimental/persistent-pty/:ptyID`
- [x] `GET /api/experimental/persistent-pty/:ptyID/snapshot`
- [x] `DELETE /api/experimental/persistent-pty/:ptyID`
- [x] `POST /api/experimental/persistent-pty/:ptyID/connect-token`
- [x] `GET /api/experimental/media/:hash`
- [x] `GET /api/experimental/blob`
- [x] `POST /api/experimental/blob`
- [x] `GET /api/experimental/blob/:blobID`
- [x] `GET /api/experimental/blob/:blobID/content`
- [x] `PATCH /api/experimental/blob/:blobID`
- [x] `DELETE /api/experimental/blob/:blobID`
- [x] `GET /api/experimental/browser/tunnel`
- [x] `POST /api/experimental/automation`
- [x] `GET /api/experimental/automation`
- [x] `GET /api/experimental/automation/:automationID`
- [x] `POST /api/experimental/automation/:automationID/pause`
- [x] `POST /api/experimental/automation/:automationID/resume`
- [x] `DELETE /api/experimental/automation/:automationID`
- [x] `GET /api/experimental/artifacts/providers`
- [x] `GET /api/experimental/artifacts`
- [x] `POST /api/experimental/artifacts`
- [x] `GET /api/experimental/artifacts/:artifactID`
- [x] `PATCH /api/experimental/artifacts/:artifactID`
- [x] `DELETE /api/experimental/artifacts/:artifactID`
- [x] `GET /api/experimental/artifacts/:artifactID/view/*`
- [x] `GET /api/experimental/job`
- [x] `POST /api/experimental/job/:id/cancel`
- [x] `GET /api/experimental/machine`
- [x] `POST /api/experimental/machine`
- [x] `DELETE /api/experimental/machine/:name`
- [x] `GET /api/experimental/push`
- [x] `PUT /api/experimental/push/device/:deviceID`
- [x] `DELETE /api/experimental/push/device/:deviceID`
- [x] `PATCH /api/experimental/push/device/:deviceID`
- [x] `PUT /api/experimental/push/device/:deviceID/session/:sessionID`
- [x] `DELETE /api/experimental/push/device/:deviceID/session/:sessionID`
- [x] `PUT /api/experimental/push/session/:sessionID`
- [x] `DELETE /api/experimental/push/session/:sessionID`
- [x] `PUT /api/experimental/push/settings`
- [x] `POST /api/experimental/space/write`
- [x] `POST /api/experimental/space/sync`
- [x] `POST /api/experimental/space/subscribe`
- [x] `POST /api/experimental/space/unsubscribe`
- [x] `POST /api/experimental/space/reset`
- [x] `GET /api/experimental/migration/v1`
- [x] `GET /api/experimental/usage/limits`
- [x] `GET /api/experimental/flag`
- [x] `PATCH /api/experimental/config`

## session routes (39/39)

- [x] `GET /api/session`
- [x] `POST /api/session`
- [x] `GET /api/session/active`
- [x] `GET /api/session/:sessionID`
- [x] `DELETE /api/session/:sessionID`
- [x] `POST /api/session/:sessionID/fork`
- [x] `POST /api/session/:sessionID/agent`
- [x] `POST /api/session/:sessionID/model`
- [x] `PATCH /api/session/:sessionID`
- [x] `POST /api/session/:sessionID/move`
- [x] `POST /api/session/:sessionID/prompt`
- [x] `POST /api/session/:sessionID/command`
- [x] `POST /api/session/:sessionID/synthetic`
- [x] `POST /api/session/:sessionID/shell`
- [x] `POST /api/session/:sessionID/compact`
- [x] `POST /api/session/:sessionID/revert/stage`
- [x] `DELETE /api/session/:sessionID/revert`
- [x] `POST /api/session/:sessionID/revert/commit`
- [x] `GET /api/session/:sessionID/context`
- [x] `GET /api/session/:sessionID/diff`
- [x] `GET /api/session/:sessionID/inbox`
- [x] `DELETE /api/session/:sessionID/inbox/:inboxID`
- [x] `PATCH /api/session/:sessionID/inbox/:inboxID`
- [x] `POST /api/session/:sessionID/generate`
- [x] `POST /api/session/:sessionID/interrupt`
- [x] `POST /api/session/:sessionID/background`
- [x] `GET /api/session/:sessionID/message/:messageID`
- [x] `GET /api/session/:sessionID/form`
- [x] `POST /api/session/:sessionID/form`
- [x] `GET /api/session/:sessionID/form/:formID`
- [x] `POST /api/session/:sessionID/form/:formID/reply`
- [x] `DELETE /api/session/:sessionID/form/:formID`
- [x] `PUT /api/session/:sessionID/environment`
- [x] `POST /api/session/:sessionID/view`
- [x] `GET /api/session/:sessionID/message`
- [x] `POST /api/session/:sessionID/permission`
- [x] `GET /api/session/:sessionID/permission`
- [x] `GET /api/session/:sessionID/permission/:requestID`
- [x] `POST /api/session/:sessionID/permission/:requestID/reply`

## integration routes (11/11)

- [x] `GET /api/integration`
- [x] `GET /api/integration/:integrationID`
- [x] `POST /api/integration/:integrationID/connect/key`
- [x] `POST /api/integration/:integrationID/connect/external`
- [x] `POST /api/integration/:integrationID/connect/oauth`
- [x] `GET /api/integration/:integrationID/connect/oauth/:attemptID`
- [x] `POST /api/integration/:integrationID/connect/oauth/:attemptID/complete`
- [x] `DELETE /api/integration/:integrationID/connect/oauth/:attemptID`
- [x] `POST /api/integration/:integrationID/connect/command`
- [x] `GET /api/integration/:integrationID/connect/command/:attemptID`
- [x] `DELETE /api/integration/:integrationID/connect/command/:attemptID`

## pty routes (6/6)

- [x] `GET /api/pty`
- [x] `POST /api/pty`
- [x] `GET /api/pty/:ptyID`
- [x] `PUT /api/pty/:ptyID`
- [x] `DELETE /api/pty/:ptyID`
- [x] `POST /api/pty/:ptyID/connect-token`

## vcs routes (6/6)

- [x] `POST /api/vcs/init`
- [x] `GET /api/vcs`
- [x] `GET /api/vcs/base`
- [x] `GET /api/vcs/status`
- [x] `GET /api/vcs/branch`
- [x] `GET /api/vcs/diff`

## credential routes (5/5)

- [x] `GET /api/credential`
- [x] `POST /api/credential`
- [x] `PATCH /api/credential/:credentialID`
- [x] `POST /api/credential/:credentialID/activate`
- [x] `DELETE /api/credential/:credentialID`

## shell routes (5/5)

- [x] `GET /api/shell`
- [x] `POST /api/shell`
- [x] `GET /api/shell/:id`
- [x] `GET /api/shell/:id/output`
- [x] `DELETE /api/shell/:id`

## permission routes (4/4)

- [x] `GET /api/permission/request`
- [x] `GET /api/permission/saved`
- [x] `PATCH /api/permission/saved/:id`
- [x] `DELETE /api/permission/saved/:id`

## plugin routes (4/4)

- [x] `GET /api/plugin`
- [x] `GET /api/plugin/gui`
- [x] `POST /api/plugin/check`
- [x] `POST /api/plugin/update`

## worktree routes (4/4)

- [x] `GET /api/worktree`
- [x] `POST /api/worktree`
- [x] `DELETE /api/worktree`
- [x] `POST /api/worktree/refresh`

## debug routes (3/3)

- [x] `POST /api/debug/heap-dump`
- [x] `GET /api/debug/location`
- [x] `DELETE /api/debug/location`

## fs routes (3/3)

- [x] `GET /api/fs/read/*`
- [x] `GET /api/fs/list`
- [x] `GET /api/fs/find`

## agent routes (2/2)

- [x] `GET /api/agent`
- [x] `GET /api/agent/:agentID`

## config routes (2/2)

- [x] `GET /api/config`
- [x] `GET /api/config/shell`

## location routes (2/2)

- [x] `GET /api/location`
- [x] `POST /api/location/reload`

## mcp routes (2/2)

- [x] `GET /api/mcp`
- [x] `GET /api/mcp/resource`

## model routes (2/2)

- [x] `GET /api/model`
- [x] `GET /api/model/default`

## project routes (2/2)

- [x] `GET /api/project`
- [x] `PATCH /api/project/:projectID`

## provider routes (2/2)

- [x] `GET /api/provider`
- [x] `GET /api/provider/:providerID`

## websearch routes (2/2)

- [x] `GET /api/websearch/provider`
- [x] `POST /api/websearch`

## command routes (1/1)

- [x] `GET /api/command`

## connect routes (1/1)

- [x] `GET /auth/connect/:code`

## event routes (1/1)

- [x] `GET /api/event`

## form routes (1/1)

- [x] `GET /api/form`

## info routes (1/1)

- [x] `GET /api/info`

## pair routes (1/1)

- [x] `POST /api/pair`

## reference routes (1/1)

- [x] `GET /api/reference`

## rpc routes (1/1)

- [x] `POST /api/rpc/:rpcID/:method`

## skill routes (1/1)

- [x] `GET /api/skill`
