# Port notes — TUI integration

`opencode-native` (the upstream Rust TUI) runs against `opencode-server` and a prompt typed into its composer reaches
the server, runs a turn, and is stored:

```sh
POST /api/session/{id}/prompt -> 200
GET  /api/session/{id}/message?limit=20&order=desc -> 200   # user message + assistant answer
```

The assistant's text, its reasoning summary, its tool calls and the permission dialog all render. The missing piece
was the event order (below).

## What it took (all fixed, all pinned)

| Symptom | Cause | Fix |
|---|---|---|
| `missing field 'canonical'` | `/api/project` lacked it; `ProjectTime` is **i64** ms | full `Project` shape |
| `UnexpectedStatus: 404` ×4 | `GET /api/session/active` missing | `{data:{}}` |
| 404s: form, job, terminal, rpc | boot surface gaps | `{data:[]}` / `{output:null}` |
| `GET /api/mcp/resource` 404 | missing | empty catalog |
| stream dropped: `missing field 'version'` | `SessionCreatedData.version` is a **schema version string**, not the event's | `data.version: "1"` |
| refresh: `missing field 'data'` | `session.create/get/fork/prompt` and `revert.stage` reply in **`data` mode** | wrapped in `{"data": …}` |
| prompt never sent | `PUT /api/session/{id}/environment` 404 aborted the submit | 204 |
| prompt never sent (next) | `POST /api/session/{id}/model` 404 aborted it again | updates the session, 204 |

`crates/api/tests/all/event_decode.rs` decodes every frame a turn publishes through the client's generated types
(`server.connected`, `session.created`, `session.text.delta`, `session.idle`, `session.status`) and pins the
`session.created` schema-version failure.

## The reader was never the problem

A capture of `/api/event` during a prompt held nine frames, and each decodes through the client's generated `V2Event`:

```
server.connected | session.created | 5 × session.text.delta
| session.message.content.updated | session.idle
```

A paired instrumentation run showed the reader flushing and the store receiving:

```
PORTDBG timer fired        3
PORTDBG flush entry        pending=1  then pending=7
PORTDBG batch recv         len=1      then len=7
```

So batches reach `connection::run`. The TUI still rendered only the user's message because the **store dropped the
deltas**: `edit_text` appends to a text part of an assistant message that must already exist, and the server never
announced either the message or the part. The reader, the flush schedule and the SSE framing were correct all along.
(The older `missing field sessionID` disconnect entries came from a stale build; a fresh capture decodes every frame.)

## A turn announces the message, then the part, then the deltas

The client creates the assistant message from `session.step.started`, the text part from `session.text.started`, and
only then can `session.text.delta` append. Tools follow the same shape: `session.tool.input.started`,
`...input.ended`, `...called`, `...success` / `...failed`. `session.execution.started` / `...succeeded` drive the
busy state and the idle marker.

`crates/server/src/turn.rs` now publishes, per turn:

1. `session.execution.started`
2. per round: `session.step.started` (agent, `{id, providerID}`, started)
3. `session.text.started` -> `session.text.delta`* -> `session.text.ended` (the part's whole text)
4. `session.reasoning.started` -> `session.reasoning.delta`* -> `session.reasoning.ended`
5. per tool call: `input.started`, `input.ended`, `called`, then `success` or `failed`
6. `session.step.ended` (finish, tokens)
7. `session.execution.succeeded`, `session.idle`

Pinned by `crates/server/src/main.rs::wire::a_turn_publishes_the_variants_the_client_applies`, which decodes every event
through `opencode_api_types::V2Event` in the order above.

Verified in the TUI (tmux capture):

```
  Say hi in three words.
     Hi there friend.
     Build · flama/deepseek-v4.1-flash-1017 · 1.9s
```

and with a tool round plus a permission approval:

```
  Use the list tool to list this directory.
     I'll list the project root directory.
     + 1 thought, 1 tool
     The list tool returned no output. Let me verify with another approach.
     + 1 command, 1 thought
     The directory is empty.
     Build · flama/deepseek-v4.1-flash-1017 · 23.4s
```

`crates/api/src/events.rs::a_delta_after_a_quiet_gap_reaches_the_batches` still pins the reader's flush schedule: with
a 60 s idle timeout the deltas arrive, with 60 ms the quiet stream is reconnected and they are dropped.

## Sessions name themselves

`prompt` starts a title request when the session has none; the answer is stored and published as `session.renamed`.
The TUI tab follows the event:

```
GET /api/session/{id} -> "title": "Three Word Greeting Request"
tab: Three-Word Greeting Reques…
```

## Diff and terminal panes

`GET /api/vcs/base` reports the repository's default branch at its merge base with HEAD. `/api/vcs/diff` serves
`working` (HEAD against the worktree, plus untracked files), `branch` (the base against the worktree, untracked
included) and `committed` (`base..HEAD`). `/api/vcs/status` is the same file list without patches, and
`/api/session/{id}/diff` answers the viewer's "Last turn" source with the working tree, since no per-turn snapshots are
kept yet.

```
curl ".../api/vcs/diff?mode=working"
  modified tracked.txt +2 -1
  added    new.txt     +2 -0
curl ".../api/vcs/diff?mode=branch&base=<merge-base>"
  added    feature.txt +1 -0
  modified tracked.txt +2 -1
  added    new.txt     +2 -0
```

The viewer itself (`/diff` in the composer):

```
  All · vs master        0/3   feature.txt   +1 -0
  ≡ new.txt                A   untracked line
  ≡ tracked.txt            M   one / two / TWO / three / four
```

Shells: `POST /api/shell` starts `$SHELL -c <command>` with stdout and stderr redirected to a file, emits
`shell.created`, polls for the exit (killing at `timeout`), and emits `shell.exited`. `GET /api/shell/{id}/output`
reads by byte cursor, `GET /api/shell/{id}` keeps working after the exit, and `DELETE` kills and emits `shell.deleted`.
In the TUI, `session.child.first` (Down) opens the composer's Shell tab and Enter opens the output dialog:

```
  Shell output                                              Running  esc
  for i in 1 2 3; do echo tick; sleep 1; done; echo still-running; sleep 60
  tick
  tick
  tick
  still-running
```

Pinned by `wire::shell_events_match_the_generated_types` and `wire::patches_match_the_generated_file_diff`.

## The bash tool runs through the shell manager

A `bash` call no longer spawns an anonymous subprocess. It uses `start_shell`, so the same record serves the transcript
row, the tool view and the terminal pane:

```
session.shell.started   shell {id, command, status: running, metadata: {sessionID}}
session.tool.progress   metadata {shellID}          (the tool view polls /api/shell/{id}/output)
session.shell.ended     shell {status: exited, exit, time.completed}, output {output, cursor, size}
session.tool.success    the truncated output
```

The shell row is also written to the server transcript (`Message::Shell`, finished with `Store::finish_shell`), so it
replays on reload:

```
GET /api/session/{id}/message
shell sh_5040… exited {"output":"reload-ok\n","cursor":10,"size":10,"truncated":false}
```

Reopening the session (`-s <id>`) renders the same rows:

```
  Use the bash tool to run exactly: echo reload-ok
     reload-ok
     + 1 command
  $ echo reload-ok
  reload-ok
```

While a tool shell runs, the composer's Shell tab and the output dialog follow it live:

```
  Subagents  Shell  Terminals
  echo begin; sleep 4; echo middle; sleep 4; echo end

  Shell output                                    Running  esc
  echo begin; sleep 4; echo middle; sleep 4; echo end
  begin
  middle
```

`session.tool.progress` carries `metadata.shellID`, which is what `crates/tui/src/routes/session/tools/shell.rs` reads
to poll the same file.

## Worktrees, credentials and plugins

Worktrees are real `git worktree` operations. `GET /api/worktree` lists the porcelain output, `POST /api/worktree`
adds one (creating the branch unless it exists, or checking the existing one out, into `<parent>/.opencode/worktrees/
<name>` when no directory is given), `DELETE` removes it with `--force` when asked, and `POST /api/worktree/refresh`
prunes stale records.

```
GET  /api/worktree            -> [{"directory":"/data/gitprobe"}]
POST /api/worktree {"name":"probe"}
                              -> {"directory":"/data/.opencode/worktrees/probe"}
GET  /api/worktree            -> two entries
DELETE ...?directory=…&force=true -> 204
GET  /api/worktree            -> [{"directory":"/data/gitprobe"}]
POST /api/worktree/refresh    -> 204
```

Credentials are in-memory `CredentialEntry` documents (no secret store yet): create deactivates the integration's
other credentials when `activate` is true, update renames, activate switches, delete forgets.

```
POST /api/credential {"integrationID":"flama","label":"test key",
                      "value":{"type":"key","key":"sk-test"},"activate":true}
  -> {"data":{"id":"crd_b572…","integrationID":"flama","label":"test key","active":true,
              "value":{"type":"key","key":"sk-test"}}}
PATCH /api/credential/{id} {"label":"renamed"} -> 204
POST  /api/credential/{id}/activate            -> 204
DELETE /api/credential/{id}                    -> 204, list now {"data":[]}
```

Plugins: this server loads no external plugins, so `POST /api/plugin/check` answers an empty list,
`POST /api/plugin/update` is accepted, and `GET /api/plugin/gui?id=…` is a 404 for a plugin that is not there.

Pinned by `wire::worktree_credential_and_plugin_shapes_match_the_generated_types` (key, OAuth and external
credential variants; worktree, check and bundle documents).

## Config reload, project fields, websearch and debug

`POST /api/location/reload` re-reads the config file into the app's `RwLock<Config>`; every catalog reader takes a
clone. Verified by adding a probe provider to the config, reloading, and restoring it:

```
providers after insert:   ['flama', 'reloadprobe']
providers after restore:  ['flama']
```

`PATCH /api/project/{id}` keeps `name`, `icon`, `commands` and `canonical` overrides in memory and returns the merged
project; `GET /api/project` serves them.

Websearch lists a keyless DuckDuckGo provider and parses its HTML result page into `WebSearchResult` documents
(redirect targets `uddg=` percent-decoded, highlight tags stripped). From this host DuckDuckGo answers with its
anomaly page, which the handler reports rather than returning an empty list:

```
POST /api/websearch {"query":"rust programming language"} -> 502
{"error":"duckduckgo blocked the search request"}
```

The parser itself is pinned by `wire::duckduckgo_results_parse_into_the_generated_type` on a fixed page.

Debug: `GET /api/debug/location` serves the one location, `DELETE` evicts it (404 for another directory), and
`POST /api/debug/heap-dump` writes a process-memory summary and returns it:

```
{"path":"/tmp/opencode/heap/heap-110413-1796142199038.json","pid":110413,
 "memory":{"rss":11157504.0,"heapTotal":12148736.0,"heapUsed":11157504.0,"external":0.0,"arrayBuffers":0.0}}
```

There is no V8 heap in Rust: the numbers are `/proc/self/status` `VmRSS`/`VmData`/`VmSwap`, named as the wire fields
expect.

## Pairing, skills and terminals

Pairing is a real single-use code: `POST /api/pair` mints one for five minutes, `GET /auth/connect/{code}` spends it.

```
{"code":"7DBBFCC3","expires_in":300}
GET /auth/connect/7DBBFCC3 -> {"token":"tok_fb0aa4497b976a0a20220660"}
GET /auth/connect/7DBBFCC3 -> 404
```

Skills are discovered under `<project>/.opencode/skill[s]/<id>/SKILL.md` and the config directory, with the
frontmatter split from the body. `GET /api/experimental/skill/{id}/file/*` serves a file inside the skill directory
and refuses anything that escapes it.

```
GET /api/skill -> [('demo','Demo Skill','A demo skill for the port','.../demo/SKILL.md')]
GET /api/experimental/skill/demo/file/SKILL.md     -> the file
GET /api/experimental/skill/demo/file/%2e%2e%2f…   -> 404
```

Terminals run on a real PTY (`rustix` `openpt`/`grantpt`/`unlockpt`/`ptsname`, the child on the slave side, the
master read into a text screen):

```
POST /api/experimental/session/{id}/terminal
  {"command":"/bin/sh","args":["-c","echo hello-terminal; sleep 3"],"title":"Probe"}
GET  .../terminal/read
  {"screen":{"text":"hello-terminal\n","cols":80,"rows":24,"cursor":{"x":0,"y":23}}}
GET  .../terminal                  -> the running record
PUT  /api/experimental/persistent-pty/{id} {"title":"Renamed","size":{"cols":100,"rows":30}}
  -> userTitle "Renamed", size 100x30
GET  .../persistent-pty/{id}       -> status "exited" after the process ends
DELETE ...                         -> 204, then GET 404
```

A separate vault process owns duplicated master descriptors, so terminals keep running when the server restarts.
`opencode-server --pty-daemon <socket>` listens on a Unix socket with newline-framed JSON plus SCM_RIGHTS descriptor
passing: `handoff {id,info,session}` stores a duplicate, and `reclaim {id}` returns it. On startup the server reclaims
every vaulted terminal, rebuilds its screen/replay from the snapshot, and resumes reading the master. Deleting or
shutting down a terminal forgets its vault entry. A terminal therefore survives a server kill while its child keeps
running, and `GET /api/pty` reports it as `running` again after the restart.

## Voice sessions

`GET /api/experimental/voice/models` offers the configured `realtime` models of each provider that has a usable
credential (active stored key, configured `apiKey`, or the provider's environment variable): openai-live and
openai-realtime from OpenAI, xai-realtime from xAI, gemini-live from Google, with OpenCode's hosted GPT-Live when an
`opencode` provider is configured. The first offered model is `default`.

A provider without a credential lists the models.dev voice catalog instead, marked `"available": false`: realtime
models whose modalities include speech and whose tools capability is supported, newest first, filtered by the engine's
API (`live`, `realtime`, `bidi-generate-content`). The catalog is `models.dev`'s v2 API, fetched at most hourly and
cached under `<data>/opencode/models.dev.json` with its ETag; a failed refresh serves the stale copy. A configured
model is offered only when the catalog knows it as a voice for that API (or when no catalog entry exists).

`POST /api/experimental/voice/session` starts one and returns its transport:

```
{"model":"gpt-realtime","session":{"voice":"marin"},"transport":{"type":"webrtc","sdp":"v=0","dcid":4}}
  -> {"data":{"transport":{"type":"webrtc","sdp":"<answer>"}}}                      (multipart to /realtime/calls)
{"model":"grok-voice","transport":{"type":"websocket"}}
  -> {"data":{"transport":{"type":"websocket","url":"wss://api.x.ai/v1/realtime?model=…","token":"…","expiresAt":…}}}
```

`openai-live` posts to `/live/sessions`, `gemini-live` exchanges its key for a constrained-websocket auth token at
`/auth_tokens`, and both websocket engines redeem `/realtime/client_secrets`. A model this server does not offer
answers 400 `InvalidRequestError`; a provider failure answers 503 `ServiceUnavailableError` with its service.

## Filesystem write and watch

`POST /api/experimental/fs/write` takes the raw body and writes it to `path`, absolute or relative to the location
(`location[directory]` in the query, else the project), creating parents:

```
POST ".../fs/write?path=probe-write.txt" --data-binary "hello from write"
  -> {"location":{"directory":"/data/gitprobe"},"data":{"path":"/data/gitprobe/probe-write.txt"}}

POST ".../fs/write?location%5Bdirectory%5D=/data/gitprobe&path=sub/nested.txt" --data-binary "nested"
  -> {"data":{"path":"/data/gitprobe/sub/nested.txt"}}
```

`POST /api/experimental/fs/watch` starts a `notify` watcher and publishes `filesystem.changed` for what it sees;
`DELETE` drops the watcher. Verified against a live stream:

```
watch {"path":"."} -> 204
write watched.txt  -> events: ("watched.txt", "add"), ("watched.txt", "change")
unwatch            -> 204
write after-unwatch.txt -> events before=2 after=2
```

## Blobs and media

Blobs are content-addressed on disk: `<data>/blobs/<sha1>` holds the bytes and `<sha1>.json` the metadata. `POST`
takes the raw body (the blob id is the content hash), `GET .../content` and `GET .../media/{hash}` return the bytes
with the stored MIME type, `PATCH` renames or sets metadata, `DELETE` drops both files, and `GET` lists newest first
with a keyset cursor.

```
POST .../blob?name=pic.png --data-binary @/tmp/pic.png
  -> {"data":{"type":"image","id":"a3ad9759…","mime":"image/png","bytes":17.0,"name":"pic.png",
              "time":{"created":…,"updated":…}}}
GET  .../blob/a3ad9759…/content   -> same bytes, content-type image/png
GET  .../media/a3ad9759…          -> same bytes
GET  .../blob?limit=1             -> one page + {"cursor":{"next":"5cb138…"}}
GET  .../blob?limit=1&cursor=…    -> next page + {"cursor":{"previous":…,"next":…}}
PATCH .../blob/{id} {"name":"renamed.md","metadata":{"tag":"demo"}}
DELETE .../blob/{id}              -> 204; GET -> 404
```

MIME comes from the name's extension, else from the first bytes (PNG/JPEG/GIF/PDF signatures). Blob ids are validated
as 40 hex characters before touching the disk, so an id cannot traverse out of the store.

## Compaction, automations and jobs

`POST /api/session/{id}/compact` answers immediately with the `SessionInboxCompaction` row, then summarises the
conversation through the default model and publishes the compaction events; the summary is stored as a transcript row:

```
session.compaction.started x1, session.compaction.delta x1, session.compaction.ended x1
transcript: compaction completed "## Conversation Summary …"
```

Automations are scheduled in process. `every` and relative `at` triggers are supported; `cron`/`event` triggers and
`code` actions answer 400 rather than pretending. `shell` and `prompt` actions run.

```
POST /api/experimental/automation
  {"name":"tick","trigger":{"type":"every","every":"2 seconds"},
   "action":{"type":"shell","command":"echo tick"}}
after 5 s: status active, runCount 2, lastOutcome fired, lastOutput "tick\n"
pause:     runCount 2 -> 2 over six seconds
resume:    runCount 3
delete:    204, then GET 404
```

Jobs are the session's shells; cancelling one stops it, and `kind`/`status` filters narrow the list:

```
GET  /api/experimental/job?sessionID=…          -> [{"kind":"shell","id":"sh_…","status":"running",…}]
GET  …?status=completed                          -> exited shells with exit code 0
POST /api/experimental/job/{id}/cancel           -> 204, list is []
```

Shell records, their output files and their pids persist to `<data>/opencode/shells.json`; goals persist to
`goals.json`. After a restart a shell whose pid still lives is listed running again and watched until the pid
disappears, while goals recorded active resume their round loop. Deleting a restored shell kills the pid.

Pinned by `wire::compaction_automation_and_job_shapes_match_the_generated_types` (all four compaction events, the
inbox row, `AutomationInfo` and `JobInfo`).

## OpenAI Responses

`provider::kind_for` routes the `openai`, `xai` and `meta` packages (and any `/responses` entrypoint) to the Responses
API. `provider::stream` builds `input` items from the transcript (developer message, user `input_text`, assistant
`output_text` plus replayed `function_call` items, and `function_call_output` results), sends `stream: true`,
`store: false` and `include: ["reasoning.encrypted_content"]`, and lowers tool declarations to function tools.
`responses_chunks` maps `response.output_text.delta`, reasoning summary deltas, function-call argument deltas and the
completed event's usage. Pinned by `responses_events_carry_text_reasoning_tool_calls_and_usage` and the `responses` case
in `scripts/image_protocol_parity.py`, which compares the provider request and public result with the TypeScript server.

## Bedrock Converse framing and stream termination

Bedrock chat requests use `/model/{percent-encoded-id}/converse-stream`, native Converse message/tool blocks,
SigV4 authentication and binary event-stream responses. Gateway path prefixes and query strings are preserved.
The decoder checks both CRCs, validates frame/header lengths and JSON, and reports service error/exception frames.
An incomplete frame or a clean EOF without `messageStop` fails instead of returning a successful partial answer.
`messageStop` precedes usage metadata on real streams, so the reader consumes through EOF before finishing.
All system-message text is retained as ordered blocks in Bedrock and Anthropic requests, including session
instructions appended after the conversation; empty system blocks are omitted. Cancellation also observes a
final `true` value when its sender closes while a read is pending.

Frame parsing borrows each complete frame and drains the consumed prefix once per network chunk, avoiding a
frame copy and repeated shifting for coalesced responses. Tests cover arbitrary byte boundaries, malformed
preludes/headers, checksum failures, truncation, exceptions and delayed post-stop usage. Stream cancellation tests
cover enabled/disabled chunk timeouts and a closed cancellation sender.

Rich-media lowering, cache hints, structured inference options and reasoning-signature/redaction replay remain
separate parity work. Bedrock bearer authentication accepts a configured `apiKey`, falling back to
`AWS_BEARER_TOKEN_BEDROCK`, before SigV4 credentials. Explicit `auth: "sigv4"` ignores the ambient bearer token
and rejects a configured API key; `auth: "bearer"` requires a token. The full AWS profile/default credential
chain remains unported; configured static credentials and AWS key environment variables are supported.
`scripts/port_status.py` now owns these capability statements and the corrected LSP/transport statements;
regenerating the report must not resurrect previously fixed limitations.

Verification logs on the instabox: `/data/verification/bedrock-resume/verified-results.json` and sibling logs.
The release workspace run passed 2,498 tests across 58 suites (31 ignored); the core library passed 106 tests,
and its three ignored performance checks also passed when explicitly selected. Clippy with `-D warnings`, fmt,
the dependency graph gate and the server build exited zero. Controlled media cases passed 12/12, image/chat
protocol cases 20/20 (including signed Bedrock Converse on both servers), and video cases 7/7. GET shape parity
passed 37/37 on retry after the initial catalog race (35/37); these shape checks do not prove semantic parity.
Performance measurements: 100,000 provider deltas in 38.8 ms; 10,000 transcript appends in 204.7 ms; a 500-row
page in 0.82 ms; glob/grep over 1,000 files in 0.89/2.40 ms. These are single-run measurements, not speedup claims.

## Transport policy, Azure and Bedrock

Settings that decide how a request travels are read from the provider and model `settings` (the model's overlaid on
the provider's) rather than from a provider package:

```
"settings": { "timeout": 60000, "headerTimeout": 120000, "chunkTimeout": 900000,
              "query": { "trace": "1" }, "apiVersion": "2024-10-21" }
```

- `timeout` bounds the whole request, `headerTimeout` the wait for response headers, `chunkTimeout` the gap between
  streamed chunks; `false` disables a phase, and an absent `headerTimeout` defaults to 300 s (600 s for `gemini` and
  `deepseek` families) while `chunkTimeout` defaults to 900 s.
- `query` and Azure's flat `queryParams`/`apiVersion` append parameters; the path is inserted before an existing
  query, so `…/openai/v1?api-version=v1` plus `/chat/completions` becomes `…/openai/v1/chat/completions?api-version=v1`.

Azure is selected by package, name, or endpoint. A `resourceName` becomes `https://{name}.openai.azure.com/openai`
(`…/v1` unless the caller supplied a custom `baseURL` host or asked for `useDeploymentBasedUrls`), the key travels as
`api-key`, and Anthropic Messages on Foundry uses `https://{name}.services.ai.azure.com/anthropic/v1` with `x-api-key`.

Amazon Bedrock signs each request with SigV4 over the exact JSON bytes. The canonical request, path encoding, query
sorting and signed-header set match `aws4fetch` 1.0.20 — the package the TypeScript provider signs with — and a test
pins the signature of three signed requests against its output. Credentials come from `settings.credentials` or
`AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN`, the region from `region`/`AWS_REGION`/
`AWS_DEFAULT_REGION`, and `baseURL` overrides the regional runtime host.

## Google Vertex

Vertex speaks the Gemini shape on a URL that carries the project and location, so the endpoint is built rather than
configured:

```
location "global"          -> https://aiplatform.googleapis.com/v1beta1/projects/{p}/locations/global/publishers/google
location "eu" | "us"       -> https://aiplatform.{location}.rep.googleapis.com/…
location "europe-west4"    -> https://europe-west4-aiplatform.googleapis.com/…
model "endpoints/123"      -> …/locations/{location}            (no /publishers/google)
```

Credentials resolve in this order: `settings.accessToken`, Express-mode `apiKey` (explicit, or `GOOGLE_VERTEX_API_KEY`
when neither `project` nor `location` is configured), then Application Default Credentials. ADC reads
`GOOGLE_APPLICATION_CREDENTIALS`, `settings.credentialsFile`, or `application_default_credentials.json` under
`CLOUDSDK_CONFIG`/`~/.config/gcloud`; a `service_account` document is signed into an RS256 JWT and exchanged at its
`token_uri`, and an `authorized_user` document is refreshed there. The token is cached per credential file until a
minute before it expires. The JWT signature is pinned against `node:crypto`'s RS256 over the same claims, and the
refresh path is pinned by a mock token endpoint that must be called once across two requests.

## Body encoding and mutual TLS

Two more settings decide how the bytes travel:

```
"settings": { "encoding": "gzip", "tls": { "cert": "{file:~/.config/gateway/client.pem}",
                                           "key": "{file:~/.config/gateway/client.key}" } }
```

`encoding` compresses the JSON body before it is sent and adds `content-encoding: gzip` (or `zstd`), at the default
level, dropping to gzip level 1 above 2 MiB as the client does; `none`, an unknown value, or a compression failure
sends plain JSON. The test asserts the server receives gzip's `1f 8b` magic and can inflate the body back to the exact
request JSON.

`tls` builds a client that presents the certificate for mutual TLS: the certificate and key parse into a rustls
identity, the rest of the configuration stays the shared one (ring, HTTP/1.1, the platform roots), and the resulting
client is cached by the PEM text. A test generates a CA, a server certificate and a client certificate, runs a TLS
server that requires a client certificate, and completes a request through it — proving the identity is actually
presented, not just parsed.

## Bundled model catalog

`crates/core/assets/models.json` is the models.dev v2 snapshot the TypeScript client ships. `catalog::Catalog::load`
fetches the live catalog (chat, decision, image, video, realtime, embedding and transcription), caches it under
`<data>/opencode/catalog.json` with its ETag, reuses a cache younger than an hour, and falls back to the cache then the
bundled snapshot. `/api/model` orders entries by newest release, as the client's available list does. `Config::merge_catalog`
adds the `opencode` provider with its free, non-deprecated
models and a `public` key when `OPENCODE_API_KEY` is absent, and adds any other provider only when one of its environment
keys is set. Catalog models carry their recommended API's package and base URL, modalities, limits, cost, release time,
compatibility and reasoning variants (Responses variants add an automatic summary and encrypted reasoning). Configured
providers keep their explicit package and base URL; their model entries are
enriched from the catalog only where the config left defaults (name, family, release, cost, compatibility, reasoning
variants, limits and capabilities), and a provider entry with no models inherits the catalog's model list. Explicit
config fields always win. Pinned by `catalog::tests` and `config::tests::the_catalog_adds_public_free_models_and_credentialed_providers_only`.

## Provider and model overlays

`crates/core/src/config.rs` merges the provider's `headers`, `body` and `package` with the model's own before a
request is built: headers win case-insensitively, body records merge deeply, and the model's package replaces the
provider's for protocol routing. Chat/decision requests apply the merged body and headers in `provider::stream`, image
requests in `media`/`image_protocols`, and video submissions and polls carry the merged headers (the body merge happens in
`video::body`). `scripts/image_protocol_parity.py` includes `overlays` and `chat-overlays` cases that compare the merged
provider request and public result against the TypeScript server; `scripts/video_parity.py` does the same for video.

## Image protocols

`POST /api/experimental/generate/image` picks a protocol from the provider package and base URL:
`crates/core/src/image_protocols.rs` holds each body builder, path, auth header, sizing rules and response mapping.

```
openai / openai-compatible  /images/generations, /images/edits   bearer, multipart edits
xai                         /images/generations, /images/edits    bearer, one image or images[] data URLs
google                      /models/{id}:generateContent          x-goog-api-key, inlineData parts
zai                         /images/generations                   bearer, exact WIDTHxHEIGHT
alibaba                     /services/aigc/multimodal-generation/generation  bearer, messages + parameters
minimax                     /image_generation                     bearer, presets or exact width/height
meta                        /images/generations, /images/edits    bearer, size hint from aspect
cloudflare-workers-ai       /ai/run/{id}                          bearer, JSON or FLUX.2 multipart
```

Google maps candidate inline data, finish reasons (content-filter stops become a `content_filter` failure), usage token
counts and candidate metadata; Z.ai and Alibaba download their URL results; MiniMax distinguishes `base_resp` failures and
inline base64 from URLs; Meta uses the response `output_format` for the image MIME; Cloudflare reads raw image bodies as
well as the Run API envelope. Pinned by `image_protocols::tests` and `scripts/image_protocol_parity.py`, which compares
each submission body, headers, result body and downloaded bytes against the TypeScript server.

## Video protocols

`POST /api/experimental/generate/video` picks a protocol from the configured provider and model:
`crates/core/src/video.rs` holds the body builders, submit fields, poll paths and status maps.

```
xai                 /videos/generations              request_id   image/last_frame/reference_images, generate_audio
openrouter          /videos                          id           frame_images, input_references, 2k -> 2K
minimax (H3)        /v2/video_generation             task_id      content items with roles, ratio 16:9 default
minimax (Hailuo)    /v1/video_generation             task_id      first/last frame + subject_reference, then files/retrieve
google-interactions /interactions                    id           input media + response_format {type: video}, background
seedance (Ark)      /contents/generations/tasks      id           content items, ratio adaptive for auto
```

`GET .../generate/video/{id}` polls the protocol's path with its token and maps the provider's statuses: running,
completed (a URL that is downloaded, or inline base64 from Google), failed/expired, or cancelled. OpenRouter and Google
downloads carry the API key; Hailuo's task names a `file_id` whose `download_url` needs a second call. Every completed
video becomes a blob. Pinned by `video::tests` (bodies, tokens, status mapping) and the server tests
`video_tests::openrouter_video_jobs_submit_poll_and_download_with_the_provider_key` and
`video_tests::hailuo_tasks_retrieve_their_file_before_downloading`.

## Session extras: synthetic, command, move, shell

`POST .../synthetic` injects a synthetic user turn (stored as a `synthetic` row, answered like a prompt) and returns
the inbox row immediately:

```
{"data":{"id":"msg_d66d…","sessionID":"ses_c372…","type":"synthetic",
         "payload":{"text":"Say hi in two words.","description":"probe"},"delivery":"queue"}}
transcript: synthetic "Say hi in two words." -> assistant "Hi there."
```

`POST .../command` expands `.opencode/command/<name>.md` (or the config directory) with `$ARGUMENTS` and starts the
turn:

```
{"name":"greet","text":"Bob"} -> 204; user message "Say hello to Bob in one sentence."
```

`POST .../move` changes the session's directory and publishes `session.moved`:

```
{"directory":"/data/gitprobe-moved"} -> 204; GET session -> location {"directory":"/data/gitprobe-moved"}
```

`POST .../shell` runs the command through the shell manager, stays open until it exits, and publishes the shell
message plus `session.shell.started` / `session.shell.ended`:

```
{"command":"echo session-shell-ok"} -> 204
transcript: shell exited "echo session-shell-ok" output "session-shell-ok\n"
```

Pinned by `wire::synthetic_and_moved_shapes_match_the_generated_types`.

## MCP breadth and commands

The MCP client now speaks `resources/list`, `resources/templates/list`, `resources/read`, `prompts/list` and
`prompts/get` on top of tools. `GET /api/mcp/resource` aggregates the connected servers, tagging each entry with the
server it came from; `GET /api/command` lists the project/config markdown commands plus MCP prompts as
`server:name`; executing one goes through `prompts/get` and starts a turn with the returned text.

Servers can be added and removed at runtime: `PUT /api/experimental/mcp/{server}` starts a local server and caches its
tools, `connect` restarts a configured one, `disconnect`/`DELETE` drop it.

Live, against a fake stdio server:

```
PUT .../mcp/fake {"config":{"type":"local","command":["python3","/tmp/fake_mcp.py"]}} -> 204
GET /api/mcp           -> [{"name":"fake","status":"connected"}]
GET /api/mcp/resource  -> resources [{"server":"fake","name":"readme","uri":"mem://readme"}],
                          templates [{"server":"fake","uriTemplate":"mem://item/{id}"}]
GET /api/command       -> [{"name":"fake:greet","description":"Greet someone"}]
POST /api/session/{id}/command {"name":"fake:greet","text":"Bob"} -> 204
                          user message: "Hello Bob"
disconnect             -> 204, list is []
connect (configured)   -> 204; unknown server -> 404
```

Pinned by `wire::mcp_and_command_shapes_match_the_generated_types` and the core fake-server test
`mcp::tests::lists_resources_and_prompts`.

## Terminal socket endpoints

`GET .../persistent-pty/{id}/snapshot` returns the terminal's screen and a base64 checkpoint the pane can write into
its emulator; `POST .../connect-token` issues a five-minute ticket; `POST .../handoff` returns the vault-backed
handoff record (`{"handoff": null}` when the terminal is not live); `POST .../shutdown` kills and forgets every
terminal and stops the vault.

```
snapshot      -> {"text":"snap\n","checkpoint":"c25hcAo=","cursor":{"x":0,"y":23}}
connect-token -> {"data":{"ticket":"tkt_dd42cc…","expires_in":300}}
handoff       -> {"handoff":null}
shutdown      -> 204; terminal list is []
```

The socket that would consume the ticket and carry keystrokes is still missing, so live interactive input remains
unimplemented; the snapshot/checkpoint path gives a client the current screen.

Pinned by `wire::terminal_socket_shapes_match_the_generated_types`.

## The /api/pty terminal group

The session-less terminal endpoints share the persistent terminals' records and PTY reader:
`GET /api/pty` lists every terminal, `POST /api/pty` starts one without a session, `GET`/`PUT` read and rename it,
`DELETE` stops it, and `POST /api/pty/{id}/connect-token` issues the same short-lived ticket the persistent group uses.

```
POST /api/pty {"command":"/bin/sh","args":["-c","echo pty-api; sleep 5"],"title":"ApiPty"}
  -> {"data":{"id":"pty_73c1…","title":"ApiPty","status":"running","pid":130938,…}}
GET /api/pty           -> the terminal in data[]
PUT /api/pty/{id} {"title":"Renamed"} -> title "Renamed"
POST /api/pty/{id}/connect-token      -> {"ticket":"tkt_0797…","expires_in":300}
DELETE -> 204
```

Pinned by `wire::pty_shapes_match_the_generated_types`.

## Parity harness and a second benchmark

`scripts/parity.py` compares read-only endpoint responses with the TypeScript server (basic auth;
`TS_PASSWORD=<the server's password>`), matching status codes and the key/type paths of each response. Run against
both servers on `/data/proj`:

```
/api/info … /api/fs/list?path=.        13 endpoints
12/13 match
only gap: /api/model variants (reasoning-effort variants this port's config does not model)
excluded by design: settings.apiKey (the Rust server never returns stored keys)
```

The shape fixes this exposed are in: `project.worktree` removed, default agent permission rules added, `vcs` omits
null branch keys and `provider` when the directory is not a repository, sessions carry keyset `previous`/`next`
anchors, and provider/model documents include `integrationID`, `package`, `settings.provider`, `compatibility` and
`type`.

The second performance benchmark covers the API event decoder:

```
cargo test --release -p opencode-api sse_decoder_throughput -- --ignored --nocapture
sse decoder: 200000 events in 11.403529ms (17538430 events/s, 411.2 MB/s)
```

## Session context, forms and permission requests

`GET /api/session/{id}/context` returns the transcript rows in data mode. Forms are real state machines with
`pending` / `answered` / `cancelled`, published as `form.created`, `form.replied` and `form.cancelled`:

```
POST   /api/session/{id}/form {"title":"Continue?","fields":[{"type":"string","key":"answer"}]}
       -> {"data":{"id":"frm_…","title":"Continue?","fields":[…]}}
GET    /api/session/{id}/form          -> data[]
GET    /api/session/{id}/form/{id}     -> state {"status":"pending"}
POST   /api/session/{id}/form/{id}/reply {"answer":{"answer":"yes"}} -> 204; state answered
DELETE /api/session/{id}/form/{id} {"message":"no thanks"}          -> 204; state cancelled
```

Permission requests made through the API are stored with their effect and answered through the existing reply route:

```
POST /api/session/{id}/permission {"action":"bash","resources":["ls"],"save":["bash"]}
  -> {"id":"per_…","effect":"ask"}
GET  /api/session/{id}/permission/{id}  -> the request
GET  /api/session/{id}/permission       -> data[]
GET  /api/permission/request            -> location + data[]
POST /api/session/{id}/permission/{id}/reply {"decision":"once"} -> 204
```

The parity harness now also runs POST flows:

```
POST flows
session.create   ok
session.prompt   ok
session.compact  ok
```

## Integration connect flow

Integrations are the configured providers. `GET /api/integration` and `GET /api/integration/{id}` list them with a
`key` method and the credentials stored for them. `POST .../connect/key` stores the key as an active credential, which
the credential list then shows; external, OAuth and command methods are rejected with 400 because no configured
provider declares them, and attempt lookups are 404.

```
GET /api/integration
  -> [{"id":"flama","name":"Flama AI","methods":[{"type":"key"}],"connections":[]}]
POST /api/integration/flama/connect/key {"key":"sk-integration","label":"int key"} -> 204
GET /api/integration
  -> connections [{"type":"credential","id":"crd_8809…","label":"int key","method":"key",
                    "status":{"status":"connected","message":""}}]
GET /api/credential -> the active credential
POST .../connect/external | .../connect/oauth | .../connect/command -> 400
GET/DELETE .../connect/oauth/{id} | .../connect/command/{id}        -> 404
```

`/api/integration` is now in the parity harness: 13/14 GET endpoints match (only `/api/model` variants differ) and
the three POST flows match.

Pinned by `wire::integration_shapes_match_the_generated_types`.

## Experimental session surface

`GET /api/experimental/session/stats` computes the range totals from the stored sessions and messages (sessions,
prompts, steps, active days, streak, per-day activity, per-model steps); tools report `mode: none` and tokens are
zero because the store does not keep usage yet.

```
{"sessions":80,"prompts":55,"steps":56,"activeDays":1,"streak":1,"tools":{"mode":"none"},
 "activity":[{"date":"2026-12-01","steps":56}],"models":[]}
```

`GET .../{id}/export` returns `{info, messages}`; `POST /api/experimental/session/import` recreates the session and
inserts the transcript rows verbatim (`Store::append_raw`).

Instruction entries are session-scoped key/values, injected into the turn as an extra system message:

```
PUT    .../{id}/instructions/entries/style {"value":{"tone":"brief"}} -> 204
GET    .../{id}/instructions/entries -> {"data":[{"key":"style","value":{"tone":"brief"}}]}
DELETE .../{id}/instructions/entries/style -> 204; list is []
```

`POST .../{id}/skill` emits `session.skill.activated` and appends the skill text as a synthetic message;
`POST .../{id}/wait` blocks until no turn is running (at most a minute).

`GET .../{id}/log` is SSE: a `log.synced` marker always, and with `follow=true` the session's future events:

```
data: {"type":"log.synced","aggregateID":"ses_92b7…","seq":0}
data: {"type":"session.moved","durable":{"aggregateID":"ses_92b7…","seq":14,…},…}
```

Pinned by `wire::experimental_session_shapes_match_the_generated_types`.

## Session inbox and background

A prompt is answered as a `SessionInboxUser`; when a turn is already running it is queued instead of starting a
second turn. `steer` interrupts the running turn and goes to the front of the queue, `queue` goes to the back.
When a turn ends the next queued prompt starts (`session.inbox.delivered`).

```
prompt 1 (running)
prompt 2                          -> {"data":{"id":"msg_187c…","delivery":"queue",…}}; inbox lists it
PATCH .../inbox/{id} {"delivery":"steer"} -> 204
prompt 3; DELETE .../inbox/{id}   -> 204 (withdrawn)
after the first turn: messages show prompt 1 and prompt 2 user/assistant pairs; prompt 3 never runs
POST .../background               -> 204 (drains when no turn is running)
```

Events: `session.inbox.enqueued`, `.delivered`, `.cancelled`, `.delivery.changed`, all pinned by
`wire::inbox_shapes_match_the_generated_types`.

## Usage, flags, config shell, artifacts

`GET /api/experimental/usage/limits` answers `data: null` (no usage service is configured), `GET /api/experimental/flag`
answers an empty flag map, and `PATCH /api/experimental/config {"shell": "…"}` makes new shell commands and terminals
default to that shell — verified by running `echo shell-is:$0` and seeing `/bin/dash`.

Artifacts use a static local provider (`{"id":"local","capabilities":["static"],"default":true}`). Create stores the
file map and answers with the `ArtifactInfo`; list filters by session/provider; get returns `{info, files}`; update
replaces title/files/entry/session; delete removes it; view serves one file raw with a MIME type.

```
POST /api/experimental/artifacts {"title":"Demo","files":{"index.html":"<h1>hi</h1>","app.js":"…"}}
  -> {"data":{"id":"art_9645…","provider":"local","entry":"index.html",
              "url":"/api/experimental/artifacts/art_9645…/view/index.html",…}}
GET  …/artifacts/{id}/view/index.html -> <h1>hi</h1>  (text/html; charset=utf-8)
GET  …/artifacts/{id}/view/nope.html  -> 404
PATCH …/artifacts/{id} {"title":"Renamed","files":{…}} -> updated info
DELETE …/artifacts/{id} -> 204; GET -> 404
```

Pinned by `wire::usage_flag_and_artifact_shapes_match_the_generated_types`.

## Generate and voice

`POST /api/experimental/generate/text` is a real completion through the configured (or named) model:

```
{"prompt":"Say hello in two words."} -> {"data":{"text":"Hello there."}}
```

`generate/decisions` asks the model for JSON and maps the answers onto the question types:

```
{"input":[{"type":"text","text":"Rust is a programming language."}],
 "questions":[{"type":"predicate","name":"is_about_rust","instructions":"Is this text about Rust?"}]}
-> {"data":{"answers":[{"type":"predicate","name":"is_about_rust","probability":0.99}],
            "cost":0.0,"tokens":{"input":0.0,"output":1.0}}}
```

- Image generation supports configured OpenAI/compatible image models, including multipart edits and URL results
  materialized to base64, plus the xAI, Google, Z.ai, Alibaba, MiniMax, Meta and Cloudflare protocols in
  `crates/core/src/image_protocols.rs`. Video generation covers xAI, OpenRouter, MiniMax H3/Hailuo, Google Interactions
  and Seedance/Ark, with jobs stored server-side and finished videos materialized as blobs. Voice lists the models.dev
  voice catalog (configured realtime models when credentialed, the rest marked unavailable) and starts WebRTC or
  WebSocket sessions for the OpenAI, xAI and Gemini live engines.
- Command-based integration auth (`POST/GET/DELETE /api/integration/{id}/connect/command` and `.well-known/opencode`
  `auth.command` discovery) spawns the configured command, captures stdout as an active key credential, reports
  stderr on non-zero exit, and kills pending child processes on cancellation or expiration.

Pinned by `wire::generate_and_voice_shapes_match_the_generated_types`.

## Machines, push, spaces and discovery

**Machines** are kept in memory, by name; `POST /api/experimental/machine` registers one and answers its join invite:

```
POST /api/experimental/machine {"name":"desk","reach":[{"type":"url","url":"https://example.com"}]}
-> {"data":{"name":"desk","join":"opencode://connect/mch_…","expires":…,
           "reach":[{"type":"url","url":"https://example.com"}]}}
GET /api/experimental/machine -> {"data":[{"id":"desk","status":{"type":"unpaired"}}]}
```

Re-adding an existing name is 409 unless `replace` is true; deleting is 204, and deleting a name that is not there
is 404.

**Push** keeps device registrations, per-device session bells and server-level bells in memory, in the `PushDevice`
/ `PushBell` / `PushSettings` shapes:

```
PUT /api/experimental/push/device/dev1 {"callbackURL":"…","expiresAt":99,"publicKey":"pk1","platform":"android","name":"phone"}
-> {"data":{"publicKey":"pk1"}}
PUT /api/experimental/push/device/dev1/session/ses_1 {"level":"attention"}
-> {"data":{"level":"attention","until":null}}
PUT /api/experimental/push/settings {"paused":true} -> {"data":{"paused":true,"until":null}}
GET /api/experimental/push -> {"data":{"settings":…,"devices":[…],"sessions":{…}}}
```

The registration body is read in its wire casing (`callbackURL`, `expiresAt`, `publicKey`). A bell write on an unknown
device is 404; the remove calls answer 204.

**Spaces** keep a BTreeMap per name with an epoch, a revision and a cursor of `{epoch}:{revision}`:

```
POST /api/experimental/space/write {"changes":[{"space":"notes","key":"a","value":"1"},{"space":"notes","key":"b","value":"2"}]}
-> {"spaces":[{"space":"notes","revision":2,"cursor":"spc_…:2"}]}
POST /api/experimental/space/sync {"spaces":[{"space":"notes"}]}
-> {"pages":[{"type":"snapshot","space":"notes","epoch":"spc_…","revision":2,
              "entries":[{"key":"a","value":"1"},{"key":"b","value":"2"}],"cursor":"spc_…:2"}]}
```

A change without a `value` deletes the key. Sync creates an empty space on first ask. `subscribe`/`unsubscribe`
record and drop a stream's space set (204), and `reset` forgets every space.

**Well-known discovery** fetches the manifest and adds the origin as an integration:

```
POST /api/experimental/integration/wellknown {"url":"http://127.0.0.1:4199/"}
-> 204
GET /api/integration
-> data includes {"id":"http://127.0.0.1:4199","name":"Example MCP",
                 "metadata":{"source":"wellknown"},
                 "methods":[{"id":"oauth","type":"oauth","label":"OAuth"}],"connections":[]}
```

The request reads `{url}/.well-known/opencode` with a 15 s timeout; a failed fetch or manifest is 400 with
`{"_tag":"BadRequest","message":"Failed to load wellknown manifest: …"}`. Re-adding the same origin replaces its
entry rather than duplicating it. An `auth` manifest block yields an `oauth` method, otherwise a `key` method.

**MCP client tickets** are single-use tickets scoped to a client name and a directory, minted only when the request
carries the preflight-forcing header:

```
POST /api/experimental/client-mcp/token?name=web&location[directory]=/data/gitprobe   (no header) -> 403
POST …  -H "x-opencode-ticket: 1"
-> {"location":{"directory":"/data/gitprobe"},"data":{"ticket":"mcp_…","expires_in":60}}
```

Tickets live in `App::mcp_tickets` with their directory and expiry. This port has no MCP client socket to redeem
them yet.

**Browser tunnel** is the upgrade a desktop browser attachment streams through. This port runs no desktop browser
attachments, so a plain GET is 400 ("requires a websocket upgrade") and an upgrade is 403 whatever ticket it carries;
a ticket in the query string is refused with 403, as in the reference route.

Pinned by `wire::machine_push_and_space_shapes_match_the_generated_types` and
`wire::wellknown_client_token_and_tunnel_shapes_match_the_generated_types`.

## Session model and variants

`/api/model` reports every `variants` entry a model declares:

```
[('deepseek-v4.1-flash-1017', ['low','medium','high','xhigh','max']),
 ('gemini-4-neon',            ['low','medium','high','xhigh','max']), …]
```

A session pins `{id, providerID, variant}` through `POST /api/session/{id}/model`, and that pin is what a turn runs
with — prompt, synthetic message, command turn, inbox drain, compaction and automation all resolve the session ref
before falling back to the configured default. Pinning `gemini-4-neon` makes the assistant message report
`gemini-4-neon`; before this the prompt endpoint ignored the session and always used the default. A pinned
`deepseek-v4.1-flash-1017` with `variant: "low"` answers normally:

```
assistant model: deepseek-v4.1-flash-1017
variant-low reply: ok
```

A variant's `body` fields override the request body and its `headers` are added to the request. For an
OpenAI-compatible provider, `settings.reasoningEffort` becomes `reasoning_effort`; other protocols ignore the
settings block while still applying any explicit body fields and headers. Variant resolution is pinned by
`wire::a_model_ref_selects_its_variant_and_the_list_reports_it` and `provider::tests::a_selected_variant_overrides_body_fields`.

## Terminal sockets

Two websocket routes carry a terminal, both redeeming the single-use ticket minted by
`POST /api/pty/{id}/connect-token` or `POST /api/experimental/persistent-pty/{id}/connect-token`. A ticket is bound to
one terminal and is consumed at the handshake; a second connect with it is 403.

`/api/experimental/persistent-pty/{pty}/connect?ticket=…&cursor=…&input_protocol=1&attachment_id=…&role=…&takeover=true`
speaks the framed protocol:

```
{"type":"attached","attachmentID":"live","inputProtocol":1,"info":{…},"role":"controller",
 "generation":1,"replay":{"requestedOffset":0,"availableOffset":0,"endOffset":56,"truncated":false}}
<raw replay bytes>
{"type":"replay_complete","endOffset":56}
```

Input frames are `type: u8, cols: u16 BE, rows: u16 BE, payload`; type 1 writes the payload to the PTY, type 0 resizes
it. Output is raw binary. A resize publishes `{"type":"resized","cols":100,"rows":30,"generation":…,"checkpoint":"…"}`
to every attachment and updates the stored `info.size`. A controller takeover closes the previous controllers with 1012;
removing the terminal closes its sockets and publishes `pty.deleted`.

`/api/pty/{pty}/connect?ticket=…` is the classic socket: replay chunks as text, then a `0x00` + `{"cursor":n}` meta
frame, then live output; inbound text is written to the terminal.

Live check against the release binary:

```
attached: {"requestedOffset":0,"availableOffset":0,"endOffset":56,"truncated":false} role: controller
replay_complete at 56
resized: 100 x 30
size after resize: {"cols":100,"rows":30}
output carried live:ok: true
ticket reuse: rejected
```

Terminal lifecycle is published on the event bus: `pty.created`, `pty.updated`, `pty.exited`, `pty.deleted`, plus
`persistent-pty.added` / `updated` / `removed` for session-owned terminals. The end-to-end test
`pty_socket::a_terminal_socket_replays_and_carries_input_and_resize` starts a real server and PTY, redeems a ticket,
sends framed input and resize, asserts the replay, rejects the reused ticket, and checks `pty.deleted`.

## Per-turn session snapshots

Every assistant turn captures the transcript at its step boundaries: step 0 when the turn starts, then step N after
round N. The capture is a full copy of the session's messages, so it still loads after later messages are edited or
removed; re-capturing the same `(message, step)` replaces the earlier copy. Snapshot rows live in the `snapshots`
table (`session_id`, `message_id`, `step`, `created`, `data`).

These handlers are a port extension, outside the generated client types:

```
GET  /api/session/{id}/snapshot
-> {"data":[{"id":"snp_…","sessionID":"ses_…","messageID":"msg_…","step":0,"created":…,"count":2},
            {"id":"snp_…","step":1,…}]}

GET  /api/session/{id}/snapshot/{snapshot}
-> {"data":{…,"messages":[… the transcript copy …]}}

POST /api/session/{id}/snapshot/{snapshot}/restore   -> 204
```

The list omits transcripts; the single read includes them. Restore replaces the session transcript with the snapshot's
copy, so anything appended after the boundary is dropped and the session resumes from that state.

A snapshot also copies the workspace files of that step into `<data>/opencode/snapshots/<id>/files` (regular files at
most 1 MiB, 500 per snapshot; `.git`, `node_modules`, `target`, `.opencode` and the server's own state are skipped),
and restoring writes them back into the project, leaving files created after the snapshot alone. Snapshot documents
report the captured count as `files`. Pinned by
`workspace_snapshot_tests::a_snapshot_captures_and_restores_workspace_files`.

The end-to-end test `session_snapshots::a_turn_snapshots_the_transcript_and_a_snapshot_restores_it` runs a real turn
against a local SSE mock provider, asserts step 0 and step 1 exist, reads the transcript copy, appends a later message,
restores, and checks the transcript matches the snapshot and no longer contains the later message. The store contract
is pinned by `store::tests::a_snapshot_restores_the_transcript_it_captured`.

## Plugin RPC hosts

The server runs an RPC bridge at `<data>/opencode/rpc-bridge.sock`. An external plugin host connects and sends
newline-framed JSON:

```
{"op":"register","id":"demo","methods":["echo","fail"]}   -> {"ok":true}
{"op":"unregister","id":"demo"}                           -> {"ok":true}
{"callID":"…","output":…}  or  {"callID":"…","error":{"type":…,"message":…,"data":…}}
```

The server forwards calls as `{"op":"call","callID":"…","id":"demo","method":"echo","input":…}`.
`POST /api/rpc/{id}/{method}` dispatches to the registered host and answers `{"output":…}`; the generated client's
error shapes are kept: an unregistered id answers 400 `rpc.unavailable`, an unregistered method 400
`rpc.method_not_found` (as `{"_tag":"RpcError",…}`), a host error 400 with the host's `type`/`message`/`data`, and a
disconnected or timed-out host 500 `{"_tag":"RpcInternalError","type":"rpc.internal"}` without leaking its message.
Registrations stack per id, so the newest host handles calls and unregistering falls back to the previous one; a host
that disconnects loses its registrations. Pinned by `rpc_bridge_tests`.

## Remote MCP transports

`crates/core/src/mcp.rs` now speaks both stdio and remote MCP:

- **Streamable HTTP** (`type: "remote"`, `url`, optional `headers`): sends JSON-RPC `POST` requests with `Accept: application/json, text/event-stream`, persists `Mcp-Session-Id` from the response, and parses both `application/json` replies and `text/event-stream` responses using a byte-buffered SSE parser (`SseBuffer`).
- **Legacy HTTP+SSE fallback**: if `POST initialize` returns `404` or `405`, the client opens `GET <url>` (`Accept: text/event-stream`), waits for `event: endpoint` (resolving relative paths via `url::Url`), and receives JSON-RPC responses over the open SSE stream while posting requests to the announced endpoint.
- **Shared HTTP pool**: all remote MCP clients share one `OnceLock<reqwest::Client>`, and `start_mcp` connects all configured local and remote servers concurrently via `join_all`.

Bugs fixed in the server MCP surface:

- `GET /api/mcp` previously returned `"status": "connected"` as a bare string, which `opencode-api-types` (`McpServerStatus`) decoded as `Unknown`. It now emits tagged objects: `{"status":"connected"}`, `{"status":"disabled"}`, and `{"status":"failed","error":...}` (verified by `wire::mcp_list_matches_the_generated_type`).
- `McpState` now retains `configured` entries and startup/connect `errors` across `disconnect`, so `POST /api/experimental/mcp/{server}/connect` works for dynamically added servers after `disconnect` (not just config-file servers), and all add/connect/disconnect/remove transitions emit `mcp.status.changed`.

Tests:

- `mcp::tests::reads_local_and_remote_servers_from_config`
- `mcp::tests::talks_to_a_streamable_http_server` (JSON + SSE responses + `Mcp-Session-Id` + custom headers)
- `mcp::tests::talks_to_a_legacy_sse_server` (404/405 fallback -> `event: endpoint` -> SSE replies)
- `mcp_remote::a_remote_mcp_server_is_added_connected_and_called` (`PUT /api/experimental/mcp/remote`, `GET /api/mcp`, `app.call_mcp`, `disconnect` -> `disabled`, `connect` -> `connected`, `DELETE`)

## Persistent LSP and turn/server benchmarks

`crates/core/src/lsp.rs` now runs a persistent `LspManager` caching live language server processes per
`(root, language)` across edits and queries:

- **Incremental sync**: `Client::sync_with_language` sends `textDocument/didOpen` once and `textDocument/didChange`
  with an incremented `version` on subsequent edits/queries, avoiding cold-restarting the language server per edit.
- **Diagnostics**: `diagnose_file` and `project_diagnostics` collect `textDocument/publishDiagnostics` (returning
  immediately when `publishDiagnostics` arrives for the target file, even if empty) and fall back to LSP 3.17
  `textDocument/diagnostic` only when the server advertised `diagnosticProvider` in `initialize`. `Client::read`
  parses `Content-Length` case-insensitively and maps paths through `url::Url`.
- **Queries**: `hover`, `definition`, `document_symbols` (hierarchical `DocumentSymbol` and flat `SymbolInformation`),
  and `workspace_symbols` are exposed through `LspManager`, the read-only `lsp` tool (`tool::execute_with_lsp`), and
  port-extension routes `GET /api/experimental/lsp`, `GET /api/experimental/lsp/diagnostics`, and
  `POST /api/experimental/lsp/query`.

### Hot-path optimizations & benchmarks

- `crates/core/src/provider.rs` (`Lines::take`) and `crates/core/src/mcp.rs` (`SseBuffer::push`) now scan complete
  lines in a single forward pass and perform one `drain(..start)` instead of allocating and `drain`-memmoving per line.
- `crates/core/src/tool.rs` caches `definitions()` and shares one `OnceLock<reqwest::Client>` for `webfetch`.

Measured (`cargo test --release ... -- --ignored --nocapture`):

```
opencode-api    sse decoder:     200,000 events in 10.15ms (19,708,653 events/s, 462.1 MB/s)
opencode-core   provider stream: 100,000 deltas in 45.52ms (2,196,870 chunks/s, 107.7 MB/s)
opencode-core   tools (1k tree): glob=3.44ms, grep=3.17ms
opencode-core   sqlite store:    10k appends=539.56ms (18,533/s), 500-row page=984.11µs, walk 10k=17.52ms
opencode-server server+bus:      5,000 GET /api/info in 431.97ms (11,575 req/s); 50,000 text.delta in 274.87ms (181,904/s)
```

Tests:

- `lsp::tests::manager_reuses_client_for_diagnostics_hover_definition_and_symbols`
- `lsp_queries::lsp_endpoints_and_tool_serve_diagnostics_hover_definition_and_symbols`

## Remote MCP OAuth and client-MCP WebSocket listener

- **Remote MCP OAuth** (`crates/core/src/mcp_oauth.rs`, `crates/core/src/mcp.rs`, `crates/server/src/main.rs`):
  - Discovers RFC 9728 Protected Resource Metadata (honouring `WWW-Authenticate` `resource_metadata="..."`) and
    RFC 8414 / OIDC Authorization Server Metadata (`discover_oauth`).
  - Supports configured `client_id` / `client_secret`, RFC 7591 Dynamic Client Registration (`register_client`), and
    `CLIENT_METADATA_URL` fallback, with S256 PKCE (`pkce_pair`), `authorization_code` exchange (`exchange_code`), and
    `refresh_token` grants (`refresh_tokens`).
  - `HttpTransport` and `SseTransport` inject `Authorization: Bearer <token>`, proactively refresh within 30 s of
    expiry, reactively refresh and retry once on `401`, and report `StartError::NeedsAuth` so `GET /api/mcp` emits
    `{"status":"needs_auth",...,"integrationID":"mcp_<name>"}` and `GET /api/integration` lists `mcp_<name>`.
  - `POST /api/integration/{id}/connect/oauth` starts a PKCE flow with an ephemeral loopback `/callback` listener;
    `GET .../oauth/{attempt}` reports status (`pending`, `complete`, `failed`, `expired`); `POST .../complete`
    exchanges the code, stores the credential, attaches the bearer token, and reconnects the MCP server.
- **Client-MCP WebSocket listener** (`GET /api/experimental/client-mcp` + `mcp::Client::from_channel`):
  - Redeems single-use tickets minted by `POST /api/experimental/client-mcp/token` (bound to `name`, `directory`, and
    expiry; mismatched, expired, or reused tickets are refused with `403`).
  - Upgrades to a WebSocket carrying JSON-RPC over `Transport::Channel`, attaches the client server and its tools into
    `app.mcp` for tool execution (`app.call_mcp`), and detaches + emits `mcp.status.changed` on disconnect or close.

Tests:

- `mcp_oauth::tests::pkce_pair_computes_s256_challenge`, `extracts_resource_metadata_header`,
  `discovers_registers_exchanges_and_refreshes_oauth_tokens`
- `mcp_oauth::a_remote_mcp_server_with_oauth_discovers_authenticates_and_connects`
- `client_mcp::a_client_mcp_socket_redeems_a_ticket_attaches_tools_and_detaches_on_close`

## Gemini tool-call framing and expanded parity

- **Multi-chunk SSE & Gemini tool loops** (`crates/core/src/provider.rs`, `crates/server/src/turn.rs`):
  - Replaced single-chunk `Option<Chunk>` SSE decoders with multi-chunk `openai_chunks`, `anthropic_chunks`, and
    `gemini_chunks` (`fn(&str, &mut Vec<Chunk>)`) so a single SSE event never drops `text`, `thought`, or
    `functionCall` parts when `usageMetadata` or `finishReason` arrives in the same event.
  - Added `Chunk::CompleteToolCall` and `Streamed::thought_signatures` so multiple Gemini `functionCall` parts never
    collide at `index: 0` and Gemini 2.5/3 `thoughtSignature` tokens round-trip onto assistant `model` parts.
  - Extracted `"system"` messages into Gemini `systemInstruction`, stripped `$schema` / `additionalProperties` from
    `functionDeclarations`, preserved `message_start` `input_tokens` in Anthropic, and emitted all calls in OpenAI
    `delta.tool_calls` arrays.
  - Verified multi-round tool loops end-to-end across OpenAI, Anthropic, and Gemini (`provider_tool_loops::openai_anthropic_and_gemini_run_multi_round_tool_loops`).
- **Parity fixes verified live against the TypeScript server** (`scripts/parity.py` + `semantic_parity`):
  - `GET /api/config` now reads `opencode.jsonc`/`opencode.json`, strips comments and `apiKey`, and normalizes
    `info.model` into `{providerID, model}`.
  - `GET /api/experimental/flag` returns `{"full_codemode": false}`.
  - `GET /api/experimental/session/stats` returns `tools: {"mode":"summary","totals":{calls,succeeded,failed,unfinished}}`.
  - `Store::fork` sets `fork: {"sessionID": ..., "boundary": {"type": "before"|"through", "messageID": ...}}`
    matching `SessionInfoFork` instead of `parentID`.
  - `model_info` matches `limit: {context, output}`.

## Active session tracking, browser tunnel relay, RPC dispatch & workspace crate tests

- **Active session tracking** (`GET /api/session/active`): reads `App::turns` and returns
  `{"data": { "<sessionID>": {"type": "running"}, ... }}` while turns run, clearing automatically on `session.idle`.
- **Browser attachment tunnel** (`GET /api/experimental/browser/tunnel`): redeems single-use, header-bound
  tickets (`x-opencode-browser-ticket`, `x-opencode-browser-session`, `x-opencode-browser-connection`,
  `x-opencode-browser-protocol=1`, `location[directory]`), rejects `?ticket=` query parameters with `403` and
  non-WebSocket upgrades with `400`, and relays bidirectional binary WebSocket frames over the attachment channels.
  The test inserts tickets directly; production attachment registration and ticket issuance are still unwired.
- **RPC & message pagination**: `POST /api/rpc/{rpc}/{method}` dispatches built-in namespaces (`server`, `session`,
  `mcp`, `lsp`); `GET /api/session/{id}/message` omits `cursor.next` when there is no next page, matching TypeScript.
- **Workspace crate graph & allowlist**: registered `core` (layer 0) and `server` (layer 2) in
  `crates/cli/tests/deps.rs` and `[tests]` of `deps-allow.txt` so `opencode-cli --test deps` passes.
- **Legacy shape probes** (`scripts/parity.py`): 37 GET endpoints + 11 session POST/GET flows, with optional-field
  exemptions and heterogeneous fixtures. Historical passing scores were filtered shapes, not semantic parity.
  One-sided empty collections are now mismatches instead of automatic successes.

Tests:

- `active_and_tunnel_and_rpc::active_sessions_reports_running_turns_and_clears_on_idle`
- `active_and_tunnel_and_rpc::browser_tunnel_redeems_header_ticket_and_relays_binary_frames`
- `opencode-cli --test deps`, `opencode-parity`, and `opencode-tui --tests`

## Image transport, model types and reproducible bug fixes

`crates/core/src/media.rs` and the server image handler implement OpenAI/compatible image generation and multipart
edits. Inputs are validated before provider access. Results are base64 images with detected or provider-reported MIME
types, token usage and protocol-native metadata. Active integration keys override configured keys; generated sessions
are not created. Missing models, wrong capabilities and unavailable variants fail without falling back to another model.

Requests reuse the server's HTTP client. References and aggregate results are bounded to 32 MiB; JSON responses are
bounded to 64 MiB, including chunked bodies. Provider requests time out after 180 seconds and downloads after 60 seconds.
Bearer tokens are not attached to image-download requests, and provider diagnostic bodies are not echoed to clients.

Configuration preserves model types. `GET /api/model` defaults to chat models; repeated `types` parameters select and
deduplicate requested types. An image/video model cannot become the session default. The image API supports OpenAI
and OpenAI-compatible image packages, not every provider in upstream's media catalog. General provider/model HTTP
overlays, custom native-provider attribution and inpainting masks remain incomplete.

`scripts/media_parity.py` starts isolated Rust and TypeScript servers with identical config and a local mock provider.
It warms the global-config Location (generation does not use the project Location) before comparing requests. Twelve
cases pass: generation, integer-valued counts, edits, downloads, default variants, missing/wrong models, missing variants,
zero counts, invalid aspects, rate limiting and empty provider results. Successful response bodies and normalized
provider requests are compared exactly. Error status and structured identity/reason/retry fields are compared; diagnostic
wording is allowed to differ. This validates one API family, not all 195 routes or live paid-provider behavior.

Bug fixes:

- PTY replay clamps future cursors, including `u64::MAX`, to the available end instead of indexing beyond the buffer.
- The plugin failure test awaits the independent stderr reader. A deterministic 250 ms delayed-stderr fixture made
  the previous assertion fail (exit 101); the unchanged stack-trace predicate passes with the wait (exit 0).
- The dialog test awaits deferred JSX mounting; the resource-limit frame comparison waits for its session fixture's
  title before capturing either frame. Neither change relaxes the original predicates or serializes the tests.
- The future-entry approval-store fixture explicitly uses mode 0600, so a group-writable shell umask does not turn it
  into a deliberately unsafe store. Production permission validation remains unchanged.
- Speculative process-wide pipe-test mutexes were removed: pipe counters and claim registries are thread-local.
- The legacy parity script rejects one-sided empty collections and failed session operations; four Python regression
  tests cover collection and required-field/type comparisons.

Durable verification logs are under `/data/verification` on the instabox. Full-workspace results must be read from
`workspace-final.log` and its recorded exit code, not inferred from isolated reruns or filtered/truncated output.

## Built-in skills, commands, references and compaction queueing

- `GET /api/skill` serves the TypeScript built-ins from embedded text: `opencode` (with the
  `opencode://` API section when the local `opencode_api` flag is on), `report` (with a runtime
  diagnostics snapshot), `codemode-agents`, and `browser`. User skills are discovered from the
  project and config `skill`/`skills` directories plus `~/.agents/skills` and `~/.claude/skills`;
  `/api/experimental/skill/{id}/file/*` serves built-in `SKILL.md` and `opencode/api.md`.
- `GET /api/command` lists `init`, `review`, and `automation`, and the command endpoint expands
  their embedded templates (`${path}` for `init`, `$ARGUMENTS` for all).
- `GET /api/reference` returns the personal-workspace `files` reference when the `home_memory`
  flag is on (local/dev by default, or `experimental.home_memory`); its description and source
  match the TypeScript plugin.
- `/api/experimental/flag` resolves `full_codemode` from the channel, `OPENCODE_FLAGS`, and
  `experimental` config instead of a hardcoded false.
- `session.compact` asked for while a turn runs now queues a `compaction` inbox item instead of
  compacting concurrently; the item is delivered after idle and its message is the compaction
  record. This also made `session.inbox` deterministic in the parity flow after waiting for idle.
- The `goal` command and the browser attachment-backed skill enablement remain out of scope and
  are listed in the generated functional limitations.
- Sessions now carry `time.busy`, `time.idle` and the last `outcome`; each settled turn appends an
  `idle` transcript row. Assistant messages record the provider's input/output token usage, and
  `/api/session/{id}/context` starts at the last compaction row like TypeScript.
- A compaction queued during a running turn is delivered before the turn's `idle` row, matching
  TypeScript's `session.message` order; the regression test asserts compaction precedes idle.
- xAI-compatible video generation is implemented: `POST /api/experimental/generate/video` submits
  `request_id`-based jobs, `GET .../video/{id}` polls once per request, downloads a finished video
  without forwarding the API key, stores it as a blob, and caches the completed blobs on the job.
  Later sections cover the rest of the protocols.
- Browser attachment registration/ticket issuance: `GET /api/experimental/browser/attachment`
  accepts an authenticated WebSocket (`x-opencode-browser-attach: 1`, `sessionID`,
  `connectionID`, `generation`), and `POST /api/rpc/experimental.browser/tunnel.ticket` mints a
  single-use ticket bound to the newest live generation. The existing tunnel route consumes it and
  relays binary frames both ways. The registration socket is a Rust extension: upstream keeps the
  attachment in-process, while this port must accept an out-of-process desktop attachment.
- Credentials persist: create/update/activate/delete, integration key connect, OAuth code exchange and
  command auth all rewrite `<data>/opencode/credentials.json` atomically with mode 0600. Startup loads
  the file, ignoring a missing or malformed document. The restart-survival test creates a key over
  HTTP, recreates the app over the same directory, checks the credential and its active state, then
  deletes it and verifies the reloaded app sees an empty list.
- Persistent terminals persist to `<data>/opencode/ptys/<id>.json` on create and after every output
  chunk, with info, screen text, replay bytes and base offset. Restart lists them as exited,
  `GET /api/experimental/persistent-pty/{id}` and its snapshot read the persisted record, and delete
  removes both live and persisted state. Live child processes still end with the server: there is no
  keeper daemon, so `POST /api/experimental/persistent-pty/handoff` remains null and process
  continuity is explicitly not claimed. Test `pty_restart_tests::terminal_snapshots_survive_a_restart`
  runs a shell, waits for its output, restarts the app over the same directory, checks the exited
  listing and snapshot text, then deletes it.
- Automations persist to `<data>/opencode/automations.json` (array of records, mode 0600). Startup
  reloads them and restarts a scheduler task per automation; create, pause, resume, delete and each
  run rewrite the file. The restart test creates an hourly automation over HTTP, reloads the app,
  pauses it, reloads again, deletes it, and verifies a fourth app sees an empty list.
- OAuth attempts persist to `<data>/opencode/oauth_attempts.json` with integration, discovery,
  client/PKCE state, status, error and timing. Startup reloads them; status expiry, cancellation and
  completion rewrite the file. In-flight loopback callback listeners are not recreated, so a pending
  attempt can still be completed by pasting the code. The restart test seeds pending and expired
  attempts, checks status/expiry, cancels one, and reloads the remaining expired attempt.
- Goal command: `POST /api/session/{id}/command` with name `goal` creates a goal and starts the
  first synthetic round; `pause`, `resume`, and `clear` update the session state. A background loop
  waits for the running turn and any queued prompt, then schedules continuation rounds up to
  `GOAL_MAX_ROUNDS` (10), pausing with `Reached the round limit`. Interrupting the turn pauses the
  goal with `Interrupted`. `POST /api/rpc/opencode.goal/get` returns `{objective,status,reason?}`.
  The test covers create, 10 rounds, pause/resume/clear, and the no-goal error.
- Real rust-analyzer verification: `rustup component add rust-analyzer` installs the binary;
  `lsp::tests::real_rust_analyzer_reports_a_type_error_and_hover` runs as part of the suite, starts it
  against a temp Cargo project, and asserts a `mismatched types` diagnostic plus an `i32` hover. It
  skips cleanly when no analyzer is installed, so a toolchain without the component still passes.
Tests: `builtins_tests::builtin_skills_commands_and_references_are_served`,
`builtins_tests::embedded_builtins_keep_the_typescript_text_and_api_switch`, and the extended
`active_and_tunnel_and_rpc::active_sessions_reports_running_turns_and_clears_on_idle` (queued
compaction). Built-in `opencode`/`codemode-agents` contents, `init`/`review` command entries and
the normalized `files` reference description were compared byte-for-byte with the TypeScript
server.

## Test rig

```sh
tmux new-session -d -s oc -x 100 -y 30 "cd /data/proj && exec …/opencode-native"
sleep 9; tmux send-keys -t oc -l "Say hi in three words."; sleep 1; tmux send-keys -t oc Enter
sleep 22; tmux capture-pane -pt oc
```

`/data/drive_tui.py` is a pty driver for the same thing. The client logs to
`$XDG_DATA_HOME/opencode/log/opencode.log`; that log produced every row in the table above.
