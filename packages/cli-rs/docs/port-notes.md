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

## Test rig

```sh
tmux new-session -d -s oc -x 100 -y 30 "cd /data/proj && exec …/opencode-native"
sleep 9; tmux send-keys -t oc -l "Say hi in three words."; sleep 1; tmux send-keys -t oc Enter
sleep 22; tmux capture-pane -pt oc
```

`/data/drive_tui.py` is a pty driver for the same thing. The client logs to
`$XDG_DATA_HOME/opencode/log/opencode.log`; that log produced every row in the table above.
