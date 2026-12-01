# Port notes — TUI integration

`opencode-native` (the upstream Rust TUI) runs against `opencode-server` and a prompt typed into its composer reaches
the server, runs a turn, and is stored:

```sh
POST /api/session/{id}/prompt -> 200
GET  /api/session/{id}/message?limit=20&order=desc -> 200   # user message + assistant answer
```

The assistant's text is rendered at least sometimes — one run showed `Hi there, friend!` in the transcript — but the
render is not reliable yet (see below).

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

## The stream does not stall in the API loop

`crates/api/src/events.rs` now has a test that mirrors a turn: `server.connected`, a quiet gap longer than the flush
interval, then two `session.text.delta` frames.

```
cargo test -p opencode-api a_delta_after_a_quiet_gap  →  ok
```

With a 60 s idle timeout the deltas reach the batches, so the runner's flush scheduling is correct. With a 60 ms idle
timeout the same test fails — a quiet stream is reconnected and the deltas are dropped — which is the mechanism to
watch in production.

The client log meanwhile shows the real disconnect reason:

```
level=INFO message="event stream disconnected: attempt 1: MalformedResponse: missing field `sessionID`"
```

So a frame the server sends is rejected for lacking `sessionID`, the stream reconnects, and the delta that belonged to
the old stream is gone. Every event builder in `crates/core/src/event.rs` carries `sessionID` except `server.connected`,
which does not need one — so the suspect is a frame produced elsewhere (the SSE `id:`-bearing envelope) or a variant
whose struct nests `sessionID` differently. Next: capture the server's `/api/event` bytes during a run that logs this
error and match the offending frame by order.

## Open — the client's event consumer stalls

Instrumented `crates/store/src/connection.rs::run` and `Payload::read` while a real turn ran against the server:

```
PORTDBG run started           1
PORTDBG state online=…        1     (the initial status)
PORTDBG sent mail …           2     (online transitions only)
PORTDBG batch …               0     (no batch ever arrived)
parallel curl, same endpoint  5 × session.text.delta
```

So `run` starts, polls, and sends status mail — but the batches channel never produces anything, even though the
server is putting deltas on the socket at the same moment. `Payload::read` itself only ever saw `server.connected`.

`crates/api/src/events.rs` `flush` is what sends a batch (`self.batches.try_send(batch)`), and it is called on the
reader's own schedule. The next step is to instrument `flush` and the read loop around it: when it is called, how many
payloads `pending` holds, and whether the reader is waiting on a chunk that never arrives. Our stream sends
`data: server.connected`, an immediate `: heartbeat` comment, then a 2 s keepalive — a parser that only advances on
`data:` lines may sit in `pending` until the next real event, which is worth confirming rather than assuming.

## Open

**The assistant's message renders intermittently.** The turn always completes and the transcript read returns both
messages, but the pane sometimes shows only the user's line. `session.status` (busy/idle) was added to help and then
removed again: it did not change the outcome, and with the current client it is not required to submit.

Next steps, in order:
1. Capture the client's transcript state (it logs nothing per-message today) — add temporary logging around the store's
   head read and diff what it holds against `GET /message`.
2. Check whether the render depends on the `session.text.delta` → message reconciliation: our deltas name a message the
   client may not have in its transcript yet, because no V2 event introduces a message (`session.message.content.updated`
   is a session event, not a `V2Event` member — pinned by a test).
3. If the client needs the message introduced before deltas, the server must publish whatever event the TypeScript
   server publishes at message creation; that event is the missing piece.

## Test rig

```sh
tmux new-session -d -s oc -x 100 -y 30 "cd /data/proj && exec …/opencode-native"
sleep 9; tmux send-keys -t oc -l "Say hi in three words."; sleep 1; tmux send-keys -t oc Enter
sleep 22; tmux capture-pane -pt oc
```

`/data/drive_tui.py` is a pty driver for the same thing. The client logs to
`$XDG_DATA_HOME/opencode/log/opencode.log`; that log produced every row in the table above.
