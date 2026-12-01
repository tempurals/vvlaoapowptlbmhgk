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
