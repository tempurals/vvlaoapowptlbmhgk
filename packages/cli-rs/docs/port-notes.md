# Port notes — TUI integration

The Rust client (`opencode-native`) boots against `opencode-server` and renders its UI. Two gaps remain before a
prompt sent from the composer reaches the server.

## Working

- discovery: `service.json` + `/api/info` version/pid handshake
- boot surface: `location`, `fs/list`, `config`, `agent`, `provider`, `model`, `session`, `mcp`, `skill`,
  `reference`, `shell`, `command`, `form`, `job`, `terminal`, `rpc`, `experimental/migration/v1`
- the composer renders with the configured model (`/api/model` lists the configured default first)
- `server.connected` reaches the client and no request 404s during boot or a session

## Open

### 1. The event stream drops after ~10 s

```
event stream disconnected: attempt 1: MalformedResponse: missing field `version`
```

The client decodes each SSE payload as `V2Event` (`crates/api/src/sse.rs::decode` → `V2Event::from_raw`, tagged by
`type`). Our payload is the documented envelope:

```json
{"id":"evt_…","created":1796128224087.7,"version":1,
 "durable":{"aggregateID":"server","seq":0,"version":1},
 "type":"server.connected","data":{"stream":"main"}}
```

Adding the top-level `version` and a `durable` block did not change the error, so the failing decode is not the
`server.connected` struct as this port understands it. Next step: decode the exact payload with `V2Event` in a unit
test inside `crates/api` and read which variant demands `version`. That test does not exist yet; it is the fastest
path to the answer.

### 2. A submitted prompt never calls `/api/session/{id}/prompt`

Typing into the composer works and Enter clears it, but no `POST /api/session` and no `POST …/prompt` follow.
`crates/tui/src/prompt/submit.rs` builds `SessionPromptInput` and hands it to the store, which "admits the prompt at
once and rolls it back if the server rejects it" and waits for the session to exist in its state. Since the store's
session state is fed by `session.created` events, an event stream that drops on decode (#1) plausibly starves it.

Fix #1 first, then re-test the submit before looking for a second gate.

## Test rig

`/data/work/upstream` is the grafted tree; `/data/drive_tui.py` drives the TUI through a pty, and `tmux` works for
keystroke tests:

```sh
tmux new-session -d -s oc -x 120 -y 40 "cd /data/proj && exec …/opencode-native"
sleep 9; tmux send-keys -t oc -l "Say hi in three words."; tmux send-keys -t oc Enter; tmux capture-pane -pt oc
```

The client logs to `$XDG_DATA_HOME/opencode/log/opencode.log`; that log is where both findings above came from.
