# Rust server port status

Generated from `crates/api/src/generated/methods.rs` and the routes `crates/server` serves.

**146 / 195 endpoints implemented.**

A turn streams `session.text.delta` / `session.reasoning.delta`, runs tools (`read`, `list`, `glob`, `grep`,
`write`, `edit`, `bash`, `webfetch`) with `permission.asked` for anything not read-only, and settles with
`session.idle`. Storage is sqlite with keyset-paged transcripts; MCP servers run over stdio; LSP diagnostics are
appended to an edit.

## experimental (34/80)

- [ ] `GET /api/experimental/session/stats`
- [ ] `POST /api/experimental/session/import`
- [ ] `GET /api/experimental/session/:sessionID/export`
- [ ] `POST /api/experimental/session/:sessionID/skill`
- [ ] `POST /api/experimental/session/:sessionID/wait`
- [ ] `GET /api/experimental/session/:sessionID/instructions/entries`
- [ ] `PUT /api/experimental/session/:sessionID/instructions/entries/:key`
- [ ] `DELETE /api/experimental/session/:sessionID/instructions/entries/:key`
- [ ] `GET /api/experimental/session/:sessionID/log`
- [ ] `POST /api/experimental/generate/text`
- [ ] `POST /api/experimental/generate/image`
- [ ] `POST /api/experimental/generate/video`
- [ ] `GET /api/experimental/generate/video/:id`
- [ ] `POST /api/experimental/generate/decisions`
- [ ] `GET /api/experimental/voice/models`
- [ ] `POST /api/experimental/voice/session`
- [ ] `POST /api/experimental/integration/wellknown`
- [x] `PUT /api/experimental/mcp/:server`
- [x] `DELETE /api/experimental/mcp/:server`
- [x] `POST /api/experimental/mcp/:server/connect`
- [x] `POST /api/experimental/mcp/:server/disconnect`
- [ ] `POST /api/experimental/client-mcp/token`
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
- [ ] `GET /api/experimental/browser/tunnel`
- [x] `POST /api/experimental/automation`
- [x] `GET /api/experimental/automation`
- [x] `GET /api/experimental/automation/:automationID`
- [x] `POST /api/experimental/automation/:automationID/pause`
- [x] `POST /api/experimental/automation/:automationID/resume`
- [x] `DELETE /api/experimental/automation/:automationID`
- [ ] `GET /api/experimental/artifacts/providers`
- [ ] `GET /api/experimental/artifacts`
- [ ] `POST /api/experimental/artifacts`
- [ ] `GET /api/experimental/artifacts/:artifactID`
- [ ] `PATCH /api/experimental/artifacts/:artifactID`
- [ ] `DELETE /api/experimental/artifacts/:artifactID`
- [ ] `GET /api/experimental/artifacts/:artifactID/view/*`
- [x] `GET /api/experimental/job`
- [x] `POST /api/experimental/job/:id/cancel`
- [ ] `GET /api/experimental/machine`
- [ ] `POST /api/experimental/machine`
- [ ] `DELETE /api/experimental/machine/:name`
- [ ] `GET /api/experimental/push`
- [ ] `PUT /api/experimental/push/device/:deviceID`
- [ ] `DELETE /api/experimental/push/device/:deviceID`
- [ ] `PATCH /api/experimental/push/device/:deviceID`
- [ ] `PUT /api/experimental/push/device/:deviceID/session/:sessionID`
- [ ] `DELETE /api/experimental/push/device/:deviceID/session/:sessionID`
- [ ] `PUT /api/experimental/push/session/:sessionID`
- [ ] `DELETE /api/experimental/push/session/:sessionID`
- [ ] `PUT /api/experimental/push/settings`
- [ ] `POST /api/experimental/space/write`
- [ ] `POST /api/experimental/space/sync`
- [ ] `POST /api/experimental/space/subscribe`
- [ ] `POST /api/experimental/space/unsubscribe`
- [ ] `POST /api/experimental/space/reset`
- [x] `GET /api/experimental/migration/v1`
- [ ] `GET /api/experimental/usage/limits`
- [ ] `GET /api/experimental/flag`
- [ ] `PATCH /api/experimental/config`

## session (36/39)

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
- [ ] `DELETE /api/session/:sessionID/inbox/:inboxID`
- [ ] `PATCH /api/session/:sessionID/inbox/:inboxID`
- [x] `POST /api/session/:sessionID/generate`
- [x] `POST /api/session/:sessionID/interrupt`
- [ ] `POST /api/session/:sessionID/background`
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

## integration (11/11)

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

## pty (6/6)

- [x] `GET /api/pty`
- [x] `POST /api/pty`
- [x] `GET /api/pty/:ptyID`
- [x] `PUT /api/pty/:ptyID`
- [x] `DELETE /api/pty/:ptyID`
- [x] `POST /api/pty/:ptyID/connect-token`

## vcs (6/6)

- [x] `POST /api/vcs/init`
- [x] `GET /api/vcs`
- [x] `GET /api/vcs/base`
- [x] `GET /api/vcs/status`
- [x] `GET /api/vcs/branch`
- [x] `GET /api/vcs/diff`

## credential (5/5)

- [x] `GET /api/credential`
- [x] `POST /api/credential`
- [x] `PATCH /api/credential/:credentialID`
- [x] `POST /api/credential/:credentialID/activate`
- [x] `DELETE /api/credential/:credentialID`

## shell (5/5)

- [x] `GET /api/shell`
- [x] `POST /api/shell`
- [x] `GET /api/shell/:id`
- [x] `GET /api/shell/:id/output`
- [x] `DELETE /api/shell/:id`

## permission (4/4)

- [x] `GET /api/permission/request`
- [x] `GET /api/permission/saved`
- [x] `PATCH /api/permission/saved/:id`
- [x] `DELETE /api/permission/saved/:id`

## plugin (4/4)

- [x] `GET /api/plugin`
- [x] `GET /api/plugin/gui`
- [x] `POST /api/plugin/check`
- [x] `POST /api/plugin/update`

## worktree (4/4)

- [x] `GET /api/worktree`
- [x] `POST /api/worktree`
- [x] `DELETE /api/worktree`
- [x] `POST /api/worktree/refresh`

## debug (3/3)

- [x] `POST /api/debug/heap-dump`
- [x] `GET /api/debug/location`
- [x] `DELETE /api/debug/location`

## fs (3/3)

- [x] `GET /api/fs/read/*`
- [x] `GET /api/fs/list`
- [x] `GET /api/fs/find`

## agent (2/2)

- [x] `GET /api/agent`
- [x] `GET /api/agent/:agentID`

## config (2/2)

- [x] `GET /api/config`
- [x] `GET /api/config/shell`

## location (2/2)

- [x] `GET /api/location`
- [x] `POST /api/location/reload`

## mcp (2/2)

- [x] `GET /api/mcp`
- [x] `GET /api/mcp/resource`

## model (2/2)

- [x] `GET /api/model`
- [x] `GET /api/model/default`

## project (2/2)

- [x] `GET /api/project`
- [x] `PATCH /api/project/:projectID`

## provider (2/2)

- [x] `GET /api/provider`
- [x] `GET /api/provider/:providerID`

## websearch (2/2)

- [x] `GET /api/websearch/provider`
- [x] `POST /api/websearch`

## command (1/1)

- [x] `GET /api/command`

## connect (1/1)

- [x] `GET /auth/connect/:code`

## event (1/1)

- [x] `GET /api/event`

## form (1/1)

- [x] `GET /api/form`

## info (1/1)

- [x] `GET /api/info`

## pair (1/1)

- [x] `POST /api/pair`

## reference (1/1)

- [x] `GET /api/reference`

## rpc (1/1)

- [x] `POST /api/rpc/:rpcID/:method`

## skill (1/1)

- [x] `GET /api/skill`
