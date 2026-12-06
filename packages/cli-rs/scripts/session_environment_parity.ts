import assert from "node:assert/strict"
import { mkdir, readFile, rm } from "node:fs/promises"
import path from "node:path"
import { pathToFileURL } from "node:url"

const option = (name: string) => {
  const index = Bun.argv.indexOf(name)
  return index < 0 ? undefined : Bun.argv[index + 1]
}
const source = option("--source-root")
assert.ok(source, "--source-root is required; the existing parity harness is loaded from that checkout")
assert.notEqual(process.platform, "win32", "This staged runtime suite exercises POSIX shell commands")
const sides = (option("--sides") ?? "ts,rs").split(",")
assert.ok(sides.length > 0 && sides.every((side) => side === "ts" || side === "rs"), "--sides takes ts, rs, or ts,rs")
const rust = option("--rust-bin")
if (sides.includes("rs")) assert.ok(rust && await Bun.file(path.resolve(rust)).exists(), "--rust-bin must name an existing server binary; no implicit build")
const harness = await import(pathToFileURL(path.resolve(source, "packages/cli-rs/parity/cli/client.ts")).href)
const logs = path.resolve(option("--log-dir") ?? `/tmp/opencode/session-environment-parity-${Date.now()}`)
await mkdir(logs, { recursive: true })
const password = "session-environment-fixture-password"
const authorization = `Basic ${Buffer.from(`opencode:${password}`).toString("base64")}`
const probe = "printf '%s|%s|%s|%s|%s' \"${OPENCODE_PARITY_ENV_VALUE-unset}\" \"${OPENCODE_PARITY_ENV_OLD-unset}\" \"${OPENCODE_PARITY_ENV_SERVER-unset}\" \"${TERM-unset}\" \"${OPENCODE_TERMINAL-unset}\""
const inherited = "unset|unset|server-only|xterm-256color|1"
const empty = "unset|unset|unset|xterm-256color|1"
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`

async function until<T>(label: string, read: () => Promise<T | undefined>, child: ReturnType<typeof Bun.spawn>) {
  const deadline = Date.now() + 120_000
  while (Date.now() < deadline) {
    assert.equal(child.exitCode, null, `${label}: server exited with ${child.exitCode}`)
    const value = await read()
    if (value !== undefined) return value
    await Bun.sleep(25)
  }
  throw new Error(`${label}: deadline exceeded`)
}

async function text(file: string) {
  if (!(await Bun.file(file).exists())) return ""
  return readFile(file, "utf8")
}

async function run(side: "ts" | "rs") {
  const box = await harness.sandbox({
    OPENCODE_PASSWORD: password,
    OPENCODE_SERVER_PASSWORD: password,
    OPENCODE_TS_BIN: "/nonexistent/typescript-cli",
    OPENCODE_PARITY_ENV_SERVER: "server-only",
    SHELL: "/bin/sh",
    TERM: "server-terminal",
    OPENCODE_TERMINAL: "server-terminal",
  })
  const config = path.join(box.env.XDG_CONFIG_HOME, "opencode")
  await mkdir(config, { recursive: true })
  await Bun.write(path.join(config, "opencode.json"), "{}\n")
  const records: Array<{ name: string; value: unknown }> = []
  let generation = 0
  let server: ReturnType<typeof Bun.spawn> | undefined
  let base = ""
  const save = async () => Bun.write(path.join(logs, `${side}.json`), JSON.stringify(records, null, 2) + "\n")
  const request = async (method: string, endpoint: string, body?: unknown, raw?: string) => {
    const url = new URL(endpoint, base)
    url.searchParams.set("location[directory]", box.cwd)
    const response = await fetch(url, {
      method,
      headers: { authorization, "content-type": "application/json" },
      body: raw ?? (body === undefined ? undefined : JSON.stringify(body)),
      signal: AbortSignal.timeout(30_000),
    })
    const rawBody = await response.text()
    const value = rawBody && response.headers.get("content-type")?.includes("application/json") ? JSON.parse(rawBody) : rawBody
    return { status: response.status, body: value }
  }
  const record = (name: string, value: unknown) => records.push({ name, value })
  const start = async () => {
    generation++
    const stdout = path.join(logs, `${side}-${generation}.stdout`)
    const stderr = path.join(logs, `${side}-${generation}.stderr`)
    const args = ["serve", "--port", "0", "--hostname", "127.0.0.1"]
    server = Bun.spawn(side === "ts" ? harness.command("ts", args) : [path.resolve(rust!), ...args, "--directory", box.cwd], {
      cwd: box.cwd,
      env: { ...box.env, OPENCODE_CONFIG_DIR: config },
      stdin: "ignore",
      stdout: Bun.file(stdout),
      stderr: Bun.file(stderr),
    })
    base = await until(`${side} readiness`, async () => {
      const match = /server listening on (http:\/\/[^\s]+)/.exec(`${await text(stdout)}\n${await text(stderr)}`)
      if (!match) return undefined
      const info = await fetch(`${match[1]}/api/info`, { headers: { authorization }, signal: AbortSignal.timeout(1_000) }).catch(() => undefined)
      return info?.ok ? match[1] : undefined
    }, server)
  }
  const stop = async () => {
    if (!server || server.exitCode !== null) return
    const child = server
    child.kill("SIGTERM")
    const deadline = Date.now() + 5_000
    while (child.exitCode === null && Date.now() < deadline) await Bun.sleep(25)
    if (child.exitCode === null) child.kill("SIGKILL")
    await child.exited
  }
  const create = async (id?: string) => {
    const result = await request("POST", "/api/session", { id, location: { directory: box.cwd } })
    assert.equal(result.status, 200, `${side}: session creation`)
    assert.equal(typeof result.body.data?.id, "string")
    return result.body.data.id as string
  }
  const upload = async (id: string, variables: Record<string, string>) => {
    const result = await request("PUT", `/api/session/${id}/environment`, { variables })
    assert.deepEqual(result, { status: 204, body: "" }, `${side}: upload`)
  }
  const output = async (id?: string, command = probe) => {
    const created = await request("POST", "/api/shell", { command, metadata: id ? { sessionID: id } : {} })
    assert.equal(created.status, 200, `${side}: shell creation`)
    const shell = created.body.data.id
    await until(`${side} shell completion`, async () => {
      const result = await request("GET", `/api/shell/${shell}`)
      assert.equal(result.status, 200)
      return result.body.data.status === "running" ? undefined : true
    }, server!)
    const result = await request("GET", `/api/shell/${shell}/output`)
    assert.equal(result.status, 200)
    assert.equal(typeof result.body.data.output, "string")
    return result.body.data.output as string
  }
  const check = async (name: string, expected: string, id?: string) => {
    const value = await output(id)
    record(name, value)
    assert.equal(value, expected, `${side}: ${name}`)
  }
  try {
    await start()
    const first = await create()
    const second = await create()
    await upload(first, { OPENCODE_PARITY_ENV_VALUE: "first", OPENCODE_PARITY_ENV_OLD: "old", TERM: "ignored", OPENCODE_TERMINAL: "ignored" })
    await check("submitted variables affect the child and remove omitted inherited variables", "first|old|unset|xterm-256color|1", first)
    await check("unset session inherits server environment", inherited, second)
    await upload(first, { OPENCODE_PARITY_ENV_VALUE: "replacement" })
    await check("second upload replaces the previous snapshot", "replacement|unset|unset|xterm-256color|1", first)
    await upload(first, { OPENCODE_PARITY_ENV_VALUE: "replacement", AGENT: "0", OPENCODE: "0", AI_AGENT: "", OPENCODE_SESSION_ID: "stale" })
    const markers = await output(first, "printf '%s|%s|%s|%s' \"${AGENT-unset}\" \"${OPENCODE-unset}\" \"${AI_AGENT-unset}\" \"${OPENCODE_SESSION_ID-unset}\"")
    assert.equal(markers, "0|0||stale", `${side}: generic shells preserve uploaded agent markers`)
    record("generic shells preserve uploaded agent markers", markers)
    await upload(second, { OPENCODE_PARITY_ENV_VALUE: "second" })
    await Promise.all([
      check("concurrent first session", "replacement|unset|unset|xterm-256color|1", first),
      check("concurrent second session", "second|unset|unset|xterm-256color|1", second),
      check("unscoped shell still inherits server environment", inherited),
    ])
    const invalid = [null, [], {}, { variables: null }, { variables: [] }, ...[1, false, null, {}, []].map((BAD) => ({ variables: { BAD } }))]
    for (const [index, body] of invalid.entries()) {
      const result = await request("PUT", `/api/session/${first}/environment`, body)
      assert.equal(result.status, 400, `${side}: invalid payload ${index}`)
      assert.equal(result.body._tag, "InvalidRequestError")
      assert.equal(result.body.kind, "Payload")
      record(`invalid payload ${index}`, { status: result.status, tag: result.body._tag, kind: result.body.kind })
    }
    for (const raw of ["", "{"]) {
      const result = await request("PUT", `/api/session/${first}/environment`, undefined, raw)
      assert.equal(result.status, 400, `${side}: malformed JSON`)
      record(`malformed JSON ${JSON.stringify(raw)}`, { status: result.status })
    }
    const badID = await request("PUT", "/api/session/not-a-session/environment", { variables: {} })
    assert.equal(badID.status, 400)
    assert.equal(badID.body.kind, "Params")
    record("invalid session ID", { status: badID.status, tag: badID.body._tag, kind: badID.body.kind })
    const missing = await request("PUT", "/api/session/ses_environment_missing/environment", { variables: {} })
    assert.deepEqual(missing, { status: 404, body: { _tag: "SessionNotFoundError", sessionID: "ses_environment_missing", message: "Session not found: ses_environment_missing" } })
    record("missing session", missing)
    const invalidMissing = await request("PUT", "/api/session/ses_environment_missing/environment", {})
    assert.equal(invalidMissing.status, 400, "payload validation precedes session existence")
    await check("rejected uploads leave the previous snapshot intact", "replacement|unset|unset|xterm-256color|1", first)
    const sessionOutput = path.join(box.cwd, "session-shell-output")
    const sessionShell = await request("POST", `/api/session/${first}/shell`, { command: `${probe} > ${quote(sessionOutput)}` })
    assert.equal(sessionShell.status, 204)
    const captured = await until(`${side} session shell output`, async () => {
      const value = await text(sessionOutput)
      return value.includes("|1") ? value : undefined
    }, server!)
    assert.equal(captured, "replacement|unset|unset|xterm-256color|1")
    record("session shell uses the same snapshot", captured)
    const fork = await request("POST", `/api/session/${first}/fork`, {})
    assert.equal(fork.status, 200)
    await check("fork does not inherit the uploaded snapshot", inherited, fork.body.data.id)
    const reload = await request("POST", "/api/location/reload")
    assert.equal(reload.status, 204)
    await check("location reload retains the snapshot", "replacement|unset|unset|xterm-256color|1", first)
    await upload(first, { OPENCODE_PARITY_ENV_VALUE: "" })
    await check("empty string is a present value", "|unset|unset|xterm-256color|1", first)
    await upload(first, {})
    await check("empty map does not fall back to server environment", empty, first)
    await upload(first, { OPENCODE_PARITY_ENV_VALUE: "before-delete" })
    const deleted = await request("DELETE", `/api/session/${first}`)
    assert.equal(deleted.status, 204)
    const deletedUpload = await request("PUT", `/api/session/${first}/environment`, { variables: {} })
    assert.equal(deletedUpload.status, 404)
    await create(first)
    await check("deletion clears the snapshot before ID reuse", inherited, first)
    await check("deletion leaves other sessions isolated", "second|unset|unset|xterm-256color|1", second)
    await upload(first, { OPENCODE_PARITY_ENV_VALUE: "before-restart" })
    await stop()
    await start()
    assert.equal((await request("GET", `/api/session/${first}`)).status, 200, "session record survives restart")
    await check("process restart does not persist uploaded environments", inherited, first)
    return records.toSorted((a, b) => a.name.localeCompare(b.name))
  } finally {
    try {
      await save()
    } finally {
      try {
        await stop()
      } finally {
        await rm(box.root, { recursive: true, force: true })
      }
    }
  }
}

const results: Partial<Record<"ts" | "rs", Awaited<ReturnType<typeof run>>>> = {}
for (const side of sides) results[side as "ts" | "rs"] = await run(side as "ts" | "rs")
if (results.ts && results.rs) assert.deepEqual(results.rs, results.ts)
await Bun.write(path.join(logs, "results.json"), JSON.stringify({ comparison: "exact outputs, statuses, schema error tag/kind, and missing-session error; schema diagnostic wording excluded", results }, null, 2) + "\n")
console.log(`Session environment parity passed for ${sides.join(",")}; reports: ${logs}`)
