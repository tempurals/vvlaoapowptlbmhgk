import assert from "node:assert/strict"
import { mkdir, rm } from "node:fs/promises"
import path from "node:path"

const root = path.resolve(process.env.OPENCODE_RS_ROOT ?? process.cwd())
const typescriptOnly = process.argv.includes("--typescript-only")
for (const name of typescriptOnly ? [] : ["OPENCODE_RS_BIN", "OPENCODE_SERVER_BIN"]) {
  const file = process.env[name]
  if (!file || !path.isAbsolute(file) || !(await Bun.file(file).exists()))
    throw new Error(`${name} must name an existing absolute binary path; this script never builds`)
}
process.env.PARITY_SANDBOX_DIR ??= "/tmp/opencode/pending-forms/runs"
const { command, sandbox } = await import(path.join(root, "parity/cli/client.ts"))
const fields = [{ key: "answer", type: "string", required: true }]
const metadata = { kind: "question" }

async function run(side: "ts" | "rs") {
  const box = await sandbox({
    OPENCODE_PASSWORD: "pending-forms-fixture-password",
    OPENCODE_SERVER_PASSWORD: "pending-forms-fixture-password",
    OPENCODE_TS_BIN: "/nonexistent/typescript-cli",
    ...(side === "rs" ? { OPENCODE_SERVER_BIN: process.env.OPENCODE_SERVER_BIN! } : {}),
    NO_COLOR: "1",
  })
  const other = path.join(box.root, "other")
  const empty = path.join(box.root, "empty")
  await Promise.all([mkdir(other), mkdir(empty)])
  const proc = Bun.spawn(command(side, ["serve", "--port", "0", "--hostname", "127.0.0.1"]), {
    cwd: box.cwd,
    env: box.env,
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
    timeout: 60_000,
  })
  const ready = Promise.withResolvers<string>()
  const output: string[] = []
  async function drain(stream: ReadableStream<Uint8Array>) {
    const reader = stream.getReader()
    const decoder = new TextDecoder()
    let text = ""
    for (;;) {
      const chunk = await reader.read()
      if (chunk.done) return
      const value = decoder.decode(chunk.value, { stream: true })
      text = (text + value).slice(-8192)
      const url = text.match(/listening on (http:\/\/127\.0\.0\.1:\d+)/)?.[1]
      if (url) ready.resolve(url)
      output.push(value)
      if (output.length > 100) output.shift()
    }
  }
  const logs = Promise.all([drain(proc.stdout), drain(proc.stderr)])
  const exit = proc.exited.then((code) => {
    ready.reject(new Error(`${side} exited ${code} before announcing a URL\n${output.join("")}`))
    return code
  })
  try {
    const base = await ready.promise
    const headers = {
      Authorization: `Basic ${Buffer.from("opencode:pending-forms-fixture-password").toString("base64")}`,
      "Content-Type": "application/json",
    }
    async function request(method: string, route: string, body?: unknown, location?: string) {
      const url = new URL(route, base)
      if (location) url.searchParams.set("location[directory]", location)
      const response = await fetch(url, {
        method,
        headers,
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        signal: AbortSignal.timeout(10_000),
      })
      if (response.status === 204) return undefined
      const text = await response.text()
      assert.ok(response.ok, `${side} ${method} ${url.pathname}: ${response.status} ${text}`)
      return JSON.parse(text)
    }
    async function list(route: string, expected: string[], location?: string) {
      const result = await request("GET", route, undefined, location)
      assert.ok(Array.isArray(result.data))
      if (route === "/api/form") assert.equal(result.location.directory, location ?? box.cwd)
      const ids = result.data.map((form: { id: string; sessionID: string }) => {
        assert.deepEqual(form, { id: form.id, sessionID: form.sessionID, title: form.id, metadata, fields })
        return form.id
      }).sort()
      assert.deepEqual(ids, [...expected].sort(), `${side} ${route} at ${location ?? box.cwd}`)
      return ids
    }

    for (const [id, directory] of [["ses_forms_here", box.cwd], ["ses_forms_other", other]]) {
      const result = await request("POST", "/api/session", { id, location: { directory } })
      assert.equal(result.data.id, id)
    }
    for (const [id, owner] of [
      ["frm_here", "ses_forms_here"],
      ["frm_other", "ses_forms_other"],
      ["frm_global", "global"],
      ["frm_global_other", "global"],
      ["frm_answered", "ses_forms_here"],
      ["frm_cancelled", "ses_forms_here"],
      ["frm_global_answered", "global"],
      ["frm_global_cancelled", "global"],
    ]) {
      const result = await request("POST", `/api/session/${owner}/form`, {
        id, title: id, metadata, fields,
      }, id === "frm_global_other" ? other : undefined)
      assert.deepEqual(result.data, { id, sessionID: owner, title: id, metadata, fields })
    }

    const initial = await list("/api/form", [
      "frm_here", "frm_global", "frm_answered", "frm_cancelled", "frm_global_answered", "frm_global_cancelled",
    ])
    for (const [owner, id, status] of [
      ["ses_forms_here", "frm_answered", "answered"],
      ["ses_forms_here", "frm_cancelled", "cancelled"],
      ["global", "frm_global_answered", "answered"],
      ["global", "frm_global_cancelled", "cancelled"],
    ]) {
      const route = `/api/session/${owner}/form/${id}`
      const cancellation = owner === "global" ? `${route}?message=not%20needed` : route
      assert.equal(await request(
        status === "answered" ? "POST" : "DELETE",
        status === "answered" ? `${route}/reply` : cancellation,
        status === "answered" ? { answer: { answer: "yes" } } : undefined,
      ), undefined)
      const detail = await request("GET", route)
      assert.equal(detail.data.state.status, status)
      if (status === "answered") assert.deepEqual(detail.data.state, { status, answer: { answer: "yes" } })
      else assert.deepEqual(detail.data.state, owner === "global" ? { status, message: "not needed" } : { status })
      assert.equal("_directory" in detail.data, false)
    }

    const localSession = await list("/api/session/ses_forms_here/form", ["frm_here"])
    const otherSession = await list("/api/session/ses_forms_other/form", ["frm_other"])
    const localForms = await list("/api/form", ["frm_here", "frm_global"])
    const explicitLocal = await list("/api/form", ["frm_here", "frm_global"], box.cwd)
    const otherForms = await list("/api/form", ["frm_other", "frm_global_other"], other)
    const emptyForms = await list("/api/form", [], empty)
    const detail = await request("GET", "/api/session/global/form/frm_global_other", undefined, other)
    assert.deepEqual(detail.data, {
      id: "frm_global_other", sessionID: "global", title: "frm_global_other", metadata, fields,
      state: { status: "pending" },
    })
    return { initial, localSession, otherSession, localForms, explicitLocal, otherForms, emptyForms }
  } finally {
    if (proc.exitCode === null) proc.kill("SIGTERM")
    await exit
    await logs
    await rm(box.root, { recursive: true, force: true })
  }
}

const ts = await run("ts")
const native = typescriptOnly ? undefined : await run("rs")
if (native) assert.deepEqual(native, ts)
const result = { ok: true, ts, native }
if (process.env.OPENCODE_FORMS_LOG_DIR) {
  await mkdir(process.env.OPENCODE_FORMS_LOG_DIR, { recursive: true })
  await Bun.write(path.join(process.env.OPENCODE_FORMS_LOG_DIR, typescriptOnly ? "oracle-typescript.json" : "oracle-results.json"), JSON.stringify(result, null, 2) + "\n")
}
console.log(JSON.stringify(result, null, 2))
