import assert from "node:assert/strict"
import { mkdir, rm, symlink } from "node:fs/promises"
import path from "node:path"
import { tmpdir } from "node:os"
import { requestLog, type CliCase } from "../parity/cli/run.ts"
import { sandbox, command, withServer, type Side } from "../parity/cli/client.ts"
import { startFakeServer } from "../parity/lib/fake-server.ts"
import { createHash } from "node:crypto"

const logs = process.env.OPENCODE_PLUGIN_LIST_LOG_DIR ?? path.join(tmpdir(), "opencode-plugin-list-parity")
await mkdir(logs, { recursive: true })
async function runCli(side: Side, value: CliCase) {
  const box = await sandbox(value.env)
  const fake = await startFakeServer(value.server)
  try {
    box.env.OPENCODE_PASSWORD = fake.password
    await value.setup?.(box.root, fake.url, fake.password)
    const process = Bun.spawn(command(side, withServer(value.args, fake.url)), {
      cwd: box.cwd, env: box.env, stdin: "ignore", stdout: "pipe", stderr: "pipe", timeout: value.timeout ?? 60_000,
    })
    const [stdout, stderr, exit] = await Promise.all([new Response(process.stdout).text(), new Response(process.stderr).text(), process.exited])
    const stable = (text: string) => text.replaceAll(box.root, "<root>").replaceAll(fake.url, "<server>")
    return { exit, stdout: stable(stdout), stderr: stable(stderr), requests: requestLog(fake.requests, { root: box.root, server: fake.url }) }
  } finally {
    await fake.stop()
    await rm(box.root, { recursive: true, force: true })
  }
}
const features = { server: true }
const state = { status: "active" }
const builtin = { id: "opencode.core", source: { type: "builtin" }, features, state }
const packagePlugin = { id: "alpha", source: { type: "package", target: "fixture-plugin", version: "0123456789abcdef0123456789abcdef01234567" }, features, state }
const server = (data: unknown[]) => ({ routes: [{ path: "/api/plugin", json: { location: { directory: "/work" }, data } }] })
const write = async (root: string, file: string, content: unknown) => {
  await Bun.write(path.join(root, file), typeof content === "string" ? content : JSON.stringify(content))
}
const config = "home/.config/opencode"
const cache = "home/.cache/opencode/npm"
const git = "github:fixture/plugin"
const gitKey = `git-plugin-${createHash("sha256").update(git).digest("hex").slice(0, 12)}`
const cases: Array<{ name: string; value: CliCase; exit?: number }> = [
  { name: "empty", value: { args: ["plugin", "list"], server: server([]) } },
  { name: "builtin-hidden", value: { args: ["plugin", "list"], server: server([builtin]) } },
  { name: "builtin-visible", value: { args: ["plugin", "list", "--builtin"], server: server([builtin, packagePlugin]) } },
  { name: "server-sorting", value: { args: ["plugin", "list"], server: server([
    { id: "Zeta", source: { type: "local", path: "/work/zeta" }, features, state },
    packagePlugin,
    { source: { type: "sdk" }, features, state },
    { id: "alpha", source: { type: "package", target: "a-plugin" }, features, state },
    { id: "unicode😀", source: { type: "package", target: "unicode", version: "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef" }, features, state },
  ]) } },
  { name: "local-discovery", value: { args: ["plugin", "list"], server: server([]), setup: async root => {
    await write(root, `${config}/cli.json`, { plugins: ["./manual", "./manual", "-disabled", "*", "opencode.core", "scope.*"] })
    await write(root, `${config}/manual/tui.ts`, "export default {}")
    await write(root, `${config}/plugins/global/tui.tsx`, "export default {}")
    await write(root, "work/.opencode/plugins/project/tui.js", "export default {}")
    await write(root, "work/.opencode/plugins/server-only/server.ts", "export default {}")
  } } },
  { name: "local-exports", value: { args: ["plugin", "list"], server: server([]), setup: async root => {
    await write(root, `${config}/cli.json`, { plugins: ["./mapped", "./blocked", "./conventional", "./file-url", "file://" + path.join(root, config, "file-url")] })
    await write(root, `${config}/mapped/package.json`, { name: "mapped", exports: { "./tui": { bun: "./lib/tui.tsx", default: "./missing.js" } } })
    await write(root, `${config}/mapped/lib/tui.tsx`, "export default {}")
    await write(root, `${config}/blocked/package.json`, { name: "blocked", exports: { ".": "./server.ts" } })
    await write(root, `${config}/blocked/tui.ts`, "export default {}")
    await write(root, `${config}/conventional/package.json`, "[1,2]")
    await write(root, `${config}/conventional/tui.js`, "export default {}")
    await write(root, `${config}/file-url/tui.js`, "export default {}")
  } } },
  { name: "cached-packages", value: { args: ["plugin", "list"], server: server([]), setup: async root => {
    await write(root, `${config}/cli.json`, { plugins: ["fixture-plugin", "@scope/package@^1", git, "missing-package", "https://example.test/plugin.tgz", "alias@npm:fixture-plugin"] })
    for (const [key, name, version] of [["fixture-plugin@latest", "fixture-plugin", "1.0.0"], ["@scope/package@^1", "@scope/package", "2.0.0"], [gitKey, "git-plugin", "3.0.0"]]) {
      const directory = `${cache}/${key}/100`
      await write(root, `${directory}/package.json`, { dependencies: { [name]: "*" } })
      await write(root, `${directory}/node_modules/${name}/package.json`, { name, version, exports: { "./tui": "./tui.js" } })
      await write(root, `${directory}/node_modules/${name}/tui.js`, "export default {}")
      if (key === gitKey) await write(root, `${directory}/node_modules/.package-lock.json`, { packages: { "node_modules/git-plugin": { resolved: "git+https://example.test/plugin.git#0123456789abcdef0123456789abcdef01234567::path:plugin" } } })
    }
    await write(root, `${cache}/fixture-plugin@latest/200/node_modules/fixture-plugin/package.json`, { name: "fixture-plugin", version: "2.0.0", exports: { "./tui": "./tui.js" } })
    await write(root, `${cache}/fixture-plugin@latest/200/node_modules/fixture-plugin/tui.js`, "export default {}")
    await write(root, `${cache}/fixture-plugin@latest/200.rejected`, "")
  } } },
  { name: "shared-package", value: { args: ["plugin", "list"], server: server([packagePlugin]), setup: async root => {
    await write(root, `${config}/cli.json`, { plugins: ["fixture-plugin", "fixture-plugin"] })
    await write(root, `${cache}/fixture-plugin@latest/100/node_modules/fixture-plugin/package.json`, { name: "fixture-plugin", version: "1.0.0", exports: { "./tui": "./tui.js" } })
    await write(root, `${cache}/fixture-plugin@latest/100/node_modules/fixture-plugin/tui.js`, "export default {}")
  } } },
  { name: "overlay", value: { args: ["plugin", "list"], env: { OPENCODE_CLI_CONFIG_CONTENT: '{"plugins":["./overlay"]}' }, server: server([]), setup: async root => {
    await write(root, `${config}/overlay/tui.ts`, "export default {}")
  } } },
  { name: "symlink-discovery", value: { args: ["plugin", "list"], server: server([]), setup: async root => {
    await write(root, `${config}/actual/tui.js`, "export default {}")
    await mkdir(path.join(root, config, "plugins"), { recursive: true })
    await symlink(path.join(root, config, "actual"), path.join(root, config, "plugins/link"))
    await symlink(path.join(root, "missing"), path.join(root, config, "plugins/missing"))
  } } },
  { name: "invalid-lockfile", value: { args: ["plugin", "list"], server: server([]), setup: async root => {
    await write(root, `${config}/cli.json`, { plugins: [git] })
    const directory = `${cache}/${gitKey}/100`
    await write(root, `${directory}/package.json`, { dependencies: { "git-plugin": "*" } })
    await write(root, `${directory}/node_modules/git-plugin/package.json`, { name: "git-plugin", version: "3.0.0", exports: { "./tui": "./tui.js" } })
    await write(root, `${directory}/node_modules/git-plugin/tui.js`, "export default {}")
    await write(root, `${directory}/package-lock.json`, { packages: { "node_modules/git-plugin": { resolved: "git+https://example.test/plugin.git#0123456789abcdef0123456789abcdef01234567" }, "node_modules/other": { resolved: 42 } } })
    await write(root, `${directory}/node_modules/.package-lock.json`, { packages: { "node_modules/git-plugin": { resolved: "git+https://example.test/plugin.git#bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb" } } })
  } } },
  { name: "remote-file-url", exit: 1, value: { args: ["plugin", "list"], env: { OPENCODE_CLI_CONFIG_CONTENT: '{"plugins":["file://remote-host/path"]}' }, server: server([]) } },
  { name: "encoded-file-separator", exit: 1, value: { args: ["plugin", "list"], env: { OPENCODE_CLI_CONFIG_CONTENT: '{"plugins":["file:///tmp/encoded%2Fpath"]}' }, server: server([]) } },
  { name: "project-filesystem-error", exit: 1, value: { args: ["plugin", "list"], server: server([]), setup: async root => {
    await symlink(".git", path.join(root, "work/.git"))
  } } },
]
const results = []
const typescriptOnly = Bun.argv.includes("--typescript-only")
for (const fixture of cases) {
  fixture.value.env = { OPENCODE_TS_BIN: "/nonexistent/typescript-cli", ...fixture.value.env }
  fixture.value.timeout = 60_000
  const typescript = await runCli("ts", fixture.value)
  if (typescriptOnly) {
    assert.equal(typescript.exit, fixture.exit ?? 0, JSON.stringify(typescript))
    results.push({ case: fixture.name, exit: 0, record: typescript })
    continue
  }
  const rust = await runCli("rs", fixture.value)
  await Bun.write(`${logs}/oracle-${fixture.name}.json`, JSON.stringify({ typescript, rust }, null, 2) + "\n")
  assert.equal(typescript.exit, fixture.exit ?? 0, JSON.stringify(typescript))
  if (fixture.exit) {
    assert.equal(rust.exit, typescript.exit, fixture.name)
    assert.equal(rust.stdout, typescript.stdout, fixture.name)
    assert.deepEqual(rust.requests, typescript.requests, fixture.name)
    assert.ok(rust.stderr && typescript.stderr, fixture.name)
  } else assert.deepEqual(rust, typescript, fixture.name)
  results.push({ case: fixture.name, exit: 0, comparison: fixture.exit ? "exit, stdout, requests, and nonempty stderr; diagnostic wording differs" : "exact", record: rust })
}
await Bun.write(`${logs}/oracle-results${typescriptOnly ? "-typescript" : ""}.json`, JSON.stringify(results, null, 2) + "\n")
