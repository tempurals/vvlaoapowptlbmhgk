import assert from "node:assert/strict"
import { createHash } from "node:crypto"
import { chmod, link, lstat, mkdir, readdir, readFile, rm, symlink, writeFile } from "node:fs/promises"
import path from "node:path"
import { tmpdir } from "node:os"
import { command, normalize, sandbox, type Sandbox, type Side } from "../parity/cli/client.ts"

const logs = process.env.OPENCODE_UNINSTALL_LOG_DIR ?? path.join(tmpdir(), "opencode-uninstall-parity")
await mkdir(logs, { recursive: true })

async function write(root: string, relative: string, content: string) {
  const file = path.join(root, relative)
  await mkdir(path.dirname(file), { recursive: true })
  await writeFile(file, content)
}

async function snapshot(root: string): Promise<Record<string, string>> {
  const result: Record<string, string> = {}
  const walk = async (directory: string) => {
    for (const name of (await readdir(directory)).sort()) {
      const file = path.join(directory, name)
      const relative = path.relative(root, file)
      if (relative === "home/.cache/bun" || relative === "tmp") continue
      const info = await lstat(file)
      if (info.isSymbolicLink()) result[relative] = "symlink"
      else if (info.isDirectory()) await walk(file)
      else result[relative] = createHash("sha256").update(await readFile(file)).digest("hex")
    }
  }
  await walk(root)
  return result
}

type Fixture = {
  name: string
  args: string[]
  exit: number
  installation?: "curl" | "npm" | "pnpm" | "bun" | "yarn" | "vp"
  packageFailure?: boolean
  setup?: (box: Sandbox) => Promise<void>
  verify: (before: Record<string, string>, after: Record<string, string>) => void
}

const preserved = {
  "home/.config/opencode/opencode.json": '{"model":"fixture/model"}\n',
  "home/.config/opencode/cli.json": '{"plugins":[]}\n',
  "home/.local/share/opencode/auth.json": '{"fixture":"credential"}\n',
  "home/.local/state/opencode/history.jsonl": '{"prompt":"keep"}\n',
}
const unchanged = (before: Record<string, string>, after: Record<string, string>) => assert.deepEqual(after, before)
const fixtures: Fixture[] = [
  { name: "dry-run-empty", args: ["uninstall", "--dry-run"], exit: 0, verify: unchanged },
  { name: "dry-run-populated", args: ["uninstall", "--dry-run"], exit: 0, setup: async box => {
    await write(box.root, "home/.cache/opencode/npm/plugin/entry.js", "keep cache\n")
    await write(box.root, "home/.local/state/opencode/service.json", '{"fixture":"default"}\n')
    await write(box.root, "home/.local/state/opencode/service-beta.json", '{"fixture":"beta"}\n')
    await write(box.root, "home/.local/state/opencode/service-not-a-registration.txt", "unrelated\n")
  }, verify: unchanged },
  { name: "dry-run-force", args: ["uninstall", "--dry-run", "--force"], exit: 0, setup: async box => {
    await write(box.root, "home/.cache/opencode/fixture", "preserve\n")
  }, verify: unchanged },
  { name: "noninteractive-refusal", args: ["uninstall"], exit: 1, setup: async box => {
    await write(box.root, "home/.cache/opencode/fixture", "preserve\n")
  }, verify: unchanged },
  { name: "force-removes-only-cache", args: ["uninstall", "--force"], exit: 0, setup: async box => {
    await write(box.root, "home/.cache/opencode/npm/fixture/entry.js", "remove\n")
    await write(box.root, "home/.cache/unrelated/keep", "retain\n")
    await symlink(path.join(box.root, "home/.config/opencode"), path.join(box.root, "home/.cache/opencode/config-link"))
  }, verify: (before, after) => {
    assert.deepEqual(after, Object.fromEntries(Object.entries(before).filter(([file]) => !file.startsWith("home/.cache/opencode/"))))
  } },
  { name: "force-missing-cache", args: ["uninstall", "--force"], exit: 0, verify: unchanged },
  { name: "curl-dry-run", args: ["uninstall", "--dry-run"], exit: 0, installation: "curl", setup: async box => {
    await write(box.root, "home/.bashrc", '# opencode\nexport PATH="$HOME/.opencode/bin:$PATH"\nexport KEEP=1\n')
  }, verify: unchanged },
  { name: "curl-force-cleans-shell", args: ["uninstall", "--force"], exit: 0, installation: "curl", setup: async box => {
    await write(box.root, "home/.bashrc", '# opencode\nexport PATH="$HOME/.opencode/bin:$PATH"\nexport KEEP=1\n')
    await write(box.root, "home/.cache/opencode/fixture", "remove\n")
  }, verify: (before, after) => {
    const expected = Object.fromEntries(Object.entries(before).filter(([file]) => !file.startsWith("home/.cache/opencode/")))
    expected["home/.bashrc"] = createHash("sha256").update("export KEEP=1\n").digest("hex")
    assert.deepEqual(after, expected)
  } },
  { name: "curl-shared-bin-keeps-shell", args: ["uninstall", "--force"], exit: 0, installation: "curl", setup: async box => {
    await write(box.root, "home/.bashrc", '# opencode\nexport PATH="$HOME/.opencode/bin:$PATH"\n')
    await write(box.root, "home/.opencode/bin/another-version", "keep\n")
  }, verify: unchanged },
  ...(["npm", "pnpm", "bun", "yarn", "vp"] as const).map(installation => ({
    name: `${installation}-force`, args: ["uninstall", "--force"], exit: 0, installation, verify: unchanged,
  })),
  { name: "npm-failure-after-cache-cleanup", args: ["uninstall", "--force"], exit: 1, installation: "npm", packageFailure: true, setup: async box => {
    await write(box.root, "home/.cache/opencode/npm/fixture", "remove\n")
  }, verify: (before, after) => assert.deepEqual(after, Object.fromEntries(Object.entries(before).filter(([file]) => !file.startsWith("home/.cache/opencode/")))) },
]

async function run(side: Side, fixture: Fixture) {
  const box = await sandbox({ OPENCODE_TS_BIN: "/nonexistent/typescript-opencode", NO_COLOR: "1", BUN_RUNTIME_TRANSPILER_CACHE_PATH: "0", SHELL: "/bin/bash" })
  try {
    const args = command(side, fixture.args)
    if (side === "ts") args[0] = Bun.which("bun")!
    if (fixture.installation) {
      const method = fixture.installation
      const executable = method === "curl"
        ? "home/.opencode/bin/opencode"
        : `install/${method}/@opencode-ai/cli/bin/opencode`
      const file = path.join(box.root, executable)
      await mkdir(path.dirname(file), { recursive: true })
      if (side === "rs") {
        await link(args[0], file)
        args[0] = file
      } else {
        await writeFile(file, "fixture executable\n")
        await write(box.root, "preload.ts", "process.execPath = process.env.OPENCODE_FIXTURE_EXECUTABLE!\n")
        box.env.OPENCODE_FIXTURE_EXECUTABLE = file
        args.splice(1, 0, `--preload=${path.join(box.root, "preload.ts")}`)
      }
      if (method !== "curl") {
        await write(box.root, `install/${method}/@opencode-ai/cli/package.json`, '{"name":"@opencode-ai/cli","bin":{"opencode":"bin/opencode"}}')
        for (const manager of ["npm", "pnpm", "bun", "yarn", "vp"]) {
          const output = manager === method ? manager === "vp" ? '[{"name":"@opencode-ai/cli","version":"1.0.0"}]' : "@opencode-ai/cli" : ""
          const failure = fixture.packageFailure ? "printf '%s\\n' 'fixture uninstall failure' >&2; exit 7" : "exit 0"
          const script = `#!/bin/sh\ncase "$1:$2" in uninstall:*|remove:*|global:remove) printf '%s\\n' "$@" > "$OPENCODE_FIXTURE_REMOVAL"; ${failure};; *) printf '%s\\n' '${output}';; esac\n`
          await write(box.root, `managers/${manager}`, script)
          await chmod(path.join(box.root, `managers/${manager}`), 0o755)
        }
        box.env.PATH = `${path.join(box.root, "managers")}:/usr/bin:/bin`
        box.env.OPENCODE_FIXTURE_REMOVAL = path.join(box.root, "tmp/removal-args")
      }
    }
    for (const [file, content] of Object.entries(preserved)) await write(box.root, file, content)
    await fixture.setup?.(box)
    const before = await snapshot(box.root)
    const process = Bun.spawn(args, { cwd: box.cwd, env: box.env, stdin: "ignore", stdout: "pipe", stderr: "pipe" })
    const [stdout, stderr, exit] = await Promise.all([new Response(process.stdout).text(), new Response(process.stderr).text(), process.exited])
    const after = await snapshot(box.root)
    const filter = (tree: Record<string, string>) => Object.fromEntries(Object.entries(tree).filter(([file]) => !file.startsWith("tmp/") && !file.startsWith("home/.local/share/opencode/log/") && !file.startsWith("home/.local/state/opencode/log/")))
    fixture.verify(filter(before), filter(after))
    const removal = await readFile(path.join(box.root, "tmp/removal-args"), "utf8").catch(() => null)
    if (fixture.installation && fixture.installation !== "curl") {
      const expected = {
        npm: ["uninstall", "--global"], pnpm: ["remove", "--global"], bun: ["remove", "--global"],
        yarn: ["global", "remove"], vp: ["uninstall", "-g"],
      }[fixture.installation]
      assert.equal(removal, [...expected, "@opencode-ai/cli", ""].join("\n"), fixture.name)
    } else assert.equal(removal, null, fixture.name)
    const directories = Object.fromEntries(await Promise.all([
      "home/.cache/opencode/bin", "home/.config/opencode", "home/.local/state/opencode",
      "home/.local/share/opencode/log", "home/.local/share/opencode/repos", "tmp/opencode",
    ].map(async relative => [relative, await lstat(path.join(box.root, relative)).then(info => info.isDirectory(), () => false)])))
    const result = { exit, stdout: normalize(stdout, { root: box.root }), stderr: normalize(stderr, { root: box.root }), removal, directories }
    await writeFile(path.join(logs, `${fixture.name}-${side}.json`), JSON.stringify(result, null, 2) + "\n")
    return result
  } finally {
    await rm(box.root, { recursive: true, force: true })
  }
}

const results = []
for (const fixture of fixtures) {
  const typescript = await run("ts", fixture)
  assert.equal(typescript.exit, fixture.exit, fixture.name)
  if (process.argv.includes("--typescript-only")) {
    results.push({ case: fixture.name, exit: 0, record: typescript })
    continue
  }
  const rust = await run("rs", fixture)
  assert.deepEqual(rust, typescript, fixture.name)
  results.push({ case: fixture.name, exit: 0, record: rust })
}
await writeFile(path.join(logs, `oracle-results${process.argv.includes("--typescript-only") ? "-typescript" : ""}.json`), JSON.stringify(results, null, 2) + "\n")
