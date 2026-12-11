//! Runs service and pairing commands with an isolated home, channel and fake server binary.
#![cfg(unix)]

use std::path::PathBuf;
use std::process::{Command, Output};

use opencode_service::ts_command::write_script;

const SERVICE: &str = r#"
import { appendFile, rename, writeFile } from "node:fs/promises"
const [registration, log] = process.argv.slice(2)
const urls = (process.env.FAKE_URLS ?? "").split(",").filter(Boolean)
const server = Bun.serve({
  hostname: "127.0.0.1",
  port: 0,
  async fetch(request) {
    const path = new URL(request.url).pathname
    await appendFile(log, `${process.pid} ${request.method} ${path}\n`)
    if (path === "/api/info")
      return Response.json({ version: "fake", pid: process.pid, urls: [...urls, server.url.origin], paths: { tmp: "/tmp" } })
    if (path === "/api/experimental/persistent-pty/shutdown") return new Response(null, { status: 204 })
    if (path === "/api/pair") return Response.json({ code: "CODE7", expires_in: 300 })
    return new Response(null, { status: 404 })
  },
})
process.on("SIGTERM", async () => {
  await appendFile(log, `${process.pid} SIGTERM\n`)
  process.exit(0)
})
await writeFile(registration + ".tmp", JSON.stringify({ id: crypto.randomUUID(), version: "fake", url: server.url.origin, pid: process.pid, password: "private" }))
await rename(registration + ".tmp", registration)
"#;

struct Sandbox {
    root: opencode_util::temp::TempDir,
}

impl Sandbox {
    fn new() -> Option<Self> {
        if Command::new("bun").arg("--version").output().is_err() {
            assert!(
                std::env::var_os("OPENCODE_RS_REQUIRE_TS").is_none(),
                "OPENCODE_RS_REQUIRE_TS is set, but skipped: bun is not on PATH"
            );
            eprintln!("skipped: bun is not on PATH");
            return None;
        }
        let sandbox = Self { root: opencode_util::temp::tempdir().unwrap() };
        for dir in ["home", "state/opencode", "config/opencode", "data", "cache", "work"] {
            std::fs::create_dir_all(sandbox.path(dir)).unwrap();
        }
        std::fs::write(sandbox.path("service.ts"), SERVICE).unwrap();
        let script = format!(
            r#"#!/bin/sh
echo "$*" >> '{log}'
case "$*" in
  "serve --service") exec bun '{service}' '{registration}' '{log}' ;;
  *) exit 9 ;;
esac
"#,
            log = sandbox.path("log").display(),
            service = sandbox.path("service.ts").display(),
            registration = sandbox.path("state/opencode/service-local.json").display(),
        );
        write_script(&sandbox.path("opencode-ts"), &script);
        Some(sandbox)
    }

    fn path(&self, part: &str) -> PathBuf {
        self.root.path().join(part)
    }

    fn run(&self, args: &[&str], env: &[(&str, &str)]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_opencode-native"));
        command
            .args(args)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", self.path("home"))
            .env("XDG_STATE_HOME", self.path("state"))
            .env("XDG_CONFIG_HOME", self.path("config"))
            .env("XDG_DATA_HOME", self.path("data"))
            .env("XDG_CACHE_HOME", self.path("cache"))
            .env("OPENCODE_CONFIG_DIR", self.path("config/opencode"))
            .env("OPENCODE_CHANNEL", "local")
            .env("OPENCODE_CLI_NAME", "opencode")
            .env("OPENCODE_SERVER_BIN", self.path("opencode-ts"))
            .env("OPENCODE_TS_BIN", self.path("opencode-ts"))
            .current_dir(self.path("work"));
        for (name, value) in env {
            command.env(name, value);
        }
        command.output().unwrap_or_else(|error| panic!("opencode-native {args:?}: {error}"))
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.path("log")).unwrap_or_default()
    }

    fn registration(&self) -> Option<serde_json::Value> {
        let text = std::fs::read_to_string(self.path("state/opencode/service-local.json")).ok()?;
        serde_json::from_str(&text).ok()
    }

    fn config(&self) -> serde_json::Value {
        let text =
            std::fs::read_to_string(self.path("config/opencode/service-local.json")).unwrap_or_else(|_| "{}".into());
        serde_json::from_str(&text).unwrap()
    }

    // Lines of the request log from the service with this pid.
    fn requests(&self, pid: u64) -> Vec<String> {
        let prefix = format!("{pid} ");
        self.log()
            .lines()
            .filter_map(|line| line.strip_prefix(&prefix).map(str::to_owned))
            .filter(|line| line != "GET /api/info")
            .collect()
    }

    // Waits for a second startup attempt a `service start` left to end. A start slower than the pool's spawn delay
    // starts one; it exits once the registered service answers, but one still starting when that service stops binds
    // the port and registers in its place.
    fn settle(&self) {
        let Some(registration) = self.registration() else { return };
        let registered = pid(&registration);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        while self.serving().into_iter().any(|service| service != registered) {
            assert!(std::time::Instant::now() < deadline, "a second startup attempt is still running");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }

    // PIDs of this sandbox's `serve --service` processes: the environment of the TypeScript service names its home,
    // and only a `bun` process can be one (`/proc` exists on Linux; elsewhere none are seen).
    fn serving(&self) -> Vec<u64> {
        let home = format!("HOME={}", self.path("home").display());
        std::fs::read_dir("/proc")
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|entry| {
                let pid = entry.file_name().to_str()?.parse::<u64>().ok()?;
                let comm = std::fs::read_to_string(entry.path().join("comm")).ok()?;
                (comm.trim_end() == "bun").then_some(pid)
            })
            .filter(|pid| {
                let environ = std::fs::read(format!("/proc/{pid}/environ")).unwrap_or_default();
                environ.split(|byte| *byte == 0).any(|item| item == home.as_bytes())
            })
            .filter(|pid| {
                let cmdline = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
                let args: Vec<&[u8]> = cmdline.split(|byte| *byte == 0).filter(|arg| !arg.is_empty()).collect();
                args.windows(2).any(|pair| pair[0] == b"serve" && pair[1] == b"--service")
            })
            .collect()
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let needle = self.root.path().as_os_str().as_encoded_bytes().to_vec();
        for entry in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
            let Some(pid) = entry.file_name().to_str().and_then(|pid| pid.parse::<i32>().ok()) else { continue };
            let named = std::fs::read(entry.path().join("cmdline"))
                .is_ok_and(|cmdline| cmdline.windows(needle.len()).any(|window| window == needle.as_slice()));
            if named && let Some(pid) = rustix::process::Pid::from_raw(pid) {
                let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
            }
        }
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn pid(registration: &serde_json::Value) -> u64 {
    registration["pid"].as_u64().unwrap()
}

#[test]
fn start_status_stop_and_restart() {
    let Some(sandbox) = Sandbox::new() else { return };
    let status = sandbox.run(&["service", "status"], &[]);
    assert_eq!(text(&status.stdout), "stopped\n");

    let start = sandbox.run(&["service", "start"], &[]);
    assert!(start.status.success(), "{}", text(&start.stderr));
    let first = sandbox.registration().unwrap();
    assert_eq!(text(&start.stdout), format!("{}\n", first["url"].as_str().unwrap()));
    // A second start reuses the running service.
    let again = sandbox.run(&["service", "start"], &[]);
    assert_eq!(again.stdout, start.stdout);
    assert_eq!(sandbox.log().matches("serve --service").count(), 1);
    assert_eq!(text(&sandbox.run(&["service", "status"], &[]).stdout), text(&start.stdout));

    // Restart: SIGTERM, then a new service. No explicit terminal shutdown: the daemon stops with its owner.
    let restart = sandbox.run(&["service", "restart"], &[]);
    assert!(restart.status.success(), "{}", text(&restart.stderr));
    let second = sandbox.registration().unwrap();
    assert_ne!(pid(&second), pid(&first));
    assert_eq!(text(&restart.stdout), format!("{}\n", second["url"].as_str().unwrap()));
    assert_eq!(sandbox.requests(pid(&first)), ["SIGTERM"]);

    let stop = sandbox.run(&["service", "stop"], &[]);
    assert!(stop.status.success(), "{}", text(&stop.stderr));
    assert_eq!(text(&stop.stdout), "");
    assert!(sandbox.registration().is_none());
    assert_eq!(sandbox.requests(pid(&second)), ["SIGTERM"]);
    assert_eq!(text(&sandbox.run(&["service", "status"], &[]).stdout), "stopped\n");
}

#[test]
fn invalid_service_config_is_not_overwritten_while_status_and_stop_still_work() {
    let Some(sandbox) = Sandbox::new() else { return };
    let start = sandbox.run(&["service", "start"], &[]);
    assert!(start.status.success(), "{}", text(&start.stderr));
    let url = text(&start.stdout);
    let registration_before = std::fs::read_to_string(sandbox.path("state/opencode/service-local.json")).unwrap();

    let file = sandbox.path("config/opencode/service-local.json");
    let raw = "{\"hostname\":\"127.0.0.1\",\"port\":\"4096\",\"password\":\"keep-me\",\"env\":{\"KEEP\":\"1\"}}\n";
    std::fs::write(&file, raw).unwrap();

    for args in [
        &["service", "get"][..],
        &["service", "get", "password"][..],
        &["service", "set", "port", "4097"][..],
        &["service", "set", "remote", "true"][..],
        &["service", "unset", "port"][..],
        &["service", "start"][..],
        &["service", "restart"][..],
    ] {
        let output = sandbox.run(args, &[]);
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        let stderr = text(&output.stderr);
        assert!(
            stderr.contains(&format!("ServiceConfig.InvalidError: Invalid service config at {}", file.display())),
            "{args:?}: {stderr}"
        );
        assert!(stderr.contains(r#"["port"]"#), "{args:?}: {stderr}");
        assert_eq!(std::fs::read_to_string(&file).unwrap(), raw, "{args:?}");
        assert_eq!(
            std::fs::read_to_string(sandbox.path("state/opencode/service-local.json")).unwrap(),
            registration_before,
            "{args:?}"
        );
    }

    let status = sandbox.run(&["service", "status"], &[]);
    assert!(status.status.success(), "{}", text(&status.stderr));
    assert_eq!(text(&status.stdout), url);

    let stop = sandbox.run(&["service", "stop"], &[]);
    assert!(stop.status.success(), "{}", text(&stop.stderr));
    assert!(sandbox.registration().is_none());
    assert_eq!(std::fs::read_to_string(&file).unwrap(), raw);
}

#[test]
fn set_stops_the_service_without_ending_terminals() {
    let Some(sandbox) = Sandbox::new() else { return };
    assert!(sandbox.run(&["service", "start"], &[]).status.success());
    let first = sandbox.registration().unwrap();
    // `set disabled false` does not stop the service.
    assert!(sandbox.run(&["service", "set", "disabled", "false"], &[]).status.success());
    assert!(sandbox.registration().is_some());
    let set = sandbox.run(&["service", "set", "port", "5000"], &[]);
    assert!(set.status.success(), "{}", text(&set.stderr));
    assert!(sandbox.registration().is_none());
    assert_eq!(sandbox.requests(pid(&first)), ["SIGTERM"]);
    assert_eq!(sandbox.config(), serde_json::json!({ "disabled": false, "port": 5000 }));
}

#[test]
fn set_remote_true_uses_cached_native_identity_and_stops_the_service() {
    let Some(sandbox) = Sandbox::new() else { return };
    assert!(sandbox.run(&["service", "start"], &[]).status.success());
    let before = sandbox.registration().unwrap();
    let root = sandbox.path("data/opentunnel/default");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(
        root.join("tunnel.json"),
        r#"{"hostname":"t1.tunnel.test","id":"t","certificateExpiry":"2099-01-01T00:00:00.000Z"}"#,
    )
    .unwrap();
    for name in ["token", "private-key.pem", "certificate.pem"] {
        std::fs::write(root.join(name), "synthetic").unwrap();
    }
    std::fs::write(root.join("chain.pem"), "").unwrap();
    // Ensure currently refreshes before using its cached identity. A loopback port-0 proxy refuses every
    // bounded refresh retry without resolving or contacting opentunnel.xyz; the unexpired cache is retained.
    let set = sandbox.run(&["service", "set", "remote", "true"], &[("HTTPS_PROXY", "http://127.0.0.1:0")]);
    assert!(set.status.success(), "{}", text(&set.stderr));
    assert_eq!(text(&set.stdout), "");
    assert!(sandbox.registration().is_none());
    assert_eq!(sandbox.requests(pid(&before)), ["SIGTERM"]);
    let config = sandbox.config();
    let route = config["remote"]["route"].as_str().expect("native enable must persist a remote route");
    assert!(!route.is_empty());
    assert_eq!(config, serde_json::json!({ "remote": { "route": route } }));
    assert_eq!(text(&sandbox.run(&["service", "get", "remote"], &[]).stdout), "true\n");
    assert_eq!(text(&sandbox.run(&["service", "status"], &[]).stdout), "stopped\n");
    assert_eq!(sandbox.log().matches("serve --service").count(), 1);
    assert!(!sandbox.log().contains("service set remote true"));
}

#[test]
fn set_remote_true_fails_natively_without_stopping_or_editing_the_service() {
    let Some(sandbox) = Sandbox::new() else { return };
    assert!(sandbox.run(&["service", "start"], &[]).status.success());
    let before = sandbox.registration().unwrap();
    let config = sandbox.config();
    // Rejected during proxy validation, before DNS or an API request. No real tunnel can be created.
    let set = sandbox.run(&["service", "set", "remote", "true"], &[("HTTPS_PROXY", "socks5://fixture.invalid:1")]);
    assert_eq!(set.status.code(), Some(1));
    assert!(text(&set.stderr).contains("unsupported proxy scheme"));
    assert_eq!(sandbox.registration().unwrap(), before);
    assert_eq!(sandbox.config(), config);
    assert!(!sandbox.log().contains("service set remote true"));
    assert!(!sandbox.requests(pid(&before)).iter().any(|line| line == "SIGTERM"));
}

#[test]
fn pair_remote_uses_native_enable_and_preserves_consent_after_setup_failure() {
    let Some(sandbox) = Sandbox::new() else { return };
    let pair = sandbox.run(&["pair", "--remote", "--yes"], &[("HTTPS_PROXY", "socks5://fixture.invalid:1")]);
    assert_eq!(pair.status.code(), Some(1));
    assert!(text(&pair.stderr).contains("unsupported proxy scheme"));
    assert_eq!(sandbox.config(), serde_json::json!({ "remoteAccepted": true }));
    assert!(!sandbox.log().contains("service set remote true"));
    assert!(sandbox.registration().is_none());
}

#[test]
fn pair_remote_reads_native_identity_and_waits_for_advertised_url() {
    let Some(sandbox) = Sandbox::new() else { return };
    // Pairing only reads the hostname/completeness here; key validation is covered by the Rust TLS fixture.
    let root = sandbox.path("data/opentunnel/default");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(
        root.join("tunnel.json"),
        r#"{"hostname":"t1.tunnel.test","id":"t","certificateExpiry":"2099-01-01T00:00:00.000Z"}"#,
    )
    .unwrap();
    for name in ["token", "private-key.pem", "certificate.pem"] {
        std::fs::write(root.join(name), "synthetic").unwrap();
    }
    std::fs::write(root.join("chain.pem"), "").unwrap();
    std::fs::write(
        sandbox.path("config/opencode/service-local.json"),
        r#"{"remoteAccepted":true,"remote":{"route":"r0ute"}}"#,
    )
    .unwrap();
    let pair = sandbox.run(
        &["pair", "--remote"],
        &[("FAKE_URLS", "https://r0ute.t1.tunnel.test"), ("HTTPS_PROXY", "socks5://fixture.invalid:1")],
    );
    assert!(pair.status.success(), "{}", text(&pair.stderr));
    let stdout = text(&pair.stdout);
    assert!(stdout.contains("expire in 5 minutes."), "{stdout}");
    assert!(stdout.contains("  https://r0ute.t1.tunnel.test/auth/connect/CODE7\n\n  ██"), "{stdout}");
    assert!(!stdout.contains("127.0.0.1") && !stdout.contains("This will expose"), "{stdout}");
    assert!(!sandbox.log().contains("service set remote true"));
    assert_eq!(sandbox.config(), serde_json::json!({ "remoteAccepted": true, "remote": { "route": "r0ute" } }));
}

#[test]
fn pair_prints_links_and_the_ssh_hint() {
    let Some(sandbox) = Sandbox::new() else { return };
    let pair = sandbox.run(&["pair"], &[]);
    assert!(pair.status.success(), "{}", text(&pair.stderr));
    let url = sandbox.registration().unwrap()["url"].as_str().unwrap().to_owned();
    let port = url.rsplit(':').next().unwrap();
    assert_eq!(
        text(&pair.stdout),
        format!(
            "\n  Open a link to connect. Links work once and expire in 5 minutes.\n\n  {url}/auth/connect/CODE7\n\n"
        )
    );
    assert!(
        text(&pair.stderr).contains(&format!("  ssh -L {port}:127.0.0.1:{port} <host>\n")),
        "{}",
        text(&pair.stderr)
    );
    let pid = pid(&sandbox.registration().unwrap());
    assert_eq!(sandbox.requests(pid), ["POST /api/pair"]);
}

// Interop with the real TS CLI from source, in the same sandbox: a service TS started is seen, stopped, and
// restarted by Rust, and the other way round. The TS CLI runs under `env -i` with only the sandbox's variables,
// on a free port from its service config. Needs a TS checkout with `node_modules` (`OPENCODE_TS_ROOT`, else this
// repository); without one the test passes with a note.
#[test]
fn interop_with_a_typescript_service() {
    let root = std::env::var_os("OPENCODE_TS_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../../../..")));
    if !root.join("node_modules").is_dir() || !root.join("packages/cli/src/index.ts").is_file() {
        assert!(
            std::env::var_os("OPENCODE_RS_REQUIRE_TS").is_none(),
            "OPENCODE_RS_REQUIRE_TS is set, but skipped: no TypeScript checkout with node_modules; set OPENCODE_TS_ROOT"
        );
        eprintln!("skipped: no TypeScript checkout with node_modules; set OPENCODE_TS_ROOT");
        return;
    }
    let Some(sandbox) = Sandbox::new() else { return };
    let vars = [
        ("HOME", "home"),
        ("XDG_STATE_HOME", "state"),
        ("XDG_CONFIG_HOME", "config"),
        ("XDG_DATA_HOME", "data"),
        ("XDG_CACHE_HOME", "cache"),
        ("OPENCODE_CONFIG_DIR", "config/opencode"),
    ]
    .map(|(name, dir)| format!("{name}='{}'", sandbox.path(dir).display()))
    .join(" ");
    let wrapper = sandbox.path("opencode-ts-source");
    write_script(
        &wrapper,
        &format!(
            "#!/bin/sh\ncd '{}/packages/cli' || exit 1\nexec env -i PATH=\"$PATH\" {vars} OPENCODE_DISABLE_MODELS_FETCH=1 OPENCODE_DISABLE_AUTOUPDATE=1 bun run --silent src/index.ts \"$@\"\n",
            root.display()
        ),
    );
    let port = free_port();
    std::fs::write(sandbox.path("config/opencode/service-local.json"), format!("{{\"port\":{port}}}\n")).unwrap();
    let ts = |args: &[&str]| {
        let output = Command::new(&wrapper).args(args).output().unwrap();
        assert!(output.status.success(), "ts {args:?}: {}", text(&output.stderr));
        text(&output.stdout)
    };
    let ts_bin = wrapper.to_str().unwrap();
    let rs = |args: &[&str]| {
        let output = sandbox.run(args, &[("OPENCODE_SERVER_BIN", ts_bin)]);
        assert!(output.status.success(), "rs {args:?}: {}", text(&output.stderr));
        text(&output.stdout)
    };
    let url = format!("http://127.0.0.1:{port}\n");

    assert_eq!(ts(&["service", "start"]), url);
    // The TypeScript start is the one that may have left a second attempt; now the service is the only one.
    sandbox.settle();
    let started = pid(&sandbox.registration().unwrap());
    assert_eq!(rs(&["service", "status"]), url);
    assert_eq!(rs(&["service", "stop"]), "");
    assert_eq!(ts(&["service", "status"]), "stopped\n");
    assert!(!std::path::Path::new(&format!("/proc/{started}")).exists());
    eprintln!("ts start, rs stop: pid {started} stopped");

    assert_eq!(rs(&["service", "start"]), url);
    let rust_started = pid(&sandbox.registration().unwrap());
    assert_eq!(ts(&["service", "status"]), url);
    assert_eq!(rs(&["service", "restart"]), url);
    let restarted = pid(&sandbox.registration().unwrap());
    assert_ne!(restarted, rust_started);
    assert_eq!(ts(&["service", "status"]), url);
    eprintln!("rs start: pid {rust_started}; rs restart: pid {restarted}; ts status: {}", url.trim());

    let moved = free_port();
    assert_eq!(rs(&["service", "set", "port", &moved.to_string()]), "");
    assert_eq!(ts(&["service", "status"]), "stopped\n");
    assert_eq!(ts(&["service", "get", "port"]), format!("{moved}\n"));
    assert_eq!(ts(&["service", "set", "hostname", "127.0.0.1"]), "");
    assert_eq!(rs(&["service", "get"]), ts(&["service", "get"]));
    assert_eq!(rs(&["service", "get", "password"]), ts(&["service", "get", "password"]));

    assert_eq!(rs(&["service", "start"]), format!("http://127.0.0.1:{moved}\n"));
    assert_eq!(ts(&["service", "stop"]), "");
    assert_eq!(rs(&["service", "status"]), "stopped\n");
    eprintln!("rs set port {moved}, ts get port, rs start there, ts stop: ok");
}

/// A free port on 127.0.0.1 for a service that binds it later, below the kernel's ephemeral range: a port of that range
/// goes to any port-0 listener or outgoing connection on the machine, and may be taken before the service starts.
/// Never one given before in this process.
fn free_port() -> u16 {
    static GIVEN: std::sync::Mutex<Vec<u16>> = std::sync::Mutex::new(Vec::new());
    let range = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").unwrap_or_default();
    let below = range.split_whitespace().next().and_then(|first| first.parse().ok()).filter(|&first| first > 10_000);
    let below: u16 = below.unwrap_or(32_768);
    loop {
        let random = std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), 0);
        let port = 10_000 + (random % u64::from(below - 10_000)) as u16;
        let mut given = GIVEN.lock().unwrap();
        if !given.contains(&port) && std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            given.push(port);
            return port;
        }
    }
}

// Real native startup checks need opencode-server built alongside opencode-native. The PATH contains only that
// Rust server; neither the TypeScript CLI nor Bun/Node can satisfy these launches.
struct NativeSandbox {
    root: opencode_util::temp::TempDir,
    server: PathBuf,
}

impl NativeSandbox {
    fn new() -> Option<Self> {
        let server = std::env::var_os("OPENCODE_TEST_SERVER_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_opencode-native")).with_file_name("opencode-server"));
        if !server.is_file() {
            assert!(std::env::var_os("OPENCODE_RS_REQUIRE_NATIVE_SERVER").is_none(), "build opencode-server first");
            eprintln!("skipped: build opencode-server for native startup checks");
            return None;
        }
        let root = opencode_util::temp::TempDir::new_in(
            std::path::Path::new(env!("CARGO_BIN_EXE_opencode-native")).parent().unwrap(),
        )
        .unwrap();
        let sandbox = Self { root, server };
        for dir in ["bin", "client", "home", "state/opencode", "config/opencode", "data", "cache", "work"] {
            std::fs::create_dir_all(sandbox.path(dir)).unwrap();
        }
        std::fs::hard_link(env!("CARGO_BIN_EXE_opencode-native"), sandbox.path("client/opencode-native")).unwrap();
        std::os::unix::fs::symlink(&sandbox.server, sandbox.path("bin/opencode-server")).unwrap();
        Some(sandbox)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(self.path("client/opencode-native"));
        command
            .args(args)
            .env_clear()
            .env("PATH", self.path("bin"))
            .env("HOME", self.path("home"))
            .env("XDG_STATE_HOME", self.path("state"))
            .env("XDG_CONFIG_HOME", self.path("config"))
            .env("XDG_DATA_HOME", self.path("data"))
            .env("XDG_CACHE_HOME", self.path("cache"))
            .env("OPENCODE_CHANNEL", "oc-native-startup")
            .env("OPENCODE_DISABLE_MODELS_FETCH", "1")
            .env("OPENCODE_DISABLE_AUTOUPDATE", "1")
            .env("OPENCODE_TS_BIN", "/must-not-launch-typescript")
            .current_dir(self.path("work"));
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn registration(&self) -> PathBuf {
        self.path("state/opencode/service-oc-native-startup.json")
    }

    fn assert_native(&self, pid: u64) {
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let actual = std::fs::metadata(format!("/proc/{pid}/exe")).unwrap();
            let expected = std::fs::metadata(&self.server).unwrap();
            assert_eq!((actual.dev(), actual.ino()), (expected.dev(), expected.ino()));
            use std::io::Read;
            let mut magic = [0; 4];
            std::fs::File::open(format!("/proc/{pid}/exe")).unwrap().read_exact(&mut magic).unwrap();
            assert_eq!(&magic, b"\x7fELF");
            eprintln!("native pid={pid} exe={}", std::fs::read_link(format!("/proc/{pid}/exe")).unwrap().display());
        }
    }
}

impl Drop for NativeSandbox {
    fn drop(&mut self) {
        let _ = self.command(&["service", "stop"]).output();
    }
}

fn wait_native_child(child: &mut std::process::Child) -> std::process::ExitStatus {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("native server did not exit after lease EOF/SIGTERM");
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[test]
fn native_server_cold_autostart_uses_path_and_private_channel_config() {
    let Some(sandbox) = NativeSandbox::new() else { return };
    let port = free_port();
    std::fs::write(
        sandbox.path("config/opencode/service-oc-native-startup.json"),
        format!(r#"{{"port":{port},"hostname":"127.0.0.1","password":"native-private"}}"#),
    )
    .unwrap();
    let output = sandbox.run(&["api", "get", "/api/info"]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    let info: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    sandbox.assert_native(info["pid"].as_u64().unwrap());
    let registration: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(sandbox.registration()).unwrap()).unwrap();
    assert_eq!(registration["pid"], info["pid"]);
    assert_eq!(registration["url"], format!("http://127.0.0.1:{port}"));
    assert_eq!(registration["password"], "native-private");
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(std::fs::metadata(sandbox.registration()).unwrap().permissions().mode() & 0o777, 0o600);
    // An explicit unauthenticated connection must not expose even /api/info.
    let url = registration["url"].as_str().unwrap();
    let denied = sandbox.run(&["--server", url, "api", "get", "/api/info"]);
    assert!(!denied.status.success());
    assert!(text(&denied.stderr).contains("requires a password"), "{}", text(&denied.stderr));
    let reused = sandbox.run(&["api", "get", "/api/info"]);
    assert!(reused.status.success(), "{}", text(&reused.stderr));
    assert_eq!(serde_json::from_slice::<serde_json::Value>(&reused.stdout).unwrap()["pid"], info["pid"]);
    let stopped = sandbox.run(&["service", "stop"]);
    assert!(stopped.status.success(), "{}", text(&stopped.stderr));
    assert!(!sandbox.registration().exists());
}

#[test]
fn native_server_standalone_uses_sibling_and_stdin_eof_lease() {
    use std::io::BufRead;
    use std::process::Stdio;
    let Some(sandbox) = NativeSandbox::new() else { return };
    std::os::unix::fs::symlink(&sandbox.server, sandbox.path("client/opencode-server")).unwrap();
    let output = sandbox.command(&["--standalone", "api", "get", "/api/info"]).env("PATH", "").output().unwrap();
    assert!(output.status.success(), "{}", text(&output.stderr));
    assert!(!sandbox.registration().exists());
    let mut child = sandbox
        .command(&["serve", "--stdio", "--port", "0"])
        .env("PATH", "")
        .env("OPENCODE_PASSWORD", "lease-secret")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let ready: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert!(ready["url"].as_str().unwrap().starts_with("http://127.0.0.1:"));
    sandbox.assert_native(u64::from(child.id()));
    assert!(!sandbox.registration().exists());
    drop(child.stdin.take());
    assert!(wait_native_child(&mut child).success());
    // Authenticated callers mint a ticket; an unauthenticated WebSocket then redeems it exactly once.
    let mut lease = sandbox
        .command(&["serve", "--stdio", "--port", "0"])
        .env("OPENCODE_PASSWORD", "ticket-secret")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut line = String::new();
    std::io::BufReader::new(lease.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let ready: serde_json::Value = serde_json::from_str(&line).unwrap();
    let base = ready["url"].as_str().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let http = opencode_api::transport::http_client();
        let token = opencode_api::transport::fetch(
            http.post(format!("{base}/api/experimental/client-mcp/token?name=native-startup"))
                .basic_auth("opencode", Some("ticket-secret"))
                .header("x-opencode-ticket", "1"),
        )
        .await
        .unwrap();
        assert_eq!(token.status(), reqwest::StatusCode::OK);
        let value: serde_json::Value = token.json().await.unwrap();
        let ticket = value["data"]["ticket"].as_str().unwrap();
        let url = opencode_api::js::parse_url(base).unwrap();
        let socket =
            opencode_api::ws::ticket_url(&url, "/api/experimental/client-mcp", ticket, &[("name", "native-startup")]);
        let first = opencode_api::ws::connect(&socket, &[]).await.expect("ticketed client MCP upgrade");
        assert!(opencode_api::ws::connect(&socket, &[]).await.is_err(), "ticket was reused");
        drop(first);
        let blocked =
            opencode_api::transport::fetch(http.get(format!("{base}/api/info?ticket={ticket}"))).await.unwrap();
        assert_eq!(blocked.status(), reqwest::StatusCode::UNAUTHORIZED);
        assert_eq!(blocked.headers().get("www-authenticate").unwrap(), "Basic realm=\"Secure Area\"");
        assert_eq!(blocked.json::<serde_json::Value>().await.unwrap()["message"], "Authentication required");
        let browser =
            opencode_api::transport::fetch(http.get(format!("{base}/api/info")).header("sec-fetch-mode", "cors"))
                .await
                .unwrap();
        assert!(browser.headers().get("www-authenticate").is_none());
    });
    drop(lease.stdin.take());
    assert!(wait_native_child(&mut lease).success());
    // Managed service registration is removed by SIGTERM, without needing the CLI to delete it.
    let port = free_port().to_string();
    let mut service = sandbox
        .command(&["serve", "--service", "--port", &port])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !sandbox.registration().exists() {
        assert!(std::time::Instant::now() < deadline, "managed registration missing");
        assert!(service.try_wait().unwrap().is_none());
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    sandbox.assert_native(u64::from(service.id()));
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(service.id() as i32).unwrap(),
        rustix::process::Signal::TERM,
    )
    .unwrap();
    assert!(wait_native_child(&mut service).success());
    assert!(!sandbox.registration().exists());
}

#[test]
fn native_server_version_help_invalid_args_and_acp_do_not_launch_typescript() {
    use std::io::{BufRead, Write};
    use std::process::Stdio;
    let Some(sandbox) = NativeSandbox::new() else { return };
    for args in [["--version"].as_slice(), ["--help"].as_slice()] {
        let output = Command::new(&sandbox.server).args(args).env_clear().output().unwrap();
        assert!(output.status.success(), "{}", text(&output.stderr));
        assert!(!output.stdout.is_empty());
    }
    for args in
        [["--port", "invalid"].as_slice(), ["--unknown"].as_slice(), ["serve", "--service", "--stdio"].as_slice()]
    {
        let output = Command::new(&sandbox.server).args(args).output().unwrap();
        assert!(!output.status.success());
    }
    let mut child =
        sandbox.command(&["acp"]).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    child.stdin.as_mut().unwrap().write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":1,\"clientCapabilities\":{}}}\n").unwrap();
    let mut line = String::new();
    std::io::BufReader::new(child.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let reply: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(reply["id"], 1);
    assert!(reply.get("result").is_some(), "{reply}");
    #[cfg(target_os = "linux")]
    {
        let children = std::fs::read_to_string(format!("/proc/{}/task/{}/children", child.id(), child.id())).unwrap();
        let server = children.split_whitespace().next().expect("ACP server child").parse().unwrap();
        sandbox.assert_native(server);
    }
    drop(child.stdin.take());
    assert!(wait_native_child(&mut child).success());
    assert!(!sandbox.registration().exists());
}
