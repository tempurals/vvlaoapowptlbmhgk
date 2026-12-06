use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use serde_json::json;

struct Sandbox {
    root: opencode_util::temp::TempDir,
}

impl Sandbox {
    fn new() -> Self {
        let sandbox = Self { root: opencode_util::temp::tempdir().unwrap() };
        for directory in
            ["home", "cache/opencode", "config", "data/opencode", "state/opencode", "tmp", "managers", "work"]
        {
            fs::create_dir_all(sandbox.path(directory)).unwrap();
        }
        for (file, content) in [
            ("cache/opencode/payload", "cached payload"),
            ("data/opencode/opencode.db", "session database"),
            ("data/opencode/auth.json", "saved credentials"),
            ("config/opencode.json", "user configuration"),
            ("state/opencode/prompt-history.jsonl", "prompt history"),
            ("state/opencode/service-options.jsonc", "service configuration"),
        ] {
            sandbox.write(file, content);
        }
        sandbox
    }

    fn path(&self, path: &str) -> PathBuf {
        self.root.path().join(path)
    }

    fn write(&self, path: &str, content: &str) {
        let path = self.path(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }

    fn install(&self, directory: &str) -> PathBuf {
        let directory = self.path(directory);
        fs::create_dir_all(&directory).unwrap();
        let executable = directory.join(if cfg!(windows) { "opencode.exe" } else { "opencode" });
        if fs::hard_link(env!("CARGO_BIN_EXE_opencode-native"), &executable).is_err() {
            // Keep executable write descriptors out of the parent while parallel tests fork.
            #[cfg(unix)]
            assert!(
                Command::new("cp")
                    .arg("--")
                    .arg(env!("CARGO_BIN_EXE_opencode-native"))
                    .arg(&executable)
                    .status()
                    .unwrap()
                    .success()
            );
            #[cfg(not(unix))]
            fs::copy(env!("CARGO_BIN_EXE_opencode-native"), &executable).unwrap();
        }
        executable
    }

    fn command(&self, executable: &Path, args: &[&str]) -> Command {
        let mut command = Command::new(executable);
        command
            .args(args)
            .env_clear()
            .env("HOME", self.path("home"))
            .env("USERPROFILE", self.path("home"))
            .env("OPENCODE_TEST_HOME", self.path("home"))
            .env("XDG_CACHE_HOME", self.path("cache"))
            .env("XDG_CONFIG_HOME", self.path("xdg-config"))
            .env("XDG_DATA_HOME", self.path("data"))
            .env("XDG_STATE_HOME", self.path("state"))
            .env("OPENCODE_CONFIG_DIR", self.path("config"))
            .env("TMPDIR", self.path("tmp"))
            .env("TEMP", self.path("tmp"))
            .env("TMP", self.path("tmp"))
            .env("PATH", self.path("managers"))
            .env("OPENCODE_TS_BIN", self.path("missing-typescript-binary"))
            .env("OPENCODE_SERVER_BIN", self.path("missing-server-binary"))
            .env("OPENCODE_CHANNEL", "local")
            .env("OPENCODE_LOG_LEVEL", "NONE")
            .env("SHELL", "/bin/bash")
            .env("CI", "true")
            .env("NO_COLOR", "1")
            .env("TERM", "dumb")
            .current_dir(self.path("work"))
            .stdin(Stdio::null());
        #[cfg(windows)]
        for name in ["SystemRoot", "WINDIR", "PATHEXT", "COMSPEC"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        command
    }

    fn native(&self, args: &[&str]) -> Output {
        self.command(Path::new(env!("CARGO_BIN_EXE_opencode-native")), args).output().unwrap()
    }

    fn assert_preserved(&self) {
        for (file, content) in [
            ("data/opencode/opencode.db", "session database"),
            ("data/opencode/auth.json", "saved credentials"),
            ("config/opencode.json", "user configuration"),
            ("state/opencode/prompt-history.jsonl", "prompt history"),
            ("state/opencode/service-options.jsonc", "service configuration"),
        ] {
            assert_eq!(fs::read_to_string(self.path(file)).unwrap(), content, "{file}");
        }
    }
}

fn stdout(output: &Output, code: i32) -> String {
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    assert!(output.stderr.is_empty(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout.clone()).unwrap()
}

#[test]
fn dry_run_plans_every_channel_without_migration_or_removal() {
    let sandbox = Sandbox::new();
    for name in ["service.json", "service-local.json", "service-beta.json", "service-.json"] {
        sandbox.write(&format!("state/opencode/{name}"), "unread registration");
    }
    sandbox.write("state/opencode/service.json.tmp", "unrelated");
    sandbox.write("state/opencode/service-beta.json.pty-handoff", "handoff");
    let output = stdout(&sandbox.native(&["uninstall", "--dry-run", "-f"]), 0);
    assert!(output.contains("Installation method: unknown"), "{output}");
    assert!(output.contains("Dry run - no changes made") && output.contains("Done"), "{output}");
    assert!(output.contains("Remove the installation manually after cleanup."), "{output}");
    for name in ["service.json", "service-local.json", "service-beta.json", "service-.json"] {
        assert!(
            output.contains(&format!(
                "Stop background service and persistent terminals: {}",
                sandbox.path(&format!("state/opencode/{name}")).display()
            )),
            "{output}"
        );
        assert_eq!(fs::read_to_string(sandbox.path(&format!("state/opencode/{name}"))).unwrap(), "unread registration");
    }
    assert!(!output.contains("service.json.tmp") && !output.contains("pty-handoff"), "{output}");
    assert!(sandbox.path("state/opencode/service-beta.json.pty-handoff").exists());
    assert!(sandbox.path("cache/opencode/payload").exists());
    assert!(!sandbox.path("config/service-local.json").exists());
    sandbox.assert_preserved();
}

#[test]
fn dry_run_matches_global_service_initialization() {
    let sandbox = Sandbox { root: opencode_util::temp::tempdir().unwrap() };
    for directory in ["home", "work", "managers"] {
        fs::create_dir_all(sandbox.path(directory)).unwrap();
    }
    let output = stdout(&sandbox.native(&["uninstall", "--dry-run", "--force"]), 0);
    assert!(output.contains("Dry run - no changes made"), "{output}");
    assert!(output.contains(&format!("  Cache: {}", sandbox.path("cache/opencode").display())), "{output}");
    for directory in
        ["cache/opencode/bin", "config", "state/opencode", "data/opencode/log", "data/opencode/repos", "tmp/opencode"]
    {
        assert!(
            sandbox.path(directory).is_dir(),
            "missing initialization directory {}",
            sandbox.path(directory).display()
        );
    }
    for directory in ["cache/opencode/bin", "config", "state/opencode", "tmp/opencode"] {
        assert_eq!(fs::read_dir(sandbox.path(directory)).unwrap().count(), 0, "unexpected file in {directory}");
    }
}

#[test]
fn uninstall_requires_force_before_touching_the_sandbox() {
    let sandbox = Sandbox::new();
    let binary = sandbox.install("home/.opencode/bin");
    let shell = "# opencode\nexport PATH=$HOME/.opencode/bin:$PATH\n";
    sandbox.write("home/.bashrc", shell);
    let output = stdout(&sandbox.command(&binary, &["uninstall"]).output().unwrap(), 1);
    assert!(
        output.contains("Use --force to uninstall without an interactive terminal, or --dry-run to preview."),
        "{output}"
    );
    assert!(output.contains("Failed"), "{output}");
    assert!(sandbox.path("cache/opencode/payload").exists());
    assert_eq!(fs::read_to_string(sandbox.path("home/.bashrc")).unwrap(), shell);
    assert!(binary.exists());
    sandbox.assert_preserved();
}

#[test]
fn force_removes_only_cache_and_matching_shell_path_lines() {
    let sandbox = Sandbox::new();
    let binary = sandbox.install("home/.opencode/bin");
    sandbox.write("home/.bashrc", "keep\r\n  # opencode\r\n export PATH=$HOME/.opencode/bin:$PATH\r\n# opencode\r\nexport PATH=/other/bin:$PATH\r\nfish_add_path\t~/.opencode/bin\r\necho .opencode/bin\r\n");
    sandbox.write("home/.bash_profile", "# opencode\nexport PATH=~/.opencode/bin:$PATH\nkeep profile\n");
    sandbox.write("state/opencode/service-beta.json", "invalid registration");
    sandbox.write("state/opencode/service-beta.json.pty-handoff", "old handoff");
    #[cfg(unix)]
    std::os::unix::fs::symlink(sandbox.path("config"), sandbox.path("cache/opencode/config-link")).unwrap();
    let output = stdout(&sandbox.command(&binary, &["uninstall", "--force"]).output().unwrap(), 0);
    assert!(output.contains("Installation method: curl") && output.contains("Removed Cache"), "{output}");
    assert!(output.contains("To finish removing the binary, run:") && output.contains("  rm '"), "{output}");
    assert!(!sandbox.path("cache/opencode").exists());
    assert_eq!(
        fs::read_to_string(sandbox.path("home/.bashrc")).unwrap(),
        "keep\r\n# opencode\r\nexport PATH=/other/bin:$PATH\r\necho .opencode/bin\r\n"
    );
    assert_eq!(fs::read_to_string(sandbox.path("home/.bash_profile")).unwrap(), "keep profile\n");
    assert!(sandbox.path("state/opencode/service-beta.json").exists());
    assert!(!sandbox.path("state/opencode/service-beta.json.pty-handoff").exists());
    assert!(binary.exists());
    sandbox.assert_preserved();
}

#[test]
fn curl_shared_bin_retains_the_shell_path() {
    let sandbox = Sandbox::new();
    let binary = sandbox.install("home/.opencode/bin");
    sandbox.write("home/.opencode/bin/.companion", "another installed binary");
    let shell = "# opencode\nexport PATH=$HOME/.opencode/bin:$PATH\n";
    sandbox.write("home/.bashrc", shell);
    let output = stdout(&sandbox.command(&binary, &["uninstall", "-f"]).output().unwrap(), 0);
    assert!(!output.contains("Shell PATH:"), "{output}");
    assert_eq!(fs::read_to_string(sandbox.path("home/.bashrc")).unwrap(), shell);
    assert!(!sandbox.path("cache/opencode").exists());
    assert!(binary.exists());
    sandbox.assert_preserved();
}

#[test]
fn shell_selection_honors_zdotdir_xdg_and_fish_deduplication() {
    for (shell, files) in [
        ("zsh", vec!["zdot/.zshrc", "zdot/.zshenv", "xdg-config/zsh/.zshrc", "xdg-config/zsh/.zshenv"]),
        ("fish", vec!["home/.config/fish/config.fish"]),
        ("ash", vec!["home/.ashrc", "home/.profile"]),
    ] {
        let sandbox = Sandbox::new();
        let binary = sandbox.install("home/.opencode/bin");
        for file in &files {
            sandbox.write(file, "# opencode\nfish_add_path ~/.opencode/bin\nkeep\n");
        }
        sandbox.write("home/.bashrc", "export PATH=~/.opencode/bin:$PATH\n");
        let mut command = sandbox.command(&binary, &["uninstall", "--dry-run"]);
        command.env("SHELL", format!("/bin/{shell}")).env("ZDOTDIR", sandbox.path("zdot"));
        if shell == "fish" {
            command.env("XDG_CONFIG_HOME", sandbox.path("home/.config"));
        }
        let output = stdout(&command.output().unwrap(), 0);
        assert_eq!(output.matches("Shell PATH:").count(), files.len(), "{shell}: {output}");
        let mut command = sandbox.command(&binary, &["uninstall", "--force"]);
        command.env("SHELL", format!("/bin/{shell}")).env("ZDOTDIR", sandbox.path("zdot"));
        if shell == "fish" {
            command.env("XDG_CONFIG_HOME", sandbox.path("home/.config"));
        }
        stdout(&command.output().unwrap(), 0);
        for file in &files {
            assert_eq!(fs::read_to_string(sandbox.path(file)).unwrap(), "keep\n", "{shell}: {file}");
        }
        assert_eq!(fs::read_to_string(sandbox.path("home/.bashrc")).unwrap(), "export PATH=~/.opencode/bin:$PATH\n");
    }
}

#[cfg(unix)]
const MANAGER: &str = r#"#!/bin/sh
name=${0##*/}
case "$1:$2" in
  uninstall:*|remove:*|global:remove)
    [ ! -e "$UNINSTALL_ROOT/cache/opencode" ] || { printf 'cache still exists\n' >&2; exit 9; }
    printf '%s\n' "$@" > "$UNINSTALL_ROOT/removed"
    printf '%s\n' "$PATH" > "$UNINSTALL_ROOT/manager-path"
    if [ "$UNINSTALL_FAIL" = 1 ]; then printf '\033[31mfixture uninstall failed\033[0m\r\n' >&2; exit 7; fi
    exit 0
    ;;
esac
if [ "$UNINSTALL_ALL_METHODS" = 1 ] || [ "$name" = "$UNINSTALL_METHOD" ]; then
  if [ "$name" = vp ] && [ "$UNINSTALL_INVALID_VP" != 1 ]; then
    printf '[{"name":"%s"}]\n' "$UNINSTALL_PACKAGE"
  else
    printf '%s\n' "$UNINSTALL_PACKAGE"
  fi
fi
"#;

#[cfg(unix)]
fn package_install(sandbox: &Sandbox, method: &str) -> (PathBuf, Vec<String>) {
    use opencode_service::ts_command::write_script;
    let directory = if method == "npm" {
        "prefix/lib/node_modules/@opencode/cli".to_owned()
    } else {
        format!("installs/.{method}/node_modules/@opencode/cli")
    };
    let binary = sandbox.install(&format!("{directory}/bin"));
    sandbox
        .write(&format!("{directory}/package.json"), r#"{"name":"@opencode/cli","bin":{"opencode":"bin/opencode"}}"#);
    for manager in ["npm", "pnpm", "bun", "yarn", "vp"] {
        write_script(&sandbox.path(&format!("managers/{manager}")), MANAGER);
    }
    let mut expected = match method {
        "npm" => {
            fs::create_dir_all(sandbox.path("prefix/bin")).unwrap();
            write_script(&sandbox.path("prefix/bin/npm"), MANAGER);
            vec![
                "uninstall".into(),
                "--global".into(),
                "--prefix".into(),
                sandbox.path("prefix").to_string_lossy().into_owned(),
            ]
        }
        "pnpm" | "bun" => vec!["remove".into(), "--global".into()],
        "yarn" => vec!["global".into(), "remove".into()],
        "vp" => vec!["uninstall".into(), "-g".into()],
        _ => unreachable!(),
    };
    expected.push("@opencode/cli".into());
    (binary, expected)
}

#[cfg(unix)]
fn package_command(sandbox: &Sandbox, binary: &Path, method: &str, args: &[&str]) -> Command {
    let mut command = sandbox.command(binary, args);
    command
        .env("UNINSTALL_ROOT", sandbox.root.path())
        .env("UNINSTALL_METHOD", method)
        .env("UNINSTALL_PACKAGE", "@opencode/cli");
    command
}

#[cfg(unix)]
#[test]
fn package_managers_only_run_fake_removal_after_cache_cleanup() {
    for method in ["npm", "pnpm", "bun", "yarn", "vp"] {
        let sandbox = Sandbox::new();
        let (binary, expected) = package_install(&sandbox, method);
        let mut command = package_command(&sandbox, &binary, method, &["uninstall", "--force"]);
        command.env("UNINSTALL_ALL_METHODS", "1");
        let output = stdout(&command.output().unwrap(), 0);
        assert!(output.contains(&format!("Installation method: {method}")), "{output}");
        assert!(output.contains("Package removed"), "{output}");
        assert_eq!(fs::read_to_string(sandbox.path("removed")).unwrap().lines().collect::<Vec<_>>(), expected);
        if method == "npm" {
            assert!(
                fs::read_to_string(sandbox.path("manager-path"))
                    .unwrap()
                    .starts_with(&format!("{}:", sandbox.path("prefix/bin").display()))
            );
        }
        assert!(binary.exists());
        sandbox.assert_preserved();
    }
}

#[cfg(unix)]
#[test]
fn dry_run_never_runs_a_package_removal_and_rejects_vp_false_matches() {
    let sandbox = Sandbox::new();
    let (binary, _) = package_install(&sandbox, "vp");
    let mut command = package_command(&sandbox, &binary, "vp", &["uninstall", "--dry-run", "--force"]);
    command.env("UNINSTALL_INVALID_VP", "1");
    let output = stdout(&command.output().unwrap(), 0);
    assert!(output.contains("Installation method: unknown"), "{output}");
    assert!(!output.contains("Package:"), "{output}");
    command.env("UNINSTALL_INVALID_VP", "0");
    let output = stdout(&command.output().unwrap(), 0);
    assert!(
        output.contains("Installation method: vp") && output.contains("Package: vp uninstall -g @opencode/cli"),
        "{output}"
    );
    assert!(!sandbox.path("removed").exists());
    assert!(sandbox.path("cache/opencode/payload").exists());
    sandbox.assert_preserved();
}

#[cfg(unix)]
#[test]
fn package_failure_reports_manual_command_after_cache_cleanup() {
    let sandbox = Sandbox::new();
    let (binary, _) = package_install(&sandbox, "npm");
    let mut command = package_command(&sandbox, &binary, "npm", &["uninstall", "--force"]);
    command.env("UNINSTALL_FAIL", "1");
    let output = stdout(&command.output().unwrap(), 1);
    assert!(
        output.contains("Package manager uninstall failed") && output.contains("fixture uninstall failed"),
        "{output}"
    );
    assert!(output.contains("Run manually:") && output.contains("Failed"), "{output}");
    assert!(!output.contains("\x1b[31m") && !output.contains("Done"), "{output}");
    assert!(!sandbox.path("cache/opencode").exists());
    assert!(binary.exists());
    sandbox.assert_preserved();
}

#[cfg(unix)]
#[test]
fn special_installations_preview_without_running_package_managers() {
    use opencode_service::ts_command::write_script;
    for (directory, method, manifest, package) in [
        ("Cellar/opencode-v2/2.0", "brew", false, false),
        ("WinGet/Packages/Anomaly.OpenCode_2.0", "winget", false, true),
        ("tools/image/packages/@opencode/cli", "unknown", true, false),
        ("installs/npm-opencode/@opencode/cli", "unknown", true, false),
    ] {
        let sandbox = Sandbox::new();
        let binary = sandbox.install(&format!("{directory}/bin"));
        if manifest {
            sandbox.write(
                &format!("{directory}/package.json"),
                r#"{"name":"@opencode/cli","bin":{"opencode":"bin/opencode"}}"#,
            );
        }
        for manager in ["npm", "pnpm", "bun", "yarn", "vp", "brew", "winget"] {
            write_script(
                &sandbox.path(&format!("managers/{manager}")),
                "#!/bin/sh\nprintf unexpected > \"$UNINSTALL_ROOT/attempted\"\nexit 11\n",
            );
        }
        let mut command = sandbox.command(&binary, &["uninstall", "--dry-run"]);
        command.env("UNINSTALL_ROOT", sandbox.root.path());
        let output = stdout(&command.output().unwrap(), 0);
        assert!(output.contains(&format!("Installation method: {method}")), "{output}");
        assert_eq!(output.contains("Package:"), package, "{output}");
        if package {
            assert!(output.contains("winget uninstall --id Anomaly.OpenCode --exact --source winget --accept-source-agreements --disable-interactivity"), "{output}");
        }
        assert!(!sandbox.path("attempted").exists(), "{output}");
        assert!(sandbox.path("cache/opencode/payload").exists());
        sandbox.assert_preserved();
    }
}

type Shutdowns = Arc<Mutex<Vec<(bool, bool)>>>;

struct Service {
    address: std::net::SocketAddr,
    stopped: Arc<AtomicBool>,
    task: Option<std::thread::JoinHandle<()>>,
    shutdowns: Shutdowns,
}

impl Service {
    fn new(sandbox: &Sandbox) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let stopped = Arc::new(AtomicBool::new(false));
        let stop = stopped.clone();
        let shutdowns: Shutdowns = Arc::new(Mutex::new(Vec::new()));
        let requests = shutdowns.clone();
        let cache = sandbox.path("cache/opencode/payload");
        let first_registration = sandbox.path("state/opencode/service-beta.json");
        let task = std::thread::spawn(move || {
            for stream in listener.incoming() {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                let mut stream = stream.unwrap();
                stream.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut first = String::new();
                reader.read_line(&mut first).unwrap();
                let mut headers = String::new();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                    headers.push_str(&line.to_ascii_lowercase());
                }
                assert!(headers.contains("authorization: basic b3blbmnvzgu6chjpdmf0zq=="), "{headers}");
                if first.starts_with("POST /api/experimental/persistent-pty/shutdown ") {
                    let mut shutdowns = requests.lock().unwrap();
                    shutdowns.push((cache.exists(), first_registration.exists()));
                    let response: &[u8] = if shutdowns.len() == 1 {
                        b"HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n"
                    } else {
                        b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}"
                    };
                    stream.write_all(response).unwrap();
                    continue;
                }
                assert!(first.starts_with("GET /api/info "), "{first}");
                let body = json!({"version":"fixture","pid":u32::MAX}).to_string();
                write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        Self { address, stopped, task: Some(task), shutdowns }
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.address);
        self.task.take().unwrap().join().unwrap();
    }
}

#[test]
fn all_channel_terminal_shutdowns_precede_service_and_cache_removal() {
    let sandbox = Sandbox::new();
    let service = Service::new(&sandbox);
    for file in ["service-beta.json", "service.json"] {
        sandbox.write(&format!("state/opencode/{file}"), &json!({"version":"fixture","url":format!("http://{}", service.address),"pid":u32::MAX,"password":"private"}).to_string());
        sandbox.write(&format!("state/opencode/{file}.pty-handoff"), "old handoff");
    }
    let output = stdout(&sandbox.native(&["uninstall", "--force"]), 0);
    assert!(output.contains("Background services stopped"), "{output}");
    assert_eq!(*service.shutdowns.lock().unwrap(), [(true, true), (true, false)]);
    for file in ["service-beta.json", "service.json", "service-beta.json.pty-handoff", "service.json.pty-handoff"] {
        assert!(!sandbox.path(&format!("state/opencode/{file}")).exists(), "{file}");
    }
    assert!(!sandbox.path("cache/opencode").exists());
    sandbox.assert_preserved();
}

#[cfg(target_os = "linux")]
#[test]
fn service_stop_failure_leaves_cache_and_shell_untouched() {
    let sandbox = Sandbox::new();
    let binary = sandbox.install("home/.opencode/bin");
    let shell = "export PATH=~/.opencode/bin:$PATH\n";
    sandbox.write("home/.bashrc", shell);
    sandbox.write(
        "state/opencode/service.json",
        &json!({"url":"http://127.0.0.1:0","pid":std::process::id()}).to_string(),
    );
    fs::File::open(sandbox.path("state/opencode/service.json"))
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(std::time::SystemTime::UNIX_EPOCH))
        .unwrap();
    let output = stdout(&sandbox.command(&binary, &["uninstall", "--force"]).output().unwrap(), 1);
    assert!(
        output.contains("Failed to stop background services") && output.contains("so it was not stopped"),
        "{output}"
    );
    assert!(sandbox.path("cache/opencode/payload").exists());
    assert_eq!(fs::read_to_string(sandbox.path("home/.bashrc")).unwrap(), shell);
    sandbox.assert_preserved();
}

#[cfg(windows)]
#[test]
fn windows_relocates_retained_images_before_removing_cache() {
    let sandbox = Sandbox::new();
    let binary = sandbox.install("home/.opencode/bin");
    sandbox.write("cache/opencode/opencode-service-4294967295-deadbeef.exe", "retained image");
    stdout(&sandbox.command(&binary, &["uninstall", "--force"]).output().unwrap(), 0);
    assert_eq!(
        fs::read_to_string(sandbox.path("tmp/opencode/opencode-service-4294967295-deadbeef.exe")).unwrap(),
        "retained image"
    );
    assert!(!sandbox.path("cache/opencode").exists());
    assert!(binary.exists());
    sandbox.assert_preserved();
}
