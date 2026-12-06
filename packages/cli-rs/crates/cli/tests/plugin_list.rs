use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Output};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use serde_json::{Value, json};

struct Server {
    address: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    task: Option<std::thread::JoinHandle<()>>,
}

impl Server {
    fn new(plugins: Value) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let task = std::thread::spawn(move || {
            for stream in listener.incoming() {
                if stopped.load(Ordering::Acquire) {
                    break;
                }
                let Ok(mut stream) = stream else { break };
                stream.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut first = String::new();
                reader.read_line(&mut first).unwrap();
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or_default() == 0 || line == "\r\n" {
                        break;
                    }
                }
                let body = if first.starts_with("GET /api/plugin") {
                    json!({ "location": { "directory": "/work" }, "data": plugins })
                } else {
                    json!({ "version": "local", "pid": 1, "urls": [], "paths": { "tmp": "/tmp" } })
                }
                .to_string();
                write!(stream, "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}", body.len(), body).unwrap();
            }
        });
        Self { address, stop, task: Some(task) }
    }

    fn run(&self, root: &Path, builtin: bool, overlay: Option<&str>) -> Output {
        let project = root.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_opencode-native"));
        command
            .args(["plugin", "list", "--server", &format!("http://{}", self.address)])
            .current_dir(&project)
            .env("HOME", root.join("home"))
            .env("XDG_CONFIG_HOME", root.join("xdg-config"))
            .env("XDG_DATA_HOME", root.join("data"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("XDG_CACHE_HOME", root.join("cache"))
            .env("OPENCODE_CONFIG_DIR", root.join("config"))
            .env("OPENCODE_TS_BIN", root.join("missing-typescript-binary"))
            .env_remove("OPENCODE_CLI_CONFIG_CONTENT")
            .env_remove("OPENCODE_PASSWORD")
            .env_remove("OPENCODE_SERVER_PASSWORD");
        if builtin {
            command.arg("--builtin");
        }
        if let Some(overlay) = overlay {
            command.env("OPENCODE_CLI_CONFIG_CONTENT", overlay);
        }
        command.output().unwrap()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.address);
        self.task.take().unwrap().join().unwrap();
    }
}

fn write(root: &Path, relative: &str, text: &str) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn stdout(output: &Output) -> String {
    assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    assert!(output.stderr.is_empty(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout.clone()).unwrap()
}

#[test]
fn lists_server_plugins_natively_and_filters_builtin_rows() {
    let root = opencode_util::temp::tempdir().unwrap();
    let server = Server::new(json!([
        { "id": "opencode.core", "source": { "type": "builtin" }, "features": {}, "state": { "status": "active" } },
        { "id": "zeta", "source": { "type": "local", "path": "/work/local" }, "features": {}, "state": { "status": "active" } },
        { "id": "alpha", "source": { "type": "package", "target": "alpha-plugin", "version": "0123456789abcdef0123456789abcdef01234567" }, "features": {}, "state": { "status": "failed", "error": "fixture" } }
    ]));
    assert_eq!(
        stdout(&server.run(root.path(), false, None)),
        "ID     VERSION  SOURCE\nalpha  0123456  alpha-plugin\nzeta   local    /work/local\n"
    );
    let builtin = stdout(&server.run(root.path(), true, None));
    assert!(
        builtin.contains("opencode.core") && builtin.ends_with("zeta           local    /work/local\n"),
        "{builtin}"
    );
}

#[test]
fn lists_configured_and_discovered_tui_plugins_once() {
    let root = opencode_util::temp::tempdir().unwrap();
    write(
        root.path(),
        "config/cli.json",
        r#"{"plugins":["./manual","./manual","-disabled","*","opencode.core","namespace.*","https://example.test/plugin.tgz"]}"#,
    );
    write(root.path(), "config/manual/tui.ts", "export default {}\n");
    write(root.path(), "config/plugins/global/tui.tsx", "export default {}\n");
    write(root.path(), "project/.opencode/plugins/project/tui.js", "export default {}\n");
    write(root.path(), "project/.opencode/plugins/server-only/server.ts", "export default {}\n");
    let server = Server::new(json!([]));
    let output = stdout(&server.run(root.path(), false, None));
    for relative in ["config/manual", "config/plugins/global", "project/.opencode/plugins/project"] {
        assert_eq!(output.matches(&root.path().join(relative).to_string_lossy().to_string()).count(), 1, "{output}");
    }
    assert_eq!(output.lines().count(), 4, "{output}");
    assert!(!output.contains("server-only") && !output.contains("disabled"), "{output}");
}

#[test]
fn cached_tui_versions_use_accepted_generations_and_git_revisions() {
    let root = opencode_util::temp::tempdir().unwrap();
    let spec = "github:fixture/plugin";
    let key = opencode_plugin::loader::npm::cache_key(spec);
    write(
        root.path(),
        "config/cli.json",
        &json!({ "plugins": ["fixture-plugin", spec, "server-only", "missing-package"] }).to_string(),
    );
    for (generation, version) in [("100", "1.0.0"), ("200", "2.0.0")] {
        let directory = format!("cache/opencode/npm/fixture-plugin@latest/{generation}/node_modules/fixture-plugin");
        write(
            root.path(),
            &format!("{directory}/package.json"),
            &json!({ "name": "fixture-plugin", "version": version, "exports": { "./tui": "./lib/tui.js" } })
                .to_string(),
        );
        write(root.path(), &format!("{directory}/lib/tui.js"), "export default {}\n");
    }
    write(root.path(), "cache/opencode/npm/fixture-plugin@latest/200.rejected", "");
    write(root.path(), &format!("cache/opencode/npm/{key}/100/package.json"), r#"{"dependencies":{"git-plugin":"*"}}"#);
    write(
        root.path(),
        &format!("cache/opencode/npm/{key}/100/package-lock.json"),
        r##"{"packages":{"node_modules/git-plugin":{"resolved":"git+https://example.test/plugin.git#0123456789abcdef0123456789abcdef01234567"}}}"##,
    );
    write(
        root.path(),
        &format!("cache/opencode/npm/{key}/100/node_modules/git-plugin/package.json"),
        r#"{"name":"git-plugin","version":"0.0.0","exports":{"./tui":"./tui.js"}}"#,
    );
    write(root.path(), &format!("cache/opencode/npm/{key}/100/node_modules/git-plugin/tui.js"), "export default {}\n");
    write(
        root.path(),
        "cache/opencode/npm/server-only@latest/100/node_modules/server-only/package.json",
        r#"{"name":"server-only","exports":{".":"./index.js"}}"#,
    );
    write(
        root.path(),
        "cache/opencode/npm/server-only@latest/100/node_modules/server-only/tui.js",
        "export default {}\n",
    );
    let server = Server::new(json!([]));
    assert_eq!(
        stdout(&server.run(root.path(), false, None)),
        "ID  VERSION  SOURCE\n-   1.0.0    fixture-plugin\n-   0123456  github:fixture/plugin\n"
    );
}

#[test]
fn a_server_source_suppresses_its_duplicate_tui_row() {
    let root = opencode_util::temp::tempdir().unwrap();
    write(root.path(), "config/cli.json", r#"{"plugins":["./shared"]}"#);
    write(root.path(), "config/shared/tui.ts", "export default {}\n");
    let shared = root.path().join("config/shared").to_string_lossy().into_owned();
    let server = Server::new(
        json!([{ "id": "shared", "source": { "type": "local", "path": shared }, "features": {}, "state": { "status": "active" } }]),
    );
    let output = stdout(&server.run(root.path(), false, None));
    assert_eq!(output.lines().count(), 2, "{output}");
    assert_eq!(output.matches(&shared).count(), 1, "{output}");
}

#[test]
fn empty_inventory_and_inline_configuration_are_native() {
    let root = opencode_util::temp::tempdir().unwrap();
    let server = Server::new(json!([]));
    assert_eq!(stdout(&server.run(root.path(), false, None)), "No plugins found\n");
    write(root.path(), "config/overlay/tui.ts", "export default {}\n");
    let output = stdout(&server.run(root.path(), false, Some(r#"{"plugins":["./overlay"]}"#)));
    assert!(output.contains(&root.path().join("config/overlay").to_string_lossy().to_string()), "{output}");
}

#[test]
fn invalid_file_urls_fail_instead_of_hiding_the_plugin() {
    let root = opencode_util::temp::tempdir().unwrap();
    let server = Server::new(json!([]));
    let targets: &[&str] = if cfg!(windows) {
        &["file:///C:/encoded%2Fpath"]
    } else {
        &["file://remote-host/path", "file:///tmp/encoded%2Fpath"]
    };
    for target in targets {
        let overlay = json!({ "plugins": [target] }).to_string();
        let output = server.run(root.path(), false, Some(&overlay));
        assert_eq!(output.status.code(), Some(1), "{target}: {output:?}");
        assert!(output.stdout.is_empty(), "{target}: {output:?}");
        assert!(!output.stderr.is_empty(), "{target}: {output:?}");
    }
}

#[cfg(unix)]
#[test]
fn project_discovery_propagates_filesystem_errors() {
    let root = opencode_util::temp::tempdir().unwrap();
    let project = root.path().join("project");
    std::fs::create_dir_all(&project).unwrap();
    std::os::unix::fs::symlink(".git", project.join(".git")).unwrap();
    let server = Server::new(json!([]));
    let output = server.run(root.path(), false, None);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(!output.stderr.is_empty(), "{output:?}");
}

#[test]
fn invalid_git_lockfiles_fall_back_to_hidden_lockfile_metadata() {
    let root = opencode_util::temp::tempdir().unwrap();
    let spec = "github:fixture/plugin";
    let directory = format!("cache/opencode/npm/{}/100", opencode_plugin::loader::npm::cache_key(spec));
    write(root.path(), "config/cli.json", &json!({ "plugins": [spec] }).to_string());
    write(root.path(), &format!("{directory}/package.json"), r#"{"dependencies":{"git-plugin":"*"}}"#);
    write(
        root.path(),
        &format!("{directory}/node_modules/git-plugin/package.json"),
        r#"{"name":"git-plugin","version":"3.0.0","exports":{"./tui":"./tui.js"}}"#,
    );
    write(root.path(), &format!("{directory}/node_modules/git-plugin/tui.js"), "export default {}\n");
    write(
        root.path(),
        &format!("{directory}/package-lock.json"),
        r##"{"packages":{"node_modules/git-plugin":{"resolved":"git+https://example.test/plugin.git#0123456789abcdef0123456789abcdef01234567"},"node_modules/other":{"resolved":42}}}"##,
    );
    write(
        root.path(),
        &format!("{directory}/node_modules/.package-lock.json"),
        r##"{"packages":{"node_modules/git-plugin":{"resolved":"git+https://example.test/plugin.git#bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}}"##,
    );
    let server = Server::new(json!([]));
    assert_eq!(
        stdout(&server.run(root.path(), false, None)),
        "ID  VERSION  SOURCE\n-   bbbbbbb  github:fixture/plugin\n"
    );
}
