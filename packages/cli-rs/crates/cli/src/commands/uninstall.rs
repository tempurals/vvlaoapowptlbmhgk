use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::future::join_all;
use opencode_api::js::is_whitespace;
use opencode_api::transport::{Reqwest, Transport};
use opencode_local::{paths::Paths, registration};
use opencode_service::probe::{self, Decision, REQUEST_TIMEOUT};
use opencode_service::stop::{self, Poll, Pty};
use opencode_util::path::{Flavor, realpath};
use opencode_util::{bail, err, error, lock};
use regex::Regex;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt};

use super::Context;
use super::auth::{prompted, require_interactive};
use super::client::block_on;
use crate::args::UninstallArgs;
use crate::prompt;

pub fn run(_context: &Context, args: &UninstallArgs) -> error::Result<()> {
    prompted(uninstall(args))
}

fn uninstall(args: &UninstallArgs) -> error::Result<()> {
    prompt::intro("Uninstall OpenCode");
    let mut paths = Paths::from_env()?;
    for directory in [&paths.data, &paths.config, &paths.state, &paths.log, &paths.bin, &paths.repos, &paths.tmp] {
        fs::create_dir_all(directory)?;
    }
    paths.tmp =
        realpath(&paths.tmp).ok_or_else(|| err!("Failed to resolve temporary directory {}", paths.tmp.display()))?;
    let executable = std::env::current_exe()?;
    let executable = realpath(&executable).unwrap_or(executable);
    let installation = Installation::new(&executable, &paths.home);
    let method = block_on(installation.method())?;
    let removal = method.and_then(|method| installation.removal(method));
    let services = if paths.state.try_exists()? {
        let pattern = Regex::new(r"^service(?:-.*)?\.json$")?;
        let mut files = fs::read_dir(&paths.state)?
            .filter_map(|entry| match entry {
                Ok(entry) if pattern.is_match(&entry.file_name().to_string_lossy()) => Some(Ok(entry.path())),
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            })
            .collect::<io::Result<Vec<_>>>()?;
        files.sort();
        files
    } else {
        Vec::new()
    };
    let shell = if method == Some("curl") { shell_configs(&paths.home, &executable)? } else { Vec::new() };

    prompt::log::info(&format!("Installation method: {}", method.unwrap_or("unknown")));
    prompt::log::message("The following global files will be removed (shared by OpenCode versions and channels):");
    if paths.cache.try_exists()? {
        prompt::log::info(&format!("  Cache: {}", paths.cache.display()));
    }
    for file in &services {
        prompt::log::info(&format!("  Stop background service and persistent terminals: {}", file.display()));
    }
    for file in &shell {
        prompt::log::info(&format!("  Shell PATH: {}", file.display()));
    }
    if let Some(command) = &removal {
        prompt::log::info(&format!("  Package: {}", command.join(" ")));
    }
    if method == Some("curl") {
        prompt::log::info(&format!("  Binary (manual removal): {}", executable.display()));
    }
    if method.is_none() {
        prompt::log::warn("Could not detect the installation method. Remove the installation manually after cleanup.");
    }
    if args.dry_run {
        prompt::log::warn("Dry run - no changes made");
        prompt::outro("Done");
        return Ok(());
    }
    if !args.force {
        require_interactive("Use --force to uninstall without an interactive terminal, or --dry-run to preview.")?;
        if !prompt::confirm("Are you sure you want to uninstall?").initial_value(false).prompt()? {
            prompt::outro("Cancelled");
            return Ok(());
        }
    }

    let mut progress = prompt::spinner();
    if !services.is_empty() {
        progress.start("Stopping background services...");
        let result = block_on(stop_services(&services))?;
        if let Err(error) = result {
            progress.stop_with("Failed to stop background services", 1);
            return Err(error);
        }
        progress.stop("Background services stopped");
    }
    #[cfg(windows)]
    relocate(&paths.cache, &paths.tmp);
    let mut errors = Vec::new();
    progress.start("Removing Cache...");
    match remove_cache(&paths.cache) {
        Ok(()) => progress.stop("Removed Cache"),
        Err(error) => {
            progress.stop_with("Failed to remove Cache", 1);
            errors.push(format!("Cache: {error}"));
        }
    }
    for file in shell {
        if let Err(error) =
            fs::read(&file).and_then(|content| fs::write(&file, clean_shell_config(&String::from_utf8_lossy(&content))))
        {
            errors.push(format!("Shell config {}: {error}", file.display()));
        }
    }
    if let Some(command) = removal {
        progress.start(&format!("Running {}...", command.join(" ")));
        #[cfg(windows)]
        let _retained = Retained::new(&paths.tmp, &executable);
        match block_on(installation.execute(&command, Duration::from_secs(300)))?
            .and_then(|output| if output.code == 0 { Ok(()) } else { Err(err!(output.detail())) })
        {
            Ok(()) => progress.stop("Package removed"),
            Err(error) => {
                progress.stop_with("Package manager uninstall failed", 1);
                errors.push(error.to_string());
                prompt::log::warn(&format!("Run manually: {}", command.join(" ")));
            }
        }
    }
    if method == Some("curl") {
        prompt::log::message("To finish removing the binary, run:");
        prompt::log::info(&format!("  rm '{}'", executable.to_string_lossy().replace('\'', "'\\''")));
    }
    if !errors.is_empty() {
        bail!("{}", errors.join("\n"));
    }
    prompt::outro("Done");
    Ok(())
}

async fn stop_services(files: &[PathBuf]) -> error::Result<()> {
    let transport: Arc<dyn Transport> = Arc::new(Reqwest::default());
    for file in files {
        if let Some(info) = registration::read(file)
            && let Some(service) = probe::probe(transport.as_ref(), &info, REQUEST_TIMEOUT).await.service
            && probe::decide(&service, None) == Decision::Reuse
            && let Ok(client) = service.endpoint.client(transport.clone())
        {
            let _ = tokio::time::timeout(REQUEST_TIMEOUT, client.experimental_persistent_pty_shutdown()).await;
        }
        stop::stop(transport.clone(), file, Pty::Clear, Poll::default()).await?;
    }
    Ok(())
}

fn clean_shell_config(content: &str) -> String {
    let lines: Vec<_> = content.split('\n').collect();
    let entry = |line: &str| {
        let trimmed = line.trim_matches(is_whitespace);
        (trimmed.starts_with("export PATH=")
            || trimmed.strip_prefix("fish_add_path").is_some_and(|tail| tail.starts_with(is_whitespace)))
            && line.contains(".opencode/bin")
    };
    lines
        .iter()
        .enumerate()
        .filter(|(index, line)| {
            !entry(line)
                && !(line.trim_matches(is_whitespace) == "# opencode"
                    && entry(lines.get(index + 1).copied().unwrap_or("")))
        })
        .map(|(_, line)| *line)
        .collect::<Vec<_>>()
        .join("\n")
}

fn shell_configs(home: &Path, executable: &Path) -> io::Result<Vec<PathBuf>> {
    let bin = executable.parent().unwrap_or(Path::new("."));
    for entry in fs::read_dir(bin)? {
        if Some(entry?.file_name().as_os_str()) != executable.file_name() {
            return Ok(Vec::new());
        }
    }
    let xdg = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|value| !value.is_empty())
        .map_or_else(|| home.join(".config"), PathBuf::from);
    let zsh =
        std::env::var_os("ZDOTDIR").filter(|value| !value.is_empty()).map_or_else(|| home.to_owned(), PathBuf::from);
    let shell = std::env::var_os("SHELL").filter(|value| !value.is_empty()).unwrap_or_else(|| "bash".into());
    let candidates = match Path::new(&shell).file_name().and_then(|name| name.to_str()).unwrap_or("bash") {
        "fish" => vec![home.join(".config/fish/config.fish"), xdg.join("fish/config.fish")],
        "zsh" => vec![zsh.join(".zshrc"), zsh.join(".zshenv"), xdg.join("zsh/.zshrc"), xdg.join("zsh/.zshenv")],
        "ash" | "sh" => vec![home.join(".ashrc"), home.join(".profile")],
        _ => vec![
            home.join(".bashrc"),
            home.join(".bash_profile"),
            home.join(".profile"),
            xdg.join("bash/.bashrc"),
            xdg.join("bash/.bash_profile"),
        ],
    };
    let mut files = Vec::new();
    for file in candidates {
        if files.contains(&file) {
            continue;
        }
        if let Ok(content) = fs::read(&file) {
            let content = String::from_utf8_lossy(&content);
            if clean_shell_config(&content) != content {
                files.push(file);
            }
        }
    }
    Ok(files)
}

fn remove_cache(cache: &Path) -> io::Result<()> {
    for attempt in 0..=40 {
        let result = match fs::symlink_metadata(cache) {
            Ok(metadata) if metadata.is_dir() => fs::remove_dir_all(cache),
            #[cfg(windows)]
            Ok(metadata) if std::os::windows::fs::FileTypeExt::is_symlink_dir(&metadata.file_type()) => {
                fs::remove_dir(cache)
            }
            Ok(_) => fs::remove_file(cache),
            Err(error) => Err(error),
        };
        match result {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error)
                if cfg!(windows)
                    && (error.kind() == io::ErrorKind::ResourceBusy
                        || matches!(error.raw_os_error(), Some(32 | 33)))
                    && attempt < 40 =>
            {
                std::thread::sleep(Duration::from_millis(250));
            }
            result => return result,
        }
    }
    unreachable!()
}

struct Installation {
    executable: PathBuf,
    curl_binary: PathBuf,
    package: Option<String>,
    owned: bool,
    npm: String,
    npm_prefix: Option<String>,
    npm_bin: Option<PathBuf>,
}

impl Installation {
    fn new(executable: &Path, home: &Path) -> Self {
        let executable = realpath(executable).unwrap_or_else(|| executable.to_owned());
        let directory = executable.parent().and_then(Path::parent).unwrap_or(Path::new("."));
        let package = fs::read_to_string(directory.join("package.json"))
            .ok()
            .and_then(|text| serde_json::from_str::<Value>(&text).ok())
            .and_then(|manifest| {
                let name = manifest.get("name")?.as_str()?;
                if !["@opencode/cli", "@opencode/cli-node", "@opencode-ai/cli", "@opencode-ai/cli-node"].contains(&name)
                {
                    return None;
                }
                manifest
                    .get("bin")?
                    .as_object()?
                    .values()
                    .any(|bin| {
                        bin.as_str().is_some_and(|bin| {
                            Path::new(&Flavor::NATIVE.resolve(&[&directory.to_string_lossy(), bin])) == executable
                        })
                    })
                    .then(|| name.to_owned())
            });
        let text = executable.to_string_lossy();
        let owned = package.is_some()
            && (Regex::new(r"[\\/]tools[\\/]image[\\/]packages[\\/]").expect("owner pattern").is_match(&text)
                || Regex::new(r"[\\/]installs[\\/]npm-[^\\/]+[\\/]").expect("owner pattern").is_match(&text));
        let npm_prefix = package.as_ref().filter(|_| !cfg!(windows) && !owned).and_then(|package| {
            directory
                .to_str()?
                .strip_suffix(&format!("/lib/node_modules/{package}"))
                .filter(|prefix| !prefix.is_empty())
                .map(str::to_owned)
        });
        let npm_bin = npm_prefix.as_ref().map(|prefix| Path::new(prefix).join("bin"));
        let npm = npm_bin.as_ref().map(|bin| bin.join("npm")).filter(|npm| npm.exists());
        let curl = home.join(".opencode/bin").join(if cfg!(windows) { "opencode.exe" } else { "opencode" });
        Self {
            executable,
            curl_binary: realpath(&curl).unwrap_or(curl),
            package,
            owned,
            npm: npm.as_ref().map_or_else(|| "npm".to_owned(), |npm| npm.to_string_lossy().into_owned()),
            npm_prefix,
            npm_bin: npm.and(npm_bin),
        }
    }

    async fn method(&self) -> Option<&'static str> {
        if self.executable == self.curl_binary {
            return Some("curl");
        }
        let text = self.executable.to_string_lossy();
        if ["opencode", "opencode-beta", "opencode-v2"]
            .iter()
            .any(|name| text.contains(&format!("{sep}Cellar{sep}{name}{sep}", sep = std::path::MAIN_SEPARATOR)))
        {
            return Some("brew");
        }
        if Regex::new(r"(?i)[\\/]winget[\\/]packages[\\/]anomaly\.opencode_").expect("winget pattern").is_match(&text) {
            return Some("winget");
        }
        let package = self.package.as_ref().filter(|_| !self.owned)?;
        let mut npm = vec![self.npm.clone(), "list".into(), "-g".into(), "--depth=0".into()];
        self.prefix_args(&mut npm);
        npm.push(package.clone());
        let mut checks = [
            ("npm", npm),
            ("pnpm", vec!["pnpm".into(), "list".into(), "-g".into(), "--depth=0".into(), package.clone()]),
            ("bun", vec!["bun".into(), "pm".into(), "ls".into(), "-g".into()]),
            ("yarn", vec!["yarn".into(), "global".into(), "list".into()]),
            ("vp", vec!["vp".into(), "list".into(), "-g".into(), "--json".into(), package.clone()]),
        ];
        let lower = text.to_lowercase();
        let parts: Vec<_> =
            lower.split(std::path::MAIN_SEPARATOR).map(|part| part.strip_prefix('.').unwrap_or(part)).collect();
        checks.sort_by_key(|(method, _)| !parts.contains(method));
        let results = join_all(checks.iter().map(|(_, command)| self.execute(command, Duration::from_secs(30)))).await;
        checks.iter().zip(results).find_map(|((method, _), result)| {
            let output = result.ok()?;
            let found = if *method == "vp" {
                serde_json::from_str::<Vec<Value>>(&output.stdout).ok().is_some_and(|packages| {
                    packages.iter().all(|package| package.get("name").is_some_and(Value::is_string))
                        && packages
                            .iter()
                            .any(|entry| entry.get("name").and_then(Value::as_str) == Some(package.as_str()))
                })
            } else {
                output.stdout.contains(package)
            };
            found.then_some(*method)
        })
    }

    fn prefix_args(&self, command: &mut Vec<String>) {
        if let Some(prefix) = &self.npm_prefix {
            command.extend(["--prefix".into(), prefix.clone()]);
        }
    }

    fn removal(&self, method: &str) -> Option<Vec<String>> {
        if method == "winget" {
            return Some(
                [
                    "winget",
                    "uninstall",
                    "--id",
                    "Anomaly.OpenCode",
                    "--exact",
                    "--source",
                    "winget",
                    "--accept-source-agreements",
                    "--disable-interactivity",
                ]
                .map(str::to_owned)
                .to_vec(),
            );
        }
        let package = self.package.as_ref()?;
        let mut command = match method {
            "npm" => vec![self.npm.clone(), "uninstall".into(), "--global".into()],
            "pnpm" => vec!["pnpm".into(), "remove".into(), "--global".into()],
            "bun" => vec!["bun".into(), "remove".into(), "--global".into()],
            "yarn" => vec!["yarn".into(), "global".into(), "remove".into()],
            "vp" => vec!["vp".into(), "uninstall".into(), "-g".into()],
            _ => return None,
        };
        if method == "npm" {
            self.prefix_args(&mut command);
        }
        command.push(package.clone());
        Some(command)
    }

    async fn execute(&self, command: &[String], timeout: Duration) -> error::Result<CommandOutput> {
        let program = PathBuf::from(&command[0]);
        #[cfg(windows)]
        let program = std::env::var_os("PATH")
            .filter(|_| program.components().count() == 1)
            .and_then(|path| {
                opencode_service::ts_command::search(
                    &path,
                    std::env::var_os("PATHEXT").as_deref(),
                    &command[0],
                    |path| path.is_file(),
                    |path| fs::read_to_string(path).ok(),
                )
            })
            .unwrap_or(program);
        let mut child = Command::new(program);
        child.args(&command[1..]).stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
        if command[0] == self.npm
            && let Some(bin) = &self.npm_bin
        {
            let path = std::iter::once(bin.clone())
                .chain(std::env::var_os("PATH").iter().flat_map(std::env::split_paths))
                .collect::<Vec<_>>();
            child.env("PATH", std::env::join_paths(path)?);
        }
        let description = command.join(" ");
        let (mut child, stdout, stderr) =
            ChildGuard::spawn(&mut child).map_err(|error| err!("Command failed: {description}: {error}"))?;
        let result = child.collect(stdout, stderr, timeout).await;
        crate::signals::park_during_shutdown();
        result.map_err(|error| err!("Command failed: {description}: {error}"))
    }
}

struct Process {
    child: Child,
    #[cfg(windows)]
    job: Option<opencode_util::win::KillOnCloseJob>,
}

impl Process {
    fn finish(mut self) -> io::Result<ExitStatus> {
        #[cfg(unix)]
        if let Some(pid) = i32::try_from(self.child.id()).ok().and_then(rustix::process::Pid::from_raw) {
            let _ = rustix::process::kill_process_group(pid, rustix::process::Signal::KILL);
        }
        #[cfg(windows)]
        drop(self.job.take());
        let _ = self.child.kill();
        self.child.wait()
    }

    fn exited(&mut self) -> io::Result<bool> {
        #[cfg(unix)]
        {
            use rustix::process::{Pid, WaitId, WaitIdOptions, waitid};
            let pid = i32::try_from(self.child.id())
                .ok()
                .and_then(Pid::from_raw)
                .ok_or_else(|| io::Error::other("Invalid child process ID"))?;
            let options = WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT;
            // Keep the leader waitable until its group is killed, so its PID cannot be reused before cleanup.
            Ok(waitid(WaitId::Pid(pid), options)?.is_some())
        }
        #[cfg(not(unix))]
        Ok(self.child.try_wait()?.is_some())
    }
}

struct ChildGuard {
    process: Arc<Mutex<Option<Process>>>,
    _shutdown: crate::signals::Registration,
}

impl ChildGuard {
    fn spawn(command: &mut Command) -> io::Result<(Self, tokio::process::ChildStdout, tokio::process::ChildStderr)> {
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let mut child = command.spawn()?;
        #[cfg(windows)]
        let job = match opencode_util::win::KillOnCloseJob::new().and_then(|job| job.assign(&child).map(|()| job)) {
            Ok(job) => job,
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(error);
            }
        };
        let stdout = child.stdout.take().expect("piped stdout");
        let stderr = child.stderr.take().expect("piped stderr");
        let process = Arc::new(Mutex::new(Some(Process {
            child,
            #[cfg(windows)]
            job: Some(job),
        })));
        let shutdown = crate::signals::on_shutdown("stop package manager processes", {
            let process = process.clone();
            move || {
                if let Some(process) = lock(&process).take() {
                    let _ = process.finish();
                }
            }
        });
        let guard = Self { process, _shutdown: shutdown };
        let stdout = tokio::process::ChildStdout::from_std(stdout)?;
        let stderr = tokio::process::ChildStderr::from_std(stderr)?;
        Ok((guard, stdout, stderr))
    }

    async fn wait(&mut self) -> io::Result<ExitStatus> {
        loop {
            {
                let mut process = lock(&self.process);
                let child = process.as_mut().ok_or_else(|| io::Error::other("Command interrupted during shutdown"))?;
                if child.exited()? {
                    return process.take().expect("owned child").finish();
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn collect(
        &mut self,
        stdout: impl AsyncRead + Unpin,
        stderr: impl AsyncRead + Unpin,
        timeout: Duration,
    ) -> io::Result<CommandOutput> {
        let result = tokio::time::timeout(timeout, async {
            let (status, stdout, stderr) = tokio::try_join!(self.wait(), capture(stdout), capture(stderr))?;
            Ok(CommandOutput { code: status.code().unwrap_or(1), stdout, stderr })
        })
        .await
        .unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut, "Timed out")));
        self.stop();
        result
    }

    fn stop(&mut self) {
        if let Some(process) = lock(&self.process).take() {
            let _ = process.finish();
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn capture(mut reader: impl AsyncRead + Unpin) -> io::Result<String> {
    let mut bytes = Vec::new();
    let mut buffer = [0; 8192];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return Ok(String::from_utf8_lossy(&bytes).into_owned());
        }
        let keep = count.min(100_000 - bytes.len());
        bytes.extend_from_slice(&buffer[..keep]);
    }
}

struct CommandOutput {
    code: i32,
    stdout: String,
    stderr: String,
}

impl CommandOutput {
    fn detail(&self) -> String {
        concise_detail(&self.stderr)
            .or_else(|| concise_detail(&self.stdout))
            .unwrap_or_else(|| format!("The command exited with code {} without any error output.", self.code))
    }
}

fn concise_detail(text: &str) -> Option<String> {
    let stripped = prompt::wrap::strip(text).replace('\r', "\n");
    let lines: Vec<_> = stripped
        .trim_matches(is_whitespace)
        .split('\n')
        .map(|line| line.trim_end_matches(is_whitespace))
        .filter(|line| !line.trim_matches(is_whitespace).is_empty())
        .collect();
    let tail = lines[lines.len().saturating_sub(12)..].join("\n");
    if tail.is_empty() {
        return None;
    }
    let units: Vec<_> = tail.encode_utf16().collect();
    let clipped = units.len() > 2000;
    let detail = if clipped { format!("…{}", String::from_utf16_lossy(&units[units.len() - 1999..])) } else { tail };
    Some(if lines.len() > 12 || clipped {
        format!("{detail}\n\nOutput shortened to the last 12 lines.")
    } else {
        detail
    })
}

#[cfg(windows)]
fn retained_pattern() -> Regex {
    Regex::new(r"^opencode-(?:service|upgrade)-(\d+)-[0-9a-f]+\.exe$").expect("retained image pattern")
}

#[cfg(windows)]
fn relocate(directory: &Path, destination: &Path) {
    let Ok(entries) = fs::read_dir(directory) else { return };
    let pattern = retained_pattern();
    for entry in entries.flatten().filter(|entry| pattern.is_match(&entry.file_name().to_string_lossy())) {
        let _ = fs::create_dir_all(destination);
        let _ = fs::rename(entry.path(), destination.join(entry.file_name()));
    }
}

#[cfg(windows)]
struct Retained(Option<PathBuf>);

#[cfg(windows)]
impl Retained {
    fn new(directory: &Path, executable: &Path) -> Self {
        let _ = fs::create_dir_all(directory);
        if let Ok(entries) = fs::read_dir(directory) {
            let pattern = retained_pattern();
            for entry in entries.flatten() {
                let name = entry.file_name();
                let text = name.to_string_lossy();
                let Some(captures) = pattern.captures(&text) else { continue };
                let pid = captures[1].parse::<u32>().unwrap_or(0);
                if pid != 0 && !opencode_util::win::process_alive(pid) {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        let suffix = opencode_local::id::v4().replace('-', "");
        let target = directory.join(format!("opencode-upgrade-{}-{}.exe", std::process::id(), &suffix[..8]));
        let executable = realpath(executable).unwrap_or_else(|| executable.to_owned());
        match fs::hard_link(executable, &target) {
            Ok(()) => Self(Some(target)),
            Err(error) => {
                log::warn!("could not link the running binary: {error}");
                Self(None)
            }
        }
    }
}

#[cfg(windows)]
impl Drop for Retained {
    fn drop(&mut self) {
        if let Some(target) = &self.0 {
            let _ = fs::remove_file(target);
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, BufReader};

    async fn descendant(
        root: &Path,
        early_exit: bool,
    ) -> (ChildGuard, BufReader<tokio::process::ChildStdout>, tokio::process::ChildStderr) {
        let script = if early_exit {
            "(printf 'ready\\n'; while [ ! -e \"$1\" ]; do /bin/sleep 0.01; done; printf survived > \"$2\") & exit 0"
        } else {
            "(printf 'ready\\n'; while [ ! -e \"$1\" ]; do /bin/sleep 0.01; done; printf survived > \"$2\") & wait"
        };
        let mut command = Command::new("/bin/sh");
        command
            .args(["-c", script, "uninstall-timeout"])
            .arg(root.join("release"))
            .arg(root.join("survived"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let (guard, stdout, stderr) = ChildGuard::spawn(&mut command).unwrap();
        let mut stdout = BufReader::new(stdout);
        let mut ready = String::new();
        tokio::time::timeout(Duration::from_secs(5), stdout.read_line(&mut ready)).await.unwrap().unwrap();
        assert_eq!(ready, "ready\n");
        (guard, stdout, stderr)
    }

    async fn assert_descendant_stopped(root: &Path, stdout: &mut BufReader<tokio::process::ChildStdout>) {
        fs::write(root.join("release"), "go").unwrap();
        let mut remaining = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stdout.read_to_end(&mut remaining)).await.unwrap().unwrap();
        assert!(!root.join("survived").exists(), "the package manager's descendant survived cleanup");
    }

    #[tokio::test]
    async fn command_timeout_kills_descendants_before_returning() {
        let root = opencode_util::temp::tempdir().unwrap();
        let (mut child, mut stdout, stderr) = descendant(root.path(), false).await;
        let result = child.collect(&mut stdout, stderr, Duration::from_millis(30)).await;
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::TimedOut));
        assert!(lock(&child.process).is_none());
        assert_descendant_stopped(root.path(), &mut stdout).await;
    }

    #[tokio::test]
    async fn dropping_command_future_kills_descendants() {
        let root = opencode_util::temp::tempdir().unwrap();
        let (mut child, mut stdout, stderr) = descendant(root.path(), false).await;
        let mut collect = Box::pin(async { child.collect(&mut stdout, stderr, Duration::from_secs(5)).await });
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
            _ = &mut collect => panic!("the unreleased descendant exited before cancellation"),
        }
        drop(collect);
        drop(child);
        assert_descendant_stopped(root.path(), &mut stdout).await;
    }

    #[tokio::test]
    async fn command_completion_cleans_descendants_with_inherited_pipes() {
        let root = opencode_util::temp::tempdir().unwrap();
        let (mut child, mut stdout, stderr) = descendant(root.path(), true).await;
        let output = child.collect(&mut stdout, stderr, Duration::from_secs(5)).await.unwrap();
        assert_eq!(output.code, 0);
        assert!(output.stdout.is_empty() && output.stderr.is_empty());
        assert_descendant_stopped(root.path(), &mut stdout).await;
    }
}
