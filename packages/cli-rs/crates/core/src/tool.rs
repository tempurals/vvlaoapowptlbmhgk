//! The tools a turn may call, ported from `packages/core/src/tool`.
//!
//! Every path is resolved against the session directory and refused when it escapes it. Output is truncated at a
//! fixed budget so one `bash` call cannot flood the transcript, and the tree walks are bounded by depth, by entries
//! visited, and by results, because the project is arbitrarily large and the agent is impatient.

use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::OnceLock;

use serde_json::{Value, json};

/// The same ceiling the TypeScript tool layer uses for a tool's output.
pub const OUTPUT_LIMIT: usize = 30_000;
/// Directories never worth walking.
const SKIPPED: [&str; 7] = [".git", "node_modules", "target", "dist", ".venv", "__pycache__", ".next"];
const MAX_DEPTH: usize = 8;
const MAX_VISITED: usize = 50_000;

#[derive(Clone, Debug, PartialEq)]
pub struct Call {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Outcome {
    pub output: String,
    pub error: Option<String>,
}

impl Outcome {
    pub fn ok(output: impl Into<String>) -> Self {
        Self { output: truncate(output.into()), error: None }
    }

    pub fn failed(error: impl Into<String>) -> Self {
        let error = error.into();
        Self { output: error.clone(), error: Some(error) }
    }
}

fn truncate(mut text: String) -> String {
    if text.len() > OUTPUT_LIMIT {
        let mut cut = OUTPUT_LIMIT;
        while !text.is_char_boundary(cut) {
            cut -= 1;
        }
        text.truncate(cut);
        text.push_str("\n[output truncated]");
    }
    text
}

/// Tools that never change the project, which a session may run without asking.
pub fn read_only(name: &str) -> bool {
    matches!(name, "read" | "list" | "glob" | "grep" | "webfetch" | "lsp")
}

fn webfetch_client() -> reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(crate::provider::client).clone()
}

/// The function definitions sent with a request (built once and cached).
pub fn definitions() -> Value {
    static DEFS: OnceLock<Value> = OnceLock::new();
    DEFS.get_or_init(|| json!([
        {
            "type": "function",
            "function": {
                "name": "read",
                "description": "Read a file from the project.",
                "parameters": {
                    "type": "object",
                    "properties": { "path": { "type": "string", "description": "Path relative to the project root" } },
                    "required": ["path"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "list",
                "description": "List the entries of a directory in the project.",
                "parameters": { "type": "object", "properties": { "path": { "type": "string" } }, "required": [] }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "glob",
                "description": "Find files by glob pattern, for example `src/**/*.rs`.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "pattern": { "type": "string" },
                        "limit": { "type": "integer" }
                    },
                    "required": ["pattern"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "grep",
                "description": "Search file contents with a regular expression. Returns path, line number and text.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "pattern": { "type": "string" },
                        "path": { "type": "string", "description": "Directory to search, defaults to the project root" },
                        "include": { "type": "string", "description": "Glob the file path must match" },
                        "limit": { "type": "integer" }
                    },
                    "required": ["pattern"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "write",
                "description": "Create or overwrite a file with the given content.",
                "parameters": {
                    "type": "object",
                    "properties": { "path": { "type": "string" }, "content": { "type": "string" } },
                    "required": ["path", "content"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "edit",
                "description": "Replace the first exact occurrence of oldString with newString in a file.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string" },
                        "oldString": { "type": "string" },
                        "newString": { "type": "string" }
                    },
                    "required": ["path", "oldString", "newString"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "bash",
                "description": "Run a shell command in the project directory. Returns its combined output.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "command": { "type": "string" },
                        "timeout": { "type": "integer", "description": "Seconds, at most 120" }
                    },
                    "required": ["command"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "webfetch",
                "description": "Fetch an http(s) URL and return its body as text.",
                "parameters": {
                    "type": "object",
                    "properties": { "url": { "type": "string" } },
                    "required": ["url"]
                }
            }
        },
        {
            "type": "function",
            "function": {
                "name": "lsp",
                "description": "Query the project's language server for diagnostics, hover docs, go-to-definition, document symbols, or workspace symbols.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "operation": {
                            "type": "string",
                            "enum": ["diagnostics", "hover", "definition", "documentSymbol", "workspaceSymbol"]
                        },
                        "path": { "type": "string", "description": "File path relative to the project root" },
                        "line": { "type": "integer", "description": "1-based line number (for hover/definition)" },
                        "character": { "type": "integer", "description": "1-based column number (for hover/definition)" },
                        "query": { "type": "string", "description": "Symbol query (for workspaceSymbol)" }
                    },
                    "required": ["operation"]
                }
            }
        }
    ])).clone()
}

/// Resolves `path` inside `directory`, refusing `..` escapes and absolute paths from outside.
pub fn resolve(directory: &Path, path: &str) -> Result<PathBuf, String> {
    let candidate = Path::new(path);
    if candidate.is_absolute() {
        let root = directory.canonicalize().map_err(|error| error.to_string())?;
        let absolute = candidate.canonicalize().map_err(|error| error.to_string())?;
        absolute.strip_prefix(&root).map_err(|_| format!("path escapes the project: {path}"))?;
        return Ok(absolute);
    }
    let mut resolved = PathBuf::from(directory);
    for component in candidate.components() {
        match component {
            Component::Normal(name) => resolved.push(name),
            Component::CurDir => {}
            _ => return Err(format!("path escapes the project: {path}")),
        }
    }
    Ok(resolved)
}

/// Runs one call using the shared persistent LSP manager. `directory` is the session's project root.
pub async fn execute(call: &Call, directory: &Path) -> Outcome {
    execute_with_lsp(call, directory, &crate::lsp::shared()).await
}

/// Runs one call against an explicit `LspManager`.
pub async fn execute_with_lsp(call: &Call, directory: &Path, lsp: &crate::lsp::LspManager) -> Outcome {
    let string = |key: &str| call.arguments.get(key).and_then(Value::as_str).map(str::to_string);
    match call.name.as_str() {
        "read" => {
            let Some(path) = string("path") else { return Outcome::failed("read needs a path") };
            match resolve(directory, &path) {
                Ok(resolved) => match tokio::fs::read_to_string(&resolved).await {
                    Ok(text) => Outcome::ok(text),
                    Err(error) => Outcome::failed(format!("{path}: {error}")),
                },
                Err(error) => Outcome::failed(error),
            }
        }
        "list" => {
            let path = string("path").unwrap_or_default();
            match resolve(directory, &path) {
                Ok(resolved) => match tokio::fs::read_dir(&resolved).await {
                    Ok(mut read) => {
                        let mut names = Vec::new();
                        while let Ok(Some(entry)) = read.next_entry().await {
                            let name = entry.file_name().to_string_lossy().into_owned();
                            let kind = match entry.file_type().await {
                                Ok(kind) if kind.is_dir() => format!("{name}/"),
                                _ => name,
                            };
                            names.push(kind);
                        }
                        names.sort();
                        Outcome::ok(names.join("\n"))
                    }
                    Err(error) => Outcome::failed(format!("{path}: {error}")),
                },
                Err(error) => Outcome::failed(error),
            }
        }
        "glob" => {
            let Some(pattern) = string("pattern") else { return Outcome::failed("glob needs a pattern") };
            let limit = call.arguments.get("limit").and_then(Value::as_u64).unwrap_or(200).min(1000) as usize;
            match glob_match(directory, &pattern, limit) {
                Ok(found) if found.is_empty() => Outcome::ok("no files matched"),
                Ok(found) => Outcome::ok(found.join("\n")),
                Err(error) => Outcome::failed(error),
            }
        }
        "grep" => {
            let Some(pattern) = string("pattern") else { return Outcome::failed("grep needs a pattern") };
            let scoped = string("path").unwrap_or_default();
            let include = string("include");
            let limit = call.arguments.get("limit").and_then(Value::as_u64).unwrap_or(200).min(1000) as usize;
            match resolve(directory, &scoped) {
                Ok(root) => match grep(directory, &root, &pattern, include.as_deref(), limit) {
                    Ok(found) if found.is_empty() => Outcome::ok("no matches"),
                    Ok(found) => Outcome::ok(found.join("\n")),
                    Err(error) => Outcome::failed(error),
                },
                Err(error) => Outcome::failed(error),
            }
        }
        "write" => {
            let (Some(path), Some(content)) = (string("path"), string("content")) else {
                return Outcome::failed("write needs a path and content");
            };
            match resolve(directory, &path) {
                Ok(resolved) => {
                    if let Some(parent) = resolved.parent() {
                        let _ = tokio::fs::create_dir_all(parent).await;
                    }
                    match tokio::fs::write(&resolved, content.as_bytes()).await {
                        Ok(()) => Outcome::ok(format!("wrote {path} ({} bytes)", content.len())),
                        Err(error) => Outcome::failed(format!("{path}: {error}")),
                    }
                }
                Err(error) => Outcome::failed(error),
            }
        }
        "edit" => {
            let (Some(path), Some(old), Some(new)) = (string("path"), string("oldString"), string("newString")) else {
                return Outcome::failed("edit needs a path, oldString and newString");
            };
            let resolved = match resolve(directory, &path) {
                Ok(resolved) => resolved,
                Err(error) => return Outcome::failed(error),
            };
            let text = match tokio::fs::read_to_string(&resolved).await {
                Ok(text) => text,
                Err(error) => return Outcome::failed(format!("{path}: {error}")),
            };
            match text.matches(&old).count() {
                0 => Outcome::failed(format!("{path}: oldString not found")),
                1 => {
                    let edited = text.replacen(&old, &new, 1);
                    match tokio::fs::write(&resolved, edited.as_bytes()).await {
                        Ok(()) => {
                            let diags = lsp.diagnose_file(directory, &resolved, &edited).await;
                            let suffix = if diags.is_empty() {
                                String::new()
                            } else {
                                let mut out = String::from("\n\ndiagnostics:\n");
                                for d in diags {
                                    out.push_str(&format!("{}: {}: {}\n", d.line, d.severity, d.message));
                                }
                                out
                            };
                            Outcome::ok(format!("edited {path}{suffix}"))
                        }
                        Err(error) => Outcome::failed(format!("{path}: {error}")),
                    }
                }
                many => {
                    Outcome::failed(format!("{path}: oldString appears {many} times; add context to make it unique"))
                }
            }
        }
        "bash" => {
            let Some(command) = string("command") else { return Outcome::failed("bash needs a command") };
            let seconds = call.arguments.get("timeout").and_then(Value::as_u64).unwrap_or(30).clamp(1, 120);
            let child = tokio::process::Command::new("sh")
                .arg("-c")
                .arg(&command)
                .current_dir(directory)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn();
            match child {
                Ok(child) => {
                    match tokio::time::timeout(std::time::Duration::from_secs(seconds), child.wait_with_output()).await
                    {
                        Ok(Ok(output)) => {
                            let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
                            text.push_str(&String::from_utf8_lossy(&output.stderr));
                            if text.trim().is_empty() {
                                text = format!("(exit {})", output.status.code().unwrap_or(-1));
                            }
                            Outcome::ok(text)
                        }
                        Ok(Err(error)) => Outcome::failed(error.to_string()),
                        Err(_) => Outcome::failed(format!("command timed out after {seconds}s")),
                    }
                }
                Err(error) => Outcome::failed(error.to_string()),
            }
        }
        "webfetch" => {
            let Some(url) = string("url") else { return Outcome::failed("webfetch needs a url") };
            if !url.starts_with("http://") && !url.starts_with("https://") {
                return Outcome::failed("webfetch needs an http(s) url");
            }
            match opencode_api::transport::fetch(
                webfetch_client().get(&url).timeout(std::time::Duration::from_secs(30)),
            )
            .await
            {
                Ok(response) => {
                    let status = response.status();
                    match response.text().await {
                        Ok(body) if status.is_success() => Outcome::ok(body),
                        Ok(body) => Outcome::failed(format!(
                            "{url}: HTTP {status}: {}",
                            body.chars().take(200).collect::<String>()
                        )),
                        Err(error) => Outcome::failed(error.to_string()),
                    }
                }
                Err(error) => Outcome::failed(error.to_string()),
            }
        }
        "lsp" => execute_lsp(call, directory, lsp).await,
        other => Outcome::failed(format!("unknown tool: {other}")),
    }
}

async fn execute_lsp(call: &Call, directory: &Path, lsp: &crate::lsp::LspManager) -> Outcome {
    let Some(operation) = call.arguments.get("operation").and_then(Value::as_str) else {
        return Outcome::failed("lsp needs an operation");
    };
    let path_arg = call.arguments.get("path").and_then(Value::as_str);
    let line = call.arguments.get("line").and_then(Value::as_u64).unwrap_or(1);
    let character = call.arguments.get("character").and_then(Value::as_u64).unwrap_or(1);
    let query = call.arguments.get("query").and_then(Value::as_str).unwrap_or_default();

    let resolved = match path_arg {
        Some(path) if !path.trim().is_empty() => match resolve(directory, path) {
            Ok(resolved) => Some(resolved),
            Err(error) => return Outcome::failed(error),
        },
        _ => None,
    };

    match operation {
        "diagnostics" => {
            let diagnostics = match resolved.as_deref() {
                Some(file) => match tokio::fs::read_to_string(file).await {
                    Ok(text) => lsp.diagnose_file(directory, file, &text).await,
                    Err(error) => return Outcome::failed(format!("{}: {error}", file.display())),
                },
                None => lsp.project_diagnostics(directory, 64).await,
            };
            if diagnostics.is_empty() {
                return Outcome::ok("no diagnostics");
            }
            let lines: Vec<String> = diagnostics
                .into_iter()
                .map(|d| format!("{}:{}:{}: {}: {}", d.file, d.line, d.column, d.severity, d.message))
                .collect();
            Outcome::ok(lines.join("\n"))
        }
        "hover" => {
            let Some(file) = resolved.as_deref() else {
                return Outcome::failed("lsp hover needs a path");
            };
            match lsp.hover(directory, file, line, character).await {
                Ok(Some(text)) => Outcome::ok(text),
                Ok(None) => Outcome::ok("no hover information"),
                Err(error) => Outcome::failed(error),
            }
        }
        "definition" => {
            let Some(file) = resolved.as_deref() else {
                return Outcome::failed("lsp definition needs a path");
            };
            match lsp.definition(directory, file, line, character).await {
                Ok(locations) if locations.is_empty() => Outcome::ok("no definition found"),
                Ok(locations) => Outcome::ok(
                    locations
                        .into_iter()
                        .map(|loc| format!("{}:{}:{}", loc.file, loc.line, loc.column))
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                Err(error) => Outcome::failed(error),
            }
        }
        "documentSymbol" => {
            let Some(file) = resolved.as_deref() else {
                return Outcome::failed("lsp documentSymbol needs a path");
            };
            match lsp.document_symbols(directory, file).await {
                Ok(symbols) if symbols.is_empty() => Outcome::ok("no symbols found"),
                Ok(symbols) => Outcome::ok(
                    symbols
                        .into_iter()
                        .map(|sym| format!("{} ({}) {}:{}:{}", sym.name, sym.kind, sym.file, sym.line, sym.column))
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                Err(error) => Outcome::failed(error),
            }
        }
        "workspaceSymbol" => match lsp.workspace_symbols(directory, resolved.as_deref(), query).await {
            Ok(symbols) if symbols.is_empty() => Outcome::ok("no symbols found"),
            Ok(symbols) => Outcome::ok(
                symbols
                    .into_iter()
                    .map(|sym| format!("{} ({}) {}:{}:{}", sym.name, sym.kind, sym.file, sym.line, sym.column))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            Err(error) => Outcome::failed(error),
        },
        other => Outcome::failed(format!("unsupported lsp operation: {other}")),
    }
}

/// Walks `directory`, calling `visit(relative_path, is_dir)`; stops when it returns false or the budget runs out.
fn walk(directory: &Path, mut visit: impl FnMut(&str, bool) -> bool) {
    let mut visited = 0usize;
    let mut queue = std::collections::VecDeque::from([(String::new(), 0usize)]);
    while let Some((relative, depth)) = queue.pop_front() {
        if depth > MAX_DEPTH || visited >= MAX_VISITED {
            return;
        }
        let Ok(read) = std::fs::read_dir(directory.join(&relative)) else { continue };
        for entry in read.flatten() {
            visited += 1;
            if visited >= MAX_VISITED {
                return;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if SKIPPED.contains(&name.as_str()) {
                continue;
            }
            let path = if relative.is_empty() { name.clone() } else { format!("{relative}/{name}") };
            let is_dir = entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false);
            if !visit(&path, is_dir) {
                return;
            }
            if is_dir {
                queue.push_back((path, depth + 1));
            }
        }
    }
}

/// Turns a glob into an anchored regex: `**` crosses directories, `*` and `?` stay inside one.
pub fn glob_to_regex(pattern: &str) -> String {
    let mut out = String::from("^");
    let mut chars = pattern.chars().peekable();
    while let Some(character) = chars.next() {
        match character {
            '*' => {
                if chars.peek() == Some(&'*') {
                    chars.next();
                    if chars.peek() == Some(&'/') {
                        chars.next();
                        out.push_str("(?:[^/]*/)*");
                    } else {
                        out.push_str(".*");
                    }
                } else {
                    out.push_str("[^/]*");
                }
            }
            '?' => out.push_str("[^/]"),
            '.' | '+' | '(' | ')' | '|' | '^' | '$' | '[' | ']' | '{' | '}' | '\\' => {
                out.push('\\');
                out.push(character);
            }
            other => out.push(other),
        }
    }
    out.push('$');
    out
}

fn glob_match(directory: &Path, pattern: &str, limit: usize) -> Result<Vec<String>, String> {
    let regex = regex::Regex::new(&glob_to_regex(pattern)).map_err(|error| error.to_string())?;
    let mut found = Vec::new();
    walk(directory, |path, is_dir| {
        if !is_dir && regex.is_match(path) {
            found.push(path.to_string());
        }
        found.len() < limit
    });
    found.sort();
    Ok(found)
}

fn grep(
    directory: &Path,
    root: &Path,
    pattern: &str,
    include: Option<&str>,
    limit: usize,
) -> Result<Vec<String>, String> {
    let regex = regex::Regex::new(pattern).map_err(|error| format!("bad pattern: {error}"))?;
    let include = include
        .map(|pattern| regex::Regex::new(&glob_to_regex(pattern)))
        .transpose()
        .map_err(|error| error.to_string())?;
    let base = root.strip_prefix(directory).map(|path| path.to_string_lossy().into_owned()).unwrap_or_default();
    let mut found = Vec::new();
    walk(directory, |path, is_dir| {
        if is_dir {
            return true;
        }
        if let Some(include) = &include {
            // `*.rs` names a file, not a path: match the basename as well as the whole path.
            let name = path.rsplit('/').next().unwrap_or(path);
            if !include.is_match(path) && !include.is_match(name) {
                return true;
            }
        }
        let Ok(bytes) = std::fs::read(directory.join(path)) else { return true };
        if bytes.iter().take(8192).any(|byte| *byte == 0) {
            return true; // binary
        }
        let text = String::from_utf8_lossy(&bytes);
        for (number, line) in text.lines().enumerate() {
            if regex.is_match(line) {
                found.push(format!("{path}:{}: {}", number + 1, line.trim_end()));
                if found.len() >= limit {
                    return false;
                }
            }
        }
        true
    });
    let _ = base;
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(name: &str, arguments: Value) -> Call {
        Call { id: "call_1".to_string(), name: name.to_string(), arguments }
    }

    fn tempdir() -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "oc-tool-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    #[tokio::test]
    async fn reads_a_file_and_refuses_escapes() {
        let dir = tempdir();
        std::fs::write(dir.join("a.txt"), "hello").unwrap();
        assert_eq!(execute(&call("read", json!({"path": "a.txt"})), &dir).await.output, "hello");
        assert!(execute(&call("read", json!({"path": "../etc/passwd"})), &dir).await.error.is_some());
    }

    #[tokio::test]
    async fn edits_only_a_unique_match() {
        let dir = tempdir();
        std::fs::write(dir.join("a.txt"), "one one").unwrap();
        let ambiguous = execute(&call("edit", json!({"path":"a.txt","oldString":"one","newString":"two"})), &dir).await;
        assert!(ambiguous.error.unwrap().contains("2 times"));
        std::fs::write(dir.join("b.txt"), "alpha").unwrap();
        let edited = execute(&call("edit", json!({"path":"b.txt","oldString":"alpha","newString":"beta"})), &dir).await;
        assert_eq!(edited.output, "edited b.txt");
        assert_eq!(std::fs::read_to_string(dir.join("b.txt")).unwrap(), "beta");
    }

    #[tokio::test]
    async fn bash_runs_in_the_project() {
        let dir = tempdir();
        std::fs::write(dir.join("marker"), "x").unwrap();
        assert_eq!(execute(&call("bash", json!({"command": "ls"})), &dir).await.output.trim(), "marker");
    }

    #[tokio::test]
    async fn glob_and_grep_find_the_file() {
        let dir = tempdir();
        std::fs::create_dir_all(dir.join("src/deep")).unwrap();
        std::fs::write(dir.join("src/deep/thing.rs"), "fn main() { let needle = 1; }\n").unwrap();
        std::fs::write(dir.join("src/other.txt"), "nothing here\n").unwrap();

        let globbed = execute(&call("glob", json!({"pattern": "src/**/*.rs"})), &dir).await;
        assert_eq!(globbed.output, "src/deep/thing.rs");

        let grepped = execute(&call("grep", json!({"pattern": "needle", "include": "*.rs"})), &dir).await;
        assert_eq!(grepped.output, "src/deep/thing.rs:1: fn main() { let needle = 1; }");

        let empty = execute(&call("grep", json!({"pattern": "absent"})), &dir).await;
        assert_eq!(empty.output, "no matches");
    }

    #[test]
    fn glob_translates_double_star() {
        assert_eq!(glob_to_regex("src/**/*.rs"), "^src/(?:[^/]*/)*[^/]*\\.rs$");
        assert_eq!(glob_to_regex("*.md"), "^[^/]*\\.md$");
    }
    /// Benchmark: `walk` + `glob` + `grep` over a 1,000-file project tree. Run with
    /// `cargo test --release -p opencode-core tool_grep_and_glob_throughput -- --ignored --nocapture`.
    #[test]
    #[ignore = "benchmark"]
    fn tool_grep_and_glob_throughput() {
        let dir = tempdir();
        for group in 0..20 {
            let sub = dir.join(format!("pkg_{group}/src"));
            std::fs::create_dir_all(&sub).unwrap();
            for file in 0..50 {
                let body =
                    if file == 0 { "pub fn needle_target() -> i32 { 42 }\n" } else { "pub fn filler() -> i32 { 1 }\n" };
                std::fs::write(sub.join(format!("mod_{file}.rs")), body).unwrap();
            }
        }
        let glob_start = std::time::Instant::now();
        let files = glob_match(&dir, "**/*.rs", 2000).unwrap();
        let glob_elapsed = glob_start.elapsed();
        assert_eq!(files.len(), 1000);

        let grep_start = std::time::Instant::now();
        let hits = grep(&dir, &dir, "needle_target", Some("*.rs"), 200).unwrap();
        let grep_elapsed = grep_start.elapsed();
        assert_eq!(hits.len(), 20);
        eprintln!("tool bench (1000 files): glob={glob_elapsed:?}, grep={grep_elapsed:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
