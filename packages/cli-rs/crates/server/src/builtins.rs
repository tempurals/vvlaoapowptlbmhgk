//! Built-in skills and commands, embedded from the TypeScript core plugins so the TUI lists and runs them without
//! the TypeScript packages. The text is copied verbatim; only the runtime diagnostics of the report skill and the
//! `opencode://` API section of the opencode skill are filled in.

use serde_json::{json, Value};

const OPENCODE: &str = include_str!("../assets/skill-opencode.md");
const OPENCODE_API: &str = include_str!("../assets/skill-opencode-api.md");
const REPORT: &str = include_str!("../assets/skill-report.md");
const CODEMODE_AGENTS: &str = include_str!("../assets/skill-codemode-agents.md");
const BROWSER: &str = include_str!("../assets/skill-browser.md");
const COMMAND_INITIALIZE: &str = include_str!("../assets/command-initialize.txt");
const COMMAND_REVIEW: &str = include_str!("../assets/command-review.txt");
const COMMAND_AUTOMATION: &str = include_str!("../assets/command-automation.txt");

pub const OPENCODE_DESCRIPTION: &str =
    "Use this skill for any question about OpenCode itself, including how OpenCode works, using or configuring it, migrating from V1 to V2, troubleshooting it, developing plugins or integrations, using the OpenCode SDK, clients, server, or API, and contributing to the OpenCode codebase. Also use it for OpenCode agents, commands, skills, tools, permissions, MCP servers, providers, models, themes, keybinds, formatters, the CLI, TUI, desktop app, and web app.";
const REPORT_DESCRIPTION: &str =
    "Use when the user wants to report an opencode issue or bug. Collect standard diagnostics, add user-specific reproduction context, and publish the issue with GitHub CLI.";
const CODEMODE_DESCRIPTION: &str =
    "Read before writing a Code Mode script that calls agent() or llm(): the full API, schemas, and patterns for fanning work out, verifying it and combining the results.";
const BROWSER_DESCRIPTION: &str =
    "Use the in-app browser: open and read pages, click and fill forms, take screenshots, check console and network logs, and profile performance and memory. Load it before your first browser tool call.";

/// The opencode skill body, with the API section pointed at `opencode://` fetch when that flag is enabled.
pub fn opencode_content(api: bool) -> String {
    if !api {
        return OPENCODE.to_string();
    }
    let Some(start) = OPENCODE.find("## [API]") else { return OPENCODE.to_string() };
    let Some(end) = OPENCODE.find("## [Client]") else { return OPENCODE.to_string() };
    format!("{}{}\n{}", &OPENCODE[..start], OPENCODE_API, &OPENCODE[end..])
}

/// The report skill body followed by the runtime diagnostics snapshot the TypeScript plugin builds at registration.
pub fn report_content(version: &str, channel: &str, log_directory: &str) -> String {
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .map(|release| release.trim().to_string())
        .unwrap_or_else(|_| "Unavailable".to_string());
    let arch = match std::env::consts::ARCH {
        "x86_64" => "x64",
        "aarch64" => "arm64",
        other => other,
    };
    let os = format!("Linux {release} (linux {arch})");
    let terminal = [
        std::env::var("TERM_PROGRAM").ok().map(|value| format!("TERM_PROGRAM={value}")),
        std::env::var("TERM").ok().map(|value| format!("TERM={value}")),
        std::env::var("COLORTERM").ok().map(|value| format!("COLORTERM={value}")),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    let terminal = if terminal.is_empty() {
        "Unavailable: terminal environment variables are not set".to_string()
    } else {
        terminal.join(", ")
    };
    let shell = std::env::var("SHELL")
        .or_else(|_| std::env::var("ComSpec"))
        .or_else(|_| std::env::var("COMSPEC"))
        .unwrap_or_else(|_| "Unavailable: shell environment variable is not set".to_string());
    format!(
        "{REPORT}\n## Runtime Diagnostics Snapshot\n\nThese values were captured when the built-in report skill was registered. Verify them before publishing.\n\n- opencode version: {version}\n- install/channel: {channel}\n- OS: {os}\n- Terminal: {terminal}\n- Shell: {shell}\n- Active plugins: None found in config\n- Log directory: {log_directory}\n"
    )
}

/// The built-in skills, in the order the TypeScript plugins register them.
pub fn skills(api: bool, version: &str, channel: &str, log_directory: &str) -> Vec<Value> {
    vec![
        json!({
            "id": "opencode",
            "name": "OpenCode",
            "description": OPENCODE_DESCRIPTION,
            "path": "skill://opencode/SKILL.md",
            "content": opencode_content(api),
        }),
        json!({
            "id": "report",
            "name": "Report",
            "description": REPORT_DESCRIPTION,
            "path": "skill://report/SKILL.md",
            "content": report_content(version, channel, log_directory),
        }),
        json!({
            "id": "codemode-agents",
            "name": "Code Mode agents",
            "description": CODEMODE_DESCRIPTION,
            "path": "skill://codemode-agents/SKILL.md",
            "content": CODEMODE_AGENTS,
        }),
        json!({
            "id": "browser",
            "name": "Browser",
            "description": BROWSER_DESCRIPTION,
            "path": "skill://browser/SKILL.md",
            "content": BROWSER,
        }),
    ]
}

/// A built-in skill's file, if it has one. `opencode/api.md` is the index the opencode skill points at.
pub fn skill_file(id: &str, path: &str) -> Option<&'static str> {
    match (id, path) {
        ("opencode", "SKILL.md") => Some(OPENCODE),
        ("opencode", "api.md") => Some(OPENCODE_API),
        ("report", "SKILL.md") => Some(REPORT),
        ("codemode-agents", "SKILL.md") => Some(CODEMODE_AGENTS),
        ("browser", "SKILL.md") => Some(BROWSER),
        _ => None,
    }
}

/// The built-in commands the command plugins register, in registration order.
pub fn commands(automation: bool) -> Vec<Value> {
    let mut commands = vec![
        json!({ "name": "init", "description": "guided AGENTS.md setup" }),
        json!({
            "name": "review",
            "description": "review changes [commit|branch|pr], defaults to uncommitted"
        }),
        json!({
            "name": "goal",
            "description": "keep working until an objective is met [pause|resume|clear]"
        }),
    ];
    if automation {
        commands.push(json!({
            "name": "automation",
            "description": "create an automation, or list, pause, resume and delete this project's automations"
        }));
    }
    commands
}

/// The template of a built-in command. `init` is a session prompt, so `${path}` is replaced by the project directory.
pub fn command_template(name: &str) -> Option<&'static str> {
    match name {
        "init" => Some(COMMAND_INITIALIZE),
        "review" => Some(COMMAND_REVIEW),
        "automation" => Some(COMMAND_AUTOMATION),
        _ => None,
    }
}
