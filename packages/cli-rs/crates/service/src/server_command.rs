//! Native server resolution, independent of optional TypeScript command helpers.

use std::ffi::OsString;
use std::path::PathBuf;

use crate::ts_command::{self, TsCommand};

pub const VAR: &str = "OPENCODE_SERVER_BIN";

pub fn bundled() -> Option<PathBuf> {
    std::env::current_exe()
        .ok()?
        .parent()
        .map(|dir| dir.join(format!("opencode-server{}", std::env::consts::EXE_SUFFIX)))
        .filter(|path| path.is_file())
}

pub fn from_env() -> TsCommand {
    resolve(|name| std::env::var_os(name), cfg!(windows), bundled())
}

/// Explicit native override, sibling native server, then native server on PATH.
pub fn resolve(var: impl Fn(&str) -> Option<OsString>, windows: bool, bundled: Option<PathBuf>) -> TsCommand {
    if let Some(program) = var(VAR).filter(|value| !value.is_empty()) {
        return TsCommand::new(program);
    }
    if let Some(program) = bundled {
        return TsCommand::new(program);
    }
    let found = if windows {
        var("PATH").and_then(|path| {
            ts_command::search(
                &path,
                var("PATHEXT").as_deref(),
                "opencode-server",
                |path| path.is_file(),
                |path| std::fs::read_to_string(path).ok(),
            )
        })
    } else {
        None
    };
    TsCommand::new(found.map_or_else(|| "opencode-server".into(), PathBuf::into_os_string))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_resolution_never_falls_back_to_the_typescript_cli() {
        let resolve_with = |native: Option<&str>, ts: Option<&str>, sibling| {
            resolve(
                |name| match name {
                    VAR => native.map(Into::into),
                    TsCommand::VAR => ts.map(Into::into),
                    _ => None,
                },
                false,
                sibling,
            )
            .program
        };
        assert_eq!(resolve_with(None, None, None), "opencode-server");
        assert_eq!(resolve_with(Some(""), Some(""), None), "opencode-server");
        assert_eq!(resolve_with(None, None, Some("/bundle/opencode-server".into())), "/bundle/opencode-server");
        assert_eq!(resolve_with(None, Some("/oracle/opencode"), None), "opencode-server");
        assert_eq!(
            resolve_with(None, Some("/oracle/opencode"), Some("/bundle/opencode-server".into())),
            "/bundle/opencode-server"
        );
        assert_eq!(
            resolve_with(Some("/native/server"), Some("/oracle/opencode"), Some("/bundle/server".into())),
            "/native/server"
        );
    }

    #[test]
    fn windows_path_resolves_only_the_native_server() {
        let dir = opencode_util::temp::tempdir().unwrap();
        let native = dir.path().join("opencode-server.exe");
        std::fs::write(dir.path().join("opencode.exe"), "MZ").unwrap();
        std::fs::write(&native, "MZ").unwrap();
        let command = resolve(|name| (name == "PATH").then(|| dir.path().into()), true, None);
        assert_eq!(command.program, native);
        std::fs::remove_file(native).unwrap();
        assert_eq!(resolve(|name| (name == "PATH").then(|| dir.path().into()), true, None).program, "opencode-server");
    }
}
