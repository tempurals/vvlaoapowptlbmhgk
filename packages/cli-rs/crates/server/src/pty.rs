//! A minimal persistent terminal: a real PTY whose output is mirrored into a text screen.

use std::collections::HashMap;

/// A started terminal: the master side of its PTY and the child.
pub struct Spawned {
    pub master: std::fs::File,
    pub child: tokio::process::Child,
    pub pid: i64,
}

#[cfg(unix)]
pub fn spawn(
    command: &str,
    args: &[String],
    cwd: &str,
    env: &HashMap<String, String>,
    cols: u16,
    rows: u16,
) -> std::io::Result<Spawned> {
    use rustix::fs::{Mode, OFlags, open};
    use rustix::pty::{OpenptFlags, grantpt, openpt, ptsname, unlockpt};
    use rustix::termios::{Winsize, tcsetwinsize};

    let master = openpt(OpenptFlags::RDWR | OpenptFlags::NOCTTY)?;
    grantpt(&master)?;
    unlockpt(&master)?;
    let name = ptsname(&master, Vec::new())?;
    let slave = open(name.as_c_str(), OFlags::RDWR | OFlags::NOCTTY, Mode::empty())?;
    let _ = tcsetwinsize(&slave, Winsize { ws_row: rows, ws_col: cols, ws_xpixel: 0, ws_ypixel: 0 });

    let mut started = tokio::process::Command::new(command);
    started
        .args(args)
        .current_dir(cwd)
        .stdin(std::process::Stdio::from(slave.try_clone()?))
        .stdout(std::process::Stdio::from(slave.try_clone()?))
        .stderr(std::process::Stdio::from(slave));
    for (key, value) in env {
        started.env(key, value);
    }
    let child = started.spawn()?;
    let pid = child.id().map(i64::from).unwrap_or(0);
    Ok(Spawned { master: std::fs::File::from(master), child, pid })
}

#[cfg(not(unix))]
pub fn spawn(
    _command: &str,
    _args: &[String],
    _cwd: &str,
    _env: &HashMap<String, String>,
    _cols: u16,
    _rows: u16,
) -> std::io::Result<Spawned> {
    Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "persistent terminals need a unix host"))
}
