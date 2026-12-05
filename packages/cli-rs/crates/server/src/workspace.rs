//! Workspace files captured next to a transcript snapshot, so restoring a snapshot also returns the files of that
//! step. Only regular files under 1 MiB are copied, up to 500 per snapshot; VCS metadata, dependencies, build output
//! and the server's own state are skipped.

use serde_json::{Value, json};
use std::path::{Component, Path, PathBuf};

const MAX_FILE_BYTES: u64 = 1024 * 1024;
const MAX_FILES: usize = 500;
const SKIPPED: &[&str] = &[".git", "node_modules", "target", "snapshots", ".opencode"];

/// Copies the current workspace into `<snapshot_dir>/<id>/files` and writes its manifest. Returns the file count.
pub(crate) fn capture(root: &Path, snapshot_dir: &Path, id: &str) -> std::io::Result<usize> {
    let destination = snapshot_dir.join(id).join("files");
    if destination.exists() {
        std::fs::remove_dir_all(&destination)?;
    }
    std::fs::create_dir_all(&destination)?;
    let mut manifest = Vec::new();
    collect(root, root, &destination, &mut manifest)?;
    let text = serde_json::to_vec(&manifest).map_err(std::io::Error::other)?;
    std::fs::write(snapshot_dir.join(id).join("manifest.json"), text)?;
    Ok(manifest.len())
}

fn collect(root: &Path, directory: &Path, destination: &Path, manifest: &mut Vec<Value>) -> std::io::Result<()> {
    if manifest.len() >= MAX_FILES {
        return Ok(());
    }
    let mut entries: Vec<std::fs::DirEntry> = std::fs::read_dir(directory)?.flatten().collect();
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let relative = path.strip_prefix(root).unwrap_or(&path).to_path_buf();
        if skipped(&relative) {
            continue;
        }
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(_) => continue,
        };
        if metadata.file_type().is_symlink() {
            continue;
        }
        if metadata.is_dir() {
            collect(root, &path, destination, manifest)?;
            continue;
        }
        if !metadata.is_file() || metadata.len() > MAX_FILE_BYTES {
            continue;
        }
        let target = destination.join(&relative);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if std::fs::copy(&path, &target).is_ok() {
            manifest.push(json!({ "path": relative.to_string_lossy(), "size": metadata.len() }));
        }
        if manifest.len() >= MAX_FILES {
            break;
        }
    }
    Ok(())
}

fn skipped(relative: &Path) -> bool {
    relative.components().any(|component| match component {
        Component::Normal(name) => {
            SKIPPED.iter().any(|skip| name == std::ffi::OsStr::new(skip))
                || name == std::ffi::OsStr::new("sessions.db")
                || name.to_string_lossy().starts_with("sessions.db-")
        }
        _ => false,
    })
}

/// The number of files a snapshot captured, when it has a manifest.
pub(crate) fn files(snapshot_dir: &Path, id: &str) -> Option<usize> {
    manifest(snapshot_dir, id).map(|entries| entries.len())
}

fn manifest(snapshot_dir: &Path, id: &str) -> Option<Vec<Value>> {
    let text = std::fs::read(snapshot_dir.join(id).join("manifest.json")).ok()?;
    serde_json::from_slice::<Vec<Value>>(&text).ok()
}

/// Writes a snapshot's captured files back into the workspace. Files created after the snapshot are left alone.
pub(crate) fn restore(root: &Path, snapshot_dir: &Path, id: &str) -> std::io::Result<usize> {
    let Some(entries) = manifest(snapshot_dir, id) else { return Ok(0) };
    let source_root = snapshot_dir.join(id).join("files");
    let mut restored = 0;
    for entry in entries {
        let Some(text) = entry["path"].as_str() else { continue };
        let Some(relative) = safe_relative(text) else { continue };
        let source = source_root.join(&relative);
        if !source.is_file() {
            continue;
        }
        let target = root.join(&relative);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::copy(&source, &target)?;
        restored += 1;
    }
    Ok(restored)
}

fn safe_relative(text: &str) -> Option<PathBuf> {
    let path = PathBuf::from(text);
    if path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, Component::ParentDir | Component::RootDir | Component::Prefix(_)))
    {
        return None;
    }
    Some(path)
}
