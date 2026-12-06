use std::collections::HashSet;
use std::path::{Path, PathBuf};

use opencode_api::generated::types::{PluginInfo, PluginListInput, PluginSource};
use opencode_api::js;
use opencode_local::cli_config::{CliConfig, Plugin};
use opencode_local::paths::Paths;
use opencode_plugin::loader::{local_source, npm};
use opencode_util::error;

use crate::commands::Context;
use crate::commands::client::{block_on, connect, here, locale_compare};

pub fn run(context: &Context, builtin: bool) -> error::Result<()> {
    let plugins = block_on(async {
        let server = connect(context).await?;
        Ok::<_, error::Error>(server.client.plugin_list(&PluginListInput { location: Some(here()?) }).await?.data)
    })??;
    let paths = Paths::from_env()?;
    let config = CliConfig::new(&paths);
    let info = config.get()?;
    let mut targets: Vec<String> = info
        .plugins
        .unwrap_or_default()
        .into_iter()
        .map(|plugin| match plugin {
            Plugin::Name(target) => target,
            Plugin::Package { package, .. } => package,
        })
        .collect();
    targets.extend(discover(&plugin_directories(&paths.config, &std::env::current_dir()?)?)?);
    let mut tui = Vec::new();
    let mut inspected = HashSet::new();
    for target in targets {
        if !inspected.insert(target.clone()) {
            continue;
        }
        if target.starts_with('-') || target == "*" || target.ends_with(".*") || target.starts_with("opencode.") {
            continue;
        }
        if let Some(directory) = local_directory(&target, config.path().parent().unwrap_or(&paths.config))? {
            if super::tui_entry::resolve(&directory, None).map_err(error::Error::msg)?.is_some() {
                tui.push(Row {
                    id: "-".into(),
                    version: "local".into(),
                    target: directory.to_string_lossy().into_owned(),
                });
            }
            continue;
        }
        let Some(package) = npm::resolve(&target, &paths.cache) else { continue };
        if super::tui_entry::resolve(&package.directory, Some(&package.name)).map_err(error::Error::msg)?.is_some() {
            tui.push(Row {
                id: "-".into(),
                version: npm::version(&target, &paths.cache).unwrap_or_else(|| "-".into()),
                target,
            });
        }
    }
    let text = format(&plugins, tui, builtin);
    crate::output::print(&if text.is_empty() { "No plugins found\n".into() } else { text + "\n" })
}

fn local_directory(target: &str, directory: &Path) -> error::Result<Option<PathBuf>> {
    if !target.starts_with("file://") {
        return Ok(if target.starts_with("./") || target.starts_with("../") || Path::new(target).has_root() {
            local_source(target, directory)
        } else {
            None
        });
    }
    let url = js::parse_url(target).map_err(|error| match error {
        js::UrlError::Invalid(_) => error::Error::msg("Invalid URL"),
        error => error::Error::new(error),
    })?;
    if !cfg!(windows) && url.host_str().is_some() {
        let platform = if cfg!(target_os = "macos") { "darwin" } else { std::env::consts::OS };
        return Err(error::Error::msg(format!("File URL host must be \"localhost\" or empty on {platform}")));
    }
    if url
        .path()
        .as_bytes()
        .windows(3)
        .any(|part| part.eq_ignore_ascii_case(b"%2f") || (cfg!(windows) && part.eq_ignore_ascii_case(b"%5c")))
    {
        return Err(error::Error::msg(if cfg!(windows) {
            r"File URL path must not include encoded \ or / characters"
        } else {
            "File URL path must not include encoded / characters"
        }));
    }
    let path = url.to_file_path().map_err(|()| error::Error::msg("File URL path must be absolute"))?;
    Ok(Some(if path.to_str().is_none() { PathBuf::new() } else { path }))
}

fn plugin_directories(config: &Path, cwd: &Path) -> std::io::Result<Vec<PathBuf>> {
    let mut ancestors: Vec<_> = cwd.ancestors().collect();
    ancestors.reverse();
    let mut project = ancestors.len() - 1;
    for (index, directory) in ancestors.iter().enumerate() {
        for marker in [".git", ".hg"] {
            if stat(&directory.join(marker))?.is_some() {
                project = index;
            }
        }
    }
    let mut directories = vec![config.join("plugins")];
    for (index, directory) in ancestors.iter().enumerate().skip(project) {
        let directory = directory.join(".opencode");
        if index == project || directory == config || stat(&directory)?.is_some_and(|info| info.is_dir()) {
            directories.push(directory.join("plugins"));
        }
    }
    Ok(directories)
}

fn stat(path: &Path) -> std::io::Result<Option<std::fs::Metadata>> {
    match std::fs::metadata(path) {
        Ok(info) => Ok(Some(info)),
        Err(error) if missing(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

fn discover(directories: &[PathBuf]) -> error::Result<Vec<String>> {
    let mut found = Vec::new();
    for directory in directories {
        let entries = match std::fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if missing(&error) => continue,
            Err(error) => return Err(error.into()),
        };
        let mut children = Vec::new();
        for entry in entries {
            let entry = entry?;
            let kind = entry.file_type()?;
            if !kind.is_dir() && !kind.is_symlink() {
                continue;
            }
            let path = entry.path();
            let is_directory = kind.is_dir() || stat(&path)?.is_some_and(|info| info.is_dir());
            if is_directory {
                children.push(path);
            }
        }
        children.sort_by(|left, right| {
            locale_compare(
                &left.file_name().unwrap_or_default().to_string_lossy(),
                &right.file_name().unwrap_or_default().to_string_lossy(),
            )
        });
        found.extend(children.into_iter().map(|path| path.to_string_lossy().into_owned()));
    }
    Ok(found)
}

fn missing(error: &std::io::Error) -> bool {
    matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory)
}

struct Row {
    id: String,
    version: String,
    target: String,
}

fn source_target(source: &PluginSource) -> &str {
    match source {
        PluginSource::Package(source) => &source.target,
        PluginSource::Local(source) => &source.path,
        source => source.tag(),
    }
}

fn format(plugins: &[PluginInfo], tui: Vec<Row>, builtin: bool) -> String {
    let mut rows: Vec<Row> = plugins
        .iter()
        .filter(|plugin| builtin || !matches!(plugin.source, PluginSource::Builtin(_)))
        .map(|plugin| Row {
            id: plugin.id.as_ref().map_or("-", |id| id.as_str()).into(),
            version: match &plugin.source {
                PluginSource::Package(source) => source.version.as_deref().unwrap_or("-"),
                PluginSource::Local(_) => "local",
                _ => "-",
            }
            .into(),
            target: source_target(&plugin.source).into(),
        })
        .collect();
    let server_targets: HashSet<&str> = plugins
        .iter()
        .filter_map(|plugin| match &plugin.source {
            PluginSource::Package(source) => Some(source.target.as_str()),
            PluginSource::Local(source) => Some(source.path.as_str()),
            _ => None,
        })
        .collect();
    let mut seen = HashSet::new();
    rows.extend(
        tui.into_iter().filter(|row| !server_targets.contains(row.target.as_str()) && seen.insert(row.target.clone())),
    );
    if rows.is_empty() {
        return String::new();
    }
    rows.sort_by(|left, right| {
        locale_compare(&left.id, &right.id).then_with(|| locale_compare(&left.target, &right.target))
    });
    for row in &mut rows {
        if matches!(row.version.len(), 40 | 64) && row.version.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            row.version.truncate(7);
        }
    }
    rows.insert(0, Row { id: "ID".into(), version: "VERSION".into(), target: "SOURCE".into() });
    let id_width = rows.iter().map(|row| row.id.encode_utf16().count()).max().unwrap_or_default();
    let version_width = rows.iter().map(|row| row.version.encode_utf16().count()).max().unwrap_or_default();
    rows.into_iter()
        .map(|row| {
            format!(
                "{}{}  {}{}  {}",
                row.id,
                " ".repeat(id_width - row.id.encode_utf16().count()),
                row.version,
                " ".repeat(version_width - row.version.encode_utf16().count()),
                row.target,
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}
