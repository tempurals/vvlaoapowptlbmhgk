use serde_json::Value;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

const EXTENSIONS: &[&str] = &["tsx", "jsx", "mts", "ts", "mjs", "js", "cts", "cjs", "json"];

pub fn resolve(directory: &Path, name: Option<&str>) -> Result<Option<PathBuf>, String> {
    resolve_inner(directory, name).map_err(|error| error.to_string())
}

fn resolve_inner(directory: &Path, name: Option<&str>) -> io::Result<Option<PathBuf>> {
    let Some(directory) = canonical(directory)? else { return Ok(None) };
    let local = if name.is_none_or(str::is_empty) { manifest(&directory, false)? } else { None };
    let name = name
        .filter(|name| !name.is_empty())
        .or_else(|| local.as_ref().filter(|manifest| manifest.get("exports").is_some())?.get("name")?.as_str());
    let Some(name) = name.filter(|name| !name.is_empty()) else {
        return conventional(&directory.join("tui"));
    };

    let package = manifest(&directory, true)?;
    if package.as_ref().is_some_and(|package| {
        package.get("name").and_then(Value::as_str) == Some(name)
            && package.get("exports").is_some_and(|exports| !exports.is_null())
    }) {
        return package_entry(&directory, package.as_ref());
    }
    // A cached package without exports resolves through its enclosing node_modules, not package self-reference.
    for ancestor in
        directory.ancestors().filter(|ancestor| ancestor.file_name().is_none_or(|name| name != "node_modules"))
    {
        let candidate = ancestor.join("node_modules").join(name);
        if !is_directory(&candidate)? {
            continue;
        }
        return package_entry(&candidate, manifest(&candidate, true)?.as_ref());
    }
    Ok(None)
}

fn package_entry(directory: &Path, manifest: Option<&Value>) -> io::Result<Option<PathBuf>> {
    let Some(exports) = manifest.and_then(|manifest| manifest.get("exports")).filter(|exports| !exports.is_null())
    else {
        return conventional(&directory.join("tui"));
    };
    let Some(exports) = exports.as_object() else { return Ok(None) };
    if exports.keys().any(|key| !key.starts_with('.')) {
        return Ok(None);
    }
    if let Some(exact) = exports.get("./tui") {
        return export_entry(directory, select(exact), None, false);
    }

    let mut matched = None;
    for (key, value) in exports {
        let (prefix, suffix, wildcard) = match key.split_once('*') {
            Some((prefix, suffix)) if !suffix.contains('*') => (prefix, suffix, true),
            None if key.ends_with('/') => (key.as_str(), "", false),
            _ => continue,
        };
        let Some(remainder) = "./tui".strip_prefix(prefix).and_then(|value| value.strip_suffix(suffix)) else {
            continue;
        };
        let rank = (prefix.len(), suffix.len(), wildcard);
        if matched.as_ref().is_none_or(|(previous, _, _, _)| rank > *previous) {
            matched = Some((rank, value, remainder, wildcard));
        }
    }
    let Some((_, value, remainder, wildcard)) = matched else { return Ok(None) };
    export_entry(directory, select(value), Some(remainder), !wildcard)
}

enum Selection<'a> {
    Unmatched,
    Blocked,
    Target(&'a str),
}

fn select(value: &Value) -> Selection<'_> {
    match value {
        Value::String(target) => Selection::Target(target),
        Value::Array(values) => {
            // Bun stops on null, an empty array, or an invalid/missing target; only unmatched conditions fall through.
            values.iter().map(select).find(|value| !matches!(value, Selection::Unmatched)).unwrap_or(Selection::Blocked)
        }
        Value::Object(conditions) => conditions
            .iter()
            .filter(|(condition, _)| matches!(condition.as_str(), "bun" | "node" | "import" | "default"))
            .map(|(_, value)| select(value))
            .find(|value| !matches!(value, Selection::Unmatched))
            .unwrap_or(Selection::Unmatched),
        _ => Selection::Blocked,
    }
}

fn export_entry(
    directory: &Path,
    selection: Selection<'_>,
    replacement: Option<&str>,
    prefix: bool,
) -> io::Result<Option<PathBuf>> {
    let Selection::Target(target) = selection else { return Ok(None) };
    let target = match replacement {
        Some(remainder) if prefix && target.ends_with('/') => format!("{target}{remainder}"),
        Some(_) if prefix => return Ok(None),
        Some(remainder) => target.replace('*', remainder),
        None => target.to_owned(),
    };
    let Some(target) = export_path(&target) else { return Ok(None) };
    if prefix {
        return conventional(&directory.join(target));
    }
    file(&directory.join(target), false)
}

fn export_path(target: &str) -> Option<String> {
    let target = target.strip_prefix("./")?;
    let mut bytes = Vec::with_capacity(target.len());
    let mut index = 0;
    while index < target.len() {
        let byte = target.as_bytes()[index];
        if byte != b'%' {
            bytes.push(if byte == b'\\' { b'/' } else { byte });
            index += 1;
            continue;
        }
        let hex = target.get(index + 1..index + 3)?;
        if !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return None;
        }
        let decoded = u8::from_str_radix(hex, 16).ok()?;
        if matches!(decoded, b'/' | b'\\') {
            return None;
        }
        bytes.push(decoded);
        index += 3;
    }
    let target = String::from_utf8(bytes).ok()?;
    if target.contains('\0')
        || target.starts_with('/')
        || target.split('/').any(|part| matches!(part, "." | "..") || part.eq_ignore_ascii_case("node_modules"))
    {
        return None;
    }
    Some(target)
}

fn conventional(path: &Path) -> io::Result<Option<PathBuf>> {
    if let Some(file) = file(path, true)? {
        return Ok(Some(file));
    }
    if !is_directory(path)? {
        return Ok(None);
    }
    let manifest = manifest(path, true)?;
    let main = manifest
        .as_ref()
        .and_then(|manifest| manifest.get("main"))
        .and_then(Value::as_str)
        .filter(|main| !main.is_empty());
    let module = manifest
        .as_ref()
        .and_then(|manifest| manifest.get("module"))
        .and_then(Value::as_str)
        .filter(|module| !module.is_empty());
    if main.is_none()
        && let Some(file) = index(path)?
    {
        return Ok(Some(file));
    }
    for main in main.into_iter().chain(module) {
        let candidate = path.join(main);
        if let Some(file) = file(&candidate, true)? {
            return Ok(Some(file));
        }
        if is_directory(&candidate)?
            && let Some(file) = index(&candidate)?
        {
            return Ok(Some(file));
        }
    }
    index(path)
}

fn index(directory: &Path) -> io::Result<Option<PathBuf>> {
    for extension in EXTENSIONS {
        if let Some(file) = regular(&directory.join(format!("index.{extension}")))? {
            return Ok(Some(file));
        }
    }
    Ok(None)
}

fn file(path: &Path, infer: bool) -> io::Result<Option<PathBuf>> {
    if let Some(file) = regular(path)? {
        return Ok(Some(file));
    }
    let remap: &[&str] = match path.extension().and_then(|extension| extension.to_str()) {
        Some("js" | "jsx") => &["ts", "tsx"],
        Some("mjs") => &["mts"],
        Some("cjs") => &["cts"],
        _ => &[],
    };
    for extension in remap {
        if let Some(file) = regular(&path.with_extension(extension))? {
            return Ok(Some(file));
        }
    }
    if infer {
        for extension in EXTENSIONS {
            let mut candidate = path.as_os_str().to_os_string();
            candidate.push(format!(".{extension}"));
            if let Some(file) = regular(Path::new(&candidate))? {
                return Ok(Some(file));
            }
        }
    }
    Ok(None)
}

fn regular(path: &Path) -> io::Result<Option<PathBuf>> {
    match fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => canonical(path),
        Ok(_) => Ok(None),
        Err(error) if missing(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

fn is_directory(path: &Path) -> io::Result<bool> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(metadata.is_dir()),
        Err(error) if missing(&error) => Ok(false),
        Err(error) => Err(error),
    }
}

fn canonical(path: &Path) -> io::Result<Option<PathBuf>> {
    match fs::canonicalize(path) {
        Ok(path) => Ok(Some(path)),
        Err(error) if missing(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

fn missing(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::NotADirectory)
}

fn manifest(directory: &Path, relaxed: bool) -> io::Result<Option<Value>> {
    let bytes = match fs::read(directory.join("package.json")) {
        Ok(bytes) => bytes,
        Err(error) if missing(&error) => return Ok(None),
        Err(error) if relaxed && error.kind() == io::ErrorKind::IsADirectory => return Ok(None),
        Err(error) => return Err(error),
    };
    let text = String::from_utf8_lossy(&bytes);
    let value = if relaxed {
        opencode_local::jsonc::parse(text.strip_prefix('\u{feff}').unwrap_or(&text))
    } else {
        serde_json::from_str(&text).ok()
    };
    Ok(value.filter(Value::is_object))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "plugin-tui-entry-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn write(&self, path: &str, content: &str) {
            let path = self.0.join(path);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, content).unwrap();
        }

        fn manifest(&self, exports: Value) {
            self.write("package.json", &json!({ "name": "entry-fixture", "exports": exports }).to_string());
        }

        fn expect(&self, expected: Option<&str>) {
            let expected = expected.map(|path| fs::canonicalize(self.0.join(path)).unwrap());
            assert_eq!(resolve(&self.0, None).unwrap(), expected);
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn conventional_extension_and_index_order() {
        let fixture = Fixture::new();
        let extensions = ["tsx", "jsx", "mts", "ts", "mjs", "js", "cts", "cjs", "json"];
        for extension in extensions {
            fixture.write(&format!("tui.{extension}"), "");
            fixture.write(&format!("tui/index.{extension}"), "");
        }
        for extension in extensions {
            fixture.expect(Some(&format!("tui.{extension}")));
            fs::remove_file(fixture.0.join(format!("tui.{extension}"))).unwrap();
        }
        for extension in extensions {
            fixture.expect(Some(&format!("tui/index.{extension}")));
            fs::remove_file(fixture.0.join(format!("tui/index.{extension}"))).unwrap();
        }
        fixture.write("tui/index", "");
        fixture.write("tui/index.node", "");
        fixture.expect(None);
    }

    #[test]
    fn bare_files_precede_inferred_files_and_directories() {
        let fixture = Fixture::new();
        fixture.write("tui", "");
        fixture.write("tui.ts", "");
        fixture.expect(Some("tui"));
    }

    #[test]
    fn malformed_and_unnamed_manifests_use_conventions() {
        let fixture = Fixture::new();
        fixture.write("tui.ts", "");
        for manifest in [
            "{",
            "null",
            "[]",
            "5",
            "\"text\"",
            "{\"name\":\"entry-fixture\",}",
            "{/*comment*/\"name\":\"entry-fixture\",\"exports\":{\"./tui\":\"./other.ts\"}}",
            "{\"exports\":{\"./tui\":\"./other.ts\"}}",
            "{\"name\":1,\"exports\":{\"./tui\":\"./other.ts\"}}",
            "{\"name\":\"\",\"exports\":{\"./tui\":\"./other.ts\"}}",
        ] {
            fixture.write("package.json", manifest);
            fixture.expect(Some("tui.ts"));
        }
    }

    #[test]
    fn local_exports_use_self_resolution_and_block_conventions() {
        let fixture = Fixture::new();
        fixture.write("tui.ts", "");
        fixture.write("entry.ts", "");
        fixture.manifest(json!({ "./tui": "./entry.ts" }));
        fixture.expect(Some("entry.ts"));
        for exports in [
            Value::Null,
            json!({}),
            json!("./entry.ts"),
            json!({ "./tui": null, "./*": "./*.ts" }),
            json!({ "./tui": "./missing.ts" }),
        ] {
            fixture.manifest(exports);
            fixture.expect(None);
        }
    }

    #[test]
    fn conditions_follow_manifest_order_and_skip_require() {
        let fixture = Fixture::new();
        for condition in ["default", "bun", "import", "require", "node"] {
            fixture.write(&format!("{condition}.ts"), "");
        }
        for (manifest, expected) in [
            (r#"{"./tui":{"default":"./default.ts","bun":"./bun.ts"}}"#, Some("default.ts")),
            (r#"{"./tui":{"node":"./node.ts","bun":"./bun.ts"}}"#, Some("node.ts")),
            (r#"{"./tui":{"require":"./require.ts","import":"./import.ts"}}"#, Some("import.ts")),
            (r#"{"./tui":{"require":"./require.ts"}}"#, None),
            (r#"{"./tui":{"bun":{"unknown":"./missing.ts"},"default":"./default.ts"}}"#, Some("default.ts")),
            (r#"{"./tui":{"bun":null,"default":"./default.ts"}}"#, None),
            (r#"{"./tui":{"bun":"./missing.ts","default":"./default.ts"}}"#, None),
        ] {
            fixture.manifest(serde_json::from_str(manifest).unwrap());
            fixture.expect(expected);
        }
    }

    #[test]
    fn export_arrays_only_skip_unmatched_conditions() {
        let fixture = Fixture::new();
        fixture.write("entry.ts", "");
        for (target, expected) in [
            (json!([null, "./entry.ts"]), None),
            (json!([false, "./entry.ts"]), None),
            (json!(["invalid", "./entry.ts"]), None),
            (json!(["./missing.ts", "./entry.ts"]), None),
            (json!([[], "./entry.ts"]), None),
            (json!([{ "unknown": null }, "./entry.ts"]), Some("entry.ts")),
            (json!([[{ "unknown": null }, "./entry.ts"]]), Some("entry.ts")),
        ] {
            fixture.manifest(json!({ "./tui": target }));
            fixture.expect(expected);
        }
    }

    #[test]
    fn exports_are_exact_but_javascript_targets_remap_to_typescript() {
        let fixture = Fixture::new();
        for file in ["entry.ts", "entry.tsx", "entry.mts", "entry.cts", "folder/index.ts"] {
            fixture.write(file, "");
        }
        for (target, expected) in [
            ("./entry", None),
            ("./folder", None),
            ("./folder/", None),
            ("./entry.js", Some("entry.ts")),
            ("./entry.jsx", Some("entry.ts")),
            ("./entry.mjs", Some("entry.mts")),
            ("./entry.cjs", Some("entry.cts")),
        ] {
            fixture.manifest(json!({ "./tui": target }));
            fixture.expect(expected);
        }
        fixture.write("entry.js", "");
        fixture.manifest(json!({ "./tui": "./entry.js" }));
        fixture.expect(Some("entry.js"));
    }

    #[test]
    fn wildcard_specificity_and_exact_blocks() {
        let fixture = Fixture::new();
        for file in ["entry.ts", "enury.ts", "tui/tui.ts", "lib/tui.ts"] {
            fixture.write(file, "");
        }
        for (exports, expected) in [
            (json!({ "./t*i": "./en*ry.ts" }), Some("enury.ts")),
            (json!({ "./*": "./*/*.ts" }), Some("tui/tui.ts")),
            (json!({ "./tui*": "./entry*.ts" }), Some("entry.ts")),
            (json!({ "./t*": "./missing.ts", "./t*i": "./entry.ts" }), Some("entry.ts")),
            (json!({ "./t*i": "./missing.ts", "./*": "./entry.ts" }), None),
            (json!({ "./*": "./entry.ts", "./tui": null }), None),
            (json!({ "./": "./lib/" }), Some("lib/tui.ts")),
            (json!({ "./": "./lib" }), None),
        ] {
            fixture.manifest(exports);
            fixture.expect(expected);
        }
    }

    #[test]
    fn exports_reject_traversal_and_decode_percent_escapes() {
        let fixture = Fixture::new();
        for file in [
            "entry.ts",
            "sub/entry.ts",
            "node_modules/entry.ts",
            "some file.ts",
            "some+file.ts",
            "some%file.ts",
            "some%2ffile.ts",
        ] {
            fixture.write(file, "");
        }
        #[cfg(unix)]
        fixture.write("\u{1}entry.ts", "");
        for target in [
            "entry.ts",
            "../entry.ts",
            "/entry.ts",
            "./sub/../entry.ts",
            "./sub/./entry.ts",
            "./node_modules/entry.ts",
            "./%2e/entry.ts",
            "./sub%2Fentry.ts",
            "./sub%5centry.ts",
            "./%GG.ts",
            "./%+1entry.ts",
            "./some%file.ts",
        ] {
            fixture.manifest(json!({ "./tui": target }));
            fixture.expect(None);
        }
        for (target, expected) in [
            ("./%65ntry.ts", "entry.ts"),
            ("./some%20file.ts", "some file.ts"),
            ("./sub//entry.ts", "sub/entry.ts"),
            ("./sub\\entry.ts", "sub/entry.ts"),
            ("./some+file.ts", "some+file.ts"),
            ("./some%2Bfile.ts", "some+file.ts"),
            ("./some%25file.ts", "some%file.ts"),
            ("./some%252ffile.ts", "some%2ffile.ts"),
        ] {
            fixture.manifest(json!({ "./tui": target }));
            fixture.expect(Some(expected));
        }
    }

    #[test]
    fn directory_main_module_and_index_fallback() {
        let fixture = Fixture::new();
        for file in ["tui/main.ts", "tui/module.ts", "tui/lib/index.ts", "tui/index.js"] {
            fixture.write(file, "");
        }
        for (manifest, expected) in [
            (json!({ "main": "main.js", "module": "module.ts" }), "tui/main.ts"),
            (json!({ "module": "module.ts" }), "tui/index.js"),
            (json!({ "main": "missing", "module": "module.ts" }), "tui/module.ts"),
            (json!({ "main": "lib" }), "tui/lib/index.ts"),
            (json!({ "main": "." }), "tui/index.js"),
            (json!({ "exports": "./main.ts" }), "tui/index.js"),
        ] {
            fixture.write("tui/package.json", &manifest.to_string());
            fixture.expect(Some(expected));
        }
        fixture.write("tui/package.json", "{");
        fixture.expect(Some("tui/index.js"));
        fs::remove_file(fixture.0.join("tui/index.js")).unwrap();
        fixture.write("tui/index", "");
        fixture.write("tui/package.json", r#"{"module":"module.ts"}"#);
        fixture.expect(Some("tui/module.ts"));
        fixture.write("tui/package.json", r#"{"main":"nested"}"#);
        fixture.write("tui/nested/package.json", r#"{"main":"entry.ts"}"#);
        fixture.write("tui/nested/entry.ts", "");
        fixture.expect(None);
    }

    #[test]
    fn cached_packages_resolve_without_self_reference() {
        let fixture = Fixture::new();
        let package = "node_modules/@scope/entry-fixture";
        fixture.write(&format!("{package}/tui.ts"), "");
        fixture.write(&format!("{package}/entry.ts"), "");
        for (manifest, expected) in [
            ("{", "tui.ts"),
            ("null", "tui.ts"),
            (r#"{"name":"different"}"#, "tui.ts"),
            (r#"{"name":"different","exports":null}"#, "tui.ts"),
            (r#"{/*comment*/"name":"different","exports":{"./tui":"./entry.ts"},}"#, "entry.ts"),
            ("{//comment\n\"name\":\"different\",\"exports\":{\"./tui\":\"./entry.ts\"}}", "entry.ts"),
            ("\u{feff}{\"name\":\"different\",\"exports\":{\"./tui\":\"./entry.ts\"}}", "entry.ts"),
            ("\u{feff}{/*comment*/\"name\":\"different\",\"exports\":{\"./tui\":\"./entry.ts\",},}", "entry.ts"),
            (r#"{"name":"different","exports":{"./tui":"./entry.ts"} trailing}"#, "tui.ts"),
        ] {
            fixture.write(&format!("{package}/package.json"), manifest);
            assert_eq!(
                resolve(&fixture.0.join(package), Some("@scope/entry-fixture")).unwrap(),
                Some(fs::canonicalize(fixture.0.join(package).join(expected)).unwrap())
            );
        }
        fixture.write("package.json", r#"{"name":"entry-fixture"}"#);
        fixture.write("tui.ts", "");
        assert_eq!(resolve(&fixture.0, Some("entry-fixture")).unwrap(), None);
    }

    #[test]
    fn missing_paths_are_absent_and_manifest_io_errors_propagate() {
        let fixture = Fixture::new();
        assert_eq!(resolve(&fixture.0.join("missing"), None).unwrap(), None);
        fs::create_dir(fixture.0.join("package.json")).unwrap();
        assert!(resolve(&fixture.0, None).is_err());
        fixture.write("node_modules/entry-fixture/tui.ts", "");
        fs::create_dir(fixture.0.join("node_modules/entry-fixture/package.json")).unwrap();
        assert_eq!(
            resolve(&fixture.0.join("node_modules/entry-fixture"), Some("entry-fixture")).unwrap(),
            Some(fs::canonicalize(fixture.0.join("node_modules/entry-fixture/tui.ts")).unwrap())
        );
    }

    #[cfg(unix)]
    #[test]
    fn resolved_paths_follow_symlinks() {
        let fixture = Fixture::new();
        fixture.write("entry.ts", "");
        std::os::unix::fs::symlink("entry.ts", fixture.0.join("tui.ts")).unwrap();
        fixture.expect(Some("entry.ts"));
    }
}
