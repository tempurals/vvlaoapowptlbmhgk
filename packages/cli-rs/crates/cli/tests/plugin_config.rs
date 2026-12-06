use std::path::Path;
use std::process::{Command, Output};

fn run(root: &Path, args: &[&str]) -> Output {
    let config = root.join("config");
    Command::new(env!("CARGO_BIN_EXE_opencode-native"))
        .args(args)
        .env("HOME", root.join("home"))
        .env("XDG_CONFIG_HOME", root.join("xdg-config"))
        .env("XDG_DATA_HOME", root.join("data"))
        .env("XDG_STATE_HOME", root.join("state"))
        .env("OPENCODE_CONFIG_DIR", &config)
        .env_remove("OPENCODE_CLI_CONFIG_CONTENT")
        .env("OPENCODE_TS_BIN", root.join("missing-typescript-binary"))
        .output()
        .unwrap()
}

#[test]
fn removes_a_package_from_the_global_and_cli_configs() {
    let root = opencode_util::temp::tempdir().unwrap();
    let config = root.path().join("config");
    std::fs::create_dir_all(&config).unwrap();
    let global = config.join("opencode.json");
    let cli = config.join("cli.json");
    std::fs::write(
        &global,
        "{\n  // keep this comment\n  \"plugins\": [\n    \"keep@1.0.0\",\n    { \"package\": \"drop@2.0.0\", \"options\": { \"enabled\": true } },\n  ],\n}\n",
    )
    .unwrap();
    std::fs::write(
        &cli,
        "{ \"theme\": { \"mode\": \"system\" }, \"plugins\": [\"drop@2.0.0\", \"keep-tui@1.0.0\"] }\n",
    )
    .unwrap();

    let output = run(root.path(), &["plugin", "remove", "drop@2.0.0"]);
    assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("Plugin \"drop@2.0.0\" removed from {}, {}\n", global.display(), cli.display())
    );

    let global = std::fs::read_to_string(&global).unwrap();
    assert!(global.contains("// keep this comment"), "{global}");
    assert!(global.contains("keep@1.0.0") && !global.contains("drop@2.0.0"), "{global}");
    let cli = std::fs::read_to_string(&cli).unwrap();
    assert!(cli.contains("\"theme\": { \"mode\": \"system\" }") && cli.contains("keep-tui@1.0.0"), "{cli}");
    assert!(!cli.contains("drop@2.0.0"), "{cli}");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(config.join("opencode.json")).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[test]
fn an_unconfigured_package_writes_nothing() {
    let root = opencode_util::temp::tempdir().unwrap();
    let config = root.path().join("config");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(config.join("opencode.json"), "{ \"plugins\": [\"other@1.0.0\"] }\n").unwrap();
    std::fs::write(config.join("cli.json"), "{ \"plugins\": [\"other-tui@1.0.0\"] }\n").unwrap();

    let output = run(root.path(), &["plugin", "remove", "missing@1.0.0"]);
    assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(String::from_utf8_lossy(&output.stdout), "Plugin \"missing@1.0.0\" is not configured\n");
    assert_eq!(std::fs::read_to_string(config.join("opencode.json")).unwrap(), "{ \"plugins\": [\"other@1.0.0\"] }\n");
    assert_eq!(std::fs::read_to_string(config.join("cli.json")).unwrap(), "{ \"plugins\": [\"other-tui@1.0.0\"] }\n");
}

#[test]
fn removes_a_tui_only_package_and_rejects_an_invalid_global_config() {
    let root = opencode_util::temp::tempdir().unwrap();
    let config = root.path().join("config");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(config.join("cli.json"), "{ \"plugins\": [\"tui-only@1.0.0\"] }\n").unwrap();
    let output = run(root.path(), &["plugin", "remove", "tui-only@1.0.0"]);
    assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("Plugin \"tui-only@1.0.0\" removed from {}\n", config.join("cli.json").display())
    );
    assert_eq!(std::fs::read_to_string(config.join("cli.json")).unwrap(), "{ \"plugins\": [] }\n");

    for (text, expected) in [
        ("[1, 2]\n", "Invalid global configuration"),
        ("{broken", "Invalid global configuration"),
        ("{\"plugins\": null}", "Invalid plugins configuration"),
        ("{\"plugins\": {}}", "Invalid plugins configuration"),
    ] {
        std::fs::write(config.join("opencode.json"), text).unwrap();
        let output = run(root.path(), &["plugin", "remove", "tui-only@1.0.0"]);
        assert_eq!(output.status.code(), Some(1));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{stderr}");
        assert_eq!(std::fs::read_to_string(config.join("opencode.json")).unwrap(), text);
    }
}
