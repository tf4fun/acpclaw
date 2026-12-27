use std::{fs, process::Command};

#[test]
fn bootstrap_without_config_preserves_notes_and_prints_valid_toml() {
    let temp = tempfile::tempdir().unwrap();
    for (dir, args) in [
        ("agents/personal", vec!["personal"]),
        ("custom \"home\"", vec!["other", "--dir", "custom \"home\""]),
    ] {
        let path = temp.path().join(dir);
        for first in [true, false] {
            let result = Command::new(env!("CARGO_BIN_EXE_acpclaw"))
                .current_dir(temp.path())
                .arg("init-agent")
                .args(&args)
                .output()
                .unwrap();
            assert!(result.status.success(), "{:?}", result.stderr);
            let config: acpclaw::config::Config =
                toml::from_str(std::str::from_utf8(&result.stdout).unwrap()).unwrap();
            assert_eq!(config.agents[0].name, args[0]);
            assert_eq!(config.agents[0].home_dir, path.canonicalize().unwrap());
            assert!(path.join("conversations").is_dir());
            for file in [
                "AGENTS.md",
                "MEMORY.md",
                "memory/index.md",
                "memory/system/definition.md",
            ] {
                let text = fs::read_to_string(path.join(file)).unwrap();
                if first {
                    assert!(!text.is_empty());
                    fs::write(path.join(file), "personal notes").unwrap();
                } else {
                    assert_eq!(text, "personal notes");
                }
            }
        }
    }
}

#[test]
fn bootstrap_warns_about_unusable_history_and_preserves_the_conflict() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("conversations");
    fs::write(&path, "preserve").unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_acpclaw"))
        .current_dir(temp.path())
        .args(["init-agent", "me", "--dir", "."])
        .output()
        .unwrap();
    assert!(result.status.success());
    let err = String::from_utf8(result.stderr).unwrap();
    assert!(
        err.contains("warning") && err.contains("conversations"),
        "{err}"
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), "preserve");
    assert!(temp.path().join("memory/index.md").is_file());
}
