use std::process::Command;

fn kiqme() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_kiqme"));
    cmd.env_clear();
    cmd
}

#[test]
fn inspect_merged_settings_without_opening_storage() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("config.toml"),
        "data = 'live.redb'\nrequirepass = 'private-value'\nmax_args = 12\nmax_frame = 1024\n",
    )
    .unwrap();
    for mode in ["--check-config", "--print-config"] {
        let result = kiqme()
            .current_dir(dir.path())
            .env("KIQME_MAX_ARGS", "24")
            .env("KIQME_MAX_FRAME", "2048")
            .args(["--config", "config.toml", mode, "--max-args", "48"])
            .output()
            .unwrap();
        assert!(result.status.success());
        assert!(result.stderr.is_empty());
        assert!(!dir.path().join("live.redb").exists());
        let stdout = String::from_utf8(result.stdout).unwrap();
        assert!(!stdout.contains("private-value"));
        if mode == "--print-config" {
            let settings: toml::Table = toml::from_str(&stdout).unwrap();
            assert_eq!(settings["max_args"].as_integer(), Some(48));
            assert_eq!(settings["max_frame"].as_integer(), Some(2048));
            assert_eq!(settings["data"].as_str(), Some("live.redb"));
            assert_eq!(settings["requirepass"].as_str(), Some("[REDACTED]"));
            assert_eq!(settings["shutdown_timeout"].as_integer(), Some(30));
        } else {
            assert_eq!(stdout.trim(), "Configuration OK");
        }
    }
}

#[test]
fn inspection_rejects_invalid_settings_before_output() {
    for mode in ["--check-config", "--print-config"] {
        for (flag, value) in [
            ("--log-filter", "kiqme=invalid"),
            ("--bind", "bad"),
            ("--max-args", "0"),
        ] {
            let result = kiqme().args([mode, flag, value]).output().unwrap();
            assert!(!result.status.success());
            assert!(result.stdout.is_empty());
            assert!(!result.stderr.is_empty());
        }
    }
}

#[test]
#[ignore = "requires loopback TCP sockets"]
fn metrics_bind_failure_precedes_journal_creation_and_admission() {
    let dir = tempfile::tempdir().unwrap();
    let busy = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let result = kiqme()
        .current_dir(dir.path())
        .args([
            "--data",
            "data",
            "--bind",
            "127.0.0.1:0",
            "--enqueue-recovery",
            "true",
            "--metrics-bind",
            &busy.local_addr().unwrap().to_string(),
        ])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(!dir.path().join("data.ingress").exists());
    assert!(!String::from_utf8_lossy(&result.stderr).contains("accepting enqueues"));
}
