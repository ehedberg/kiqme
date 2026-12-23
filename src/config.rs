use kiqme::{resp::Limits, store::Store};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, ffi::OsString, fs, io, path::Path};
use tracing_subscriber::EnvFilter;

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

// Each field defines its TOML key, Rust type, default and command-line value hint.
// Derive the flag and environment name from the key.
macro_rules! settings {
    (@parse $value:ident, Option<$inner:ty>) => { $value.parse::<$inner>().ok().map(Some) };
    (@parse $value:ident, $ty:ident) => { $value.parse::<$ty>().ok() };
    ($($(#[$attr:meta])* $key:ident: $ty:ident $(<$inner:ty>)? = $default:expr, $hint:literal;)*) => {
        #[derive(Deserialize, Serialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct Config {
            $($(#[$attr])* pub $key: $ty $(<$inner>)?,)*
        }

        impl Default for Config {
            fn default() -> Self {
                Self { $($(#[$attr])* $key: $default,)* }
            }
        }

        impl Config {
            fn set(&mut self, key: &str, value: String) -> io::Result<()> {
                match key {
                    $($(#[$attr])* stringify!($key) => {
                        self.$key = settings!(@parse value, $ty $(<$inner>)?)
                            .ok_or_else(|| invalid(format!("invalid value for {key}")))?;
                    })*
                    _ => unreachable!("validated option"),
                }
                Ok(())
            }
        }

        const OPTIONS: &[(&str, &str)] = &[
            $($(#[$attr])* (stringify!($key), $hint),)*
        ];
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RecoveryMode {
    Off,
    Enqueue,
    Full,
}
impl std::str::FromStr for RecoveryMode {
    type Err = ();
    fn from_str(value: &str) -> Result<Self, ()> {
        match value {
            "off" => Ok(Self::Off),
            "enqueue" => Ok(Self::Enqueue),
            "full" => Ok(Self::Full),
            _ => Err(()),
        }
    }
}
settings! {
    bind: String = "127.0.0.1:6380".into(), "HOST:PORT";
    requirepass: Option<String> = None, "PASSWORD";
    username: String = "default".into(), "USER";
    max_frame: usize = Limits::default().frame_bytes, "BYTES";
    max_args: usize = Limits::default().arguments, "COUNT";
    data: Option<String> = None, "PATH";
    recovery_mode: RecoveryMode = RecoveryMode::Off, "off|enqueue|full";
    #[cfg(unix)]
    snapshot_dir: Option<std::path::PathBuf> = None, "DIR";
    cache_bytes: usize = Store::DEFAULT_CACHE_BYTES, "BYTES";
    max_connections: usize = 128, "COUNT";
    metrics_bind: Option<String> = None, "HOST:PORT";
    log_format: String = "text".into(), "text|json";
    log_filter: String = "info".into(), "FILTER";
    slow_operation_ms: u64 = 100, "MS";
    shutdown_timeout: u32 = 30, "SECONDS";
}

fn env_name(key: &str) -> String {
    format!("KIQME_{}", key.to_ascii_uppercase())
}

impl Config {
    pub fn load(
        mut args: impl Iterator<Item = String>,
        lookup: impl Fn(&str) -> Option<OsString>,
    ) -> io::Result<Option<(Self, EnvFilter)>> {
        let mut check = false;
        let mut print = false;
        let mut flags = HashMap::new();
        let mut path = None;
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--check-config" => {
                    check = true;
                    continue;
                }
                "--print-config" => {
                    print = true;
                    continue;
                }
                "-V" | "--version" => {
                    println!("kiqme {}", env!("CARGO_PKG_VERSION"));
                    return Ok(None);
                }
                "-h" | "--help" => {
                    println!("Usage: kiqme [OPTIONS]\n  --config PATH (KIQME_CONFIG)");
                    println!("  --check-config  Validate settings and exit");
                    println!(
                        "  --print-config  Print validated TOML with password redacted and exit"
                    );
                    for &(key, hint) in OPTIONS {
                        println!("  --{} {hint} ({})", key.replace('_', "-"), env_name(key));
                    }
                    return Ok(None);
                }
                _ => {}
            }
            let error = || invalid("invalid arguments, try --help");
            let value = args.next().ok_or_else(error)?;
            if arg == "--config" {
                path = Some(OsString::from(value));
            } else {
                let key = arg.strip_prefix("--").ok_or_else(error)?.replace('-', "_");
                if !OPTIONS.iter().any(|&(name, _)| name == key) {
                    return Err(error());
                }
                flags.insert(key, value);
            }
        }

        let mut config = match path.or_else(|| lookup("KIQME_CONFIG")) {
            Some(path) => read_file(Path::new(&path))?,
            None => Self::default(),
        };
        for &(key, _) in OPTIONS {
            let value = flags
                .remove(key)
                .map(OsString::from)
                .or_else(|| lookup(&env_name(key)));
            if let Some(value) = value {
                let value = value.into_string().map_err(|_| {
                    if key == "requirepass" {
                        invalid("authentication password must be valid UTF-8")
                    } else {
                        invalid(format!("{} must be valid UTF-8", env_name(key)))
                    }
                })?;
                config.set(key, value)?;
            }
        }
        config.validate()?;
        let filter =
            EnvFilter::try_new(&config.log_filter).map_err(|_| invalid("invalid log_filter"))?;
        if print {
            if let Some(password) = &mut config.requirepass
                && !password.is_empty()
            {
                *password = "[REDACTED]".into();
            }
            let output = toml::to_string_pretty(&config)
                .map_err(|_| invalid("cannot represent configuration as TOML"))?;
            print!("{output}");
            return Ok(None);
        }
        if check {
            println!("Configuration OK");
            return Ok(None);
        }
        Ok(Some((config, filter)))
    }

    fn validate(&self) -> io::Result<()> {
        if self.recovery_mode != RecoveryMode::Off && self.data.is_none() {
            return Err(invalid("--recovery-mode requires --data"));
        }
        if self.max_frame == 0
            || self.max_args == 0
            || self.cache_bytes == 0
            || self.max_connections == 0
            || self.shutdown_timeout == 0
        {
            return Err(invalid(
                "invalid arguments, limits and shutdown timeout must be positive",
            ));
        }
        if !matches!(self.log_format.as_str(), "text" | "json") {
            return Err(invalid("invalid log_format, expected text or json"));
        }
        if self.username.is_empty()
            || (self.username != "default"
                && self.requirepass.as_ref().is_none_or(String::is_empty))
        {
            return Err(invalid(
                "invalid arguments, provide a username and a password for non-default users",
            ));
        }
        #[cfg(unix)]
        if let Some(dir) = &self.snapshot_dir {
            if dir.as_os_str().is_empty() {
                return Err(invalid("invalid arguments, empty snapshot directory"));
            }
            if self.data.is_none() {
                return Err(invalid("--snapshot-dir requires --data"));
            }
        }
        if self.max_connections > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(invalid("max_connections exceeds the server limit"));
        }
        if self.data.as_deref() == Some("") {
            return Err(invalid("empty data path"));
        }
        validate_address("bind", &self.bind)?;
        if let Some(addr) = &self.metrics_bind {
            validate_address("metrics_bind", addr)?;
        }
        Ok(())
    }
}

// Check host and port syntax without DNS or opening a socket.
fn validate_address(key: &str, addr: &str) -> io::Result<()> {
    if addr.parse::<std::net::SocketAddr>().is_ok()
        || addr.rsplit_once(':').is_some_and(|(host, port)| {
            !host.is_empty()
                && !host.contains([':', '[', ']'])
                && !host.contains(char::is_whitespace)
                && port.parse::<u16>().is_ok()
        })
    {
        return Ok(());
    }
    Err(invalid(format!("invalid {key}, expected HOST:PORT")))
}

fn read_file(path: &Path) -> io::Result<Config> {
    let content = fs::read_to_string(path)
        .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))?;
    // TOML diagnostics can include the password or an entire source line.
    toml::from_str(&content).map_err(|e: toml::de::Error| {
        let line = e
            .span()
            .map(|span| {
                content.as_bytes()[..span.start]
                    .iter()
                    .filter(|&&b| b == b'\n')
                    .count()
                    + 1
            })
            .unwrap_or(1);
        invalid(format!(
            "{}:{line}: invalid TOML configuration",
            path.display()
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(args: &[&str], vars: &[(&str, &str)]) -> io::Result<Config> {
        Config::load(args.iter().map(|s| s.to_string()), |key| {
            vars.iter().find(|(k, _)| *k == key).map(|(_, v)| v.into())
        })
        .map(|result| result.unwrap().0)
    }

    #[test]
    fn recovery_requires_persistence() {
        assert_eq!(load(&[], &[]).unwrap().recovery_mode, RecoveryMode::Off);
        assert!(load(&["--enqueue-recovery", "true", "--data", "db"], &[]).is_err());
        for mode in ["enqueue", "full"] {
            assert!(load(&["--recovery-mode", mode], &[]).is_err());
        }
        let env = [("KIQME_RECOVERY_MODE", "full")];
        assert_eq!(
            load(&["--data", "db"], &env).unwrap().recovery_mode,
            RecoveryMode::Full
        );
        assert_eq!(
            load(&["--data", "db", "--recovery-mode", "off"], &env)
                .unwrap()
                .recovery_mode,
            RecoveryMode::Off
        );
        assert!(load(&["--data", "db", "--recovery-mode", "true"], &[]).is_err());
    }

    #[test]
    fn precedence_is_per_setting() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.toml");
        fs::write(
            &path,
            "bind = 'localhost:1234'\nmax_args = 10\nusername = 'alice'\n",
        )
        .unwrap();
        let path = path.to_str().unwrap();
        let c = load(
            &["--config", path, "--max-args", "30"],
            &[
                ("KIQME_CONFIG", "missing"),
                ("KIQME_MAX_ARGS", "20"),
                ("KIQME_REQUIREPASS", "secret"),
            ],
        )
        .unwrap();
        assert_eq!(c.max_args, 30);
        assert_eq!(c.bind, "localhost:1234");
        assert_eq!(c.username, "alice");
        assert_eq!(c.requirepass.as_deref(), Some("secret"));
        assert_eq!(c.shutdown_timeout, 30);
        let c = load(
            &[],
            &[
                ("KIQME_CONFIG", path),
                ("KIQME_MAX_ARGS", "20"),
                ("KIQME_REQUIREPASS", "secret"),
            ],
        )
        .unwrap();
        assert_eq!(c.max_args, 20);
        assert_eq!(c.username, "alice");
    }

    #[test]
    fn every_setting_works_from_each_source() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_str().unwrap();
        let mut entries = vec![
            ("bind", "localhost:7777"),
            ("requirepass", "secret"),
            ("username", "alice"),
            ("max_frame", "8192"),
            ("max_args", "42"),
            ("data", "db"),
            ("recovery_mode", "enqueue"),
            ("cache_bytes", "2048"),
            ("max_connections", "7"),
            ("metrics_bind", "localhost:9999"),
            ("log_format", "json"),
            ("log_filter", "debug"),
            ("slow_operation_ms", "0"),
            ("shutdown_timeout", "12"),
        ];
        #[cfg(unix)]
        entries.push(("snapshot_dir", "backups"));
        assert_eq!(entries.len(), OPTIONS.len());
        let mut args = vec![];
        let mut vars = vec![];
        let mut body = String::new();
        for (key, value) in entries {
            args.extend([format!("--{}", key.replace('_', "-")), value.to_string()]);
            vars.push((format!("KIQME_{}", key.to_ascii_uppercase()), value));
            let literal = if value.parse::<u64>().is_ok() || value.parse::<bool>().is_ok() {
                value.to_string()
            } else {
                format!("'{value}'")
            };
            body.push_str(&format!("{key} = {literal}\n"));
        }
        fs::write(path, body).unwrap();
        for c in [
            load(&["--config", path], &[]).unwrap(),
            load(&args.iter().map(String::as_str).collect::<Vec<_>>(), &[]).unwrap(),
            load(
                &[],
                &vars
                    .iter()
                    .map(|(k, v)| (k.as_str(), *v))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ] {
            assert_eq!(c.bind, "localhost:7777");
            assert_eq!(c.requirepass.as_deref(), Some("secret"));
            assert_eq!(c.username, "alice");
            assert_eq!(c.max_frame, 8192);
            assert_eq!(c.max_args, 42);
            assert_eq!(c.data.as_deref(), Some("db"));
            assert_eq!(c.recovery_mode, RecoveryMode::Enqueue);
            assert_eq!(c.cache_bytes, 2048);
            assert_eq!(c.max_connections, 7);
            assert_eq!(c.metrics_bind.as_deref(), Some("localhost:9999"));
            assert_eq!(c.log_format, "json");
            assert_eq!(c.log_filter, "debug");
            assert_eq!(c.slow_operation_ms, 0);
            assert_eq!(c.shutdown_timeout, 12);
            #[cfg(unix)]
            assert_eq!(c.snapshot_dir.as_deref(), Some(Path::new("backups")));
        }
    }

    #[test]
    fn rejects_invalid_inputs_without_echoing_secrets() {
        let file = tempfile::NamedTempFile::new().unwrap();
        for body in [
            "requirepass = 'secret",
            "unknown = 'secret'",
            "max_args = 'secret'",
            "shutdown_timeout = 0",
        ] {
            fs::write(file.path(), body).unwrap();
            let err = load(&["--config", file.path().to_str().unwrap()], &[])
                .err()
                .unwrap();
            assert!(!err.to_string().contains("secret"));
        }
        assert!(load(&[], &[("KIQME_MAX_FRAME", "0")]).is_err());
        assert!(load(&["--log-format", "xml"], &[]).is_err());
        assert!(load(&["--config", "missing.toml"], &[]).is_err());
    }
}
