use std::path::{Path, PathBuf};

use config::{Config, ConfigError, Environment, File, FileFormat};
use serde::Deserialize;

const DEFAULT_CONFIG_TOML: &str = r#"
[server]
host = "127.0.0.1"
port = 8000

[snowflake]
default_database = "EMULATOR_DB"
default_schema = "PUBLIC"
default_warehouse = "EMULATOR_WH"
default_role = "ACCOUNTADMIN"
default_timezone = "America/Los_Angeles"
timestamp_type_mapping = "TIMESTAMP_NTZ"

[storage]
path = ""

[statements]
max_cached_statements = 500

[sessions]
max_sessions = 1000
# Idle sessions are reaped after this many seconds. 0 disables expiry.
idle_timeout_secs = 14400
# Absolute session lifetime; renewal cannot extend it. 0 disables the cap.
max_lifetime_secs = 86400

[maintenance]
# Background compaction and vacuum. A table written by one statement per row ends
# up with one parquet file per statement, and every scan opens all of them, so the
# pass below bin-packs them back to `target_file_size_mb` files. 0 disables it.
interval_secs = 30
target_file_size_mb = 64
# A table with fewer files than this is left alone: rewriting a handful of files
# costs more than reading them.
min_files = 8
# Tables examined per tick, so one pass cannot stall the server.
tables_per_tick = 64

[auth]
# Leave both empty to accept any credentials (local development default).
username = ""
password = ""
# Optional bearer token required by the SQL API (/api/v2/statements).
# Leave empty to leave the SQL API unauthenticated.
api_token = ""
"#;

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
}

impl ServerConfig {
    pub fn listener_address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 8000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct SnowflakeConfig {
    pub default_database: String,
    pub default_schema: String,
    pub default_warehouse: String,
    pub default_role: String,
    pub default_timezone: String,
    pub timestamp_type_mapping: String,
}

impl Default for SnowflakeConfig {
    fn default() -> Self {
        Self {
            default_database: "EMULATOR_DB".to_string(),
            default_schema: "PUBLIC".to_string(),
            default_warehouse: "EMULATOR_WH".to_string(),
            default_role: "ACCOUNTADMIN".to_string(),
            default_timezone: "America/Los_Angeles".to_string(),
            timestamp_type_mapping: "TIMESTAMP_NTZ".to_string(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct StorageConfig {
    pub path: String,
}

impl StorageConfig {
    pub fn resolved_path(&self) -> Result<PathBuf, ConfigError> {
        if self.path.trim().is_empty() {
            return Ok(default_storage_path());
        }
        let path = expand_home(&self.path);
        Ok(PathBuf::from(path))
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct StatementsConfig {
    pub max_cached_statements: usize,
}

impl Default for StatementsConfig {
    fn default() -> Self {
        Self {
            max_cached_statements: 500,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct SessionsConfig {
    pub max_sessions: usize,
    #[serde(default = "default_idle_timeout_secs")]
    pub idle_timeout_secs: u64,
    #[serde(default = "default_max_lifetime_secs")]
    pub max_lifetime_secs: u64,
}

fn default_idle_timeout_secs() -> u64 {
    14_400
}

fn default_max_lifetime_secs() -> u64 {
    86_400
}

impl Default for SessionsConfig {
    fn default() -> Self {
        Self {
            max_sessions: 1000,
            idle_timeout_secs: 14_400,
            max_lifetime_secs: 86_400,
        }
    }
}

/// Optional credentials for the emulator.
///
/// With both `username` and `password` empty, any login is accepted. Once
/// either is set, the `login-request` handler requires both to match. A
/// non-empty `api_token` additionally requires `Authorization: Bearer ...` on
/// the SQL API endpoints.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct AuthConfig {
    pub username: Option<String>,
    pub password: Option<String>,
    pub api_token: Option<String>,
}

/// Constant-time comparison for secrets. Length differences are still
/// observable, but no byte position leaks through an early return.
pub fn constant_time_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (a, b) in left.iter().zip(right) {
        diff |= a ^ b;
    }
    diff == 0
}

impl AuthConfig {
    /// `true` when a login credential check is configured.
    pub fn requires_credentials(&self) -> bool {
        self.username
            .as_deref()
            .is_some_and(|value| !value.is_empty())
            || self
                .password
                .as_deref()
                .is_some_and(|value| !value.is_empty())
    }

    /// Check a login name / password pair against the configured credentials.
    /// Returns `true` when authentication is disabled.
    pub fn accepts(&self, login_name: &str, password: Option<&str>) -> bool {
        if !self.requires_credentials() {
            return true;
        }
        let expected_user = self.username.as_deref().unwrap_or_default();
        let expected_password = self.password.as_deref().unwrap_or_default();
        login_name == expected_user
            && constant_time_eq(password.unwrap_or_default(), expected_password)
    }

    pub fn api_token(&self) -> Option<&str> {
        self.api_token.as_deref().filter(|value| !value.is_empty())
    }
}

/// Background maintenance: compaction and vacuum, and how much of a tick each pass
/// may spend.
#[derive(Debug, Clone, Deserialize)]
pub struct MaintenanceConfig {
    #[serde(default = "default_maintenance_interval_secs")]
    pub interval_secs: u64,
    #[serde(default = "default_target_file_size_mb")]
    pub target_file_size_mb: u64,
    #[serde(default = "default_min_files")]
    pub min_files: u64,
    #[serde(default = "default_tables_per_tick")]
    pub tables_per_tick: usize,
}

fn default_maintenance_interval_secs() -> u64 {
    30
}

fn default_target_file_size_mb() -> u64 {
    64
}

fn default_min_files() -> u64 {
    8
}

fn default_tables_per_tick() -> usize {
    64
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            interval_secs: default_maintenance_interval_secs(),
            target_file_size_mb: default_target_file_size_mb(),
            min_files: default_min_files(),
            tables_per_tick: default_tables_per_tick(),
        }
    }
}

impl MaintenanceConfig {
    /// `None` when the pass is disabled.
    pub fn interval(&self) -> Option<std::time::Duration> {
        (self.interval_secs > 0).then(|| std::time::Duration::from_secs(self.interval_secs.max(1)))
    }

    pub fn target_file_size(&self) -> u64 {
        self.target_file_size_mb.max(1) * 1024 * 1024
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct AppConfig {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub snowflake: SnowflakeConfig,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub statements: StatementsConfig,
    #[serde(default)]
    pub sessions: SessionsConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
}

impl AppConfig {
    pub fn new() -> Result<Self, ConfigError> {
        let path = default_config_path()?;
        ensure_config_file(&path)?;
        Self::load(&path)
    }

    fn load(path: &Path) -> Result<Self, ConfigError> {
        Config::builder()
            .add_source(File::from_str(DEFAULT_CONFIG_TOML, FileFormat::Toml))
            .add_source(File::from(path))
            .add_source(
                Environment::with_prefix("SNOWFLAKE_EMULATOR")
                    .prefix_separator("__")
                    .separator("__"),
            )
            .build()?
            .try_deserialize()
    }
}

pub fn default_config_path() -> Result<PathBuf, ConfigError> {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")))
        .ok_or_else(|| ConfigError::Message("cannot determine config directory".to_string()))?;
    Ok(base.join("snowflake-emulator").join("config.toml"))
}

fn default_storage_path() -> PathBuf {
    std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/share")))
        .map(|base| base.join("snowflake-emulator"))
        .unwrap_or_else(|| std::env::temp_dir().join("snowflake-emulator"))
}

fn expand_home(value: &str) -> String {
    if let Some(rest) = value.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home)
            .join(rest)
            .to_string_lossy()
            .into_owned();
    }
    value.to_string()
}

fn ensure_config_file(path: &Path) -> Result<(), ConfigError> {
    if path.exists() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| ConfigError::Message(error.to_string()))?;
    }
    std::fs::write(path, DEFAULT_CONFIG_TOML)
        .map_err(|error| ConfigError::Message(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::AuthConfig;

    #[test]
    fn empty_auth_accepts_anything() {
        let auth = AuthConfig::default();
        assert!(!auth.requires_credentials());
        assert!(auth.accepts("anyone", None));
        assert!(auth.accepts("anyone", Some("secret")));
    }

    #[test]
    fn configured_auth_checks_both_fields() {
        let auth = AuthConfig {
            username: Some("alice".to_string()),
            password: Some("s3cret".to_string()),
            api_token: None,
        };
        assert!(auth.accepts("alice", Some("s3cret")));
        assert!(!auth.accepts("alice", Some("wrong")));
        assert!(!auth.accepts("bob", Some("s3cret")));
        assert!(!auth.accepts("alice", None));
    }

    #[test]
    fn constant_time_comparison_is_exact() {
        assert!(super::constant_time_eq("s3cret", "s3cret"));
        assert!(!super::constant_time_eq("s3cret", "s3cres"));
        assert!(!super::constant_time_eq("s3cret", "s3cret "));
        assert!(!super::constant_time_eq("", "x"));
    }

    #[test]
    fn only_one_configured_field_enables_auth() {
        let auth = AuthConfig {
            username: Some("alice".to_string()),
            password: None,
            api_token: None,
        };
        assert!(auth.requires_credentials());
        assert!(auth.accepts("alice", Some("")));
        assert!(!auth.accepts("alice", Some("anything")));
    }
}
