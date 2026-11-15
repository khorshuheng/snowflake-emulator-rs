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
}

impl Default for SessionsConfig {
    fn default() -> Self {
        Self { max_sessions: 1000 }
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
