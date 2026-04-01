use std::fmt::{Display, Formatter};

#[derive(Debug, thiserror::Error)]
pub enum AppError {
    #[error("configuration error: {0}")]
    Config(#[from] config::ConfigError),
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("database migration error: {0}")]
    DatabaseMigration(#[from] sqlx::migrate::MigrateError),
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid regex in config: {0}")]
    Regex(#[from] regex::Error),
    #[error("parse error: {0}")]
    Parse(String),
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("external tool `{tool}` failed: {message}")]
    ExternalTool {
        tool: String,
        message: String,
        retryable: bool,
    },
    #[error("delivery to `{destination}` failed: {message}")]
    Delivery {
        destination: String,
        status: Option<u16>,
        message: String,
        retryable: bool,
    },
    #[error("validation error: {0}")]
    Validation(String),
}

impl AppError {
    pub fn retryable(&self) -> bool {
        match self {
            Self::Http(_) | Self::Io(_) | Self::Database(_) | Self::DatabaseMigration(_) => true,
            Self::ExternalTool { retryable, .. } | Self::Delivery { retryable, .. } => *retryable,
            Self::Config(_)
            | Self::Json(_)
            | Self::Regex(_)
            | Self::Parse(_)
            | Self::InvalidConfig(_)
            | Self::NotFound(_)
            | Self::Validation(_) => false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SimpleError(pub String);

impl Display for SimpleError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SimpleError {}
