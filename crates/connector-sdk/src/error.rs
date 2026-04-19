use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Coarse error categories exposed across all connectors and to the UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectorErrorKind {
    Connection,
    Authentication,
    Authorization,
    NotFound,
    Conflict,
    InvalidRequest,
    Unsupported,
    Timeout,
    RateLimited,
    Cancelled,
    ReadOnly,
    Broker,
    Other,
}

/// Safe, structured error returned by all connector and runtime operations.
/// Never include credentials, tokens, or raw sensitive connection strings.
#[derive(Debug, Error, Clone, Serialize, Deserialize)]
#[error("{message}")]
pub struct ConnectorError {
    pub kind: ConnectorErrorKind,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub retryable: bool,
}

impl ConnectorError {
    pub fn new(kind: ConnectorErrorKind, message: impl Into<String>) -> Self {
        let retryable = matches!(
            kind,
            ConnectorErrorKind::Connection
                | ConnectorErrorKind::Timeout
                | ConnectorErrorKind::RateLimited
        );
        Self {
            kind,
            message: message.into(),
            code: None,
            retryable,
        }
    }

    pub fn with_code(mut self, code: impl Into<String>) -> Self {
        self.code = Some(code.into());
        self
    }

    pub fn with_retryable(mut self, retryable: bool) -> Self {
        self.retryable = retryable;
        self
    }

    pub fn unsupported(op: &str) -> Self {
        Self::new(
            ConnectorErrorKind::Unsupported,
            format!("Operation '{op}' is not supported by this connector"),
        )
    }

    pub fn read_only(op: &str) -> Self {
        Self::new(
            ConnectorErrorKind::ReadOnly,
            format!("Operation '{op}' is blocked because this connection is in read-only mode"),
        )
    }

    pub fn cancelled() -> Self {
        Self::new(ConnectorErrorKind::Cancelled, "Operation cancelled")
    }
}

pub type Result<T> = std::result::Result<T, ConnectorError>;
