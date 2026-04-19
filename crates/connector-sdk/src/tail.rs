use crate::{
    capability::{StartPointKind, TailMode},
    error::{ConnectorError, ConnectorErrorKind, Result},
    message::Message,
    resource::ResourceId,
};
use async_trait::async_trait;
use regex::RegexBuilder;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StartPoint {
    Latest,
    Earliest,
    Offset { value: String },
    Sequence { value: u64 },
    StreamId { value: String },
    Timestamp { timestamp_ms: i64 },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TailFilter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_equals: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_contains: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub header_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub header_contains: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_contains: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_regex: Option<String>,
}

/// Compiled, size-bounded Rust filter evaluated before messages reach the frontend.
pub struct CompiledTailFilter {
    raw: TailFilter,
    regex: Option<regex::Regex>,
}

impl CompiledTailFilter {
    pub fn compile(raw: TailFilter) -> Result<Self> {
        let regex = match &raw.payload_regex {
            Some(pat) if !pat.is_empty() => {
                if pat.len() > 512 {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "Filter regex exceeds maximum length of 512 characters",
                    ));
                }
                let compiled = RegexBuilder::new(pat)
                    .size_limit(1 << 20) // 1 MiB compiled NFA limit
                    .build()
                    .map_err(|e| {
                        ConnectorError::new(
                            ConnectorErrorKind::InvalidRequest,
                            format!("Invalid filter regex: {e}"),
                        )
                    })?;
                Some(compiled)
            }
            _ => None,
        };
        Ok(Self { raw, regex })
    }

    pub fn matches(&self, msg: &Message) -> bool {
        if let Some(ref eq) = self.raw.key_equals {
            let key_str = msg.key.as_deref().map(|k| String::from_utf8_lossy(k));
            if key_str.as_deref() != Some(eq.as_str()) {
                return false;
            }
        }
        if let Some(ref sub) = self.raw.key_contains {
            if !sub.is_empty() {
                let Some(key_bytes) = msg.key.as_deref() else {
                    return false;
                };
                if !String::from_utf8_lossy(key_bytes).contains(sub.as_str()) {
                    return false;
                }
            }
        }
        if let Some(ref hkey) = self.raw.header_key {
            if !hkey.is_empty() {
                let matched = msg.headers.iter().any(|h| {
                    if h.key != *hkey {
                        return false;
                    }
                    match &self.raw.header_contains {
                        Some(hc) if !hc.is_empty() => {
                            String::from_utf8_lossy(&h.value).contains(hc.as_str())
                        }
                        _ => true,
                    }
                });
                if !matched {
                    return false;
                }
            }
        }
        if let Some(ref psub) = self.raw.payload_contains {
            if !psub.is_empty() && !String::from_utf8_lossy(&msg.payload).contains(psub.as_str()) {
                return false;
            }
        }
        if let Some(ref re) = self.regex {
            if !re.is_match(&String::from_utf8_lossy(&msg.payload)) {
                return false;
            }
        }
        true
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TailOptions {
    pub start: StartPoint,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<i32>,
    #[serde(default)]
    pub filter: TailFilter,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TailEvent {
    Messages {
        messages: Vec<Message>,
        dropped: u64,
    },
    Warning {
        message: String,
    },
    Ended {
        reason: String,
    },
}

pub struct TailHandle {
    pub rx: mpsc::Receiver<TailEvent>,
    pub cancel: CancellationToken,
}

#[async_trait]
pub trait Tailer: Send + Sync {
    fn tail_mode(&self) -> TailMode;

    fn supported_start_points(&self) -> Vec<StartPointKind>;

    async fn start(&self, source: &ResourceId, options: TailOptions) -> Result<TailHandle>;
}
