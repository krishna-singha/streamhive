use connector_sdk::FailureMapping;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const CONNECTION_FILE_VERSION: u32 = 1;
pub const MAX_CONNECTION_FILE_BYTES: usize = 1024 * 1024; // 1 MiB

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Environment {
    #[default]
    Local,
    Development,
    Test,
    Staging,
    Production,
    Custom,
}

/// Non-secret connection definition persisted as plain, Git-friendly JSON.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionFile {
    pub version: u32,
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    #[serde(rename = "type")]
    pub connector_type: String,
    #[serde(default)]
    pub environment: Environment,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub allow_side_effect_reads: bool,
    #[serde(default)]
    pub config: BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failure_mappings: Vec<FailureMapping>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secret_fields: Vec<String>,
}

impl ConnectionFile {
    pub fn new(
        name: impl Into<String>,
        connector_type: impl Into<String>,
    ) -> Self {
        Self {
            version: CONNECTION_FILE_VERSION,
            id: uuid::Uuid::new_v4().to_string(),
            name: name.into(),
            folder: None,
            connector_type: connector_type.into(),
            environment: Environment::Local,
            read_only: false,
            allow_side_effect_reads: false,
            config: BTreeMap::new(),
            failure_mappings: Vec::new(),
            secret_fields: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionSummary {
    pub id: String,
    pub name: String,
    pub folder: Option<String>,
    #[serde(rename = "type")]
    pub connector_type: String,
    pub environment: Environment,
    pub read_only: bool,
    pub allow_side_effect_reads: bool,
    pub file_hash: String,
}
