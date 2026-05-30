use serde::{Deserialize, Serialize};

/// Describes whether browsing a broker mutates delivery state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BrowseMode {
    ReadOnly,
    ReceiveAffectsDelivery,
}

/// Describes how live tailing interacts with broker resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TailMode {
    ReadOnly,
    TemporaryResource,
    ReceiveAffectsDelivery,
    PollingSnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartPointKind {
    Latest,
    Earliest,
    Offset,
    Sequence,
    StreamId,
    Timestamp,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FilterCapability {
    pub key: bool,
    pub headers: bool,
    pub payload_text: bool,
    pub payload_regex: bool,
    pub json_field: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TailCapability {
    pub mode: TailMode,
    pub start_points: Vec<StartPointKind>,
    pub partitions: bool,
    pub filters: FilterCapability,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrowseCapability {
    pub mode: BrowseMode,
    pub max_page_size: usize,
    pub seek_offset: bool,
    pub seek_timestamp: bool,
}

/// Capability flags & descriptors advertised by a connector.
/// The UI hides unsupported features rather than rendering dead controls.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CapabilitySet {
    pub resource_discovery: bool,
    pub resource_create: bool,
    pub resource_update: bool,
    pub resource_delete: bool,
    pub resource_purge: bool,
    pub publish: bool,
    pub browse: Option<BrowseCapability>,
    pub tail: Option<TailCapability>,
    pub delivery_control: bool,
    pub consumer_groups: bool,
    pub failure_store: bool,
    pub topology: bool,
    pub jobs: bool,
    #[serde(default)]
    pub schemas: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FieldKind {
    Text,
    Number,
    Boolean,
    Select,
    StringList,
    Secret,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigField {
    pub key: String,
    pub label: String,
    pub kind: FieldKind,
    pub required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_value: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub placeholder: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub help: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConfigSchema {
    pub fields: Vec<ConfigField>,
}
