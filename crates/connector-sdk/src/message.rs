use crate::resource::Metadata;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Header {
    pub key: String,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MessagePosition {
    Kafka { partition: i32, offset: i64 },
    RedisStream { id: String },
    JetStream { sequence: u64 },
    BullMqEvent { id: String },
    Opaque { value: String },
}

/// Core message/job record. Payloads are always raw bytes; the backend never assumes JSON.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<Vec<u8>>,
    #[serde(default)]
    pub headers: Vec<Header>,
    pub payload: Vec<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub position: Option<MessagePosition>,
    #[serde(default)]
    pub metadata: Metadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<Vec<u8>>,
    #[serde(default)]
    pub headers: Vec<Header>,
    pub payload: Vec<u8>,
    #[serde(default)]
    pub attributes: Metadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PublishResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub position: Option<MessagePosition>,
    #[serde(default)]
    pub metadata: Metadata,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRef {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub position: Option<MessagePosition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipt: Option<String>,
}
