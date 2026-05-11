use crate::{
    capability::BrowseMode,
    error::Result,
    pagination::{MessagePage, PageRequest},
    resource::ResourceId,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BrowseStart {
    Earliest,
    Latest,
    Offset { partition: Option<i32>, offset: i64 },
    Timestamp { timestamp_ms: i64 },
    StreamId { id: String },
    Sequence { sequence: u64 },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BrowseQuery {
    pub page: PageRequest,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start: Option<BrowseStart>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition: Option<i32>,
}

#[async_trait]
pub trait Browser: Send + Sync {
    fn browse_mode(&self) -> BrowseMode;

    async fn browse(&self, source: &ResourceId, query: BrowseQuery) -> Result<MessagePage>;

    async fn delete_message(&self, _source: &ResourceId, _message_id: &str) -> Result<()> {
        Err(crate::ConnectorError::unsupported("delete_message"))
    }
}
