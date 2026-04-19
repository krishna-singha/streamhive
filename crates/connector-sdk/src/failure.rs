use crate::{
    error::Result,
    message::{Message, MessageRef},
    pagination::{Page, PageRequest},
    resource::{Metadata, ResourceId},
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailureStoreInfo {
    pub id: ResourceId,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_resource: Option<ResourceId>,
    pub native: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailedItem {
    pub reference: MessageRef,
    pub message: Message,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub original_resource: Option<ResourceId>,
    #[serde(default)]
    pub metadata: Metadata,
}

pub type FailedPage = Page<FailedItem>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_override: Option<ResourceId>,
    pub delete_source: bool,
    pub rate_per_sec: u32,
}

impl Default for RetryOptions {
    fn default() -> Self {
        Self {
            target_override: None,
            delete_source: true,
            rate_per_sec: 10,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ItemOutcome {
    Ok,
    Failed { error: String },
    Unknown { reason: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ItemResult {
    pub reference: MessageRef,
    pub outcome: ItemOutcome,
}

#[async_trait]
pub trait FailureStore: Send + Sync {
    async fn list_failure_stores(&self) -> Result<Vec<FailureStoreInfo>>;

    async fn list_failed(&self, store: &ResourceId, page: PageRequest) -> Result<FailedPage>;

    async fn retry(
        &self,
        store: &ResourceId,
        items: &[MessageRef],
        options: RetryOptions,
    ) -> Result<Vec<ItemResult>>;
}
