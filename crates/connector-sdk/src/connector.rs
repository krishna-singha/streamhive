use crate::{
    browse::Browser,
    capability::{CapabilitySet, ConfigSchema},
    error::Result,
    failure::FailureStore,
    pagination::{PageRequest, ResourcePage},
    publish::Publisher,
    resource::{CreateResource, Metadata, Resource, ResourceDetails, ResourceId, UpdateResource},
    tail::Tailer,
    topology::TopologyProvider,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConnectorConfig {
    pub settings: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub failure_mappings: Vec<FailureMapping>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailureMapping {
    pub source: String,
    pub target: String,
}

/// In-memory secrets passed from the OS keyring into `ConnectorFactory::connect`.
/// `Debug` is manually implemented to never print secret values.
#[derive(Clone, Default)]
pub struct Secrets {
    inner: BTreeMap<String, String>,
}

impl std::fmt::Debug for Secrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Secrets")
            .field("keys", &self.inner.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl Secrets {
    pub fn new(inner: BTreeMap<String, String>) -> Self {
        Self { inner }
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.inner.get(key).map(String::as_str)
    }

    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.inner.insert(key.into(), value.into());
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectorMetadata {
    pub kind: String,
    pub display_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionInfo {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default)]
    pub details: Metadata,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverviewStat {
    pub label: String,
    pub value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tone: Option<String>, // "ok" | "warn" | "error" | "info"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttentionItem {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<String>,
    pub title: String,
    pub detail: String,
    pub severity: String, // "warn" | "error"
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_tab: Option<String>, // "messages" | "failures"
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverviewTable {
    pub title: String,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_resource_ids: Vec<Option<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub row_highlights: Vec<Option<String>>, // "warn" | "error"
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OverviewData {
    #[serde(default)]
    pub refreshed_at_ms: i64,
    #[serde(default)]
    pub latency_ms: u64,
    #[serde(default)]
    pub attention: Vec<AttentionItem>,
    #[serde(default)]
    pub stats: Vec<OverviewStat>,
    #[serde(default)]
    pub tables: Vec<OverviewTable>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConsumerGroupSummary {
    pub id: String,
    pub state: String,
    pub protocol_type: String,
    pub members: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigEntry {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    pub source: String,
    pub is_read_only: bool,
    pub is_sensitive: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BrokerDetails {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default)]
    pub metrics: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub configs: Vec<ConfigEntry>,
}

#[async_trait]
pub trait ConnectorFactory: Send + Sync {
    fn kind(&self) -> &'static str;

    fn display_name(&self) -> &'static str;

    fn config_schema(&self) -> ConfigSchema;

    async fn connect(
        &self,
        config: &ConnectorConfig,
        secrets: &Secrets,
    ) -> Result<Arc<dyn Connector>>;
}

#[async_trait]
pub trait Connector: Send + Sync {
    fn metadata(&self) -> ConnectorMetadata;

    fn capabilities(&self) -> CapabilitySet;

    async fn test(&self) -> Result<ConnectionInfo>;

    async fn overview(&self) -> Result<OverviewData> {
        let info = self.test().await?;
        let mut stats = vec![OverviewStat {
            label: "Status".into(),
            value: info.status,
            tone: Some("ok".into()),
        }];
        if let Some(v) = info.version {
            stats.push(OverviewStat {
                label: "Version".into(),
                value: v,
                tone: None,
            });
        }
        for (k, v) in info.details {
            let val = match v {
                serde_json::Value::String(s) => s,
                other => other.to_string(),
            };
            stats.push(OverviewStat {
                label: k,
                value: val,
                tone: None,
            });
        }
        Ok(OverviewData {
            refreshed_at_ms: 0,
            latency_ms: 0,
            attention: vec![],
            stats,
            tables: vec![],
        })
    }

    async fn disconnect(&self) -> Result<()>;

    async fn list_consumer_groups(&self) -> Result<Vec<ConsumerGroupSummary>> {
        Ok(vec![])
    }

    async fn describe_broker(&self, _broker_id: &str) -> Result<BrokerDetails> {
        Err(crate::error::ConnectorError::unsupported("describe_broker"))
    }

    async fn update_broker_config(
        &self,
        _broker_id: &str,
        _configs: BTreeMap<String, String>,
    ) -> Result<()> {
        Err(crate::error::ConnectorError::unsupported("update_broker_config"))
    }

    fn as_resource_discovery(&self) -> Option<&dyn ResourceDiscovery> {
        None
    }
    fn as_resource_create(&self) -> Option<&dyn ResourceCreate> {
        None
    }
    fn as_resource_update(&self) -> Option<&dyn ResourceUpdate> {
        None
    }
    fn as_resource_delete(&self) -> Option<&dyn ResourceDelete> {
        None
    }
    fn as_resource_purge(&self) -> Option<&dyn ResourcePurge> {
        None
    }
    fn as_publisher(&self) -> Option<&dyn Publisher> {
        None
    }
    fn as_browser(&self) -> Option<&dyn Browser> {
        None
    }
    fn as_tailer(&self) -> Option<&dyn Tailer> {
        None
    }
    fn as_failure_store(&self) -> Option<&dyn FailureStore> {
        None
    }
    fn as_topology_provider(&self) -> Option<&dyn TopologyProvider> {
        None
    }
}

#[async_trait]
pub trait ResourceDiscovery: Send + Sync {
    async fn list_resources(
        &self,
        parent: Option<&ResourceId>,
        page: PageRequest,
    ) -> Result<ResourcePage>;

    async fn describe(&self, id: &ResourceId) -> Result<ResourceDetails>;
}

#[async_trait]
pub trait ResourceCreate: Send + Sync {
    async fn create(&self, request: CreateResource) -> Result<Resource>;
}

#[async_trait]
pub trait ResourceUpdate: Send + Sync {
    async fn update(&self, id: &ResourceId, request: UpdateResource) -> Result<ResourceDetails>;
}

#[async_trait]
pub trait ResourceDelete: Send + Sync {
    async fn delete(&self, id: &ResourceId) -> Result<()>;
}

#[async_trait]
pub trait ResourcePurge: Send + Sync {
    async fn purge(&self, id: &ResourceId) -> Result<()>;
}
