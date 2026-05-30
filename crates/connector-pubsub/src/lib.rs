use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, Browser, CapabilitySet, CompiledTailFilter,
    ConfigEntry, ConfigField, ConfigSchema, ConnectionInfo, Connector, ConnectorConfig,
    ConnectorError, ConnectorErrorKind, ConnectorFactory, ConnectorMetadata, CreateResource,
    FailedItem, FailedPage, FailureStore, FailureStoreInfo, FieldKind, FilterCapability, Header,
    Health, ItemOutcome, ItemResult, Message, MessagePage, MessagePosition, MessageRef, NewMessage,
    NodeRole, Page, PageRequest, PublishResult, Publisher, Resource, ResourceCreate,
    ResourceDelete, ResourceDetails, ResourceDiscovery, ResourceId, ResourceKind, ResourcePage,
    ResourcePurge, RetryOptions, SchemaDetails, SchemaFormat, SchemaRegistry, SchemaSummary,
    Secrets, StartPointKind, TailCapability, TailEvent, TailHandle, TailMode, TailOptions, Tailer,
    Topology, TopologyKind, TopologyNode, TopologyProvider,
};
use serde::Deserialize;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct PubSubConnectorFactory;

#[async_trait]
impl ConnectorFactory for PubSubConnectorFactory {
    fn kind(&self) -> &'static str {
        "pubsub"
    }

    fn display_name(&self) -> &'static str {
        "Google Cloud Pub/Sub"
    }

    fn config_schema(&self) -> ConfigSchema {
        ConfigSchema {
            fields: vec![
                ConfigField {
                    key: "project_id".into(),
                    label: "GCP Project ID".into(),
                    kind: FieldKind::Text,
                    required: true,
                    default_value: Some(serde_json::json!("demo-project")),
                    placeholder: Some("my-gcp-project".into()),
                    options: vec![],
                    help: None,
                },
                ConfigField {
                    key: "emulator_url".into(),
                    label: "Emulator URL (optional)".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: None,
                    placeholder: Some("http://127.0.0.1:8085".into()),
                    options: vec![],
                    help: Some("Leave empty for https://pubsub.googleapis.com".into()),
                },
                ConfigField {
                    key: "access_token".into(),
                    label: "Bearer Access Token (for real GCP)".into(),
                    kind: FieldKind::Secret,
                    required: false,
                    default_value: None,
                    placeholder: None,
                    options: vec![],
                    help: None,
                },
            ],
        }
    }

    async fn connect(
        &self,
        config: &ConnectorConfig,
        secrets: &Secrets,
    ) -> connector_sdk::Result<Arc<dyn Connector>> {
        let project_id = config
            .settings
            .get("project_id")
            .and_then(|v| v.as_str())
            .unwrap_or("demo-project")
            .to_string();
        let base_url = config
            .settings
            .get("emulator_url")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("https://pubsub.googleapis.com")
            .trim_end_matches('/')
            .to_string();
        let token = secrets
            .get("access_token")
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        Ok(Arc::new(PubSubConnector {
            project_id,
            base_url,
            token,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .build()
                .unwrap_or_default(),
        }))
    }
}

#[derive(Clone)]
pub struct PubSubConnector {
    project_id: String,
    base_url: String,
    token: Option<String>,
    http: reqwest::Client,
}

impl PubSubConnector {
    fn url(&self, path: &str) -> String {
        format!("{}/v1/{path}", self.base_url)
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(ref tok) = self.token {
            req.bearer_auth(tok)
        } else {
            req
        }
    }
}

#[derive(Deserialize)]
struct ListTopicsResp {
    #[serde(default)]
    topics: Vec<TopicObj>,
}

#[derive(Deserialize)]
struct TopicObj {
    name: String,
}

#[derive(Deserialize)]
struct ListSubsResp {
    #[serde(default)]
    subscriptions: Vec<SubObj>,
}

#[derive(Deserialize)]
struct SubObj {
    name: String,
    #[serde(default)]
    topic: String,
    #[serde(rename = "ackDeadlineSeconds", default)]
    ack_deadline_seconds: Option<u64>,
    #[serde(rename = "retainAckedMessages", default)]
    retain_acked_messages: bool,
    #[serde(rename = "messageRetentionDuration", default)]
    message_retention_duration: Option<String>,
    #[serde(rename = "enableMessageOrdering", default)]
    enable_message_ordering: bool,
    #[serde(rename = "pushConfig", default)]
    push_config: Option<serde_json::Value>,
    #[serde(rename = "deadLetterPolicy", default)]
    dead_letter_policy: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct PullResp {
    #[serde(rename = "receivedMessages", default)]
    received_messages: Vec<ReceivedMsg>,
}

#[derive(Deserialize)]
struct ReceivedMsg {
    #[serde(rename = "ackId")]
    ack_id: String,
    message: PubSubMsg,
}

#[derive(Deserialize)]
struct PubSubMsg {
    #[serde(rename = "messageId")]
    message_id: Option<String>,
    #[serde(default)]
    data: String,
    #[serde(default)]
    attributes: BTreeMap<String, String>,
    #[serde(rename = "publishTime", default)]
    publish_time: Option<String>,
}

#[async_trait]
impl Connector for PubSubConnector {
    fn metadata(&self) -> ConnectorMetadata {
        ConnectorMetadata {
            kind: "pubsub".into(),
            display_name: "Google Cloud Pub/Sub".into(),
            version: None,
        }
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            resource_discovery: true,
            resource_create: true,
            resource_update: false,
            resource_delete: true,
            resource_purge: true,
            publish: true,
            browse: Some(BrowseCapability {
                mode: BrowseMode::ReceiveAffectsDelivery,
                max_page_size: 100,
                seek_offset: false,
                seek_timestamp: false,
            }),
            tail: Some(TailCapability {
                mode: TailMode::TemporaryResource,
                start_points: vec![StartPointKind::Latest],
                partitions: false,
                filters: FilterCapability {
                    key: false,
                    headers: false,
                    payload_text: true,
                    payload_regex: true,
                    json_field: false,
                },
            }),
            delivery_control: true,
            consumer_groups: false,
            failure_store: true,
            topology: true,
            jobs: false,
            schemas: true,
        }
    }

    async fn test(&self) -> connector_sdk::Result<ConnectionInfo> {
        let _ = self.list_resources(None, PageRequest::default()).await?;
        Ok(ConnectionInfo {
            status: "connected".into(),
            version: None,
            details: BTreeMap::from([("project_id".into(), serde_json::json!(self.project_id))]),
        })
    }

    async fn overview(&self) -> connector_sdk::Result<connector_sdk::OverviewData> {
        use connector_sdk::{OverviewData, OverviewStat, OverviewTable};
        let t_url = self.url(&format!("projects/{}/topics", self.project_id));
        let t_resp: ListTopicsResp = self
            .apply_auth(self.http.get(&t_url))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?
            .json()
            .await
            .unwrap_or(ListTopicsResp { topics: vec![] });

        let s_url = self.url(&format!("projects/{}/subscriptions", self.project_id));
        let s_resp: ListSubsResp = self
            .apply_auth(self.http.get(&s_url))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?
            .json()
            .await
            .unwrap_or(ListSubsResp {
                subscriptions: vec![],
            });

        let mut push_count = 0usize;
        let mut pull_count = 0usize;
        let mut ordered_count = 0usize;
        let mut dlq_count = 0usize;
        let mut retain_count = 0usize;

        let mut sub_rows = Vec::new();
        let mut sub_ids = Vec::new();
        for s in &s_resp.subscriptions {
            let short = s.name.rsplit('/').next().unwrap_or(&s.name).to_string();
            let topic_name = s.topic.rsplit('/').next().unwrap_or("—").to_string();
            let push_ep = s
                .push_config
                .as_ref()
                .and_then(|p| p.get("pushEndpoint"))
                .and_then(|v| v.as_str())
                .filter(|ep| !ep.is_empty());
            if push_ep.is_some() {
                push_count += 1;
            } else {
                pull_count += 1;
            }
            if s.enable_message_ordering {
                ordered_count += 1;
            }
            if s.retain_acked_messages {
                retain_count += 1;
            }
            let dlq_topic = s
                .dead_letter_policy
                .as_ref()
                .and_then(|d| d.get("deadLetterTopic"))
                .and_then(|v| v.as_str())
                .map(|t| t.rsplit('/').next().unwrap_or(t).to_string());
            if dlq_topic.is_some() {
                dlq_count += 1;
            }
            sub_ids.push(Some(s.name.clone()));
            sub_rows.push(vec![
                short,
                topic_name,
                if push_ep.is_some() { "Push" } else { "Pull" }.into(),
                s.ack_deadline_seconds
                    .map(|a| format!("{a}s"))
                    .unwrap_or_else(|| "10s".into()),
                s.message_retention_duration
                    .clone()
                    .unwrap_or_else(|| "7d".into()),
                dlq_topic.unwrap_or_else(|| "—".into()),
                if s.enable_message_ordering { "yes" } else { "no" }.into(),
            ]);
        }

        let endpoint_label = if self.base_url.contains("googleapis.com") {
            "Cloud (googleapis.com)".to_string()
        } else {
            format!("Emulator ({})", self.base_url)
        };

        let stats = vec![
            OverviewStat {
                label: "Project ID".into(),
                value: self.project_id.clone(),
                tone: Some("info".into()),
            },
            OverviewStat {
                label: "Endpoint".into(),
                value: endpoint_label,
                tone: None,
            },
            OverviewStat {
                label: "Topics".into(),
                value: t_resp.topics.len().to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Subscriptions".into(),
                value: s_resp.subscriptions.len().to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Pull / Push".into(),
                value: format!("{pull_count} / {push_count}"),
                tone: None,
            },
            OverviewStat {
                label: "Ordered Subs".into(),
                value: ordered_count.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "DLQ Configured".into(),
                value: dlq_count.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Retain Acked".into(),
                value: retain_count.to_string(),
                tone: None,
            },
        ];

        let mut tables = Vec::new();
        if !t_resp.topics.is_empty() {
            tables.push(OverviewTable {
                title: "Topics".into(),
                columns: vec!["Name".into(), "Resource Path".into(), "Linked Subscriptions".into()],
                rows: t_resp
                    .topics
                    .iter()
                    .map(|t| {
                        let short = t.name.rsplit('/').next().unwrap_or(&t.name).to_string();
                        let linked = s_resp
                            .subscriptions
                            .iter()
                            .filter(|s| s.topic == t.name)
                            .count();
                        vec![short, t.name.clone(), linked.to_string()]
                    })
                    .collect(),
                row_resource_ids: t_resp.topics.iter().map(|t| Some(t.name.clone())).collect(),
                row_highlights: vec![],
            });
        }
        if !sub_rows.is_empty() {
            tables.push(OverviewTable {
                title: "Subscriptions".into(),
                columns: vec![
                    "Name".into(),
                    "Source Topic".into(),
                    "Mode".into(),
                    "Ack Deadline".into(),
                    "Retention".into(),
                    "DLQ Topic".into(),
                    "Ordering".into(),
                ],
                rows: sub_rows,
                row_resource_ids: sub_ids,
                row_highlights: vec![],
            });
        }

        Ok(OverviewData {
            refreshed_at_ms: 0,
            latency_ms: 0,
            attention: vec![],
            stats,
            tables,
        })
    }

    async fn disconnect(&self) -> connector_sdk::Result<()> {
        Ok(())
    }

    fn as_resource_discovery(&self) -> Option<&dyn ResourceDiscovery> {
        Some(self)
    }
    fn as_resource_create(&self) -> Option<&dyn ResourceCreate> {
        Some(self)
    }
    fn as_resource_delete(&self) -> Option<&dyn ResourceDelete> {
        Some(self)
    }
    fn as_resource_purge(&self) -> Option<&dyn ResourcePurge> {
        Some(self)
    }
    fn as_publisher(&self) -> Option<&dyn Publisher> {
        Some(self)
    }
    fn as_browser(&self) -> Option<&dyn Browser> {
        Some(self)
    }
    fn as_tailer(&self) -> Option<&dyn Tailer> {
        Some(self)
    }
    fn as_failure_store(&self) -> Option<&dyn FailureStore> {
        Some(self)
    }
    fn as_topology_provider(&self) -> Option<&dyn TopologyProvider> {
        Some(self)
    }
    fn as_schema_registry(&self) -> Option<&dyn SchemaRegistry> {
        Some(self)
    }
}

#[async_trait]
impl ResourceDiscovery for PubSubConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        _page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let t_url = self.url(&format!("projects/{}/topics", self.project_id));
        let t_resp: ListTopicsResp = self
            .apply_auth(self.http.get(&t_url))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?
            .json()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let s_url = self.url(&format!("projects/{}/subscriptions", self.project_id));
        let s_resp: ListSubsResp = self
            .apply_auth(self.http.get(&s_url))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?
            .json()
            .await
            .unwrap_or(ListSubsResp {
                subscriptions: vec![],
            });

        let mut items: Vec<Resource> = t_resp
            .topics
            .into_iter()
            .map(|t| {
                let short = t.name.rsplit('/').next().unwrap_or(&t.name).to_string();
                Resource {
                    id: ResourceId::new(&t.name),
                    kind: ResourceKind::Topic,
                    name: short,
                    parent: None,
                    metadata: BTreeMap::new(),
                }
            })
            .collect();

        for s in s_resp.subscriptions {
            let short = s.name.rsplit('/').next().unwrap_or(&s.name).to_string();
            items.push(Resource {
                id: ResourceId::new(&s.name),
                kind: ResourceKind::Subscription,
                name: short,
                parent: Some(ResourceId::new(&s.topic)),
                metadata: BTreeMap::new(),
            });
        }

        Ok(Page {
            items,
            next_cursor: None,
        })
    }

    async fn describe(&self, id: &ResourceId) -> connector_sdk::Result<ResourceDetails> {
        let short = id.as_str().rsplit('/').next().unwrap_or(id.as_str());
        let is_sub = id.as_str().contains("/subscriptions/");
        let mk_cfg = |name: &str, value: String, source: &str| ConfigEntry {
            name: name.into(),
            value: Some(value),
            source: source.into(),
            is_read_only: true,
            is_sensitive: false,
        };

        let mut attributes = BTreeMap::new();
        let mut configs = Vec::new();
        let mut children = Vec::new();

        if let Ok(resp) = self.apply_auth(self.http.get(self.url(id.as_str()))).send().await {
            if let Ok(v) = resp.json::<serde_json::Value>().await {
                if is_sub {
                    if let Some(topic) = v.get("topic").and_then(|x| x.as_str()) {
                        let t_short = topic.rsplit('/').next().unwrap_or(topic).to_string();
                        attributes.insert("source_topic".into(), serde_json::json!(t_short));
                        configs.push(mk_cfg("topic", topic.to_string(), "subscription"));
                    }
                    if let Some(ack) = v.get("ackDeadlineSeconds").and_then(|x| x.as_u64()) {
                        attributes.insert("ack_deadline_secs".into(), serde_json::json!(ack));
                        configs.push(mk_cfg("ackDeadlineSeconds", ack.to_string(), "subscription"));
                    }
                    if let Some(ret) = v.get("retainAckedMessages").and_then(|x| x.as_bool()) {
                        attributes.insert("retain_acked".into(), serde_json::json!(ret));
                        configs.push(mk_cfg("retainAckedMessages", ret.to_string(), "subscription"));
                    }
                    if let Some(dur) = v.get("messageRetentionDuration").and_then(|x| x.as_str()) {
                        configs.push(mk_cfg("messageRetentionDuration", dur.to_string(), "subscription"));
                    }
                    if let Some(ord) = v.get("enableMessageOrdering").and_then(|x| x.as_bool()) {
                        configs.push(mk_cfg("enableMessageOrdering", ord.to_string(), "subscription"));
                    }
                    if let Some(flt) = v.get("filter").and_then(|x| x.as_str()).filter(|s| !s.is_empty()) {
                        configs.push(mk_cfg("filter", flt.to_string(), "subscription"));
                    }
                    if let Some(dlq) = v.get("deadLetterPolicy") {
                        if let Some(dlq_t) = dlq.get("deadLetterTopic").and_then(|x| x.as_str()) {
                            configs.push(mk_cfg("deadLetterTopic", dlq_t.to_string(), "deadLetterPolicy"));
                        }
                        if let Some(max_a) = dlq.get("maxDeliveryAttempts").and_then(|x| x.as_u64()) {
                            configs.push(mk_cfg("maxDeliveryAttempts", max_a.to_string(), "deadLetterPolicy"));
                        }
                    }
                } else {
                    if let Some(dur) = v.get("messageRetentionDuration").and_then(|x| x.as_str()) {
                        configs.push(mk_cfg("messageRetentionDuration", dur.to_string(), "topic"));
                    }
                    if let Some(labels) = v.get("labels").and_then(|x| x.as_object()) {
                        for (lk, lv) in labels {
                            configs.push(mk_cfg(
                                &format!("label.{lk}"),
                                lv.as_str().map(String::from).unwrap_or_else(|| lv.to_string()),
                                "label",
                            ));
                        }
                    }
                    let subs_url = self.url(&format!("{}/subscriptions", id.as_str()));
                    if let Ok(sresp) = self.apply_auth(self.http.get(&subs_url)).send().await {
                        if let Ok(sv) = sresp.json::<serde_json::Value>().await {
                            if let Some(arr) = sv.get("subscriptions").and_then(|x| x.as_array()) {
                                attributes.insert("linked_subscriptions".into(), serde_json::json!(arr.len()));
                                for s in arr {
                                    if let Some(full_s) = s.as_str() {
                                        let s_short = full_s.rsplit('/').next().unwrap_or(full_s).to_string();
                                        configs.push(mk_cfg("subscription", s_short.clone(), "linked"));
                                        children.push(Resource {
                                            id: ResourceId::new(full_s),
                                            kind: ResourceKind::Subscription,
                                            name: s_short,
                                            parent: Some(id.clone()),
                                            metadata: BTreeMap::new(),
                                        });
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        Ok(ResourceDetails {
            resource: Resource {
                id: id.clone(),
                kind: if is_sub {
                    ResourceKind::Subscription
                } else {
                    ResourceKind::Topic
                },
                name: short.to_string(),
                parent: None,
                metadata: BTreeMap::new(),
            },
            attributes,
            children,
            configs,
        })
    }
}

#[async_trait]
impl ResourceCreate for PubSubConnector {
    async fn create(&self, request: CreateResource) -> connector_sdk::Result<Resource> {
        if request.kind == ResourceKind::Subscription {
            let topic_raw = request
                .options
                .get("topic")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "Topic name is required to create a Pub/Sub subscription",
                    )
                })?;
            let topic_full = if topic_raw.starts_with("projects/") {
                topic_raw.to_string()
            } else {
                format!("projects/{}/topics/{topic_raw}", self.project_id)
            };
            let full = format!("projects/{}/subscriptions/{}", self.project_id, request.name);
            let url = self.url(&full);
            let resp = self
                .apply_auth(
                    self.http
                        .put(&url)
                        .json(&serde_json::json!({ "topic": topic_full })),
                )
                .send()
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
            if !resp.status().is_success() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Broker,
                    format!("Pub/Sub subscription create failed: HTTP {}", resp.status()),
                ));
            }
            return Ok(Resource {
                id: ResourceId::new(&full),
                kind: ResourceKind::Subscription,
                name: request.name,
                parent: Some(ResourceId::new(&topic_full)),
                metadata: BTreeMap::new(),
            });
        }

        let full = format!("projects/{}/topics/{}", self.project_id, request.name);
        let url = self.url(&full);
        let resp = self
            .apply_auth(self.http.put(&url).json(&serde_json::json!({})))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Pub/Sub create failed: HTTP {}", resp.status()),
            ));
        }
        Ok(Resource {
            id: ResourceId::new(&full),
            kind: ResourceKind::Topic,
            name: request.name,
            parent: None,
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl ResourceDelete for PubSubConnector {
    async fn delete(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let url = self.url(id.as_str());
        self.apply_auth(self.http.delete(&url))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl ResourcePurge for PubSubConnector {
    async fn purge(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        if !id.as_str().contains("/subscriptions/") {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Only Pub/Sub subscriptions can be purged (seek to now)",
            ));
        }
        let url = self.url(&format!("{}:seek", id.as_str()));
        let now = chrono::Utc::now().to_rfc3339();
        let resp = self
            .apply_auth(self.http.post(&url).json(&serde_json::json!({ "time": now })))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Pub/Sub seek purge failed: HTTP {}", resp.status()),
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl Publisher for PubSubConnector {
    async fn publish(
        &self,
        target: &ResourceId,
        message: NewMessage,
    ) -> connector_sdk::Result<PublishResult> {
        let url = self.url(&format!("{}:publish", target.as_str()));
        let body = serde_json::json!({
            "messages": [{
                "data": B64.encode(&message.payload)
            }]
        });
        let resp = self
            .apply_auth(self.http.post(&url).json(&body))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Pub/Sub publish failed: HTTP {}", resp.status()),
            ));
        }
        Ok(PublishResult {
            id: None,
            position: None,
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl Browser for PubSubConnector {
    fn browse_mode(&self) -> BrowseMode {
        BrowseMode::ReceiveAffectsDelivery
    }

    async fn browse(
        &self,
        source: &ResourceId,
        query: BrowseQuery,
    ) -> connector_sdk::Result<MessagePage> {
        if !source.as_str().contains("/subscriptions/") {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Select a Pub/Sub Subscription to pull/browse messages",
            ));
        }
        let limit = PageRequest::bounded(query.page.limit, 100);
        let url = self.url(&format!("{}:pull", source.as_str()));
        let resp: PullResp = self
            .apply_auth(
                self.http
                    .post(&url)
                    .json(&serde_json::json!({ "maxMessages": limit, "returnImmediately": true })),
            )
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?
            .json()
            .await
            .unwrap_or(PullResp {
                received_messages: vec![],
            });

        let ack_ids: Vec<String> = resp
            .received_messages
            .iter()
            .map(|rm| rm.ack_id.clone())
            .collect();

        // Immediately reset ack deadline to 0 so browsing never consumes or hides messages
        if !ack_ids.is_empty() {
            let mod_url = self.url(&format!("{}:modifyAckDeadline", source.as_str()));
            let _ = self
                .apply_auth(
                    self.http.post(&mod_url).json(&serde_json::json!({
                        "ackIds": ack_ids,
                        "ackDeadlineSeconds": 0
                    })),
                )
                .send()
                .await;
        }

        let items = resp
            .received_messages
            .into_iter()
            .map(|rm| {
                let bytes = B64.decode(&rm.message.data).unwrap_or_default();
                let id = rm.message.message_id;
                let ts = rm
                    .message
                    .publish_time
                    .as_deref()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|dt| dt.timestamp_millis());
                let headers = rm
                    .message
                    .attributes
                    .into_iter()
                    .map(|(k, v)| Header {
                        key: k,
                        value: v.into_bytes(),
                    })
                    .collect();
                Message {
                    id: id.clone(),
                    key: None,
                    headers,
                    payload: bytes,
                    timestamp: ts,
                    position: id.map(|v| MessagePosition::Opaque { value: v }),
                    metadata: BTreeMap::from([("ackId".into(), serde_json::json!(rm.ack_id))]),
                }
            })
            .collect();
        Ok(Page {
            items,
            next_cursor: None,
        })
    }
}

#[async_trait]
impl Tailer for PubSubConnector {
    fn tail_mode(&self) -> TailMode {
        TailMode::TemporaryResource
    }

    fn supported_start_points(&self) -> Vec<StartPointKind> {
        vec![StartPointKind::Latest]
    }

    async fn start(
        &self,
        source: &ResourceId,
        options: TailOptions,
    ) -> connector_sdk::Result<TailHandle> {
        let compiled = CompiledTailFilter::compile(options.filter)?;

        // Resolve topic whether user selected a Topic or a Subscription, so Live Tail
        // always uses an isolated temporary subscription and never consumes from existing ones.
        let topic_full = if source.as_str().contains("/subscriptions/") {
            let sub_resp = self
                .apply_auth(self.http.get(self.url(source.as_str())))
                .send()
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
            let sub_json: serde_json::Value = sub_resp
                .json()
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            sub_json
                .get("topic")
                .and_then(|v| v.as_str())
                .map(String::from)
                .ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::NotFound,
                        "Could not resolve source topic for Pub/Sub subscription",
                    )
                })?
        } else {
            source.as_str().to_string()
        };

        let temp_sub = format!(
            "projects/{}/subscriptions/streamhive-tail-{}",
            self.project_id,
            uuid::Uuid::new_v4()
        );
        let create_url = self.url(&temp_sub);
        let resp = self
            .apply_auth(
                self.http
                    .put(&create_url)
                    .json(&serde_json::json!({ "topic": topic_full })),
            )
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Failed to create temporary Pub/Sub subscription: HTTP {}", resp.status()),
            ));
        }

        let (tx, rx) = mpsc::channel(128);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let me = self.clone();

        tokio::spawn(async move {
            let pull_url = me.url(&format!("{temp_sub}:pull"));
            let ack_url = me.url(&format!("{temp_sub}:acknowledge"));
            loop {
                tokio::select! {
                    _ = cancel_clone.cancelled() => {
                        let _ = me.apply_auth(me.http.delete(&me.url(&temp_sub))).send().await;
                        let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                        break;
                    }
                    res = me.apply_auth(me.http.post(&pull_url).json(&serde_json::json!({ "maxMessages": 50, "returnImmediately": true }))).send() => {
                        if let Ok(r) = res {
                            if let Ok(pr) = r.json::<PullResp>().await {
                                let mut ack_ids = Vec::new();
                                let mut msgs = Vec::new();
                                for rm in pr.received_messages {
                                    ack_ids.push(rm.ack_id);
                                    let bytes = B64.decode(&rm.message.data).unwrap_or_default();
                                    let id = rm.message.message_id;
                                    let ts = rm
                                        .message
                                        .publish_time
                                        .as_deref()
                                        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                                        .map(|dt| dt.timestamp_millis());
                                    let headers = rm
                                        .message
                                        .attributes
                                        .into_iter()
                                        .map(|(k, v)| Header {
                                            key: k,
                                            value: v.into_bytes(),
                                        })
                                        .collect();
                                    let m = Message {
                                        id: id.clone(),
                                        key: None,
                                        headers,
                                        payload: bytes,
                                        timestamp: ts,
                                        position: id.map(|v| MessagePosition::Opaque { value: v }),
                                        metadata: BTreeMap::new(),
                                    };
                                    if compiled.matches(&m) {
                                        msgs.push(m);
                                    }
                                }
                                if !ack_ids.is_empty() {
                                    let _ = me.apply_auth(me.http.post(&ack_url).json(&serde_json::json!({ "ackIds": ack_ids }))).send().await;
                                }
                                if !msgs.is_empty() && tx.send(TailEvent::Messages { messages: msgs, dropped: 0 }).await.is_err() {
                                    break;
                                }
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(300)).await;
                    }
                }
            }
        });

        Ok(TailHandle { rx, cancel })
    }
}

#[async_trait]
impl FailureStore for PubSubConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        let s_url = self.url(&format!("projects/{}/subscriptions", self.project_id));
        let s_resp: ListSubsResp = self
            .apply_auth(self.http.get(&s_url))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?
            .json()
            .await
            .unwrap_or(ListSubsResp {
                subscriptions: vec![],
            });

        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();
        let dlq_topics: std::collections::HashMap<String, String> = s_resp
            .subscriptions
            .iter()
            .filter_map(|s| {
                let dt = s
                    .dead_letter_policy
                    .as_ref()
                    .and_then(|d| d.get("deadLetterTopic"))
                    .and_then(|v| v.as_str())?;
                Some((dt.to_string(), s.topic.clone()))
            })
            .collect();

        const SUFFIXES: [&str; 8] = [
            ".dlq", "-dlq", "_dlq", ".dead", "-dead", ".dlt", "-dlq-sub", ".dlq-sub",
        ];
        for s in &s_resp.subscriptions {
            let sub_short = s.name.rsplit('/').next().unwrap_or(&s.name);
            let topic_short = s.topic.rsplit('/').next().unwrap_or(&s.topic);
            let sub_lower = sub_short.to_lowercase();
            let topic_lower = topic_short.to_lowercase();
            let is_dlq = dlq_topics.contains_key(&s.topic)
                || SUFFIXES.iter().any(|sfx| sub_lower.ends_with(sfx) || topic_lower.ends_with(sfx));
            if is_dlq && seen.insert(s.name.clone()) {
                let target = dlq_topics.get(&s.topic).cloned().or_else(|| {
                    SUFFIXES.iter().find_map(|sfx| {
                        topic_lower
                            .strip_suffix(sfx)
                            .map(|base| format!("projects/{}/topics/{}", self.project_id, &topic_short[..base.len()]))
                    })
                });
                out.push(FailureStoreInfo {
                    id: ResourceId::new(&s.name),
                    name: format!("{sub_short} ({topic_short})"),
                    target_resource: target.map(ResourceId::new),
                    native: dlq_topics.contains_key(&s.topic),
                    count: None,
                });
            }
        }
        Ok(out)
    }

    async fn list_failed(
        &self,
        store: &ResourceId,
        page: PageRequest,
    ) -> connector_sdk::Result<FailedPage> {
        let msg_page = self
            .browse(
                store,
                BrowseQuery {
                    page,
                    start: None,
                    partition: None,
                },
            )
            .await?;
        let items = msg_page
            .items
            .into_iter()
            .enumerate()
            .map(|(idx, m)| {
                let ack_id = m
                    .metadata
                    .get("ackId")
                    .and_then(|v| v.as_str())
                    .map(String::from);
                let reason = m
                    .headers
                    .iter()
                    .find(|h| h.key == "x-failure-reason")
                    .map(|h| String::from_utf8_lossy(&h.value).to_string())
                    .or_else(|| Some("Dead-lettered".into()));
                FailedItem {
                    reference: MessageRef {
                        id: m.id.clone().unwrap_or_else(|| idx.to_string()),
                        position: None,
                        receipt: ack_id,
                    },
                    message: m,
                    reason,
                    error_detail: None,
                    attempts: None,
                    original_resource: None,
                    metadata: BTreeMap::new(),
                }
            })
            .collect();
        Ok(Page {
            items,
            next_cursor: None,
        })
    }

    async fn retry(
        &self,
        store: &ResourceId,
        items: &[MessageRef],
        options: RetryOptions,
    ) -> connector_sdk::Result<Vec<ItemResult>> {
        let target = options.target_override.ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Target Pub/Sub topic required for DLQ retry",
            )
        })?;
        let msg_page = self
            .browse(
                store,
                BrowseQuery {
                    page: PageRequest {
                        limit: 100,
                        cursor: None,
                    },
                    start: None,
                    partition: None,
                },
            )
            .await?;
        let by_id: std::collections::HashMap<String, Message> = msg_page
            .items
            .into_iter()
            .filter_map(|m| m.id.clone().map(|id| (id, m)))
            .collect();

        let mut results = Vec::new();
        let mut ack_ids = Vec::new();
        for item in items {
            let Some(msg) = by_id.get(&item.id) else {
                results.push(ItemResult {
                    reference: item.clone(),
                    outcome: ItemOutcome::Failed {
                        error: "Message no longer available in subscription".into(),
                    },
                });
                continue;
            };
            match self
                .publish(
                    &target,
                    NewMessage {
                        key: msg.key.clone(),
                        headers: msg.headers.clone(),
                        payload: msg.payload.clone(),
                        attributes: BTreeMap::new(),
                    },
                )
                .await
            {
                Ok(_) => {
                    if let Some(ack) = item
                        .receipt
                        .clone()
                        .or_else(|| msg.metadata.get("ackId").and_then(|v| v.as_str()).map(String::from))
                    {
                        ack_ids.push(ack);
                    }
                    results.push(ItemResult {
                        reference: item.clone(),
                        outcome: ItemOutcome::Ok,
                    });
                }
                Err(e) => {
                    results.push(ItemResult {
                        reference: item.clone(),
                        outcome: ItemOutcome::Failed { error: e.message },
                    });
                }
            }
        }
        if options.delete_source && !ack_ids.is_empty() {
            let ack_url = self.url(&format!("{}:acknowledge", store.as_str()));
            let _ = self
                .apply_auth(
                    self.http
                        .post(&ack_url)
                        .json(&serde_json::json!({ "ackIds": ack_ids })),
                )
                .send()
                .await;
        }
        Ok(results)
    }
}

#[async_trait]
impl TopologyProvider for PubSubConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        Ok(Topology {
            kind: TopologyKind::ManagedService,
            id: Some(self.project_id.clone()),
            name: Some(format!("GCP Pub/Sub ({})", self.project_id)),
            nodes: vec![TopologyNode {
                id: "pubsub-managed".into(),
                name: Some(format!("Project: {}", self.project_id)),
                endpoint: Some(self.base_url.clone()),
                role: Some(NodeRole::Managed),
                health: Health::Healthy,
                version: None,
                metadata: BTreeMap::new(),
            }],
            edges: vec![],
            metadata: BTreeMap::new(),
        })
    }
}


#[derive(Deserialize)]
struct PsSchema {
    name: String,
    #[serde(rename = "type")]
    schema_type: Option<String>,
    definition: Option<String>,
}

#[derive(Deserialize)]
struct PsSchemasResp {
    #[serde(default)]
    schemas: Vec<PsSchema>,
}

fn parse_ps_schema_format(raw: Option<&str>) -> SchemaFormat {
    match raw.unwrap_or("AVRO").to_ascii_uppercase().as_str() {
        "PROTOCOL_BUFFER" | "PROTOBUF" => SchemaFormat::Protobuf,
        _ => SchemaFormat::Avro,
    }
}

fn ps_schema_short_name(full: &str) -> String {
    full.rsplit('/').next().unwrap_or(full).to_string()
}

#[async_trait]
impl SchemaRegistry for PubSubConnector {
    async fn list_schemas(&self) -> connector_sdk::Result<Vec<SchemaSummary>> {
        let url = self.url(&format!("projects/{}/schemas?view=FULL", self.project_id));
        let resp = self
            .apply_auth(self.http.get(&url))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND
            || resp.status() == reqwest::StatusCode::NOT_IMPLEMENTED
        {
            return Ok(Vec::new());
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Pub/Sub Schemas HTTP {status}: {body}"),
            ));
        }
        let body: PsSchemasResp = resp
            .json()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        let mut out: Vec<SchemaSummary> = body
            .schemas
            .into_iter()
            .enumerate()
            .map(|(i, s)| SchemaSummary {
                subject: ps_schema_short_name(&s.name),
                latest_version: 1,
                id: (i + 1) as i32,
                format: parse_ps_schema_format(s.schema_type.as_deref()),
                versions: vec![1],
            })
            .collect();
        out.sort_by(|a, b| a.subject.cmp(&b.subject));
        Ok(out)
    }

    async fn describe_schema(
        &self,
        subject: &str,
        _version: Option<i32>,
    ) -> connector_sdk::Result<SchemaDetails> {
        let url = self.url(&format!(
            "projects/{}/schemas/{subject}?view=FULL",
            self.project_id
        ));
        let resp = self
            .apply_auth(self.http.get(&url))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Pub/Sub Schema describe HTTP {status}: {body}"),
            ));
        }
        let s: PsSchema = resp
            .json()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(SchemaDetails {
            subject: ps_schema_short_name(&s.name),
            version: 1,
            id: 1,
            format: parse_ps_schema_format(s.schema_type.as_deref()),
            schema: s.definition.unwrap_or_default(),
            compatibility: None,
            references: vec![],
        })
    }

    async fn register_schema(
        &self,
        request: connector_sdk::RegisterSchemaRequest,
    ) -> connector_sdk::Result<connector_sdk::RegisterSchemaResult> {
        let url = self.url(&format!(
            "projects/{}/schemas?schemaId={}",
            self.project_id, request.subject
        ));
        let schema_type = match request.format {
            SchemaFormat::Protobuf => "PROTOCOL_BUFFER",
            _ => "AVRO",
        };
        let payload = serde_json::json!({
            "type": schema_type,
            "definition": request.schema,
        });
        let resp = self
            .apply_auth(self.http.post(&url).json(&payload))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!("Pub/Sub Schema create HTTP {status}: {body}"),
            ));
        }
        Ok(connector_sdk::RegisterSchemaResult {
            id: 1,
            version: Some(1),
        })
    }

    async fn delete_schema(&self, subject: &str) -> connector_sdk::Result<Vec<i32>> {
        let url = self.url(&format!("projects/{}/schemas/{subject}", self.project_id));
        let resp = self
            .apply_auth(self.http.delete(&url))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Pub/Sub Schema delete HTTP {status}: {body}"),
            ));
        }
        Ok(vec![1])
    }

    async fn get_schema_by_id(&self, id: i32) -> connector_sdk::Result<SchemaDetails> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            format!("Pub/Sub Schemas are addressed by subject name rather than numeric id ({id})"),
        ))
    }
}
