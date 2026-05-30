use async_nats::jetstream::{
    self,
    consumer::{pull, DeliverPolicy},
    stream::Config as StreamConfig,
};
use async_trait::async_trait;
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, BrowseStart, Browser, CapabilitySet,
    CompiledTailFilter, ConfigEntry, ConfigField, ConfigSchema, ConnectionInfo, Connector,
    ConnectorConfig, ConnectorError, ConnectorErrorKind, ConnectorFactory, ConnectorMetadata,
    ConsumerGroupDetails, ConsumerGroupMember, ConsumerGroupPartitionOffset, ConsumerGroupSummary,
    CreateResource, FailedItem, FailedPage, FailureMapping, FailureStore, FailureStoreInfo,
    FieldKind, FilterCapability, Header, Health, ItemOutcome, ItemResult, Message, MessagePage,
    MessagePosition, MessageRef, NewMessage, NodeRole, Page, PageRequest, PublishResult,
    Publisher, Resource, ResourceCreate, ResourceDelete, ResourceDetails, ResourceDiscovery,
    ResourceId, ResourceKind, ResourcePage, ResourcePurge, RetryOptions, Secrets, StartPoint,
    StartPointKind, TailCapability, TailEvent, TailHandle, TailMode, TailOptions, Tailer,
    Topology, TopologyKind, TopologyNode, TopologyProvider,
};
use futures::StreamExt;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct NatsConnectorFactory;

#[async_trait]
impl ConnectorFactory for NatsConnectorFactory {
    fn kind(&self) -> &'static str {
        "nats"
    }

    fn display_name(&self) -> &'static str {
        "NATS (Core & JetStream)"
    }

    fn config_schema(&self) -> ConfigSchema {
        ConfigSchema {
            fields: vec![
                ConfigField {
                    key: "urls".into(),
                    label: "NATS Server URLs".into(),
                    kind: FieldKind::StringList,
                    required: true,
                    default_value: Some(serde_json::json!(["nats://127.0.0.1:4222"])),
                    placeholder: Some("nats://127.0.0.1:4222".into()),
                    options: vec![],
                    help: None,
                },
                ConfigField {
                    key: "monitoring_url".into(),
                    label: "Monitoring URL (optional)".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: Some(serde_json::json!("http://127.0.0.1:8222")),
                    placeholder: Some("http://127.0.0.1:8222".into()),
                    options: vec![],
                    help: Some("Optional /varz /jsz monitoring endpoint".into()),
                },
                ConfigField {
                    key: "token".into(),
                    label: "Auth Token (optional)".into(),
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
        let urls: Vec<String> = config
            .settings
            .get("urls")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_else(|| vec!["nats://127.0.0.1:4222".into()]);
        let monitoring_url = config
            .settings
            .get("monitoring_url")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let mut opts = async_nats::ConnectOptions::new();
        if let Some(tok) = secrets.get("token").filter(|s| !s.is_empty()) {
            opts = opts.token(tok.to_string());
        }
        let client = opts
            .connect(urls.clone())
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        let js = jetstream::new(client.clone());

        Ok(Arc::new(NatsConnector {
            urls,
            monitoring_url,
            client,
            js,
            failure_mappings: config.failure_mappings.clone(),
        }))
    }
}

pub struct NatsConnector {
    urls: Vec<String>,
    monitoring_url: Option<String>,
    client: async_nats::Client,
    js: jetstream::Context,
    failure_mappings: Vec<FailureMapping>,
}

#[async_trait]
impl Connector for NatsConnector {
    fn metadata(&self) -> ConnectorMetadata {
        ConnectorMetadata {
            kind: "nats".into(),
            display_name: "NATS (Core & JetStream)".into(),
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
                mode: BrowseMode::ReadOnly,
                max_page_size: 200,
                seek_offset: true,
                seek_timestamp: false,
            }),
            tail: Some(TailCapability {
                mode: TailMode::TemporaryResource,
                start_points: vec![
                    StartPointKind::Latest,
                    StartPointKind::Earliest,
                    StartPointKind::Sequence,
                ],
                partitions: false,
                filters: FilterCapability {
                    key: false,
                    headers: true,
                    payload_text: true,
                    payload_regex: true,
                    json_field: false,
                },
            }),
            delivery_control: false,
            consumer_groups: true,
            failure_store: !self.failure_mappings.is_empty(),
            topology: true,
            jobs: false,
            schemas: false,
        }
    }

    async fn test(&self) -> connector_sdk::Result<ConnectionInfo> {
        self.client
            .flush()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        Ok(ConnectionInfo {
            status: "connected".into(),
            version: None,
            details: BTreeMap::from([("servers".into(), serde_json::json!(self.urls))]),
        })
    }

    async fn overview(&self) -> connector_sdk::Result<connector_sdk::OverviewData> {
        use connector_sdk::{OverviewData, OverviewStat, OverviewTable};
        let mut stats = vec![OverviewStat {
            label: "Configured Servers".into(),
            value: self.urls.len().to_string(),
            tone: Some("info".into()),
        }];
        let mut conn_rows = Vec::new();
        if let Some(ref mon) = self.monitoring_url {
            let base = mon.trim_end_matches('/');
            let http = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap_or_default();
            if let Ok(resp) = http.get(format!("{base}/varz")).send().await {
                if let Ok(v) = resp.json::<serde_json::Value>().await {
                    if let Some(ver) = v.get("version").and_then(|x| x.as_str()) {
                        stats.push(OverviewStat {
                            label: "NATS Version".into(),
                            value: ver.to_string(),
                            tone: None,
                        });
                    }
                    if let Some(up) = v.get("uptime").and_then(|x| x.as_str()) {
                        stats.push(OverviewStat {
                            label: "Uptime".into(),
                            value: up.to_string(),
                            tone: None,
                        });
                    }
                    if let Some(conns) = v.get("connections").and_then(|x| x.as_u64()) {
                        stats.push(OverviewStat {
                            label: "Connections".into(),
                            value: conns.to_string(),
                            tone: None,
                        });
                    }
                    if let Some(subs) = v.get("subscriptions").and_then(|x| x.as_u64()) {
                        stats.push(OverviewStat {
                            label: "Subscriptions".into(),
                            value: subs.to_string(),
                            tone: None,
                        });
                    }
                    if let Some(mem) = v.get("mem").and_then(|x| x.as_u64()) {
                        stats.push(OverviewStat {
                            label: "Memory".into(),
                            value: format!("{:.1} MiB", mem as f64 / (1024.0 * 1024.0)),
                            tone: None,
                        });
                    }
                    if let (Some(in_m), Some(out_m)) = (
                        v.get("in_msgs").and_then(|x| x.as_u64()),
                        v.get("out_msgs").and_then(|x| x.as_u64()),
                    ) {
                        stats.push(OverviewStat {
                            label: "Msgs In / Out".into(),
                            value: format!("{in_m} / {out_m}"),
                            tone: None,
                        });
                    }
                    if let Some(slow) = v.get("slow_consumers").and_then(|x| x.as_u64()) {
                        stats.push(OverviewStat {
                            label: "Slow Consumers".into(),
                            value: slow.to_string(),
                            tone: Some(if slow > 0 { "warn" } else { "ok" }.into()),
                        });
                    }
                }
            }
            if let Ok(resp) = http.get(format!("{base}/connz")).send().await {
                if let Ok(v) = resp.json::<serde_json::Value>().await {
                    if let Some(conns) = v.get("connections").and_then(|x| x.as_array()) {
                        for c in conns.iter().take(50) {
                            conn_rows.push(vec![
                                c.get("cid").and_then(|x| x.as_u64()).map(|n| n.to_string()).unwrap_or_else(|| "—".into()),
                                format!(
                                    "{}:{}",
                                    c.get("ip").and_then(|x| x.as_str()).unwrap_or("—"),
                                    c.get("port").and_then(|x| x.as_u64()).unwrap_or(0)
                                ),
                                c.get("name").and_then(|x| x.as_str()).filter(|s| !s.is_empty()).unwrap_or("—").to_string(),
                                c.get("lang").and_then(|x| x.as_str()).unwrap_or("—").to_string(),
                                c.get("subscriptions").and_then(|x| x.as_u64()).unwrap_or(0).to_string(),
                                c.get("pending_bytes").and_then(|x| x.as_u64()).unwrap_or(0).to_string(),
                            ]);
                        }
                    }
                }
            }
        }

        let mut streams_iter = self.js.streams();
        let mut js_rows = Vec::new();
        let mut js_ids = Vec::new();
        let mut total_msgs: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut total_consumers: usize = 0;
        while let Some(Ok(info)) = streams_iter.next().await {
            total_msgs += info.state.messages;
            total_bytes += info.state.bytes;
            total_consumers += info.state.consumer_count;
            js_ids.push(Some(format!("stream:{}", info.config.name)));
            js_rows.push(vec![
                info.config.name.clone(),
                info.config.subjects.join(", "),
                info.state.messages.to_string(),
                info.state.bytes.to_string(),
                info.state.consumer_count.to_string(),
                format!("{:?}", info.config.storage),
                format!("{:?}", info.config.retention),
                info.config.num_replicas.to_string(),
            ]);
        }
        stats.push(OverviewStat {
            label: "JetStream Streams".into(),
            value: js_rows.len().to_string(),
            tone: None,
        });
        stats.push(OverviewStat {
            label: "JetStream Consumers".into(),
            value: total_consumers.to_string(),
            tone: None,
        });
        stats.push(OverviewStat {
            label: "Stored Messages".into(),
            value: total_msgs.to_string(),
            tone: None,
        });
        stats.push(OverviewStat {
            label: "Stored Bytes".into(),
            value: total_bytes.to_string(),
            tone: None,
        });

        let mut tables = Vec::new();
        if !js_rows.is_empty() {
            tables.push(OverviewTable {
                title: "JetStream Streams".into(),
                columns: vec![
                    "Name".into(),
                    "Subjects".into(),
                    "Messages".into(),
                    "Bytes".into(),
                    "Consumers".into(),
                    "Storage".into(),
                    "Retention".into(),
                    "Replicas".into(),
                ],
                rows: js_rows,
                row_resource_ids: js_ids,
                row_highlights: vec![],
            });
        }
        if !conn_rows.is_empty() {
            tables.push(OverviewTable {
                title: "Client Connections".into(),
                columns: vec![
                    "CID".into(),
                    "Peer".into(),
                    "Name".into(),
                    "Lang".into(),
                    "Subs".into(),
                    "Pending Bytes".into(),
                ],
                rows: conn_rows,
                row_resource_ids: vec![],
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
        let _ = self.client.flush().await;
        Ok(())
    }

    async fn list_consumer_groups(&self) -> connector_sdk::Result<Vec<ConsumerGroupSummary>> {
        let mut names = self.js.stream_names();
        let mut out = Vec::new();
        while let Some(Ok(stream_name)) = names.next().await {
            if let Ok(stream) = self.js.get_stream(&stream_name).await {
                let mut consumers = stream.consumers();
                while let Some(Ok(c)) = consumers.next().await {
                    out.push(ConsumerGroupSummary {
                        id: format!("{stream_name}::{}", c.name),
                        state: if c.num_waiting > 0 || c.num_ack_pending > 0 {
                            "Active".into()
                        } else {
                            "Idle".into()
                        },
                        protocol_type: format!("pending: {}, ack_pending: {}", c.num_pending, c.num_ack_pending),
                        members: c.num_waiting,
                    });
                }
            }
        }
        Ok(out)
    }

    async fn describe_consumer_group(
        &self,
        group_id: &str,
    ) -> connector_sdk::Result<ConsumerGroupDetails> {
        let (stream_name, consumer_name) = group_id.split_once("::").ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "NATS JetStream consumer ID must be '<stream>::<consumer>'",
            )
        })?;
        let stream = self
            .js
            .get_stream(stream_name)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::NotFound, e.to_string()))?;
        let mut consumer = stream
            .get_consumer::<pull::Config>(consumer_name)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::NotFound, e.to_string()))?;
        let info = consumer
            .info()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let members = if info.num_waiting > 0 {
            vec![ConsumerGroupMember {
                member_id: consumer_name.to_string(),
                client_id: format!("waiting={}, ack_pending={}", info.num_waiting, info.num_ack_pending),
                client_host: format!("redelivered={}", info.num_redelivered),
                assignments: vec![stream_name.to_string()],
            }]
        } else {
            vec![]
        };

        let ack_seq = info.ack_floor.stream_sequence as i64;
        let pending = info.num_pending as i64;
        let offsets = vec![ConsumerGroupPartitionOffset {
            topic: stream_name.to_string(),
            partition: 0,
            committed_offset: Some(ack_seq),
            earliest_offset: 0,
            latest_offset: ack_seq + pending,
            lag: Some(pending),
        }];

        Ok(ConsumerGroupDetails {
            id: group_id.to_string(),
            state: if info.num_waiting > 0 || info.num_ack_pending > 0 {
                "Active".into()
            } else {
                "Idle".into()
            },
            protocol_type: format!("{:?}", info.config.deliver_policy),
            protocol: String::new(),
            members,
            offsets,
        })
    }

    async fn delete_consumer_group(&self, group_id: &str) -> connector_sdk::Result<()> {
        let (stream_name, consumer_name) = group_id.split_once("::").ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "NATS JetStream consumer ID must be '<stream>::<consumer>'",
            )
        })?;
        let stream = self
            .js
            .get_stream(stream_name)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::NotFound, e.to_string()))?;
        stream
            .delete_consumer(consumer_name)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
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
        if self.failure_mappings.is_empty() {
            None
        } else {
            Some(self)
        }
    }
    fn as_topology_provider(&self) -> Option<&dyn TopologyProvider> {
        Some(self)
    }
}

#[async_trait]
impl ResourceDiscovery for NatsConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let mut streams_iter = self.js.streams();
        let mut all = Vec::new();
        while let Some(Ok(info)) = streams_iter.next().await {
            all.push(Resource {
                id: ResourceId::new(format!("stream:{}", info.config.name)),
                kind: ResourceKind::Stream,
                name: info.config.name.clone(),
                parent: None,
                metadata: BTreeMap::from([
                    ("subjects".into(), serde_json::json!(info.config.subjects)),
                    ("messages".into(), serde_json::json!(info.state.messages)),
                ]),
            });
        }
        let limit = PageRequest::bounded(page.limit, 200);
        let offset: usize = page.cursor.as_deref().and_then(|c| c.parse().ok()).unwrap_or(0);
        let items: Vec<Resource> = all.iter().skip(offset).take(limit).cloned().collect();
        Ok(Page {
            items,
            next_cursor: None,
        })
    }

    async fn describe(&self, id: &ResourceId) -> connector_sdk::Result<ResourceDetails> {
        let mk_cfg = |name: &str, value: String, source: &str| ConfigEntry {
            name: name.into(),
            value: Some(value),
            source: source.into(),
            is_read_only: true,
            is_sensitive: false,
        };

        if let Some(subj) = id.as_str().strip_prefix("subject:") {
            let mut backing = Vec::new();
            let mut streams = self.js.streams();
            while let Some(Ok(info)) = streams.next().await {
                if info.config.subjects.iter().any(|s| s == subj) {
                    backing.push(info.config.name);
                }
            }
            return Ok(ResourceDetails {
                resource: Resource {
                    id: id.clone(),
                    kind: ResourceKind::Subject,
                    name: subj.to_string(),
                    parent: None,
                    metadata: BTreeMap::new(),
                },
                attributes: BTreeMap::from([
                    ("subject".into(), serde_json::json!(subj)),
                    ("backing_streams".into(), serde_json::json!(backing.join(", "))),
                ]),
                children: vec![],
                configs: vec![
                    mk_cfg("subject", subj.to_string(), "subject"),
                    mk_cfg(
                        "backing_streams",
                        if backing.is_empty() { "none (Core NATS)".into() } else { backing.join(", ") },
                        "jetstream",
                    ),
                ],
            });
        }

        let name = id.as_str().strip_prefix("stream:").unwrap_or(id.as_str());
        let mut stream = self
            .js
            .get_stream(name)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::NotFound, e.to_string()))?;
        let info = stream
            .info()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let configs = vec![
            mk_cfg("subjects", info.config.subjects.join(", "), "stream"),
            mk_cfg("storage", format!("{:?}", info.config.storage), "stream"),
            mk_cfg("retention", format!("{:?}", info.config.retention), "stream"),
            mk_cfg("discard", format!("{:?}", info.config.discard), "stream"),
            mk_cfg("replicas", info.config.num_replicas.to_string(), "stream"),
            mk_cfg("allow_direct", info.config.allow_direct.to_string(), "stream"),
            mk_cfg("max_messages", info.config.max_messages.to_string(), "stream"),
            mk_cfg("max_bytes", info.config.max_bytes.to_string(), "stream"),
            mk_cfg("max_age_secs", info.config.max_age.as_secs().to_string(), "stream"),
            mk_cfg("duplicate_window_secs", info.config.duplicate_window.as_secs().to_string(), "stream"),
        ];

        Ok(ResourceDetails {
            resource: Resource {
                id: id.clone(),
                kind: ResourceKind::Stream,
                name: name.to_string(),
                parent: None,
                metadata: BTreeMap::new(),
            },
            attributes: BTreeMap::from([
                ("messages".into(), serde_json::json!(info.state.messages)),
                ("bytes".into(), serde_json::json!(info.state.bytes)),
                ("consumers".into(), serde_json::json!(info.state.consumer_count)),
                ("first_seq".into(), serde_json::json!(info.state.first_sequence)),
                ("last_seq".into(), serde_json::json!(info.state.last_sequence)),
                ("storage".into(), serde_json::json!(format!("{:?}", info.config.storage))),
                ("retention".into(), serde_json::json!(format!("{:?}", info.config.retention))),
                ("replicas".into(), serde_json::json!(info.config.num_replicas)),
                ("subjects".into(), serde_json::json!(info.config.subjects)),
            ]),
            children: vec![],
            configs,
        })
    }
}

#[async_trait]
impl ResourceCreate for NatsConnector {
    async fn create(&self, request: CreateResource) -> connector_sdk::Result<Resource> {
        let subjects = request
            .options
            .get("subjects")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_else(|| vec![format!("{}.*", request.name)]);

        self.js
            .create_stream(StreamConfig {
                name: request.name.clone(),
                subjects,
                allow_direct: true,
                ..Default::default()
            })
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        Ok(Resource {
            id: ResourceId::new(format!("stream:{}", request.name)),
            kind: ResourceKind::Stream,
            name: request.name,
            parent: None,
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl ResourceDelete for NatsConnector {
    async fn delete(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        if id.as_str().starts_with("subject:") {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Core NATS subjects are ephemeral and cannot be deleted directly; delete the backing JetStream stream instead.",
            ));
        }
        let name = id.as_str().strip_prefix("stream:").unwrap_or(id.as_str());
        self.js
            .delete_stream(name)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl ResourcePurge for NatsConnector {
    async fn purge(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let name = id.as_str().strip_prefix("stream:").unwrap_or(id.as_str());
        let stream = self
            .js
            .get_stream(name)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::NotFound, e.to_string()))?;
        stream
            .purge()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl Publisher for NatsConnector {
    async fn publish(
        &self,
        target: &ResourceId,
        message: NewMessage,
    ) -> connector_sdk::Result<PublishResult> {
        let mut hdrs = async_nats::HeaderMap::new();
        for h in &message.headers {
            hdrs.insert(
                h.key.as_str(),
                String::from_utf8_lossy(&h.value).as_ref(),
            );
        }

        if let Some(stream_name) = target.as_str().strip_prefix("stream:") {
            let subject = if let Some(k) = message.key.as_deref() {
                String::from_utf8_lossy(k).to_string()
            } else {
                format!("{stream_name}.default")
            };
            let ack = self
                .js
                .publish_with_headers(subject, hdrs, bytes::Bytes::from(message.payload))
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let res = ack
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

            return Ok(PublishResult {
                id: Some(res.sequence.to_string()),
                position: Some(MessagePosition::JetStream {
                    sequence: res.sequence,
                }),
                metadata: BTreeMap::new(),
            });
        }

        // Core NATS subject publish (works with or without a backing JetStream stream)
        let subject = target
            .as_str()
            .strip_prefix("subject:")
            .unwrap_or(target.as_str())
            .to_string();
        self.client
            .publish_with_headers(subject, hdrs, bytes::Bytes::from(message.payload))
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        let _ = self.client.flush().await;

        Ok(PublishResult {
            id: None,
            position: None,
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl Browser for NatsConnector {
    fn browse_mode(&self) -> BrowseMode {
        BrowseMode::ReadOnly
    }

    async fn browse(
        &self,
        source: &ResourceId,
        query: BrowseQuery,
    ) -> connector_sdk::Result<MessagePage> {
        let name = source.as_str().strip_prefix("stream:").unwrap_or(source.as_str());
        let mut stream = self
            .js
            .get_stream(name)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::NotFound, e.to_string()))?;
        let info = stream
            .info()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let limit = PageRequest::bounded(query.page.limit, 200);
        let first_seq = info.state.first_sequence;
        let last_seq = info.state.last_sequence;
        if last_seq == 0 {
            return Ok(Page::empty());
        }

        let start_seq = match (&query.page.cursor, &query.start) {
            (Some(c), _) => c.parse::<u64>().unwrap_or(first_seq),
            (None, Some(BrowseStart::Latest)) => last_seq.saturating_sub(limit as u64).max(first_seq),
            (None, Some(BrowseStart::Sequence { sequence })) => (*sequence).max(first_seq),
            _ => first_seq,
        };

        let mut items = Vec::new();
        let end_seq = (start_seq + limit as u64 - 1).min(last_seq);
        for seq in start_seq..=end_seq {
            if let Ok(raw) = stream.get_raw_message(seq).await {
                items.push(Message {
                    id: Some(seq.to_string()),
                    key: Some(raw.subject.as_str().as_bytes().to_vec()),
                    headers: raw
                        .headers
                        .iter()
                        .map(|(k, v)| Header {
                            key: k.to_string(),
                            value: format!("{v:?}").into_bytes(),
                        })
                        .collect(),
                    payload: raw.payload.to_vec(),
                    timestamp: Some(raw.time.unix_timestamp_nanos() as i64 / 1_000_000),
                    position: Some(MessagePosition::JetStream { sequence: seq }),
                    metadata: BTreeMap::new(),
                });
            }
        }

        let next_cursor = if end_seq < last_seq {
            Some((end_seq + 1).to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }

    async fn delete_message(
        &self,
        source: &ResourceId,
        message_id: &str,
    ) -> connector_sdk::Result<()> {
        let name = source.as_str().strip_prefix("stream:").unwrap_or(source.as_str());
        let seq: u64 = message_id.parse().map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!("Invalid JetStream sequence '{message_id}'"),
            )
        })?;
        let stream = self
            .js
            .get_stream(name)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::NotFound, e.to_string()))?;
        stream
            .delete_message(seq)
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl Tailer for NatsConnector {
    fn tail_mode(&self) -> TailMode {
        TailMode::TemporaryResource
    }

    fn supported_start_points(&self) -> Vec<StartPointKind> {
        vec![
            StartPointKind::Latest,
            StartPointKind::Earliest,
            StartPointKind::Sequence,
        ]
    }

    async fn start(
        &self,
        source: &ResourceId,
        options: TailOptions,
    ) -> connector_sdk::Result<TailHandle> {
        let compiled = CompiledTailFilter::compile(options.filter)?;
        let (tx, rx) = mpsc::channel(256);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();

        if let Some(stream_name) = source.as_str().strip_prefix("stream:") {
            let stream = self
                .js
                .get_stream(stream_name)
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::NotFound, e.to_string()))?;
            let deliver_policy = match options.start {
                StartPoint::Earliest => DeliverPolicy::All,
                StartPoint::Sequence { value } => DeliverPolicy::ByStartSequence {
                    start_sequence: value,
                },
                _ => DeliverPolicy::New,
            };
            let consumer = stream
                .create_consumer(pull::Config {
                    deliver_policy,
                    ..Default::default()
                })
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let mut messages = consumer
                .messages()
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

            tokio::spawn(async move {
                let mut batch = Vec::new();
                let mut interval = tokio::time::interval(Duration::from_millis(100));
                loop {
                    tokio::select! {
                        _ = cancel_clone.cancelled() => {
                            let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                            break;
                        }
                        _ = interval.tick() => {
                            if !batch.is_empty() {
                                let msgs = std::mem::take(&mut batch);
                                if tx.send(TailEvent::Messages { messages: msgs, dropped: 0 }).await.is_err() {
                                    break;
                                }
                            }
                        }
                        maybe = messages.next() => {
                            if let Some(Ok(m)) = maybe {
                                let info = m.info().ok();
                                let seq = info.as_ref().map(|i| i.stream_sequence).unwrap_or(0);
                                let ts = info.as_ref().map(|i| i.published.unix_timestamp_nanos() as i64 / 1_000_000);
                                let hdrs = m
                                    .headers
                                    .as_ref()
                                    .map(|hm| {
                                        hm.iter()
                                            .map(|(k, v)| Header {
                                                key: k.to_string(),
                                                value: format!("{v:?}").into_bytes(),
                                            })
                                            .collect()
                                    })
                                    .unwrap_or_default();
                                let msg = Message {
                                    id: Some(seq.to_string()),
                                    key: Some(m.subject.as_str().as_bytes().to_vec()),
                                    headers: hdrs,
                                    payload: m.payload.to_vec(),
                                    timestamp: ts,
                                    position: Some(MessagePosition::JetStream { sequence: seq }),
                                    metadata: BTreeMap::new(),
                                };
                                let _ = m.ack().await;
                                if compiled.matches(&msg) {
                                    batch.push(msg);
                                }
                            } else {
                                break;
                            }
                        }
                    }
                }
            });
        } else {
            // Core NATS ephemeral subscription (strip "subject:" prefix if present)
            let subject = source
                .as_str()
                .strip_prefix("subject:")
                .unwrap_or(source.as_str())
                .to_string();
            let mut sub = self
                .client
                .subscribe(subject)
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = cancel_clone.cancelled() => {
                            let _ = sub.unsubscribe().await;
                            let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                            break;
                        }
                        maybe = sub.next() => {
                            if let Some(m) = maybe {
                                let now_ms = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap_or_default()
                                    .as_millis() as i64;
                                let hdrs = m
                                    .headers
                                    .as_ref()
                                    .map(|hm| {
                                        hm.iter()
                                            .map(|(k, v)| Header {
                                                key: k.to_string(),
                                                value: format!("{v:?}").into_bytes(),
                                            })
                                            .collect()
                                    })
                                    .unwrap_or_default();
                                let msg = Message {
                                    id: None,
                                    key: Some(m.subject.as_str().as_bytes().to_vec()),
                                    headers: hdrs,
                                    payload: m.payload.to_vec(),
                                    timestamp: Some(now_ms),
                                    position: None,
                                    metadata: BTreeMap::new(),
                                };
                                if compiled.matches(&msg) {
                                    if tx.send(TailEvent::Messages { messages: vec![msg], dropped: 0 }).await.is_err() {
                                        break;
                                    }
                                }
                            } else {
                                break;
                            }
                        }
                    }
                }
            });
        }

        Ok(TailHandle { rx, cancel })
    }
}

#[async_trait]
impl FailureStore for NatsConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        Ok(self
            .failure_mappings
            .iter()
            .map(|m| FailureStoreInfo {
                id: ResourceId::new(format!("stream:{}", m.source)),
                name: m.source.clone(),
                target_resource: Some(ResourceId::new(&m.target)),
                native: false,
                count: None,
            })
            .collect())
    }

    async fn list_failed(
        &self,
        store: &ResourceId,
        page: PageRequest,
    ) -> connector_sdk::Result<FailedPage> {
        let p = self
            .browse(
                store,
                BrowseQuery {
                    page,
                    start: None,
                    partition: None,
                },
            )
            .await?;
        let items = p
            .items
            .into_iter()
            .map(|m| FailedItem {
                reference: MessageRef {
                    id: m.id.clone().unwrap_or_default(),
                    position: m.position.clone(),
                    receipt: None,
                },
                message: m,
                reason: None,
                error_detail: None,
                attempts: None,
                original_resource: None,
                metadata: BTreeMap::new(),
            })
            .collect();
        Ok(Page {
            items,
            next_cursor: p.next_cursor,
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
                "Target subject required for NATS retry",
            )
        })?;
        let page = self
            .list_failed(
                store,
                PageRequest {
                    limit: 200,
                    cursor: None,
                },
            )
            .await?;
        let mut results = Vec::new();
        for item_ref in items {
            if let Some(found) = page.items.iter().find(|f| f.reference.id == item_ref.id) {
                match self
                    .publish(
                        &target,
                        NewMessage {
                            key: found.message.key.clone(),
                            headers: found.message.headers.clone(),
                            payload: found.message.payload.clone(),
                            attributes: BTreeMap::new(),
                        },
                    )
                    .await
                {
                    Ok(_) => results.push(ItemResult {
                        reference: item_ref.clone(),
                        outcome: ItemOutcome::Ok,
                    }),
                    Err(e) => results.push(ItemResult {
                        reference: item_ref.clone(),
                        outcome: ItemOutcome::Failed { error: e.message },
                    }),
                }
            }
        }
        Ok(results)
    }
}

#[async_trait]
impl TopologyProvider for NatsConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        let nodes = self
            .urls
            .iter()
            .enumerate()
            .map(|(i, u)| TopologyNode {
                id: format!("nats-{i}"),
                name: Some(format!("NATS Server {i}")),
                endpoint: Some(u.clone()),
                role: Some(NodeRole::Server),
                health: Health::Healthy,
                version: None,
                metadata: self
                    .monitoring_url
                    .as_ref()
                    .map(|m| BTreeMap::from([("monitoring_url".into(), serde_json::json!(m))]))
                    .unwrap_or_default(),
            })
            .collect();
        Ok(Topology {
            kind: TopologyKind::Cluster,
            id: None,
            name: Some("NATS Deployment".into()),
            nodes,
            edges: vec![],
            metadata: BTreeMap::new(),
        })
    }
}
