use async_trait::async_trait;
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, Browser, CapabilitySet, CompiledTailFilter,
    ConfigField, ConfigSchema, ConnectionInfo, Connector, ConnectorConfig, ConnectorError,
    ConnectorErrorKind, ConnectorFactory, ConnectorMetadata, CreateResource, FailedItem,
    FailedPage, FailureStore, FailureStoreInfo, FieldKind, FilterCapability, Header, Health,
    ItemOutcome, ItemResult, Message, MessagePage, MessagePosition, MessageRef, NewMessage,
    NodeRole, Page, PageRequest, PublishResult, Publisher, Resource, ResourceCreate,
    ResourceDelete, ResourceDetails, ResourceDiscovery, ResourceId, ResourceKind, ResourcePage,
    ResourcePurge, RetryOptions, Secrets, StartPointKind, TailCapability, TailEvent, TailHandle,
    TailMode, TailOptions, Tailer, Topology, TopologyKind, TopologyNode, TopologyProvider,
};
use futures::StreamExt;
use lapin::{
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicGetOptions, BasicNackOptions,
        BasicPublishOptions, ConfirmSelectOptions, ExchangeDeclareOptions, ExchangeDeleteOptions,
        QueueBindOptions, QueueDeclareOptions, QueueDeleteOptions, QueuePurgeOptions,
    },
    types::{AMQPValue, FieldTable, ShortString},
    BasicProperties, Channel, Connection, ConnectionProperties, ExchangeKind,
};
use serde::Deserialize;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::{mpsc, RwLock};
use tokio_util::sync::CancellationToken;

pub struct RabbitMqConnectorFactory;

#[async_trait]
impl ConnectorFactory for RabbitMqConnectorFactory {
    fn kind(&self) -> &'static str {
        "rabbitmq"
    }

    fn display_name(&self) -> &'static str {
        "RabbitMQ"
    }

    fn config_schema(&self) -> ConfigSchema {
        ConfigSchema {
            fields: vec![
                ConfigField {
                    key: "amqp_urls".into(),
                    label: "AMQP Endpoints".into(),
                    kind: FieldKind::StringList,
                    required: true,
                    default_value: Some(serde_json::json!(["amqp://127.0.0.1:5672"])),
                    placeholder: Some("amqp://host1:5672, amqps://host2:5671".into()),
                    options: vec![],
                    help: Some("Multiple AMQP endpoints for failover".into()),
                },
                ConfigField {
                    key: "management_url".into(),
                    label: "Management HTTP API URL".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: Some(serde_json::json!("http://127.0.0.1:15672")),
                    placeholder: Some("https://rabbit-1.example.com:15671".into()),
                    options: vec![],
                    help: Some("Used for queue/exchange discovery and cluster topology".into()),
                },
                ConfigField {
                    key: "vhost".into(),
                    label: "Virtual Host".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: Some(serde_json::json!("/")),
                    placeholder: Some("/".into()),
                    options: vec![],
                    help: None,
                },
                ConfigField {
                    key: "username".into(),
                    label: "Username".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: Some(serde_json::json!("guest")),
                    placeholder: Some("guest".into()),
                    options: vec![],
                    help: None,
                },
                ConfigField {
                    key: "password".into(),
                    label: "Password".into(),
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
        let urls = extract_urls(config)?;
        let management_url = config
            .settings
            .get("management_url")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let vhost = config
            .settings
            .get("vhost")
            .and_then(|v| v.as_str())
            .unwrap_or("/")
            .to_string();
        let username = config
            .settings
            .get("username")
            .and_then(|v| v.as_str())
            .unwrap_or("guest")
            .to_string();
        let password = secrets.get("password").unwrap_or("guest").to_string();

        let conn = RabbitMqConnector::connect(urls, management_url, vhost, username, password).await?;
        Ok(Arc::new(conn))
    }
}

fn extract_urls(config: &ConnectorConfig) -> connector_sdk::Result<Vec<String>> {
    if let Some(val) = config.settings.get("amqp_urls") {
        let urls: Vec<String> = if let Some(arr) = val.as_array() {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::trim))
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect()
        } else if let Some(s) = val.as_str() {
            s.split(',')
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .map(String::from)
                .collect()
        } else {
            Vec::new()
        };
        if !urls.is_empty() {
            return Ok(urls);
        }
    }
    Err(ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "At least one AMQP endpoint is required",
    ))
}

pub struct RabbitMqConnector {
    conn: RwLock<Option<Connection>>,
    management_url: Option<String>,
    vhost: String,
    username: String,
    password: String,
    http: reqwest::Client,
}

impl RabbitMqConnector {
    async fn connect(
        urls: Vec<String>,
        management_url: Option<String>,
        vhost: String,
        username: String,
        password: String,
    ) -> connector_sdk::Result<Self> {
        let mut last_err = None;
        for base_url in &urls {
            let full = inject_vhost_and_creds(base_url, &username, &password, &vhost);
            match Connection::connect(&full, ConnectionProperties::default()).await {
                Ok(c) => {
                    return Ok(Self {
                        conn: RwLock::new(Some(c)),
                        management_url,
                        vhost,
                        username,
                        password,
                        http: reqwest::Client::builder()
                            .timeout(Duration::from_secs(10))
                            .build()
                            .unwrap_or_default(),
                    });
                }
                Err(e) => last_err = Some(e.to_string()),
            }
        }
        Err(ConnectorError::new(
            ConnectorErrorKind::Connection,
            last_err.unwrap_or_else(|| "Failed to connect to RabbitMQ".into()),
        ))
    }

    async fn channel(&self) -> connector_sdk::Result<Channel> {
        let guard = self.conn.read().await;
        let conn = guard.as_ref().ok_or_else(|| {
            ConnectorError::new(ConnectorErrorKind::Connection, "RabbitMQ is disconnected")
        })?;
        conn.create_channel()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))
    }

    async fn mgmt_get<T: for<'de> Deserialize<'de>>(&self, path: &str) -> connector_sdk::Result<T> {
        let base = self.management_url.as_ref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Management HTTP API URL is not configured",
            )
        })?;
        let url = format!("{}{}", base.trim_end_matches('/'), path);
        let resp = self
            .http
            .get(&url)
            .basic_auth(&self.username, Some(&self.password))
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Management API returned HTTP {}", resp.status()),
            ));
        }
        resp.json::<T>()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))
    }

    async fn mgmt_post<B: serde::Serialize, T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        body: &B,
    ) -> connector_sdk::Result<T> {
        let base = self.management_url.as_ref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Management HTTP API URL is not configured",
            )
        })?;
        let url = format!("{}{}", base.trim_end_matches('/'), path);
        let resp = self
            .http
            .post(&url)
            .basic_auth(&self.username, Some(&self.password))
            .json(body)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Management API returned HTTP {}", resp.status()),
            ));
        }
        resp.json::<T>()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))
    }
}

fn inject_vhost_and_creds(url: &str, user: &str, pass: &str, vhost: &str) -> String {
    if url.contains('@') {
        return url.to_string();
    }
    if let Some((scheme, rest)) = url.split_once("://") {
        let enc_u = urlencoding::encode(user);
        let enc_p = urlencoding::encode(pass);
        let enc_v = urlencoding::encode(vhost);
        let host = rest.trim_end_matches('/');
        format!("{scheme}://{enc_u}:{enc_p}@{host}/{enc_v}")
    } else {
        url.to_string()
    }
}

#[derive(Deserialize)]
struct MgmtQueue {
    name: String,
    #[serde(rename = "type", default)]
    queue_type: Option<String>,
    #[serde(default)]
    messages: u64,
    #[serde(default)]
    messages_ready: u64,
    #[serde(default)]
    messages_unacknowledged: u64,
    #[serde(default)]
    consumers: u64,
    #[serde(default)]
    durable: bool,
    #[serde(default)]
    arguments: BTreeMap<String, serde_json::Value>,
}

#[derive(Deserialize)]
struct MgmtExchange {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    durable: bool,
}

#[derive(Deserialize)]
struct MgmtBinding {
    #[serde(default)]
    source: String,
    #[serde(default)]
    routing_key: String,
}

#[derive(Deserialize)]
struct MgmtNode {
    name: String,
    #[serde(default)]
    running: bool,
    #[serde(default)]
    mem_used: u64,
    #[serde(default)]
    mem_limit: u64,
    #[serde(default)]
    mem_alarm: bool,
    #[serde(default)]
    disk_free: u64,
    #[serde(default)]
    disk_free_alarm: bool,
    #[serde(default)]
    fd_used: u64,
    #[serde(default)]
    fd_total: u64,
    #[serde(default)]
    sockets_used: u64,
    #[serde(default)]
    sockets_total: u64,
    #[serde(default)]
    uptime: u64,
}

#[derive(Deserialize, Default)]
struct MgmtRateDetails {
    #[serde(default)]
    rate: f64,
}

#[derive(Deserialize, Default)]
struct MgmtMessageStats {
    #[serde(default)]
    publish_details: MgmtRateDetails,
    #[serde(default)]
    deliver_get_details: MgmtRateDetails,
    #[serde(default)]
    ack_details: MgmtRateDetails,
}

#[derive(Deserialize, Default)]
struct MgmtObjectTotals {
    #[serde(default)]
    connections: u64,
    #[serde(default)]
    channels: u64,
    #[serde(default)]
    exchanges: u64,
}

#[derive(Deserialize, Default)]
struct MgmtListener {
    #[serde(default)]
    node: String,
    #[serde(default)]
    protocol: String,
    #[serde(default)]
    ip_address: String,
    #[serde(default)]
    port: u16,
}

#[derive(Deserialize)]
struct MgmtOverview {
    #[serde(default)]
    rabbitmq_version: String,
    #[serde(default)]
    object_totals: MgmtObjectTotals,
    #[serde(default)]
    message_stats: MgmtMessageStats,
    #[serde(default)]
    listeners: Vec<MgmtListener>,
}

#[derive(Deserialize)]
struct MgmtConnection {
    name: String,
    #[serde(default)]
    user: String,
    #[serde(default)]
    protocol: String,
    #[serde(default)]
    channels: u64,
    #[serde(default)]
    state: String,
}

#[derive(Deserialize)]
struct MgmtChannel {
    name: String,
    #[serde(default)]
    user: String,
    #[serde(default)]
    vhost: String,
    #[serde(default)]
    prefetch_count: u64,
    #[serde(default)]
    messages_unacknowledged: u64,
    #[serde(default)]
    consumer_count: u64,
    #[serde(default)]
    confirm: bool,
    #[serde(default)]
    state: String,
}

#[async_trait]
impl Connector for RabbitMqConnector {
    fn metadata(&self) -> ConnectorMetadata {
        ConnectorMetadata {
            kind: "rabbitmq".into(),
            display_name: "RabbitMQ".into(),
            version: None,
        }
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            resource_discovery: self.management_url.is_some(),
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
                    headers: true,
                    payload_text: true,
                    payload_regex: true,
                    json_field: false,
                },
            }),
            delivery_control: true,
            consumer_groups: false,
            failure_store: self.management_url.is_some(),
            topology: self.management_url.is_some(),
            jobs: false,
            schemas: false,
        }
    }

    async fn test(&self) -> connector_sdk::Result<ConnectionInfo> {
        let ch = self.channel().await?;
        let _ = ch.close(200, "test").await;
        Ok(ConnectionInfo {
            status: "connected".into(),
            version: None,
            details: BTreeMap::from([("vhost".into(), serde_json::json!(self.vhost))]),
        })
    }

    async fn overview(&self) -> connector_sdk::Result<connector_sdk::OverviewData> {
        use connector_sdk::{AttentionItem, OverviewData, OverviewStat, OverviewTable};
        let mut stats = vec![OverviewStat {
            label: "Virtual Host".into(),
            value: self.vhost.clone(),
            tone: Some("info".into()),
        }];
        let mut tables = Vec::new();
        let mut attention = Vec::new();

        if self.management_url.is_some() {
            if let Ok(ov) = self.mgmt_get::<MgmtOverview>("/api/overview").await {
                if !ov.rabbitmq_version.is_empty() {
                    stats.push(OverviewStat {
                        label: "RabbitMQ Version".into(),
                        value: ov.rabbitmq_version,
                        tone: Some("info".into()),
                    });
                }
                stats.push(OverviewStat {
                    label: "Connections".into(),
                    value: ov.object_totals.connections.to_string(),
                    tone: None,
                });
                stats.push(OverviewStat {
                    label: "Channels".into(),
                    value: ov.object_totals.channels.to_string(),
                    tone: None,
                });
                stats.push(OverviewStat {
                    label: "Exchanges".into(),
                    value: ov.object_totals.exchanges.to_string(),
                    tone: None,
                });
                stats.push(OverviewStat {
                    label: "Publish Rate".into(),
                    value: format!("{:.1}/s", ov.message_stats.publish_details.rate),
                    tone: None,
                });
                stats.push(OverviewStat {
                    label: "Deliver Rate".into(),
                    value: format!("{:.1}/s", ov.message_stats.deliver_get_details.rate),
                    tone: None,
                });
                stats.push(OverviewStat {
                    label: "Ack Rate".into(),
                    value: format!("{:.1}/s", ov.message_stats.ack_details.rate),
                    tone: None,
                });
            }

            let enc_vhost = urlencoding::encode(&self.vhost);
            if let Ok(queues) = self
                .mgmt_get::<Vec<MgmtQueue>>(&format!("/api/queues/{enc_vhost}"))
                .await
            {
                let total_msgs: u64 = queues.iter().map(|q| q.messages).sum();
                let ready_msgs: u64 = queues.iter().map(|q| q.messages_ready).sum();
                let unacked_msgs: u64 = queues.iter().map(|q| q.messages_unacknowledged).sum();
                let total_consumers: u64 = queues.iter().map(|q| q.consumers).sum();
                stats.push(OverviewStat {
                    label: "Queues".into(),
                    value: queues.len().to_string(),
                    tone: None,
                });
                stats.push(OverviewStat {
                    label: "Ready Messages".into(),
                    value: ready_msgs.to_string(),
                    tone: Some(if ready_msgs > 0 { "warn" } else { "ok" }.into()),
                });
                stats.push(OverviewStat {
                    label: "Unacked Messages".into(),
                    value: unacked_msgs.to_string(),
                    tone: None,
                });
                stats.push(OverviewStat {
                    label: "Total Messages".into(),
                    value: total_msgs.to_string(),
                    tone: None,
                });
                stats.push(OverviewStat {
                    label: "Consumers".into(),
                    value: total_consumers.to_string(),
                    tone: None,
                });

                let mut q_rows = Vec::new();
                let mut q_ids = Vec::new();
                let mut q_hl = Vec::new();
                for q in &queues {
                    q_ids.push(Some(format!("queue:{}", q.name)));
                    q_hl.push(None);
                    q_rows.push(vec![
                        q.name.clone(),
                        q.queue_type.clone().unwrap_or_else(|| "classic".into()),
                        q.messages_ready.to_string(),
                        q.messages_unacknowledged.to_string(),
                        q.messages.to_string(),
                        q.consumers.to_string(),
                        if q.durable { "yes" } else { "no" }.into(),
                    ]);
                }
                tables.push(OverviewTable {
                    title: "Queues".into(),
                    columns: vec![
                        "Name".into(),
                        "Type".into(),
                        "Ready".into(),
                        "Unacked".into(),
                        "Total".into(),
                        "Consumers".into(),
                        "Durable".into(),
                    ],
                    rows: q_rows,
                    row_resource_ids: q_ids,
                    row_highlights: q_hl,
                });
            }
            if let Ok(nodes) = self.mgmt_get::<Vec<MgmtNode>>("/api/nodes").await {
                let running = nodes.iter().filter(|n| n.running).count();
                let any_alarm = nodes.iter().any(|n| n.mem_alarm || n.disk_free_alarm);
                stats.push(OverviewStat {
                    label: "Cluster Nodes".into(),
                    value: format!("{running} of {}", nodes.len()),
                    tone: Some(if running == nodes.len() && !any_alarm { "ok" } else { "warn" }.into()),
                });
                let mut node_rows = Vec::new();
                let mut node_hl = Vec::new();
                for n in nodes {
                    if n.mem_alarm {
                        attention.push(AttentionItem {
                            resource_id: None,
                            title: format!("Node '{}'", n.name),
                            detail: "Memory alarm triggered — publishers may be blocked".into(),
                            severity: "error".into(),
                            target_tab: None,
                        });
                    }
                    if n.disk_free_alarm {
                        attention.push(AttentionItem {
                            resource_id: None,
                            title: format!("Node '{}'", n.name),
                            detail: "Disk free alarm triggered — publishers may be blocked".into(),
                            severity: "error".into(),
                            target_tab: None,
                        });
                    }
                    let mem_mib = n.mem_used as f64 / (1024.0 * 1024.0);
                    let limit_mib = n.mem_limit as f64 / (1024.0 * 1024.0);
                    let disk_gib = n.disk_free as f64 / (1024.0 * 1024.0 * 1024.0);
                    node_hl.push(if !n.running || n.mem_alarm || n.disk_free_alarm {
                        Some("warn".into())
                    } else {
                        None
                    });
                    node_rows.push(vec![
                        n.name,
                        if n.running { "yes" } else { "no" }.into(),
                        if n.mem_limit > 0 {
                            format!("{mem_mib:.0} / {limit_mib:.0} MiB")
                        } else {
                            format!("{mem_mib:.1} MiB")
                        },
                        format!("{disk_gib:.2} GiB"),
                        format!("{}/{}", n.fd_used, n.fd_total),
                        format!("{}/{}", n.sockets_used, n.sockets_total),
                        (n.uptime / 1000).to_string(),
                    ]);
                }
                tables.push(OverviewTable {
                    title: "RabbitMQ Nodes".into(),
                    columns: vec![
                        "Node".into(),
                        "Running".into(),
                        "Memory".into(),
                        "Disk Free".into(),
                        "FDs".into(),
                        "Sockets".into(),
                        "Uptime (s)".into(),
                    ],
                    rows: node_rows,
                    row_resource_ids: vec![],
                    row_highlights: node_hl,
                });
            }
            if let Ok(conns) = self.mgmt_get::<Vec<MgmtConnection>>("/api/connections").await {
                if !conns.is_empty() {
                    tables.push(OverviewTable {
                        title: "Client Connections".into(),
                        columns: vec![
                            "Client".into(),
                            "User".into(),
                            "Protocol".into(),
                            "Channels".into(),
                            "State".into(),
                        ],
                        rows: conns
                            .into_iter()
                            .take(50)
                            .map(|c| {
                                vec![
                                    c.name,
                                    c.user,
                                    c.protocol,
                                    c.channels.to_string(),
                                    c.state,
                                ]
                            })
                            .collect(),
                        row_resource_ids: vec![],
                        row_highlights: vec![],
                    });
                }
            }
            if let Ok(channels) = self.mgmt_get::<Vec<MgmtChannel>>("/api/channels").await {
                if !channels.is_empty() {
                    tables.push(OverviewTable {
                        title: "Channels".into(),
                        columns: vec![
                            "Channel".into(),
                            "User".into(),
                            "VHost".into(),
                            "Prefetch".into(),
                            "Unacked".into(),
                            "Consumers".into(),
                            "Confirm".into(),
                            "State".into(),
                        ],
                        rows: channels
                            .into_iter()
                            .take(50)
                            .map(|ch| {
                                vec![
                                    ch.name,
                                    ch.user,
                                    ch.vhost,
                                    ch.prefetch_count.to_string(),
                                    ch.messages_unacknowledged.to_string(),
                                    ch.consumer_count.to_string(),
                                    if ch.confirm { "yes" } else { "no" }.into(),
                                    ch.state,
                                ]
                            })
                            .collect(),
                        row_resource_ids: vec![],
                        row_highlights: vec![],
                    });
                }
            }
        }

        Ok(OverviewData {
            refreshed_at_ms: 0,
            latency_ms: 0,
            attention,
            stats,
            tables,
        })
    }

    async fn disconnect(&self) -> connector_sdk::Result<()> {
        if let Some(conn) = self.conn.write().await.take() {
            let _ = conn.close(200, "disconnect").await;
        }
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
}

#[async_trait]
impl ResourceDiscovery for RabbitMqConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let enc_vhost = urlencoding::encode(&self.vhost);
        let queues: Vec<MgmtQueue> = self.mgmt_get(&format!("/api/queues/{enc_vhost}")).await?;
        let exchanges: Vec<MgmtExchange> = self
            .mgmt_get(&format!("/api/exchanges/{enc_vhost}"))
            .await
            .unwrap_or_default();

        let mut all: Vec<Resource> = queues
            .into_iter()
            .map(|q| {
                let q_type = q.queue_type.unwrap_or_else(|| "classic".into());
                let kind = if q_type == "stream" {
                    ResourceKind::Stream
                } else {
                    ResourceKind::Queue
                };
                Resource {
                    id: ResourceId::new(format!("queue:{}", q.name)),
                    kind,
                    name: q.name,
                    parent: None,
                    metadata: BTreeMap::from([
                        ("queue_type".into(), serde_json::json!(q_type)),
                        ("messages".into(), serde_json::json!(q.messages)),
                        ("consumers".into(), serde_json::json!(q.consumers)),
                        ("durable".into(), serde_json::json!(q.durable)),
                        ("arguments".into(), serde_json::json!(q.arguments)),
                    ]),
                }
            })
            .collect();

        for ex in exchanges {
            let is_default = ex.name.is_empty();
            let is_builtin = is_default || ex.name.starts_with("amq.");
            all.push(Resource {
                id: ResourceId::new(format!("exchange:{}", ex.name)),
                kind: ResourceKind::Exchange,
                name: if is_default {
                    "(AMQP default)".into()
                } else {
                    ex.name
                },
                parent: None,
                metadata: BTreeMap::from([
                    ("type".into(), serde_json::json!(ex.kind)),
                    ("durable".into(), serde_json::json!(ex.durable)),
                    ("internal".into(), serde_json::json!(is_builtin)),
                ]),
            });
        }

        let limit = PageRequest::bounded(page.limit, 200);
        let offset: usize = page.cursor.as_deref().and_then(|c| c.parse().ok()).unwrap_or(0);
        let items: Vec<Resource> = all.iter().skip(offset).take(limit).cloned().collect();
        let next_cursor = if offset + items.len() < all.len() {
            Some((offset + items.len()).to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }

    async fn describe(&self, id: &ResourceId) -> connector_sdk::Result<ResourceDetails> {
        use connector_sdk::ConfigEntry;
        let mk_cfg = |name: String, value: String, source: &str| ConfigEntry {
            name,
            value: Some(value),
            source: source.into(),
            is_read_only: true,
            is_sensitive: false,
        };
        let is_exchange = id.as_str().starts_with("exchange:");
        let is_default_ex = id.as_str() == "exchange:";
        let raw_name = strip_prefix(id.as_str());
        let display_name = if is_default_ex {
            "(AMQP default)".to_string()
        } else {
            raw_name.to_string()
        };

        let mut attributes = BTreeMap::new();
        let mut children = Vec::new();
        let mut configs = Vec::new();
        let mut kind = if is_exchange {
            ResourceKind::Exchange
        } else {
            ResourceKind::Queue
        };

        if self.management_url.is_some() {
            let enc_vhost = urlencoding::encode(&self.vhost);
            if is_exchange {
                let api_name = if is_default_ex { "amq.default" } else { raw_name };
                let enc_ex = urlencoding::encode(api_name);
                if let Ok(ex) = self
                    .mgmt_get::<serde_json::Value>(&format!("/api/exchanges/{enc_vhost}/{enc_ex}"))
                    .await
                {
                    if let Some(t) = ex.get("type").and_then(|v| v.as_str()) {
                        attributes.insert("type".into(), serde_json::json!(t));
                        configs.push(mk_cfg("type".into(), t.into(), "broker"));
                    }
                    for key in ["durable", "auto_delete", "internal"] {
                        if let Some(b) = ex.get(key).and_then(|v| v.as_bool()) {
                            attributes.insert(key.into(), serde_json::json!(b));
                            configs.push(mk_cfg(key.into(), b.to_string(), "broker"));
                        }
                    }
                    if let Some(args) = ex.get("arguments").and_then(|v| v.as_object()) {
                        for (k, v) in args {
                            let val = v.as_str().map(String::from).unwrap_or_else(|| v.to_string());
                            configs.push(mk_cfg(k.clone(), val, "argument"));
                        }
                    }
                }
                if let Ok(bindings) = self
                    .mgmt_get::<Vec<serde_json::Value>>(&format!(
                        "/api/exchanges/{enc_vhost}/{enc_ex}/bindings/source"
                    ))
                    .await
                {
                    for (idx, b) in bindings.into_iter().enumerate() {
                        let dest = b.get("destination").and_then(|v| v.as_str()).unwrap_or("").to_string();
                        if dest.is_empty() {
                            continue;
                        }
                        let dest_type = b.get("destination_type").and_then(|v| v.as_str()).unwrap_or("queue").to_string();
                        let rk = b.get("routing_key").and_then(|v| v.as_str()).unwrap_or("").to_string();
                        children.push(Resource {
                            id: ResourceId::new(format!("binding:{idx}:{dest}")),
                            kind: ResourceKind::Binding,
                            name: dest.clone(),
                            parent: Some(id.clone()),
                            metadata: BTreeMap::from([
                                ("source".into(), serde_json::json!(display_name)),
                                ("destination".into(), serde_json::json!(dest)),
                                ("destination_type".into(), serde_json::json!(dest_type)),
                                ("routing_key".into(), serde_json::json!(rk)),
                            ]),
                        });
                    }
                }
            } else {
                let enc_q = urlencoding::encode(raw_name);
                if let Ok(q) = self
                    .mgmt_get::<serde_json::Value>(&format!("/api/queues/{enc_vhost}/{enc_q}"))
                    .await
                {
                    let q_type = q
                        .get("type")
                        .and_then(|v| v.as_str())
                        .unwrap_or("classic")
                        .to_string();
                    if q_type == "stream" {
                        kind = ResourceKind::Stream;
                    }
                    attributes.insert("type".into(), serde_json::json!(q_type));
                    configs.push(mk_cfg("type".into(), q_type, "broker"));
                    for key in ["messages_ready", "messages_unacknowledged", "messages", "consumers", "memory"] {
                        if let Some(n) = q.get(key).and_then(|v| v.as_u64()) {
                            attributes.insert(key.into(), serde_json::json!(n));
                        }
                    }
                    for key in ["state", "node"] {
                        if let Some(s) = q.get(key).and_then(|v| v.as_str()) {
                            attributes.insert(key.into(), serde_json::json!(s));
                        }
                    }
                    for key in ["durable", "auto_delete", "exclusive"] {
                        if let Some(b) = q.get(key).and_then(|v| v.as_bool()) {
                            attributes.insert(key.into(), serde_json::json!(b));
                            configs.push(mk_cfg(key.into(), b.to_string(), "broker"));
                        }
                    }
                    if let Some(args) = q.get("arguments").and_then(|v| v.as_object()) {
                        for (k, v) in args {
                            let val = v.as_str().map(String::from).unwrap_or_else(|| v.to_string());
                            configs.push(mk_cfg(k.clone(), val, "argument"));
                        }
                    }
                }
                if let Ok(bindings) = self
                    .mgmt_get::<Vec<serde_json::Value>>(&format!(
                        "/api/queues/{enc_vhost}/{enc_q}/bindings"
                    ))
                    .await
                {
                    for (idx, b) in bindings.into_iter().enumerate() {
                        let src = b.get("source").and_then(|v| v.as_str()).unwrap_or("");
                        let src_display = if src.is_empty() { "(AMQP default)" } else { src };
                        let rk = b.get("routing_key").and_then(|v| v.as_str()).unwrap_or("").to_string();
                        children.push(Resource {
                            id: ResourceId::new(format!("binding:{idx}:{src_display}")),
                            kind: ResourceKind::Binding,
                            name: src_display.to_string(),
                            parent: Some(id.clone()),
                            metadata: BTreeMap::from([
                                ("source".into(), serde_json::json!(src_display)),
                                ("destination".into(), serde_json::json!(display_name)),
                                ("destination_type".into(), serde_json::json!("queue")),
                                ("routing_key".into(), serde_json::json!(rk)),
                            ]),
                        });
                    }
                }
            }
        }

        Ok(ResourceDetails {
            resource: Resource {
                id: id.clone(),
                kind,
                name: display_name,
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
impl ResourceCreate for RabbitMqConnector {
    async fn create(&self, request: CreateResource) -> connector_sdk::Result<Resource> {
        let ch = self.channel().await?;
        let durable = request
            .options
            .get("durable")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        match request.kind {
            ResourceKind::Exchange => {
                let kind_str = request
                    .options
                    .get("type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("topic");
                let ex_kind = match kind_str {
                    "direct" => ExchangeKind::Direct,
                    "fanout" => ExchangeKind::Fanout,
                    "headers" => ExchangeKind::Headers,
                    _ => ExchangeKind::Topic,
                };
                ch.exchange_declare(
                    &request.name,
                    ex_kind,
                    ExchangeDeclareOptions {
                        durable,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
                Ok(Resource {
                    id: ResourceId::new(format!("exchange:{}", request.name)),
                    kind: ResourceKind::Exchange,
                    name: request.name,
                    parent: None,
                    metadata: BTreeMap::new(),
                })
            }
            _ => {
                ch.queue_declare(
                    &request.name,
                    QueueDeclareOptions {
                        durable,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
                Ok(Resource {
                    id: ResourceId::new(format!("queue:{}", request.name)),
                    kind: ResourceKind::Queue,
                    name: request.name,
                    parent: None,
                    metadata: BTreeMap::new(),
                })
            }
        }
    }
}

#[async_trait]
impl ResourceDelete for RabbitMqConnector {
    async fn delete(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let ch = self.channel().await?;
        let raw = id.as_str();
        if let Some(ex) = raw.strip_prefix("exchange:") {
            ch.exchange_delete(ex, ExchangeDeleteOptions::default())
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        } else {
            let q = strip_prefix(raw);
            ch.queue_delete(q, QueueDeleteOptions::default())
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        }
        Ok(())
    }
}

#[async_trait]
impl ResourcePurge for RabbitMqConnector {
    async fn purge(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let ch = self.channel().await?;
        let q = strip_prefix(id.as_str());
        ch.queue_purge(q, QueuePurgeOptions::default())
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl Publisher for RabbitMqConnector {
    async fn publish(
        &self,
        target: &ResourceId,
        message: NewMessage,
    ) -> connector_sdk::Result<PublishResult> {
        let ch = self.channel().await?;
        ch.confirm_select(ConfirmSelectOptions::default())
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let (exchange, routing_key) = if let Some(ex) = target.as_str().strip_prefix("exchange:") {
            let rk = message
                .key
                .as_deref()
                .map(|b| String::from_utf8_lossy(b).to_string())
                .unwrap_or_default();
            (ex.to_string(), rk)
        } else {
            (String::new(), strip_prefix(target.as_str()).to_string())
        };

        let mut ft = FieldTable::default();
        for h in &message.headers {
            ft.insert(
                ShortString::from(h.key.clone()),
                AMQPValue::LongString(String::from_utf8_lossy(&h.value).to_string().into()),
            );
        }
        let props = BasicProperties::default().with_headers(ft);

        let confirm = ch
            .basic_publish(
                &exchange,
                &routing_key,
                BasicPublishOptions::default(),
                &message.payload,
                props,
            )
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        if confirm.is_nack() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                "RabbitMQ broker nacked publish",
            ));
        }

        Ok(PublishResult {
            id: None,
            position: None,
            metadata: BTreeMap::new(),
        })
    }
}

#[derive(Deserialize)]
struct MgmtGetMessage {
    #[serde(default)]
    payload: String,
    #[serde(default)]
    payload_encoding: String,
    #[serde(default)]
    routing_key: String,
    #[serde(default)]
    properties: serde_json::Value,
}

fn mgmt_message_to_message(idx: usize, m: MgmtGetMessage) -> Message {
    use base64::Engine;
    let payload = if m.payload_encoding == "base64" {
        base64::engine::general_purpose::STANDARD
            .decode(m.payload.as_bytes())
            .unwrap_or_else(|_| m.payload.into_bytes())
    } else {
        m.payload.into_bytes()
    };
    let mut headers = Vec::new();
    if let Some(hdrs) = m.properties.get("headers").and_then(|v| v.as_object()) {
        for (k, v) in hdrs {
            let val_bytes = match v.as_str() {
                Some(s) => s.as_bytes().to_vec(),
                None => v.to_string().into_bytes(),
            };
            headers.push(Header {
                key: k.clone(),
                value: val_bytes,
            });
        }
    }
    let id = m
        .properties
        .get("message_id")
        .and_then(|v| v.as_str())
        .map(String::from)
        .or_else(|| Some(format!("mgmt-{idx}")));
    let timestamp = m
        .properties
        .get("timestamp")
        .and_then(|v| v.as_i64())
        .map(|t| t * 1000);
    Message {
        id,
        key: Some(m.routing_key.into_bytes()),
        headers,
        payload,
        timestamp,
        position: Some(MessagePosition::Opaque {
            value: format!("idx:{idx}"),
        }),
        metadata: BTreeMap::new(),
    }
}

#[async_trait]
impl Browser for RabbitMqConnector {
    fn browse_mode(&self) -> BrowseMode {
        BrowseMode::ReceiveAffectsDelivery
    }

    async fn browse(
        &self,
        source: &ResourceId,
        query: BrowseQuery,
    ) -> connector_sdk::Result<MessagePage> {
        let queue = strip_prefix(source.as_str());
        let limit = PageRequest::bounded(query.page.limit, 100);

        // Prefer Management HTTP API with ackmode="ack_requeue_true" so RabbitMQ
        // atomically peeks and requeues messages on the broker side without
        // leaving unacked deliveries on an AMQP channel.
        if self.management_url.is_some() {
            let enc_vhost = urlencoding::encode(&self.vhost);
            let enc_queue = urlencoding::encode(queue);
            let body = serde_json::json!({
                "count": limit,
                "ackmode": "ack_requeue_true",
                "encoding": "auto",
            });
            let mgmt_msgs: Vec<MgmtGetMessage> = self
                .mgmt_post(&format!("/api/queues/{enc_vhost}/{enc_queue}/get"), &body)
                .await?;
            let items = mgmt_msgs
                .into_iter()
                .enumerate()
                .map(|(idx, m)| mgmt_message_to_message(idx, m))
                .collect();
            return Ok(Page {
                items,
                next_cursor: None,
            });
        }

        let ch = self.channel().await?;
        let mut items = Vec::new();
        let mut last_tag = None;
        let mut get_err = None;

        for _ in 0..limit {
            match ch
                .basic_get(queue, BasicGetOptions { no_ack: false })
                .await
            {
                Ok(Some(get_res)) => {
                    last_tag = Some(get_res.delivery_tag);
                    items.push(delivery_to_message(&get_res.delivery));
                }
                Ok(None) => break,
                Err(e) => {
                    get_err = Some(ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()));
                    break;
                }
            }
        }

        // Always requeue all inspected deliveries so none are consumed or left unacked.
        if let Some(tag) = last_tag {
            let _ = ch
                .basic_nack(
                    tag,
                    BasicNackOptions {
                        multiple: true,
                        requeue: true,
                    },
                )
                .await;
        }

        if let Some(err) = get_err {
            return Err(err);
        }

        Ok(Page {
            items,
            next_cursor: None,
        })
    }
}

#[async_trait]
impl Tailer for RabbitMqConnector {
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
        let ch = self.channel().await?;
        let raw_id = source.as_str();
        let target_name = strip_prefix(raw_id).to_string();

        // Collect (exchange, routing_key) pairs to tap into a temporary exclusive queue
        // so Live Tail receives a non-destructive copy even while consumers are consuming.
        let bindings_to_tap: Vec<(String, String)> = if raw_id.starts_with("queue:") {
            if self.management_url.is_none() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "Management HTTP API URL is required to tail a RabbitMQ queue by its exchange bindings (or tail an exchange directly).",
                ));
            }
            let enc_vhost = urlencoding::encode(&self.vhost);
            let enc_queue = urlencoding::encode(&target_name);
            let q_bindings: Vec<MgmtBinding> = self
                .mgmt_get(&format!("/api/queues/{enc_vhost}/{enc_queue}/bindings"))
                .await?;
            let named: Vec<(String, String)> = q_bindings
                .into_iter()
                .filter(|b| !b.source.is_empty())
                .map(|b| (b.source, b.routing_key))
                .collect();
            if named.is_empty() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    format!(
                        "Queue '{target_name}' only uses the default exchange (''), which AMQP does not allow tapping. Bind '{target_name}' to a named exchange or tail the exchange directly."
                    ),
                ));
            }
            named
        } else {
            if target_name.is_empty() {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Cannot tail the RabbitMQ default exchange (''). Select a named exchange or a bound queue.",
                ));
            }
            vec![(target_name, "#".to_string())]
        };

        let q = ch
            .queue_declare(
                "",
                QueueDeclareOptions {
                    exclusive: true,
                    auto_delete: true,
                    durable: false,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        let temp_name = q.name().as_str().to_string();

        for (exchange, routing_key) in &bindings_to_tap {
            ch.queue_bind(
                &temp_name,
                exchange,
                routing_key,
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        }

        let mut consumer = ch
            .basic_consume(
                &temp_name,
                "streamhive-tail",
                BasicConsumeOptions {
                    no_ack: true,
                    exclusive: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let (tx, rx) = mpsc::channel(256);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();

        tokio::spawn(async move {
            let mut batch = Vec::new();
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            loop {
                tokio::select! {
                    _ = cancel_clone.cancelled() => {
                        let _ = ch.queue_delete(&temp_name, QueueDeleteOptions::default()).await;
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
                    maybe = consumer.next() => {
                        match maybe {
                            Some(Ok(delivery)) => {
                                let msg = delivery_to_message(&delivery);
                                if compiled.matches(&msg) {
                                    batch.push(msg);
                                }
                            }
                            _ => break,
                        }
                    }
                }
            }
        });

        Ok(TailHandle { rx, cancel })
    }
}

#[async_trait]
impl FailureStore for RabbitMqConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        let enc_vhost = urlencoding::encode(&self.vhost);
        let queues: Vec<MgmtQueue> = self.mgmt_get(&format!("/api/queues/{enc_vhost}")).await?;
        let queue_map: std::collections::HashMap<&str, &MgmtQueue> =
            queues.iter().map(|q| (q.name.as_str(), q)).collect();
        let mut seen = std::collections::HashSet::new();
        let mut dlqs = Vec::new();

        for q in &queues {
            if let Some(dlx) = q.arguments.get("x-dead-letter-exchange").and_then(|v| v.as_str()) {
                let target_q = q
                    .arguments
                    .get("x-dead-letter-routing-key")
                    .and_then(|v| v.as_str())
                    .map(String::from);
                let store_name = target_q.clone().unwrap_or_else(|| dlx.to_string());
                let store_id = format!("queue:{store_name}");
                if seen.insert(store_id.clone()) {
                    let count = queue_map.get(store_name.as_str()).map(|dq| dq.messages);
                    dlqs.push(FailureStoreInfo {
                        id: ResourceId::new(store_id),
                        name: format!("DLQ for {} (dlx: {dlx})", q.name),
                        target_resource: Some(ResourceId::new(format!("queue:{}", q.name))),
                        native: true,
                        count,
                    });
                }
            }
        }

        const DLQ_SUFFIXES: [&str; 6] = [".dlq", "-dlq", "_dlq", ".dead", "-dead", ".dlt"];
        for q in &queues {
            let lower = q.name.to_lowercase();
            if let Some(sfx) = DLQ_SUFFIXES.iter().find(|s| lower.ends_with(**s)) {
                let store_id = format!("queue:{}", q.name);
                if seen.insert(store_id.clone()) {
                    let base = &q.name[..q.name.len() - sfx.len()];
                    let target_resource = queue_map
                        .contains_key(base)
                        .then(|| ResourceId::new(format!("queue:{base}")));
                    dlqs.push(FailureStoreInfo {
                        id: ResourceId::new(store_id),
                        name: q.name.clone(),
                        target_resource,
                        native: false,
                        count: Some(q.messages),
                    });
                }
            }
        }

        Ok(dlqs)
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
            .map(|(idx, m)| FailedItem {
                reference: MessageRef {
                    id: m.id.clone().unwrap_or_else(|| idx.to_string()),
                    position: None,
                    receipt: None,
                },
                message: m,
                reason: Some("Dead-lettered".into()),
                error_detail: None,
                attempts: None,
                original_resource: None,
                metadata: BTreeMap::new(),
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
                "Target queue/exchange required for RabbitMQ DLQ retry",
            )
        })?;
        self.consume_dlq_items(store, items, Some(&target)).await
    }
}

impl RabbitMqConnector {
    async fn consume_dlq_items(
        &self,
        store: &ResourceId,
        items: &[MessageRef],
        republish_target: Option<&ResourceId>,
    ) -> connector_sdk::Result<Vec<ItemResult>> {
        let ch = self.channel().await?;
        let q = strip_prefix(store.as_str());
        let mut results = Vec::new();
        let wanted: std::collections::HashSet<&str> =
            items.iter().map(|i| i.id.as_str()).collect();
        let mut requeue_tags = Vec::new();

        for idx in 0..100 {
            let Some(get_res) = ch
                .basic_get(q, BasicGetOptions { no_ack: false })
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?
            else {
                break;
            };
            let msg = delivery_to_message(&get_res.delivery);
            let msg_id = msg.id.clone().unwrap_or_else(|| idx.to_string());
            let mgmt_fallback = format!("mgmt-{idx}");
            let matched = wanted.contains(msg_id.as_str())
                || wanted.contains(mgmt_fallback.as_str());
            if matched {
                let ref_id = if wanted.contains(msg_id.as_str()) {
                    msg_id
                } else {
                    mgmt_fallback
                };
                if let Some(target) = republish_target {
                    let pub_res = self
                        .publish(
                            target,
                            NewMessage {
                                key: msg.key,
                                headers: msg.headers,
                                payload: msg.payload,
                                attributes: BTreeMap::new(),
                            },
                        )
                        .await;
                    match pub_res {
                        Ok(_) => {
                            let _ = ch
                                .basic_ack(get_res.delivery_tag, BasicAckOptions { multiple: false })
                                .await;
                            results.push(ItemResult {
                                reference: MessageRef {
                                    id: ref_id,
                                    position: None,
                                    receipt: None,
                                },
                                outcome: ItemOutcome::Ok,
                            });
                        }
                        Err(e) => {
                            requeue_tags.push(get_res.delivery_tag);
                            results.push(ItemResult {
                                reference: MessageRef {
                                    id: ref_id,
                                    position: None,
                                    receipt: None,
                                },
                                outcome: ItemOutcome::Failed { error: e.message },
                            });
                        }
                    }
                } else {
                    let _ = ch
                        .basic_ack(get_res.delivery_tag, BasicAckOptions { multiple: false })
                        .await;
                    results.push(ItemResult {
                        reference: MessageRef {
                            id: ref_id,
                            position: None,
                            receipt: None,
                        },
                        outcome: ItemOutcome::Ok,
                    });
                }
            } else {
                requeue_tags.push(get_res.delivery_tag);
            }
            if results.len() >= wanted.len() {
                break;
            }
        }

        for tag in requeue_tags {
            let _ = ch
                .basic_nack(
                    tag,
                    BasicNackOptions {
                        multiple: false,
                        requeue: true,
                    },
                )
                .await;
        }
        Ok(results)
    }
}

#[async_trait]
impl TopologyProvider for RabbitMqConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        let nodes_raw: Vec<MgmtNode> = self.mgmt_get("/api/nodes").await?;
        let ov = self.mgmt_get::<MgmtOverview>("/api/overview").await.ok();
        let version = ov
            .as_ref()
            .map(|o| o.rabbitmq_version.clone())
            .filter(|v| !v.is_empty());
        let mgmt_host = self
            .management_url
            .as_deref()
            .and_then(|u| u.split("://").nth(1))
            .map(|rest| rest.split(['/', ':']).next().unwrap_or("127.0.0.1").to_string())
            .unwrap_or_else(|| "127.0.0.1".to_string());

        let nodes = nodes_raw
            .into_iter()
            .map(|n| {
                let endpoint = ov
                    .as_ref()
                    .and_then(|o| {
                        o.listeners
                            .iter()
                            .find(|l| {
                                l.node == n.name && (l.protocol == "amqp" || l.protocol == "amqp/ssl")
                            })
                            .map(|l| {
                                let host = if l.ip_address.is_empty()
                                    || l.ip_address == "::"
                                    || l.ip_address == "0.0.0.0"
                                {
                                    mgmt_host.as_str()
                                } else {
                                    l.ip_address.as_str()
                                };
                                format!("{host}:{}", l.port)
                            })
                    })
                    .or_else(|| self.management_url.clone());
                TopologyNode {
                    id: n.name.clone(),
                    name: Some(n.name),
                    endpoint,
                    role: Some(NodeRole::Broker),
                    health: if n.running {
                        Health::Healthy
                    } else {
                        Health::Unhealthy
                    },
                    version: version.clone(),
                    metadata: BTreeMap::from([
                        ("mem_used".into(), serde_json::json!(n.mem_used)),
                        ("uptime".into(), serde_json::json!(n.uptime)),
                    ]),
                }
            })
            .collect();
        Ok(Topology {
            kind: TopologyKind::Cluster,
            id: None,
            name: Some(format!("RabbitMQ ({})", self.vhost)),
            nodes,
            edges: vec![],
            metadata: BTreeMap::new(),
        })
    }
}

fn strip_prefix(raw: &str) -> &str {
    raw.strip_prefix("queue:")
        .or_else(|| raw.strip_prefix("exchange:"))
        .unwrap_or(raw)
}

fn delivery_to_message(d: &lapin::message::Delivery) -> Message {
    let mut headers = Vec::new();
    if let Some(ft) = d.properties.headers().as_ref() {
        for (k, v) in ft.inner() {
            headers.push(Header {
                key: k.to_string(),
                value: format!("{v:?}").into_bytes(),
            });
        }
    }
    Message {
        id: d
            .properties
            .message_id()
            .as_ref()
            .map(|s| s.to_string())
            .or_else(|| Some(d.delivery_tag.to_string())),
        key: Some(d.routing_key.as_str().as_bytes().to_vec()),
        headers,
        payload: d.data.clone(),
        timestamp: d.properties.timestamp().map(|t| (t as i64) * 1000),
        position: Some(MessagePosition::Opaque {
            value: format!("tag:{}", d.delivery_tag),
        }),
        metadata: BTreeMap::new(),
    }
}
