use async_trait::async_trait;
use connector_sdk::{
    AttentionItem, BrokerDetails, BrowseCapability, BrowseMode, BrowseQuery, BrowseStart, Browser,
    CapabilitySet, CompiledTailFilter, ConfigEntry, ConfigField, ConfigSchema, ConnectionInfo,
    Connector, ConnectorConfig,
    ConnectorError, ConnectorErrorKind, ConnectorFactory, ConnectorMetadata, ConsumerGroupDetails,
    ConsumerGroupMember, ConsumerGroupPartitionOffset, ConsumerGroupSummary, CreateResource,
    FailedItem, FailedPage, FailureMapping, FailureStore, FailureStoreInfo, FieldKind,
    FilterCapability, Header, Health, ItemOutcome, ItemResult, Message, MessagePage,
    MessagePosition, MessageRef, NewMessage, NodeRole, OffsetResetTarget, OverviewData,
    OverviewStat, OverviewTable, Page, PageRequest, PublishResult, Publisher, RegisterSchemaRequest,
    RegisterSchemaResult, ResetOffsetsRequest, Resource, ResourceCreate, ResourceDelete,
    ResourceDetails, ResourceDiscovery, ResourceId, ResourceKind, ResourcePage, ResourcePurge,
    ResourceUpdate, RetryOptions, SchemaDetails, SchemaFormat, SchemaReference, SchemaRegistry,
    SchemaSummary, Secrets, StartPoint, StartPointKind, TailCapability, TailEvent, TailHandle,
    TailMode, TailOptions, Tailer, Topology, TopologyKind, TopologyNode, TopologyProvider,
    UpdateResource,
};
use rdkafka::{
    admin::{
        AdminClient, AdminOptions, AlterConfig, ConfigSource, NewPartitions, NewTopic,
        ResourceSpecifier, TopicReplication,
    },
    client::DefaultClientContext,
    config::ClientConfig,
    consumer::{BaseConsumer, CommitMode, Consumer, StreamConsumer},
    message::{Headers, Message as KafkaMessage, OwnedHeaders},
    producer::{FutureProducer, FutureRecord},
    Offset, TopicPartitionList,
};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const OP_TIMEOUT: Duration = Duration::from_secs(10);

pub struct KafkaConnectorFactory;

#[async_trait]
impl ConnectorFactory for KafkaConnectorFactory {
    fn kind(&self) -> &'static str {
        "kafka"
    }

    fn display_name(&self) -> &'static str {
        "Apache Kafka"
    }

    fn config_schema(&self) -> ConfigSchema {
        ConfigSchema {
            fields: vec![
                ConfigField {
                    key: "bootstrap_servers".into(),
                    label: "Bootstrap Servers".into(),
                    kind: FieldKind::StringList,
                    required: true,
                    default_value: Some(serde_json::json!(["127.0.0.1:9092"])),
                    placeholder: Some("kafka-1:9092, kafka-2:9092".into()),
                    options: vec![],
                    help: Some("Initial cluster contact points".into()),
                },
                ConfigField {
                    key: "security_protocol".into(),
                    label: "Security Protocol".into(),
                    kind: FieldKind::Select,
                    required: false,
                    default_value: Some(serde_json::json!("PLAINTEXT")),
                    placeholder: None,
                    options: vec![
                        "PLAINTEXT".into(),
                        "SSL".into(),
                        "SASL_PLAINTEXT".into(),
                        "SASL_SSL".into(),
                    ],
                    help: None,
                },
                ConfigField {
                    key: "sasl_mechanism".into(),
                    label: "SASL Mechanism".into(),
                    kind: FieldKind::Select,
                    required: false,
                    default_value: Some(serde_json::json!("PLAIN")),
                    placeholder: None,
                    options: vec!["PLAIN".into(), "SCRAM-SHA-256".into(), "SCRAM-SHA-512".into()],
                    help: None,
                },
                ConfigField {
                    key: "username".into(),
                    label: "SASL Username".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: None,
                    placeholder: None,
                    options: vec![],
                    help: None,
                },
                ConfigField {
                    key: "password".into(),
                    label: "SASL Password".into(),
                    kind: FieldKind::Secret,
                    required: false,
                    default_value: None,
                    placeholder: None,
                    options: vec![],
                    help: None,
                },
                ConfigField {
                    key: "schema_registry_url".into(),
                    label: "Schema Registry URL".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: None,
                    placeholder: Some("http://127.0.0.1:8081".into()),
                    options: vec![],
                    help: Some("Optional Confluent / Redpanda Schema Registry endpoint".into()),
                },
            ],
        }
    }

    async fn connect(
        &self,
        config: &ConnectorConfig,
        secrets: &Secrets,
    ) -> connector_sdk::Result<Arc<dyn Connector>> {
        let bootstrap = extract_bootstrap(config)?;
        let protocol = config
            .settings
            .get("security_protocol")
            .and_then(|v| v.as_str())
            .unwrap_or("PLAINTEXT")
            .to_string();
        let sasl_mech = config
            .settings
            .get("sasl_mechanism")
            .and_then(|v| v.as_str())
            .unwrap_or("PLAIN")
            .to_string();
        let username = config
            .settings
            .get("username")
            .and_then(|v| v.as_str())
            .map(String::from);
        let password = secrets.get("password").map(String::from);
        let schema_registry_url = config
            .settings
            .get("schema_registry_url")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.trim_end_matches('/').to_string());

        let conn = KafkaConnector::new(
            bootstrap,
            protocol,
            sasl_mech,
            username,
            password,
            schema_registry_url,
            config.failure_mappings.clone(),
        )?;
        Ok(Arc::new(conn))
    }
}

fn extract_bootstrap(config: &ConnectorConfig) -> connector_sdk::Result<String> {
    if let Some(arr) = config
        .settings
        .get("bootstrap_servers")
        .and_then(|v| v.as_array())
    {
        let joined: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
        if !joined.is_empty() {
            return Ok(joined.join(","));
        }
    }
    if let Some(s) = config
        .settings
        .get("bootstrap_servers")
        .and_then(|v| v.as_str())
    {
        if !s.trim().is_empty() {
            return Ok(s.trim().to_string());
        }
    }
    Err(ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        "At least one bootstrap server is required",
    ))
}

pub struct KafkaConnector {
    bootstrap: String,
    protocol: String,
    sasl_mech: String,
    username: Option<String>,
    password: Option<String>,
    schema_registry_url: Option<String>,
    http: reqwest::Client,
    failure_mappings: Vec<FailureMapping>,
    admin: AdminClient<DefaultClientContext>,
    producer: FutureProducer,
}

impl KafkaConnector {
    fn base_config(&self) -> ClientConfig {
        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", &self.bootstrap);
        cfg.set("security.protocol", &self.protocol);
        if self.protocol.starts_with("SASL") {
            cfg.set("sasl.mechanism", &self.sasl_mech);
            if let Some(ref u) = self.username {
                cfg.set("sasl.username", u);
            }
            if let Some(ref p) = self.password {
                cfg.set("sasl.password", p);
            }
        }
        cfg
    }

    pub fn new(
        bootstrap: String,
        protocol: String,
        sasl_mech: String,
        username: Option<String>,
        password: Option<String>,
        schema_registry_url: Option<String>,
        failure_mappings: Vec<FailureMapping>,
    ) -> connector_sdk::Result<Self> {
        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", &bootstrap);
        cfg.set("security.protocol", &protocol);
        if protocol.starts_with("SASL") {
            cfg.set("sasl.mechanism", &sasl_mech);
            if let Some(ref u) = username {
                cfg.set("sasl.username", u);
            }
            if let Some(ref p) = password {
                cfg.set("sasl.password", p);
            }
        }
        let admin: AdminClient<DefaultClientContext> = cfg
            .create()
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        let producer: FutureProducer = cfg
            .create()
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;

        let http = reqwest::Client::builder()
            .timeout(OP_TIMEOUT)
            .build()
            .unwrap_or_default();

        Ok(Self {
            bootstrap,
            protocol,
            sasl_mech,
            username,
            password,
            schema_registry_url,
            http,
            failure_mappings,
            admin,
            producer,
        })
    }

    fn standalone_consumer(&self) -> connector_sdk::Result<BaseConsumer> {
        let mut cfg = self.base_config();
        cfg.set("group.id", format!("streamhive-ro-{}", uuid::Uuid::new_v4()));
        cfg.set("enable.auto.commit", "false");
        cfg.set("auto.offset.reset", "earliest");
        cfg.create()
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))
    }

    fn standalone_stream_consumer(&self) -> connector_sdk::Result<StreamConsumer> {
        let mut cfg = self.base_config();
        cfg.set("group.id", format!("streamhive-tail-{}", uuid::Uuid::new_v4()));
        cfg.set("enable.auto.commit", "false");
        cfg.set("auto.offset.reset", "latest");
        cfg.create()
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))
    }
}

#[async_trait]
impl Connector for KafkaConnector {
    fn metadata(&self) -> ConnectorMetadata {
        ConnectorMetadata {
            kind: "kafka".into(),
            display_name: "Apache Kafka".into(),
            version: None,
        }
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            resource_discovery: true,
            resource_create: true,
            resource_update: true,
            resource_delete: true,
            resource_purge: true,
            publish: true,
            browse: Some(BrowseCapability {
                mode: BrowseMode::ReadOnly,
                max_page_size: 200,
                seek_offset: true,
                seek_timestamp: true,
            }),
            tail: Some(TailCapability {
                mode: TailMode::ReadOnly,
                start_points: vec![
                    StartPointKind::Latest,
                    StartPointKind::Earliest,
                    StartPointKind::Offset,
                    StartPointKind::Timestamp,
                ],
                partitions: true,
                filters: FilterCapability {
                    key: true,
                    headers: true,
                    payload_text: true,
                    payload_regex: true,
                    json_field: false,
                },
            }),
            delivery_control: false,
            consumer_groups: true,
            failure_store: true,
            topology: true,
            jobs: false,
            schemas: self.schema_registry_url.is_some(),
        }
    }

    async fn test(&self) -> connector_sdk::Result<ConnectionInfo> {
        let consumer = self.standalone_consumer()?;
        let meta = tokio::task::spawn_blocking(move || consumer.fetch_metadata(None, OP_TIMEOUT))
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))?
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;

        Ok(ConnectionInfo {
            status: "connected".into(),
            version: None,
            details: BTreeMap::from([
                ("brokers".into(), serde_json::json!(meta.brokers().len())),
                ("topics".into(), serde_json::json!(meta.topics().len())),
            ]),
        })
    }

    async fn overview(&self) -> connector_sdk::Result<OverviewData> {
        let consumer = self.standalone_consumer()?;
        let dlq_map: BTreeMap<String, String> = self
            .failure_mappings
            .iter()
            .map(|m| (m.target.clone(), m.source.clone()))
            .collect();

        let (mut stats, tables, mut attention, first_broker_id) = tokio::task::spawn_blocking(move || {
            let meta = consumer
                .fetch_metadata(None, OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;

            let group_count = consumer
                .fetch_group_list(None, OP_TIMEOUT)
                .map(|g| g.groups().len())
                .unwrap_or(0);

            let broker_count = meta.brokers().len();
            let first_broker_id = meta.brokers().first().map(|b| b.id());
            let orig_id = meta.orig_broker_id();
            let mut total_partitions = 0usize;
            let mut online_partitions = 0usize;
            let mut urp = 0usize;
            let mut total_replicas = 0usize;
            let mut in_sync_replicas = 0usize;
            let mut user_topics = 0usize;
            let mut topic_rows: Vec<(usize, String, Vec<String>, Option<String>)> = Vec::new();
            let mut attention: Vec<AttentionItem> = Vec::new();

            let mut leaders_per_broker: BTreeMap<i32, usize> = BTreeMap::new();
            let mut replicas_per_broker: BTreeMap<i32, usize> = BTreeMap::new();
            for b in meta.brokers() {
                leaders_per_broker.insert(b.id(), 0);
                replicas_per_broker.insert(b.id(), 0);
            }

            for t in meta.topics() {
                let is_internal = is_internal_topic(t.name());
                if !is_internal {
                    user_topics += 1;
                }
                let mut t_urp = 0usize;
                let mut t_off = 0usize;
                let mut rf = 0usize;
                for p in t.partitions() {
                    total_partitions += 1;
                    if p.leader() >= 0 {
                        online_partitions += 1;
                        *leaders_per_broker.entry(p.leader()).or_insert(0) += 1;
                    } else {
                        t_off += 1;
                    }
                    let reps = p.replicas().len();
                    rf = rf.max(reps);
                    let isr = p.isr().len();
                    total_replicas += reps;
                    in_sync_replicas += isr;
                    if isr < reps {
                        urp += 1;
                        t_urp += 1;
                    }
                    for &r in p.replicas() {
                        *replicas_per_broker.entry(r).or_insert(0) += 1;
                    }
                }
                if t_off > 0 || t_urp > 0 {
                    attention.push(AttentionItem {
                        resource_id: if is_internal { None } else { Some(t.name().to_string()) },
                        title: format!("Topic '{}'", t.name()),
                        detail: format!("{t_off} offline partition(s), {t_urp} under-replicated"),
                        severity: if t_off > 0 { "error" } else { "warn" }.into(),
                        target_tab: Some("messages".into()),
                    });
                }
                if !is_internal {
                    let dlq = dlq_map.get(t.name()).cloned().unwrap_or_else(|| "—".into());
                    let highlight = if t_off > 0 {
                        Some("error".into())
                    } else if t_urp > 0 {
                        Some("warn".into())
                    } else {
                        None
                    };
                    topic_rows.push((
                        t.partitions().len(),
                        t.name().to_string(),
                        vec![
                            t.name().to_string(),
                            t.partitions().len().to_string(),
                            rf.to_string(),
                            t_off.to_string(),
                            t_urp.to_string(),
                            dlq,
                        ],
                        highlight,
                    ));
                }
            }

            topic_rows.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
            let top_topics = topic_rows.into_iter().take(50).collect::<Vec<_>>();

            let offline_partitions = total_partitions.saturating_sub(online_partitions);
            let out_of_sync = total_replicas.saturating_sub(in_sync_replicas);
            let avg_leaders = if broker_count > 0 {
                online_partitions as f64 / broker_count as f64
            } else {
                0.0
            };
            let avg_parts = if broker_count > 0 {
                total_replicas as f64 / broker_count as f64
            } else {
                0.0
            };

            let stats = vec![
                OverviewStat {
                    label: "Broker Count".into(),
                    value: broker_count.to_string(),
                    tone: Some("info".into()),
                },
                OverviewStat {
                    label: "Connected Broker".into(),
                    value: orig_id.to_string(),
                    tone: None,
                },
                OverviewStat {
                    label: "Topics".into(),
                    value: user_topics.to_string(),
                    tone: None,
                },
                OverviewStat {
                    label: "Consumer Groups".into(),
                    value: group_count.to_string(),
                    tone: None,
                },
                OverviewStat {
                    label: "Partitions Online".into(),
                    value: format!("{online_partitions} of {total_partitions}"),
                    tone: Some(if offline_partitions == 0 { "ok" } else { "warn" }.into()),
                },
                OverviewStat {
                    label: "Offline Partitions".into(),
                    value: offline_partitions.to_string(),
                    tone: Some(if offline_partitions == 0 { "ok" } else { "error" }.into()),
                },
                OverviewStat {
                    label: "URP".into(),
                    value: urp.to_string(),
                    tone: Some(if urp == 0 { "ok" } else { "warn" }.into()),
                },
                OverviewStat {
                    label: "In Sync Replicas".into(),
                    value: format!("{in_sync_replicas} of {total_replicas}"),
                    tone: Some(if out_of_sync == 0 { "ok" } else { "warn" }.into()),
                },
                OverviewStat {
                    label: "Out Of Sync Replicas".into(),
                    value: out_of_sync.to_string(),
                    tone: Some(if out_of_sync == 0 { "ok" } else { "error" }.into()),
                },
            ];

            let mut rows = Vec::new();
            let mut broker_ids: Vec<Option<String>> = Vec::new();
            for b in meta.brokers() {
                let leaders = *leaders_per_broker.get(&b.id()).unwrap_or(&0);
                let parts = *replicas_per_broker.get(&b.id()).unwrap_or(&0);
                let leader_skew = if avg_leaders > 0.0 {
                    format!("{:+.2}%", ((leaders as f64 - avg_leaders) / avg_leaders) * 100.0)
                } else {
                    "—".into()
                };
                let part_skew = if avg_parts > 0.0 {
                    format!("{:+.2}%", ((parts as f64 - avg_parts) / avg_parts) * 100.0)
                } else {
                    "—".into()
                };
                rows.push(vec![
                    b.id().to_string(),
                    b.host().to_string(),
                    b.port().to_string(),
                    leaders.to_string(),
                    leader_skew,
                    parts.to_string(),
                    part_skew,
                ]);
                broker_ids.push(Some(format!("broker:{}", b.id())));
            }
            let mut paired: Vec<_> = rows.into_iter().zip(broker_ids).collect();
            paired.sort_by(|a, b| a.0[0].cmp(&b.0[0]));
            let (rows, broker_ids): (Vec<_>, Vec<_>) = paired.into_iter().unzip();

            let tables = vec![OverviewTable {
                title: "Brokers".into(),
                columns: vec![
                    "Broker ID".into(),
                    "Host".into(),
                    "Port".into(),
                    "Leaders".into(),
                    "Leader Skew".into(),
                    "Online Partitions".into(),
                    "Partitions Skew".into(),
                ],
                rows,
                row_resource_ids: broker_ids,
                row_highlights: vec![],
            }];

            let _ = top_topics;

            Ok::<_, ConnectorError>((stats, tables, attention, first_broker_id))
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))??;

        if let Some(bid) = first_broker_id {
            if let Ok(cfgs) = self
                .admin
                .describe_configs(
                    &[ResourceSpecifier::Broker(bid)],
                    &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)),
                )
                .await
            {
                if let Some(Ok(cfg_res)) = cfgs.into_iter().next() {
                    if let Some(ver) = cfg_res
                        .get("inter.broker.protocol.version")
                        .and_then(|e| e.value.clone())
                    {
                        stats.insert(
                            2,
                            OverviewStat {
                                label: "Protocol Version".into(),
                                value: ver,
                                tone: Some("info".into()),
                            },
                        );
                    }
                    if let Some(rf) = cfg_res
                        .get("default.replication.factor")
                        .and_then(|e| e.value.clone())
                    {
                        stats.push(OverviewStat {
                            label: "Default Replication".into(),
                            value: rf,
                            tone: None,
                        });
                    }
                    if let Some(min_isr) = cfg_res
                        .get("min.insync.replicas")
                        .and_then(|e| e.value.clone())
                    {
                        stats.push(OverviewStat {
                            label: "Min ISR".into(),
                            value: min_isr,
                            tone: None,
                        });
                    }
                    if let Some(ret_h) = cfg_res
                        .get("log.retention.hours")
                        .and_then(|e| e.value.clone())
                    {
                        stats.push(OverviewStat {
                            label: "Log Retention".into(),
                            value: format!("{ret_h}h"),
                            tone: None,
                        });
                    }
                }
            }
        }

        attention.truncate(5);
        Ok(OverviewData {
            refreshed_at_ms: 0,
            latency_ms: 0,
            attention,
            stats,
            tables,
        })
    }

    async fn disconnect(&self) -> connector_sdk::Result<()> {
        Ok(())
    }

    async fn list_consumer_groups(&self) -> connector_sdk::Result<Vec<ConsumerGroupSummary>> {
        let consumer = self.standalone_consumer()?;
        tokio::task::spawn_blocking(move || {
            let list = consumer
                .fetch_group_list(None, OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let mut groups: Vec<ConsumerGroupSummary> = list
                .groups()
                .iter()
                .map(|g| ConsumerGroupSummary {
                    id: g.name().to_string(),
                    state: g.state().to_string(),
                    protocol_type: g.protocol_type().to_string(),
                    members: g.members().len(),
                })
                .collect();
            groups.sort_by(|a, b| a.id.cmp(&b.id));
            Ok(groups)
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))?
    }

    async fn describe_consumer_group(
        &self,
        group_id: &str,
    ) -> connector_sdk::Result<ConsumerGroupDetails> {
        let mut cfg = self.base_config();
        cfg.set("group.id", group_id);
        cfg.set("enable.auto.commit", "false");
        let group_consumer: BaseConsumer = cfg
            .create()
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        let gid = group_id.to_string();

        tokio::task::spawn_blocking(move || {
            let list = group_consumer
                .fetch_group_list(Some(&gid), OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let grp = list.groups().first().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    format!("Consumer group '{gid}' not found"),
                )
            })?;

            let members: Vec<ConsumerGroupMember> = grp
                .members()
                .iter()
                .map(|m| ConsumerGroupMember {
                    member_id: m.id().to_string(),
                    client_id: m.client_id().to_string(),
                    client_host: m.client_host().to_string(),
                    assignments: m
                        .assignment()
                        .map(|a| vec![format!("{} bytes", a.len())])
                        .unwrap_or_default(),
                })
                .collect();

            // Fetch committed offsets across user topics
            let meta = group_consumer
                .fetch_metadata(None, OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let mut tpl = TopicPartitionList::new();
            for t in meta.topics() {
                if is_internal_topic(t.name()) {
                    continue;
                }
                for p in t.partitions() {
                    let _ = tpl.add_partition(t.name(), p.id());
                }
            }
            let committed = group_consumer
                .committed_offsets(tpl, OP_TIMEOUT)
                .unwrap_or_else(|_| TopicPartitionList::new());

            let mut offsets = Vec::new();
            for elem in committed.elements() {
                if let Offset::Offset(comm) = elem.offset() {
                    let (low, high) = group_consumer
                        .fetch_watermarks(elem.topic(), elem.partition(), OP_TIMEOUT)
                        .unwrap_or((0, 0));
                    offsets.push(ConsumerGroupPartitionOffset {
                        topic: elem.topic().to_string(),
                        partition: elem.partition(),
                        committed_offset: Some(comm),
                        earliest_offset: low,
                        latest_offset: high,
                        lag: Some((high - comm).max(0)),
                    });
                }
            }
            offsets.sort_by(|a, b| a.topic.cmp(&b.topic).then(a.partition.cmp(&b.partition)));

            Ok(ConsumerGroupDetails {
                id: grp.name().to_string(),
                state: grp.state().to_string(),
                protocol_type: grp.protocol_type().to_string(),
                protocol: grp.protocol().to_string(),
                members,
                offsets,
            })
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))?
    }

    async fn delete_consumer_group(&self, group_id: &str) -> connector_sdk::Result<()> {
        let res = self
            .admin
            .delete_groups(
                &[group_id],
                &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)),
            )
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        for r in res {
            if let Err((_, code)) = r {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Broker,
                    format!("Failed to delete consumer group: {code}"),
                ));
            }
        }
        Ok(())
    }

    async fn reset_consumer_group_offsets(
        &self,
        group_id: &str,
        request: ResetOffsetsRequest,
    ) -> connector_sdk::Result<()> {
        let mut cfg = self.base_config();
        cfg.set("group.id", group_id);
        cfg.set("enable.auto.commit", "false");
        let group_consumer: BaseConsumer = cfg
            .create()
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;

        tokio::task::spawn_blocking(move || {
            let meta = group_consumer
                .fetch_metadata(Some(&request.topic), OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let topic = meta.topics().first().ok_or_else(|| {
                ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found")
            })?;

            let mut tpl = TopicPartitionList::new();
            for p in topic.partitions() {
                if let Some(req_p) = request.partition {
                    if p.id() != req_p {
                        continue;
                    }
                }
                let (low, high) = group_consumer
                    .fetch_watermarks(&request.topic, p.id(), OP_TIMEOUT)
                    .unwrap_or((0, 0));
                let target_offset = match request.target {
                    OffsetResetTarget::Earliest => low,
                    OffsetResetTarget::Latest => high,
                    OffsetResetTarget::Offset { offset } => offset.clamp(low, high),
                    OffsetResetTarget::Timestamp { timestamp_ms } => {
                        let mut ts_tpl = TopicPartitionList::new();
                        let _ = ts_tpl.add_partition_offset(
                            &request.topic,
                            p.id(),
                            Offset::Offset(timestamp_ms),
                        );
                        group_consumer
                            .offsets_for_times(ts_tpl, OP_TIMEOUT)
                            .ok()
                            .and_then(|res| {
                                res.elements().into_iter().next().and_then(|e| match e.offset() {
                                    Offset::Offset(o) => Some(o),
                                    _ => None,
                                })
                            })
                            .unwrap_or(high)
                    }
                };
                let _ = tpl.add_partition_offset(
                    &request.topic,
                    p.id(),
                    Offset::Offset(target_offset),
                );
            }

            if tpl.count() == 0 {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "No matching partitions found",
                ));
            }
            group_consumer
                .commit(&tpl, CommitMode::Sync)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            Ok(())
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))?
    }

    async fn describe_broker(&self, broker_id: &str) -> connector_sdk::Result<BrokerDetails> {
        let raw_id = broker_id.strip_prefix("broker:").unwrap_or(broker_id);
        let bid: i32 = raw_id.parse().map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!("Invalid Kafka broker ID '{broker_id}'"),
            )
        })?;

        let consumer = self.standalone_consumer()?;
        let (host, port, metrics) = tokio::task::spawn_blocking(move || {
            let meta = consumer
                .fetch_metadata(None, OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let broker = meta
                .brokers()
                .iter()
                .find(|b| b.id() == bid)
                .ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::NotFound,
                        format!("Broker {bid} not found"),
                    )
                })?;
            let mut leaders = 0usize;
            let mut replicas = 0usize;
            let mut isr_count = 0usize;
            for t in meta.topics() {
                for p in t.partitions() {
                    if p.leader() == bid {
                        leaders += 1;
                    }
                    if p.replicas().contains(&bid) {
                        replicas += 1;
                    }
                    if p.isr().contains(&bid) {
                        isr_count += 1;
                    }
                }
            }
            let metrics = BTreeMap::from([
                ("leaders".into(), serde_json::json!(leaders)),
                ("online_partitions".into(), serde_json::json!(replicas)),
                ("in_sync_replicas".into(), serde_json::json!(isr_count)),
                ("total_brokers".into(), serde_json::json!(meta.brokers().len())),
            ]);
            Ok::<_, ConnectorError>((broker.host().to_string(), broker.port() as u16, metrics))
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))??;

        let cfgs = self
            .admin
            .describe_configs(
                &[ResourceSpecifier::Broker(bid)],
                &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)),
            )
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let mut configs = Vec::new();
        if let Some(Ok(cfg_res)) = cfgs.into_iter().next() {
            for e in cfg_res.entries {
                configs.push(ConfigEntry {
                    name: e.name,
                    value: if e.is_sensitive {
                        Some("••••••••".into())
                    } else {
                        e.value
                    },
                    source: format!("{:?}", e.source),
                    is_read_only: e.is_read_only,
                    is_sensitive: e.is_sensitive,
                });
            }
            configs.sort_by(|a, b| a.name.cmp(&b.name));
        }

        Ok(BrokerDetails {
            id: bid.to_string(),
            host: Some(host),
            port: Some(port),
            metrics,
            configs,
        })
    }

    async fn update_broker_config(
        &self,
        broker_id: &str,
        configs: BTreeMap<String, String>,
    ) -> connector_sdk::Result<()> {
        let raw_id = broker_id.strip_prefix("broker:").unwrap_or(broker_id);
        let bid: i32 = raw_id.parse().map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!("Invalid Kafka broker ID '{broker_id}'"),
            )
        })?;

        // Preserve existing dynamic broker overrides so AlterConfigs doesn't reset them
        let mut merged = BTreeMap::new();
        if let Ok(cfgs) = self
            .admin
            .describe_configs(
                &[ResourceSpecifier::Broker(bid)],
                &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)),
            )
            .await
        {
            if let Some(Ok(cfg_res)) = cfgs.into_iter().next() {
                for e in cfg_res.entries {
                    if matches!(
                        e.source,
                        ConfigSource::DynamicBroker | ConfigSource::DynamicDefaultBroker
                    ) {
                        if let Some(v) = e.value {
                            merged.insert(e.name, v);
                        }
                    }
                }
            }
        }
        for (k, v) in configs {
            merged.insert(k, v);
        }

        let mut alter = AlterConfig::new(ResourceSpecifier::Broker(bid));
        for (k, v) in &merged {
            alter = alter.set(k, v);
        }
        let res = self
            .admin
            .alter_configs(&[alter], &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)))
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        for r in res {
            if let Err((_, code)) = r {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Broker,
                    format!("Failed to alter broker config: {code}"),
                ));
            }
        }
        self.wait_for_configs(&ResourceSpecifier::Broker(bid), &merged)
            .await;
        Ok(())
    }

    fn as_resource_discovery(&self) -> Option<&dyn ResourceDiscovery> {
        Some(self)
    }
    fn as_resource_create(&self) -> Option<&dyn ResourceCreate> {
        Some(self)
    }
    fn as_resource_update(&self) -> Option<&dyn ResourceUpdate> {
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
        self.schema_registry_url.as_ref().map(|_| self as &dyn SchemaRegistry)
    }
}

#[async_trait]
impl ResourceDiscovery for KafkaConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let consumer = self.standalone_consumer()?;
        let limit = PageRequest::bounded(page.limit, 200);
        let offset: usize = page
            .cursor
            .as_deref()
            .and_then(|c| c.parse().ok())
            .unwrap_or(0);

        let all = tokio::task::spawn_blocking(move || {
            let meta = consumer
                .fetch_metadata(None, OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let mut items: Vec<Resource> = meta
                .topics()
                .iter()
                .map(|t| Resource {
                    id: ResourceId::new(t.name()),
                    kind: ResourceKind::Topic,
                    name: t.name().to_string(),
                    parent: None,
                    metadata: BTreeMap::from([
                        (
                            "partitions".into(),
                            serde_json::json!(t.partitions().len()),
                        ),
                        (
                            "internal".into(),
                            serde_json::json!(is_internal_topic(t.name())),
                        ),
                    ]),
                })
                .collect();
            items.sort_by(|a, b| a.name.cmp(&b.name));
            Ok::<_, ConnectorError>(items)
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))??;

        let slice: Vec<Resource> = all.iter().skip(offset).take(limit).cloned().collect();
        let next_cursor = if offset + slice.len() < all.len() {
            Some((offset + slice.len()).to_string())
        } else {
            None
        };
        Ok(Page {
            items: slice,
            next_cursor,
        })
    }

    async fn describe(&self, id: &ResourceId) -> connector_sdk::Result<ResourceDetails> {
        let consumer = self.standalone_consumer()?;
        let topic_name = id.as_str().to_string();
        let tname_clone = topic_name.clone();
        let mut details = tokio::task::spawn_blocking(move || {
            let meta = consumer
                .fetch_metadata(Some(&tname_clone), OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let topic = meta
                .topics()
                .first()
                .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found"))?;
            let mut rf = 0usize;
            let mut urp = 0usize;
            let mut total_replicas = 0usize;
            let mut in_sync_replicas = 0usize;
            let children: Vec<Resource> = topic
                .partitions()
                .iter()
                .map(|p| {
                    let reps = p.replicas().len();
                    let isr = p.isr().len();
                    rf = rf.max(reps);
                    total_replicas += reps;
                    in_sync_replicas += isr;
                    if isr < reps {
                        urp += 1;
                    }
                    let (low, high) = consumer
                        .fetch_watermarks(&tname_clone, p.id(), OP_TIMEOUT)
                        .unwrap_or((0, 0));
                    Resource {
                        id: ResourceId::new(format!("{tname_clone}:{}", p.id())),
                        kind: ResourceKind::Partition,
                        name: format!("partition-{}", p.id()),
                        parent: Some(ResourceId::new(&tname_clone)),
                        metadata: BTreeMap::from([
                            ("leader".into(), serde_json::json!(p.leader())),
                            ("replicas".into(), serde_json::json!(p.replicas())),
                            ("isr".into(), serde_json::json!(p.isr())),
                            ("earliest_offset".into(), serde_json::json!(low)),
                            ("latest_offset".into(), serde_json::json!(high)),
                        ]),
                    }
                })
                .collect();
            let topic_type = if is_internal_topic(&tname_clone) {
                "Internal"
            } else {
                "External"
            };
            Ok::<_, ConnectorError>(ResourceDetails {
                resource: Resource {
                    id: ResourceId::new(&tname_clone),
                    kind: ResourceKind::Topic,
                    name: tname_clone.clone(),
                    parent: None,
                    metadata: BTreeMap::from([
                        ("partitions".into(), serde_json::json!(children.len())),
                        (
                            "internal".into(),
                            serde_json::json!(is_internal_topic(&tname_clone)),
                        ),
                    ]),
                },
                attributes: BTreeMap::from([
                    ("replication_factor".into(), serde_json::json!(rf)),
                    ("urp".into(), serde_json::json!(urp)),
                    ("in_sync_replicas".into(), serde_json::json!(in_sync_replicas)),
                    ("total_replicas".into(), serde_json::json!(total_replicas)),
                    ("type".into(), serde_json::json!(topic_type)),
                ]),
                children,
                configs: vec![],
            })
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))??;

        if let Ok(cfgs) = self
            .admin
            .describe_configs(
                &[ResourceSpecifier::Topic(&topic_name)],
                &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)),
            )
            .await
        {
            if let Some(Ok(cfg_res)) = cfgs.into_iter().next() {
                let mut entries: Vec<ConfigEntry> = cfg_res
                    .entries
                    .into_iter()
                    .map(|e| ConfigEntry {
                        name: e.name,
                        value: if e.is_sensitive {
                            Some("••••••••".into())
                        } else {
                            e.value
                        },
                        source: format!("{:?}", e.source),
                        is_read_only: e.is_read_only,
                        is_sensitive: e.is_sensitive,
                    })
                    .collect();
                entries.sort_by(|a, b| a.name.cmp(&b.name));
                details.configs = entries;
            }
        }
        Ok(details)
    }
}

#[async_trait]
impl ResourceUpdate for KafkaConnector {
    async fn update(
        &self,
        id: &ResourceId,
        request: UpdateResource,
    ) -> connector_sdk::Result<ResourceDetails> {
        if let Some(new_total) = request
            .options
            .get("increase_partitions")
            .and_then(|v| v.as_u64())
        {
            if is_internal_topic(id.as_str()) {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "Cannot alter partitions on internal topics",
                ));
            }
            let current = self.describe(id).await?.children.len() as u64;
            if new_total <= current {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    format!("New partition count ({new_total}) must be greater than current ({current})"),
                ));
            }
            let res = self
                .admin
                .create_partitions(
                    &[NewPartitions::new(id.as_str(), new_total as usize)],
                    &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)),
                )
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            for r in res {
                if let Err((_, code)) = r {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Broker,
                        format!("Failed to increase partitions: {code}"),
                    ));
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
            return self.describe(id).await;
        }

        let Some(cfg_obj) = request.options.get("configs").and_then(|v| v.as_object()) else {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Expected options.configs map",
            ));
        };

        let mut merged = BTreeMap::new();
        if let Ok(cfgs) = self
            .admin
            .describe_configs(
                &[ResourceSpecifier::Topic(id.as_str())],
                &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)),
            )
            .await
        {
            if let Some(Ok(cfg_res)) = cfgs.into_iter().next() {
                for e in cfg_res.entries {
                    if matches!(e.source, ConfigSource::DynamicTopic) {
                        if let Some(v) = e.value {
                            merged.insert(e.name, v);
                        }
                    }
                }
            }
        }
        for (k, v) in cfg_obj {
            if let Some(s) = v.as_str() {
                merged.insert(k.clone(), s.to_string());
            } else {
                merged.insert(k.clone(), v.to_string());
            }
        }

        let mut alter = AlterConfig::new(ResourceSpecifier::Topic(id.as_str()));
        for (k, v) in &merged {
            alter = alter.set(k, v);
        }
        let res = self
            .admin
            .alter_configs(&[alter], &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)))
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        for r in res {
            if let Err((_, code)) = r {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Broker,
                    format!("Failed to alter topic config: {code}"),
                ));
            }
        }
        self.wait_for_configs(&ResourceSpecifier::Topic(id.as_str()), &merged)
            .await;
        self.describe(id).await
    }
}

impl KafkaConnector {
    async fn wait_for_configs(
        &self,
        spec: &ResourceSpecifier<'_>,
        expected: &BTreeMap<String, String>,
    ) {
        if expected.is_empty() {
            return;
        }
        for _ in 0..8 {
            if let Ok(cfgs) = self
                .admin
                .describe_configs(
                    &[*spec],
                    &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)),
                )
                .await
            {
                if let Some(Ok(cfg_res)) = cfgs.into_iter().next() {
                    let all_match = expected.iter().all(|(k, v)| {
                        cfg_res
                            .get(k)
                            .and_then(|e| e.value.as_ref())
                            .map(|actual| actual == v)
                            .unwrap_or(false)
                    });
                    if all_match {
                        return;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }
}

#[async_trait]
impl ResourceCreate for KafkaConnector {
    async fn create(&self, request: CreateResource) -> connector_sdk::Result<Resource> {
        let partitions = request
            .options
            .get("partitions")
            .and_then(|v| v.as_i64())
            .unwrap_or(1) as i32;
        let replication = request
            .options
            .get("replication_factor")
            .and_then(|v| v.as_i64())
            .unwrap_or(1) as i32;
        let topic = NewTopic::new(
            &request.name,
            partitions,
            TopicReplication::Fixed(replication),
        );
        let res = self
            .admin
            .create_topics(&[topic], &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)))
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        for r in res {
            if let Err((_, code)) = r {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Broker,
                    format!("Failed to create topic: {code}"),
                ));
            }
        }
        Ok(Resource {
            id: ResourceId::new(&request.name),
            kind: ResourceKind::Topic,
            name: request.name,
            parent: None,
            metadata: BTreeMap::from([("partitions".into(), serde_json::json!(partitions))]),
        })
    }
}

#[async_trait]
impl ResourceDelete for KafkaConnector {
    async fn delete(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let res = self
            .admin
            .delete_topics(
                &[id.as_str()],
                &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)),
            )
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        for r in res {
            if let Err((_, code)) = r {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::Broker,
                    format!("Failed to delete topic: {code}"),
                ));
            }
        }
        Ok(())
    }
}

#[async_trait]
impl ResourcePurge for KafkaConnector {
    async fn purge(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let raw = id.as_str().to_string();
        if is_internal_topic(raw.split(':').next().unwrap_or(&raw)) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Cannot purge internal Kafka topics",
            ));
        }
        let consumer = self.standalone_consumer()?;
        let tpl = tokio::task::spawn_blocking(move || {
            let mut tpl = TopicPartitionList::new();
            if let Some((topic, part_str)) = raw.rsplit_once(':') {
                let part: i32 = part_str.parse().map_err(|_| {
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        format!("Invalid partition ID '{part_str}'"),
                    )
                })?;
                let (_, high) = consumer
                    .fetch_watermarks(topic, part, OP_TIMEOUT)
                    .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
                let _ = tpl.add_partition_offset(topic, part, Offset::Offset(high));
            } else {
                let meta = consumer
                    .fetch_metadata(Some(&raw), OP_TIMEOUT)
                    .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
                let topic = meta.topics().first().ok_or_else(|| {
                    ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found")
                })?;
                for p in topic.partitions() {
                    let (_, high) = consumer
                        .fetch_watermarks(&raw, p.id(), OP_TIMEOUT)
                        .unwrap_or((0, 0));
                    let _ = tpl.add_partition_offset(&raw, p.id(), Offset::Offset(high));
                }
            }
            Ok::<_, ConnectorError>(tpl)
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))??;

        if tpl.count() == 0 {
            return Ok(());
        }
        self.admin
            .delete_records(&tpl, &AdminOptions::new().request_timeout(Some(OP_TIMEOUT)))
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl Publisher for KafkaConnector {
    async fn publish(
        &self,
        target: &ResourceId,
        message: NewMessage,
    ) -> connector_sdk::Result<PublishResult> {
        if is_internal_topic(target.as_str()) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!("Cannot publish directly to internal topic '{}'", target.as_str()),
            ));
        }
        let mut headers = OwnedHeaders::new();
        for h in &message.headers {
            headers = headers.insert(rdkafka::message::Header {
                key: &h.key,
                value: Some(h.value.as_slice()),
            });
        }
        let mut record = FutureRecord::to(target.as_str())
            .payload(&message.payload)
            .headers(headers);
        if let Some(ref k) = message.key {
            record = record.key(k);
        }

        let (partition, offset) = self
            .producer
            .send(record, OP_TIMEOUT)
            .await
            .map_err(|(e, _)| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let pos = MessagePosition::Kafka { partition, offset };
        Ok(PublishResult {
            id: Some(format!("{partition}:{offset}")),
            position: Some(pos),
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl Browser for KafkaConnector {
    fn browse_mode(&self) -> BrowseMode {
        BrowseMode::ReadOnly
    }

    async fn browse(
        &self,
        source: &ResourceId,
        query: BrowseQuery,
    ) -> connector_sdk::Result<MessagePage> {
        let consumer = self.standalone_consumer()?;
        let topic_name = source.as_str().to_string();
        let limit = PageRequest::bounded(query.page.limit, 200);
        let cursor_offsets: BTreeMap<i32, i64> = query
            .page
            .cursor
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
            .unwrap_or_default();

        tokio::task::spawn_blocking(move || {
            let meta = consumer
                .fetch_metadata(Some(&topic_name), OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let topic = meta
                .topics()
                .first()
                .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found"))?;

            let mut tpl = TopicPartitionList::new();
            let mut high_marks = BTreeMap::new();

            for p in topic.partitions() {
                if let Some(req_p) = query.partition {
                    if p.id() != req_p {
                        continue;
                    }
                }
                let (low, high) = consumer
                    .fetch_watermarks(&topic_name, p.id(), OP_TIMEOUT)
                    .unwrap_or((0, 0));
                high_marks.insert(p.id(), high);

                let start_off = if let Some(&c_off) = cursor_offsets.get(&p.id()) {
                    c_off
                } else {
                    match &query.start {
                        Some(BrowseStart::Latest) => (high - (limit as i64)).max(low),
                        Some(BrowseStart::Offset { offset, .. }) => (*offset).max(low),
                        Some(BrowseStart::Timestamp { timestamp_ms }) => {
                            let mut ts_tpl = TopicPartitionList::new();
                            let _ = ts_tpl.add_partition_offset(
                                &topic_name,
                                p.id(),
                                Offset::Offset(*timestamp_ms),
                            );
                            consumer
                                .offsets_for_times(ts_tpl, OP_TIMEOUT)
                                .ok()
                                .and_then(|res| {
                                    res.elements().into_iter().next().and_then(|e| match e.offset() {
                                        Offset::Offset(o) => Some(o),
                                        _ => None,
                                    })
                                })
                                .unwrap_or(high)
                        }
                        _ => low,
                    }
                };
                if start_off < high {
                    let _ = tpl.add_partition_offset(&topic_name, p.id(), Offset::Offset(start_off));
                }
            }

            if tpl.count() == 0 {
                return Ok(Page::empty());
            }

            consumer
                .assign(&tpl)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

            let mut items = Vec::with_capacity(limit);
            let mut next_offsets = cursor_offsets;
            let deadline = Instant::now() + Duration::from_secs(3);

            while items.len() < limit && Instant::now() < deadline {
                match consumer.poll(Duration::from_millis(120)) {
                    Some(Ok(borrowed)) => {
                        let msg = borrowed_to_message(&borrowed);
                        let part = borrowed.partition();
                        let off = borrowed.offset();
                        next_offsets.insert(part, off + 1);
                        items.push(msg);
                    }
                    Some(Err(e)) => {
                        return Err(ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()));
                    }
                    None => {
                        // Check if all assigned partitions reached high watermark
                        let done = next_offsets.iter().all(|(p, next_o)| {
                            high_marks.get(p).map(|h| *next_o >= *h).unwrap_or(true)
                        });
                        if done && !items.is_empty() {
                            break;
                        }
                    }
                }
            }

            let has_more = next_offsets
                .iter()
                .any(|(p, next_o)| high_marks.get(p).map(|h| *next_o < *h).unwrap_or(false));
            let next_cursor = if has_more {
                serde_json::to_string(&next_offsets).ok()
            } else {
                None
            };

            Ok(Page { items, next_cursor })
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))?
    }
}

#[async_trait]
impl Tailer for KafkaConnector {
    fn tail_mode(&self) -> TailMode {
        TailMode::ReadOnly
    }

    fn supported_start_points(&self) -> Vec<StartPointKind> {
        vec![
            StartPointKind::Latest,
            StartPointKind::Earliest,
            StartPointKind::Offset,
            StartPointKind::Timestamp,
        ]
    }

    async fn start(
        &self,
        source: &ResourceId,
        options: TailOptions,
    ) -> connector_sdk::Result<TailHandle> {
        let compiled = CompiledTailFilter::compile(options.filter)?;
        let consumer = self.standalone_stream_consumer()?;
        let topic_name = source.as_str().to_string();

        let meta_consumer = self.standalone_consumer()?;
        let tname_clone = topic_name.clone();
        let start_clone = options.start.clone();
        let part_filter = options.partition;

        let tpl = tokio::task::spawn_blocking(move || {
            let meta = meta_consumer
                .fetch_metadata(Some(&tname_clone), OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let topic = meta
                .topics()
                .first()
                .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found"))?;
            let mut tpl = TopicPartitionList::new();
            for p in topic.partitions() {
                if let Some(req_p) = part_filter {
                    if p.id() != req_p {
                        continue;
                    }
                }
                let offset = match &start_clone {
                    StartPoint::Earliest => Offset::Beginning,
                    StartPoint::Latest => Offset::End,
                    StartPoint::Offset { value } => {
                        Offset::Offset(value.parse::<i64>().unwrap_or(0))
                    }
                    StartPoint::Timestamp { timestamp_ms } => {
                        let mut ts_tpl = TopicPartitionList::new();
                        let _ = ts_tpl.add_partition_offset(
                            &tname_clone,
                            p.id(),
                            Offset::Offset(*timestamp_ms),
                        );
                        meta_consumer
                            .offsets_for_times(ts_tpl, OP_TIMEOUT)
                            .ok()
                            .and_then(|res| res.elements().into_iter().next().map(|e| e.offset()))
                            .unwrap_or(Offset::End)
                    }
                    _ => Offset::End,
                };
                let _ = tpl.add_partition_offset(&tname_clone, p.id(), offset);
            }
            Ok::<_, ConnectorError>(tpl)
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))??;

        consumer
            .assign(&tpl)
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
                    res = consumer.recv() => {
                        match res {
                            Ok(borrowed) => {
                                let msg = borrowed_to_message(&borrowed);
                                if compiled.matches(&msg) {
                                    batch.push(msg);
                                    if batch.len() >= 100 {
                                        let msgs = std::mem::take(&mut batch);
                                        if tx.send(TailEvent::Messages { messages: msgs, dropped: 0 }).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            Err(e) => {
                                let _ = tx.send(TailEvent::Warning { message: e.to_string() }).await;
                            }
                        }
                    }
                }
            }
        });

        Ok(TailHandle { rx, cancel })
    }
}

#[async_trait]
impl FailureStore for KafkaConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        let mut stores: Vec<FailureStoreInfo> = self
            .failure_mappings
            .iter()
            .map(|m| FailureStoreInfo {
                id: ResourceId::new(&m.source),
                name: m.source.clone(),
                target_resource: Some(ResourceId::new(&m.target)),
                native: false,
                count: None,
            })
            .collect();

        let existing: std::collections::HashSet<String> =
            stores.iter().map(|s| s.id.as_str().to_string()).collect();

        let consumer = self.standalone_consumer()?;
        if let Ok(Ok(auto_stores)) = tokio::task::spawn_blocking(move || {
            let meta = consumer.fetch_metadata(None, OP_TIMEOUT)?;
            let topic_names: std::collections::HashSet<String> = meta
                .topics()
                .iter()
                .map(|t| t.name().to_string())
                .collect();
            let mut found = Vec::new();
            for name in &topic_names {
                if existing.contains(name) || is_internal_topic(name) {
                    continue;
                }
                let lower = name.to_lowercase();
                let guessed_base = [".dlq", "-dlq", "_dlq", ".dead", "-dead", ".dlt"]
                    .iter()
                    .find_map(|sfx| {
                        if lower.ends_with(sfx) {
                            Some(name[..name.len() - sfx.len()].to_string())
                        } else {
                            None
                        }
                    });
                if let Some(base) = guessed_base {
                    let target = if topic_names.contains(&base) {
                        Some(ResourceId::new(base))
                    } else {
                        None
                    };
                    found.push(FailureStoreInfo {
                        id: ResourceId::new(name),
                        name: name.clone(),
                        target_resource: target,
                        native: false,
                        count: None,
                    });
                }
            }
            found.sort_by(|a, b| a.name.cmp(&b.name));
            Ok::<_, rdkafka::error::KafkaError>(found)
        })
        .await
        {
            stores.extend(auto_stores);
        }

        Ok(stores)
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
                    start: Some(BrowseStart::Earliest),
                    partition: None,
                },
            )
            .await?;
        let items = msg_page
            .items
            .into_iter()
            .map(|m| {
                let id = m.id.clone().unwrap_or_default();
                let pos = m.position.clone();
                FailedItem {
                    reference: MessageRef {
                        id,
                        position: pos,
                        receipt: None,
                    },
                    message: m,
                    reason: None,
                    error_detail: None,
                    attempts: None,
                    original_resource: self
                        .failure_mappings
                        .iter()
                        .find(|fm| fm.source == store.as_str())
                        .map(|fm| ResourceId::new(&fm.target)),
                    metadata: BTreeMap::new(),
                }
            })
            .collect();
        Ok(Page {
            items,
            next_cursor: msg_page.next_cursor,
        })
    }

    async fn retry(
        &self,
        store: &ResourceId,
        items: &[MessageRef],
        options: RetryOptions,
    ) -> connector_sdk::Result<Vec<ItemResult>> {
        let target = options
            .target_override
            .or_else(|| {
                self.failure_mappings
                    .iter()
                    .find(|fm| fm.source == store.as_str())
                    .map(|fm| ResourceId::new(&fm.target))
            })
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "No target topic mapped for this DLQ",
                )
            })?;

        let page = self.list_failed(store, PageRequest { limit: 200, cursor: None }).await?;
        let delay = if options.rate_per_sec > 0 {
            Duration::from_secs_f64(1.0 / options.rate_per_sec as f64)
        } else {
            Duration::from_millis(100)
        };
        let mut results = Vec::with_capacity(items.len());

        for item_ref in items {
            if let Some(found) = page.items.iter().find(|f| f.reference.id == item_ref.id) {
                let res = self
                    .publish(
                        &target,
                        NewMessage {
                            key: found.message.key.clone(),
                            headers: found.message.headers.clone(),
                            payload: found.message.payload.clone(),
                            attributes: BTreeMap::new(),
                        },
                    )
                    .await;
                match res {
                    Ok(_) => results.push(ItemResult {
                        reference: item_ref.clone(),
                        outcome: ItemOutcome::Ok,
                    }),
                    Err(e) => results.push(ItemResult {
                        reference: item_ref.clone(),
                        outcome: ItemOutcome::Failed { error: e.message },
                    }),
                }
            } else {
                results.push(ItemResult {
                    reference: item_ref.clone(),
                    outcome: ItemOutcome::Unknown {
                        reason: "Record not found in first 200 DLQ items".into(),
                    },
                });
            }
            tokio::time::sleep(delay).await;
        }
        Ok(results)
    }
}

#[async_trait]
impl TopologyProvider for KafkaConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        let consumer = self.standalone_consumer()?;
        tokio::task::spawn_blocking(move || {
            let meta = consumer
                .fetch_metadata(None, OP_TIMEOUT)
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
            let nodes = meta
                .brokers()
                .iter()
                .map(|b| TopologyNode {
                    id: format!("broker-{}", b.id()),
                    name: Some(format!("Broker {}", b.id())),
                    endpoint: Some(format!("{}:{}", b.host(), b.port())),
                    role: Some(NodeRole::Broker),
                    health: Health::Healthy,
                    version: None,
                    metadata: BTreeMap::new(),
                })
                .collect();
            Ok(Topology {
                kind: TopologyKind::Cluster,
                id: None,
                name: Some("Kafka Cluster".into()),
                nodes,
                edges: vec![],
                metadata: BTreeMap::new(),
            })
        })
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))?
    }
}

fn is_internal_topic(name: &str) -> bool {
    name.starts_with("__") || name == "_schemas" || name.starts_with("_confluent")
}

fn borrowed_to_message<M: KafkaMessage>(m: &M) -> Message {
    let headers = m
        .headers()
        .map(|hdrs| {
            hdrs.iter()
                .map(|h| Header {
                    key: h.key.to_string(),
                    value: h.value.map(|v| v.to_vec()).unwrap_or_default(),
                })
                .collect()
        })
        .unwrap_or_default();
    let partition = m.partition();
    let offset = m.offset();
    Message {
        id: Some(format!("{partition}:{offset}")),
        key: m.key().map(|k| k.to_vec()),
        headers,
        payload: m.payload().map(|p| p.to_vec()).unwrap_or_default(),
        timestamp: m.timestamp().to_millis(),
        position: Some(MessagePosition::Kafka { partition, offset }),
        metadata: BTreeMap::new(),
    }
}


#[derive(serde::Deserialize)]
struct SrVersionResp {
    subject: Option<String>,
    version: Option<i32>,
    id: i32,
    #[serde(rename = "schemaType")]
    schema_type: Option<String>,
    schema: String,
    #[serde(default)]
    references: Vec<SrRefResp>,
}

#[derive(serde::Deserialize)]
struct SrRefResp {
    name: String,
    subject: String,
    version: i32,
}

#[derive(serde::Deserialize)]
struct SrConfigResp {
    #[serde(rename = "compatibilityLevel")]
    compatibility_level: Option<String>,
}

#[derive(serde::Deserialize)]
struct SrRegisterResp {
    id: i32,
}

fn parse_schema_format(raw: Option<&str>) -> SchemaFormat {
    match raw.unwrap_or("AVRO").to_ascii_uppercase().as_str() {
        "JSON" => SchemaFormat::Json,
        "PROTOBUF" => SchemaFormat::Protobuf,
        _ => SchemaFormat::Avro,
    }
}

impl KafkaConnector {
    fn sr_base(&self) -> connector_sdk::Result<&str> {
        self.schema_registry_url.as_deref().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "Schema Registry URL is not configured on this Kafka connection",
            )
        })
    }

    async fn sr_get_json<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
    ) -> connector_sdk::Result<T> {
        let base = self.sr_base()?;
        let url = format!("{base}{path}");
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Schema Registry HTTP {status}: {body}"),
            ));
        }
        resp.json::<T>()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))
    }
}

#[async_trait]
impl SchemaRegistry for KafkaConnector {
    async fn list_schemas(&self) -> connector_sdk::Result<Vec<SchemaSummary>> {
        let subjects: Vec<String> = self.sr_get_json("/subjects").await?;
        let mut out = Vec::with_capacity(subjects.len());
        for subject in subjects {
            let versions_path = format!("/subjects/{subject}/versions");
            let latest_path = format!("/subjects/{subject}/versions/latest");
            let versions: Vec<i32> = self.sr_get_json(&versions_path).await.unwrap_or_default();
            if let Ok(latest) = self.sr_get_json::<SrVersionResp>(&latest_path).await {
                out.push(SchemaSummary {
                    subject,
                    latest_version: latest.version.unwrap_or_else(|| *versions.last().unwrap_or(&1)),
                    id: latest.id,
                    format: parse_schema_format(latest.schema_type.as_deref()),
                    versions,
                });
            }
        }
        out.sort_by(|a, b| a.subject.cmp(&b.subject));
        Ok(out)
    }

    async fn describe_schema(
        &self,
        subject: &str,
        version: Option<i32>,
    ) -> connector_sdk::Result<SchemaDetails> {
        let ver_seg = version
            .map(|v| v.to_string())
            .unwrap_or_else(|| "latest".into());
        let path = format!("/subjects/{subject}/versions/{ver_seg}");
        let resp: SrVersionResp = self.sr_get_json(&path).await?;

        let compatibility = match self
            .sr_get_json::<SrConfigResp>(&format!("/config/{subject}"))
            .await
        {
            Ok(c) => c.compatibility_level,
            Err(_) => self
                .sr_get_json::<SrConfigResp>("/config")
                .await
                .ok()
                .and_then(|c| c.compatibility_level),
        };

        Ok(SchemaDetails {
            subject: resp.subject.unwrap_or_else(|| subject.to_string()),
            version: resp.version.unwrap_or(version.unwrap_or(1)),
            id: resp.id,
            format: parse_schema_format(resp.schema_type.as_deref()),
            schema: resp.schema,
            compatibility,
            references: resp
                .references
                .into_iter()
                .map(|r| SchemaReference {
                    name: r.name,
                    subject: r.subject,
                    version: r.version,
                })
                .collect(),
        })
    }

    async fn register_schema(
        &self,
        request: RegisterSchemaRequest,
    ) -> connector_sdk::Result<RegisterSchemaResult> {
        let base = self.sr_base()?;
        let url = format!("{base}/subjects/{}/versions", request.subject);
        let schema_type = match request.format {
            SchemaFormat::Avro => "AVRO",
            SchemaFormat::Json => "JSON",
            SchemaFormat::Protobuf => "PROTOBUF",
        };
        let payload = serde_json::json!({
            "schema": request.schema,
            "schemaType": schema_type,
        });
        let resp = self
            .http
            .post(&url)
            .header("Content-Type", "application/vnd.schemaregistry.v1+json")
            .json(&payload)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!("Schema registration failed (HTTP {status}): {body}"),
            ));
        }
        let reg: SrRegisterResp = resp
            .json()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        let version = self
            .describe_schema(&request.subject, None)
            .await
            .ok()
            .map(|d| d.version);
        Ok(RegisterSchemaResult { id: reg.id, version })
    }

    async fn delete_schema(&self, subject: &str) -> connector_sdk::Result<Vec<i32>> {
        let base = self.sr_base()?;
        let url = format!("{base}/subjects/{subject}");
        let resp = self
            .http
            .delete(&url)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ConnectorError::new(
                ConnectorErrorKind::Broker,
                format!("Delete subject failed (HTTP {status}): {body}"),
            ));
        }
        resp.json::<Vec<i32>>()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))
    }

    async fn get_schema_by_id(&self, id: i32) -> connector_sdk::Result<SchemaDetails> {
        let resp: SrVersionResp = self.sr_get_json(&format!("/schemas/ids/{id}")).await?;
        Ok(SchemaDetails {
            subject: resp.subject.unwrap_or_else(|| format!("schema-{id}")),
            version: resp.version.unwrap_or(1),
            id,
            format: parse_schema_format(resp.schema_type.as_deref()),
            schema: resp.schema,
            compatibility: None,
            references: resp
                .references
                .into_iter()
                .map(|r| SchemaReference {
                    name: r.name,
                    subject: r.subject,
                    version: r.version,
                })
                .collect(),
        })
    }
}
