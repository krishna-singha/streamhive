use async_trait::async_trait;
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, Browser, CapabilitySet, CompiledTailFilter,
    ConfigField, ConfigSchema, ConnectionInfo, Connector, ConnectorConfig, ConnectorFactory,
    ConnectorMetadata, FailedItem, FailedPage, FailureStore, FailureStoreInfo, FieldKind,
    FilterCapability, Header, ItemOutcome, ItemResult, Message, MessagePage, MessagePosition,
    MessageRef, NewMessage, Page, PageRequest, PublishResult, Publisher, Resource,
    ResourceDetails, ResourceDiscovery, ResourceId, ResourceKind, ResourcePage, RetryOptions,
    Secrets, StartPoint, StartPointKind, TailCapability, TailEvent, TailHandle, TailMode,
    TailOptions, Tailer, Topology, TopologyProvider,
};
use redis::Value;
use redis_core::{value_to_string, RedisConfig, RedisCore};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct BullMqConnectorFactory;

#[async_trait]
impl ConnectorFactory for BullMqConnectorFactory {
    fn kind(&self) -> &'static str {
        "bullmq"
    }

    fn display_name(&self) -> &'static str {
        "BullMQ"
    }

    fn config_schema(&self) -> ConfigSchema {
        let mut fields = RedisConfig::schema_fields();
        fields.push(ConfigField {
            key: "prefix".into(),
            label: "Queue Prefix".into(),
            kind: FieldKind::Text,
            required: false,
            default_value: Some(serde_json::json!("bull")),
            placeholder: Some("bull".into()),
            options: vec![],
            help: Some("BullMQ Redis key prefix (default: bull)".into()),
        });
        ConfigSchema { fields }
    }

    async fn connect(
        &self,
        config: &ConnectorConfig,
        secrets: &Secrets,
    ) -> connector_sdk::Result<Arc<dyn Connector>> {
        let rc = RedisConfig::from_connector_config(config, secrets)?;
        let core = RedisCore::connect(rc).await?;
        let prefix = config
            .settings
            .get("prefix")
            .and_then(|v| v.as_str())
            .unwrap_or("bull")
            .to_string();
        Ok(Arc::new(BullMqConnector { core, prefix }))
    }
}

pub struct BullMqConnector {
    core: RedisCore,
    prefix: String,
}

impl BullMqConnector {
    fn key(&self, queue: &str, suffix: &str) -> String {
        format!("{}:{queue}:{suffix}", self.prefix)
    }

    async fn fetch_job(&self, queue: &str, job_id: &str) -> Option<Message> {
        let mut cmd = redis::cmd("HGETALL");
        cmd.arg(self.key(queue, job_id));
        let val = self.core.query_value(&cmd).await.ok()?;
        let Value::Array(items) = val else {
            return None;
        };
        if items.is_empty() {
            return None;
        }
        let mut map = BTreeMap::new();
        for pair in items.chunks(2) {
            if pair.len() == 2 {
                if let (Some(k), Some(v)) = (value_to_string(&pair[0]), value_to_string(&pair[1])) {
                    map.insert(k, v);
                }
            }
        }
        let name = map.get("name").cloned().unwrap_or_else(|| "job".into());
        let data = map.get("data").cloned().unwrap_or_else(|| "{}".into());
        let ts = map.get("timestamp").and_then(|s| s.parse::<i64>().ok());
        Some(Message {
            id: Some(job_id.to_string()),
            key: Some(name.into_bytes()),
            headers: map
                .get("failedReason")
                .map(|r| {
                    vec![Header {
                        key: "failedReason".into(),
                        value: r.as_bytes().to_vec(),
                    }]
                })
                .unwrap_or_default(),
            payload: data.into_bytes(),
            timestamp: ts,
            position: Some(MessagePosition::Opaque {
                value: format!("job:{job_id}"),
            }),
            metadata: map
                .into_iter()
                .map(|(k, v)| (k, serde_json::json!(v)))
                .collect(),
        })
    }
}

#[async_trait]
impl Connector for BullMqConnector {
    fn metadata(&self) -> ConnectorMetadata {
        ConnectorMetadata {
            kind: "bullmq".into(),
            display_name: "BullMQ".into(),
            version: None,
        }
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            resource_discovery: true,
            resource_create: false,
            resource_update: false,
            resource_delete: false,
            resource_purge: false,
            publish: true,
            browse: Some(BrowseCapability {
                mode: BrowseMode::ReadOnly,
                max_page_size: 100,
                seek_offset: false,
                seek_timestamp: false,
            }),
            tail: Some(TailCapability {
                mode: TailMode::ReadOnly,
                start_points: vec![StartPointKind::Latest, StartPointKind::Earliest],
                partitions: false,
                filters: FilterCapability {
                    key: true,
                    headers: false,
                    payload_text: true,
                    payload_regex: true,
                    json_field: false,
                },
            }),
            delivery_control: false,
            consumer_groups: false,
            failure_store: true,
            topology: true,
            jobs: true,
        }
    }

    async fn test(&self) -> connector_sdk::Result<ConnectionInfo> {
        let pong = self.core.ping().await?;
        Ok(ConnectionInfo {
            status: "connected".into(),
            version: None,
            details: BTreeMap::from([
                ("ping".into(), serde_json::json!(pong)),
                ("prefix".into(), serde_json::json!(self.prefix)),
            ]),
        })
    }

    async fn overview(&self) -> connector_sdk::Result<connector_sdk::OverviewData> {
        use connector_sdk::{AttentionItem, OverviewStat, OverviewTable};
        let queues = self
            .list_resources(None, PageRequest { limit: 100, cursor: None })
            .await?
            .items;
        let mut total_wait = 0i64;
        let mut total_active = 0i64;
        let mut total_delayed = 0i64;
        let mut total_failed = 0i64;
        let mut total_completed = 0i64;
        let mut rows = Vec::new();
        let mut row_ids = Vec::new();
        let mut row_hl = Vec::new();
        let mut attention = Vec::new();

        for q in &queues {
            let get_len = |op: &str, suffix: &str| {
                let mut cmd = redis::cmd(op);
                cmd.arg(self.key(&q.name, suffix));
                cmd
            };
            let wait = match self.core.query_value(&get_len("LLEN", "wait")).await {
                Ok(Value::Int(i)) => i,
                _ => 0,
            };
            let active = match self.core.query_value(&get_len("LLEN", "active")).await {
                Ok(Value::Int(i)) => i,
                _ => 0,
            };
            let delayed = match self.core.query_value(&get_len("ZCARD", "delayed")).await {
                Ok(Value::Int(i)) => i,
                _ => 0,
            };
            let failed = match self.core.query_value(&get_len("ZCARD", "failed")).await {
                Ok(Value::Int(i)) => i,
                _ => 0,
            };
            let completed = match self.core.query_value(&get_len("ZCARD", "completed")).await {
                Ok(Value::Int(i)) => i,
                _ => 0,
            };
            total_wait += wait;
            total_active += active;
            total_delayed += delayed;
            total_failed += failed;
            total_completed += completed;

            if failed > 0 && attention.len() < 5 {
                attention.push(AttentionItem {
                    resource_id: Some(q.name.clone()),
                    title: format!("BullMQ Queue '{}'", q.name),
                    detail: format!("{failed} failed job(s), {wait} waiting"),
                    severity: "error".into(),
                    target_tab: Some("failures".into()),
                });
            }
            row_ids.push(Some(q.name.clone()));
            row_hl.push(if failed > 0 { Some("error".into()) } else { None });
            rows.push(vec![
                q.name.clone(),
                wait.to_string(),
                active.to_string(),
                delayed.to_string(),
                failed.to_string(),
                completed.to_string(),
            ]);
        }

        let extra = vec![
            OverviewStat {
                label: "BullMQ Prefix".into(),
                value: self.prefix.clone(),
                tone: Some("info".into()),
            },
            OverviewStat {
                label: "Queues".into(),
                value: queues.len().to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Waiting".into(),
                value: total_wait.to_string(),
                tone: Some(if total_wait > 0 { "warn" } else { "ok" }.into()),
            },
            OverviewStat {
                label: "Active".into(),
                value: total_active.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Delayed".into(),
                value: total_delayed.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Failed".into(),
                value: total_failed.to_string(),
                tone: Some(if total_failed > 0 { "error" } else { "ok" }.into()),
            },
            OverviewStat {
                label: "Completed".into(),
                value: total_completed.to_string(),
                tone: None,
            },
        ];
        let tables = if rows.is_empty() {
            vec![]
        } else {
            vec![OverviewTable {
                title: "BullMQ Queues".into(),
                columns: vec![
                    "Queue".into(),
                    "Waiting".into(),
                    "Active".into(),
                    "Delayed".into(),
                    "Failed".into(),
                    "Completed".into(),
                ],
                rows,
                row_resource_ids: row_ids,
                row_highlights: row_hl,
            }]
        };
        self.core.info_overview(extra, tables, attention).await
    }

    async fn disconnect(&self) -> connector_sdk::Result<()> {
        Ok(())
    }

    fn as_resource_discovery(&self) -> Option<&dyn ResourceDiscovery> {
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
impl ResourceDiscovery for BullMqConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let pattern = format!("{}:*:meta", self.prefix);
        let keys = self.core.scan_keys(&pattern, 500).await?;
        let mut names = BTreeSet::new();
        for k in keys {
            if let Some(rest) = k.strip_prefix(&format!("{}:", self.prefix)) {
                if let Some(q) = rest.strip_suffix(":meta") {
                    names.insert(q.to_string());
                }
            }
        }
        let all: Vec<Resource> = names
            .into_iter()
            .map(|q| Resource {
                id: ResourceId::new(&q),
                kind: ResourceKind::JobQueue,
                name: q,
                parent: None,
                metadata: BTreeMap::new(),
            })
            .collect();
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
        let mut wait_cmd = redis::cmd("LLEN");
        wait_cmd.arg(self.key(id.as_str(), "wait"));
        let wait_len = match self.core.query_value(&wait_cmd).await {
            Ok(Value::Int(i)) => i,
            _ => 0,
        };
        let mut fail_cmd = redis::cmd("ZCARD");
        fail_cmd.arg(self.key(id.as_str(), "failed"));
        let fail_len = match self.core.query_value(&fail_cmd).await {
            Ok(Value::Int(i)) => i,
            _ => 0,
        };
        Ok(ResourceDetails {
            resource: Resource {
                id: id.clone(),
                kind: ResourceKind::JobQueue,
                name: id.as_str().to_string(),
                parent: None,
                metadata: BTreeMap::new(),
            },
            attributes: BTreeMap::from([
                ("waiting".into(), serde_json::json!(wait_len)),
                ("failed".into(), serde_json::json!(fail_len)),
            ]),
            children: vec![],
            configs: vec![],
        })
    }
}

#[async_trait]
impl Publisher for BullMqConnector {
    async fn publish(
        &self,
        target: &ResourceId,
        message: NewMessage,
    ) -> connector_sdk::Result<PublishResult> {
        let q = target.as_str();
        let mut incr = redis::cmd("INCR");
        incr.arg(self.key(q, "id"));
        let id_val = self.core.query_value(&incr).await?;
        let job_id = value_to_string(&id_val).unwrap_or_else(|| "1".into());
        let job_name = message
            .key
            .as_deref()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .unwrap_or_else(|| "default".into());
        let data = String::from_utf8_lossy(&message.payload).to_string();
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        let mut hset = redis::cmd("HSET");
        hset.arg(self.key(q, &job_id))
            .arg("name")
            .arg(&job_name)
            .arg("data")
            .arg(&data)
            .arg("opts")
            .arg("{}")
            .arg("timestamp")
            .arg(ts);
        self.core.query_value(&hset).await?;

        let mut rpush = redis::cmd("RPUSH");
        rpush.arg(self.key(q, "wait")).arg(&job_id);
        self.core.query_value(&rpush).await?;

        Ok(PublishResult {
            id: Some(job_id.clone()),
            position: Some(MessagePosition::Opaque {
                value: format!("job:{job_id}"),
            }),
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl Browser for BullMqConnector {
    fn browse_mode(&self) -> BrowseMode {
        BrowseMode::ReadOnly
    }

    async fn browse(
        &self,
        source: &ResourceId,
        query: BrowseQuery,
    ) -> connector_sdk::Result<MessagePage> {
        let limit = PageRequest::bounded(query.page.limit, 100);
        let mut cmd = redis::cmd("LRANGE");
        cmd.arg(self.key(source.as_str(), "wait"))
            .arg(0)
            .arg((limit as isize) - 1);
        let val = self.core.query_value(&cmd).await?;
        let mut items = Vec::new();
        if let Value::Array(ids) = val {
            for id_v in ids {
                if let Some(id) = value_to_string(&id_v) {
                    if let Some(m) = self.fetch_job(source.as_str(), &id).await {
                        items.push(m);
                    }
                }
            }
        }
        Ok(Page {
            items,
            next_cursor: None,
        })
    }
}

#[async_trait]
impl Tailer for BullMqConnector {
    fn tail_mode(&self) -> TailMode {
        TailMode::ReadOnly
    }

    fn supported_start_points(&self) -> Vec<StartPointKind> {
        vec![StartPointKind::Latest, StartPointKind::Earliest]
    }

    async fn start(
        &self,
        source: &ResourceId,
        options: TailOptions,
    ) -> connector_sdk::Result<TailHandle> {
        let compiled = CompiledTailFilter::compile(options.filter)?;
        let mut last_id = match options.start {
            StartPoint::Earliest => "0-0".to_string(),
            _ => "$".to_string(),
        };
        let events_key = self.key(source.as_str(), "events");
        let core = self.core.clone();
        let (tx, rx) = mpsc::channel(256);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();

        tokio::spawn(async move {
            loop {
                let mut cmd = redis::cmd("XREAD");
                cmd.arg("COUNT")
                    .arg(100)
                    .arg("BLOCK")
                    .arg(500)
                    .arg("STREAMS")
                    .arg(&events_key)
                    .arg(&last_id);
                tokio::select! {
                    _ = cancel_clone.cancelled() => {
                        let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                        break;
                    }
                    res = core.query_value(&cmd) => {
                        if let Ok(Value::Array(streams)) = res {
                            if let Some(Value::Array(pair)) = streams.first() {
                                if pair.len() == 2 {
                                    if let Value::Array(entries) = &pair[1] {
                                        let mut msgs = Vec::new();
                                        for entry in entries {
                                            if let Value::Array(parts) = entry {
                                                if parts.len() == 2 {
                                                    let id = value_to_string(&parts[0]).unwrap_or_default();
                                                    last_id = id.clone();
                                                    let m = Message {
                                                        id: Some(id.clone()),
                                                        key: None,
                                                        headers: vec![],
                                                        payload: format!("{:?}", parts[1]).into_bytes(),
                                                        timestamp: None,
                                                        position: Some(MessagePosition::BullMqEvent { id }),
                                                        metadata: BTreeMap::new(),
                                                    };
                                                    if compiled.matches(&m) {
                                                        msgs.push(m);
                                                    }
                                                }
                                            }
                                        }
                                        if !msgs.is_empty() && tx.send(TailEvent::Messages { messages: msgs, dropped: 0 }).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                        } else {
                            tokio::time::sleep(Duration::from_millis(300)).await;
                        }
                    }
                }
            }
        });

        Ok(TailHandle { rx, cancel })
    }
}

#[async_trait]
impl FailureStore for BullMqConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        let queues = self
            .list_resources(None, PageRequest::default())
            .await?
            .items;
        let mut out = Vec::new();
        for q in queues {
            out.push(FailureStoreInfo {
                id: ResourceId::new(&q.name),
                name: format!("{} (failed)", q.name),
                target_resource: Some(ResourceId::new(&q.name)),
                native: true,
                count: None,
            });
        }
        Ok(out)
    }

    async fn list_failed(
        &self,
        store: &ResourceId,
        page: PageRequest,
    ) -> connector_sdk::Result<FailedPage> {
        let limit = PageRequest::bounded(page.limit, 100);
        let mut cmd = redis::cmd("ZRANGE");
        cmd.arg(self.key(store.as_str(), "failed"))
            .arg(0)
            .arg((limit as isize) - 1);
        let val = self.core.query_value(&cmd).await?;
        let mut items = Vec::new();
        if let Value::Array(ids) = val {
            for id_v in ids {
                if let Some(id) = value_to_string(&id_v) {
                    if let Some(m) = self.fetch_job(store.as_str(), &id).await {
                        let reason = m
                            .metadata
                            .get("failedReason")
                            .and_then(|v| v.as_str())
                            .map(String::from);
                        items.push(FailedItem {
                            reference: MessageRef {
                                id: id.clone(),
                                position: m.position.clone(),
                                receipt: None,
                            },
                            message: m,
                            reason,
                            error_detail: None,
                            attempts: None,
                            original_resource: Some(store.clone()),
                            metadata: BTreeMap::new(),
                        });
                    }
                }
            }
        }
        Ok(Page {
            items,
            next_cursor: None,
        })
    }

    async fn retry(
        &self,
        store: &ResourceId,
        items: &[MessageRef],
        _options: RetryOptions,
    ) -> connector_sdk::Result<Vec<ItemResult>> {
        let mut results = Vec::new();
        for item in items {
            let mut zrem = redis::cmd("ZREM");
            zrem.arg(self.key(store.as_str(), "failed")).arg(&item.id);
            let _ = self.core.query_value(&zrem).await;

            let mut rpush = redis::cmd("RPUSH");
            rpush.arg(self.key(store.as_str(), "wait")).arg(&item.id);
            match self.core.query_value(&rpush).await {
                Ok(_) => results.push(ItemResult {
                    reference: item.clone(),
                    outcome: ItemOutcome::Ok,
                }),
                Err(e) => results.push(ItemResult {
                    reference: item.clone(),
                    outcome: ItemOutcome::Failed { error: e.message },
                }),
            }
        }
        Ok(results)
    }
}

#[async_trait]
impl TopologyProvider for BullMqConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        self.core.discover_topology().await
    }
}
