use async_trait::async_trait;
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, Browser, CapabilitySet, ConfigField, ConfigSchema,
    ConnectionInfo, Connector, ConnectorConfig, ConnectorFactory, ConnectorMetadata, FailedItem,
    FailedPage, FailureStore, FailureStoreInfo, FieldKind, FilterCapability, ItemOutcome,
    ItemResult, Message, MessagePage, MessagePosition, MessageRef, NewMessage, Page, PageRequest,
    PublishResult, Publisher, Resource, ResourceDetails, ResourceDiscovery, ResourceId,
    ResourceKind, ResourcePage, RetryOptions, Secrets, StartPointKind, TailCapability, TailEvent,
    TailHandle, TailMode, TailOptions, Tailer, Topology, TopologyProvider,
};
use redis::Value;
use redis_core::{value_to_string, RedisConfig, RedisCore};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct SidekiqConnectorFactory;

#[async_trait]
impl ConnectorFactory for SidekiqConnectorFactory {
    fn kind(&self) -> &'static str {
        "sidekiq"
    }

    fn display_name(&self) -> &'static str {
        "Sidekiq"
    }

    fn config_schema(&self) -> ConfigSchema {
        let mut fields = RedisConfig::schema_fields();
        fields.push(ConfigField {
            key: "namespace".into(),
            label: "Redis Namespace (optional)".into(),
            kind: FieldKind::Text,
            required: false,
            default_value: None,
            placeholder: None,
            options: vec![],
            help: None,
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
        let ns = config
            .settings
            .get("namespace")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        Ok(Arc::new(SidekiqConnector { core, ns }))
    }
}

pub struct SidekiqConnector {
    core: RedisCore,
    ns: Option<String>,
}

impl SidekiqConnector {
    fn k(&self, key: &str) -> String {
        match &self.ns {
            Some(ns) => format!("{ns}:{key}"),
            None => key.to_string(),
        }
    }
}

#[async_trait]
impl Connector for SidekiqConnector {
    fn metadata(&self) -> ConnectorMetadata {
        ConnectorMetadata {
            kind: "sidekiq".into(),
            display_name: "Sidekiq".into(),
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
                mode: TailMode::PollingSnapshot,
                start_points: vec![StartPointKind::Latest],
                partitions: false,
                filters: FilterCapability::default(),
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
            details: BTreeMap::from([("ping".into(), serde_json::json!(pong))]),
        })
    }

    async fn overview(&self) -> connector_sdk::Result<connector_sdk::OverviewData> {
        use connector_sdk::{AttentionItem, OverviewStat, OverviewTable};
        let queues = self
            .list_resources(None, PageRequest::default())
            .await?
            .items;
        let mut total_enqueued = 0i64;
        let mut rows = Vec::new();
        let mut row_ids = Vec::new();
        for q in &queues {
            let mut cmd = redis::cmd("LLEN");
            cmd.arg(self.k(&format!("queue:{}", q.name)));
            let len = match self.core.query_value(&cmd).await {
                Ok(Value::Int(i)) => i,
                _ => 0,
            };
            total_enqueued += len;
            row_ids.push(Some(q.name.clone()));
            rows.push(vec![q.name.clone(), len.to_string()]);
        }

        let zcard = |key: String| async move {
            let mut cmd = redis::cmd("ZCARD");
            cmd.arg(key);
            match self.core.query_value(&cmd).await {
                Ok(Value::Int(i)) => i,
                _ => 0,
            }
        };
        let scheduled = zcard(self.k("schedule")).await;
        let retries = zcard(self.k("retry")).await;
        let dead = zcard(self.k("dead")).await;

        let mut attention = Vec::new();
        if dead > 0 {
            attention.push(AttentionItem {
                resource_id: None,
                title: "Sidekiq Dead Set".into(),
                detail: format!("{dead} dead job(s) require manual review"),
                severity: "error".into(),
                target_tab: Some("failures".into()),
            });
        }
        if retries > 0 {
            attention.push(AttentionItem {
                resource_id: None,
                title: "Sidekiq Retry Set".into(),
                detail: format!("{retries} job(s) waiting for retry"),
                severity: "warn".into(),
                target_tab: Some("failures".into()),
            });
        }

        let extra = vec![
            OverviewStat {
                label: "Queues".into(),
                value: queues.len().to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Enqueued Jobs".into(),
                value: total_enqueued.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Scheduled".into(),
                value: scheduled.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Retries".into(),
                value: retries.to_string(),
                tone: Some(if retries > 0 { "warn" } else { "ok" }.into()),
            },
            OverviewStat {
                label: "Dead Jobs".into(),
                value: dead.to_string(),
                tone: Some(if dead > 0 { "error" } else { "ok" }.into()),
            },
        ];
        let tables = if rows.is_empty() {
            vec![]
        } else {
            vec![OverviewTable {
                title: "Sidekiq Queues".into(),
                columns: vec!["Queue".into(), "Waiting Jobs".into()],
                rows,
                row_resource_ids: row_ids,
                row_highlights: vec![],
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
impl ResourceDiscovery for SidekiqConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        _page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let mut cmd = redis::cmd("SMEMBERS");
        cmd.arg(self.k("queues"));
        let val = self.core.query_value(&cmd).await?;
        let mut items = Vec::new();
        if let Value::Array(arr) = val {
            for v in arr {
                if let Some(q) = value_to_string(&v) {
                    items.push(Resource {
                        id: ResourceId::new(&q),
                        kind: ResourceKind::JobQueue,
                        name: q,
                        parent: None,
                        metadata: BTreeMap::new(),
                    });
                }
            }
        }
        items.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(Page {
            items,
            next_cursor: None,
        })
    }

    async fn describe(&self, id: &ResourceId) -> connector_sdk::Result<ResourceDetails> {
        let mut cmd = redis::cmd("LLEN");
        cmd.arg(self.k(&format!("queue:{}", id.as_str())));
        let len = match self.core.query_value(&cmd).await {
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
            attributes: BTreeMap::from([("size".into(), serde_json::json!(len))]),
            children: vec![],
            configs: vec![],
        })
    }
}

#[async_trait]
impl Publisher for SidekiqConnector {
    async fn publish(
        &self,
        target: &ResourceId,
        message: NewMessage,
    ) -> connector_sdk::Result<PublishResult> {
        let jid = uuid::Uuid::new_v4().to_string().replace('-', "")[..24].to_string();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs_f64();
        let class_name = message
            .key
            .as_deref()
            .map(|b| String::from_utf8_lossy(b).to_string())
            .unwrap_or_else(|| "ApplicationJob".into());
        let args: serde_json::Value =
            serde_json::from_slice(&message.payload).unwrap_or_else(|_| {
                serde_json::json!([String::from_utf8_lossy(&message.payload).to_string()])
            });

        let job = serde_json::json!({
            "class": class_name,
            "args": if args.is_array() { args } else { serde_json::json!([args]) },
            "retry": true,
            "queue": target.as_str(),
            "jid": jid,
            "created_at": now,
            "enqueued_at": now
        });

        let mut sadd = redis::cmd("SADD");
        sadd.arg(self.k("queues")).arg(target.as_str());
        self.core.query_value(&sadd).await?;

        let mut lpush = redis::cmd("LPUSH");
        lpush.arg(self.k(&format!("queue:{}", target.as_str())))
            .arg(job.to_string());
        self.core.query_value(&lpush).await?;

        Ok(PublishResult {
            id: Some(jid.clone()),
            position: Some(MessagePosition::Opaque { value: jid }),
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl Browser for SidekiqConnector {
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
        cmd.arg(self.k(&format!("queue:{}", source.as_str())))
            .arg(0)
            .arg((limit as isize) - 1);
        let val = self.core.query_value(&cmd).await?;
        let mut items = Vec::new();
        if let Value::Array(arr) = val {
            for (idx, v) in arr.into_iter().enumerate() {
                if let Some(raw) = value_to_string(&v) {
                    let parsed: serde_json::Value =
                        serde_json::from_str(&raw).unwrap_or(serde_json::Value::Null);
                    let jid = parsed
                        .get("jid")
                        .and_then(|j| j.as_str())
                        .map(String::from)
                        .unwrap_or_else(|| idx.to_string());
                    items.push(Message {
                        id: Some(jid.clone()),
                        key: parsed
                            .get("class")
                            .and_then(|c| c.as_str())
                            .map(|s| s.as_bytes().to_vec()),
                        headers: vec![],
                        payload: raw.into_bytes(),
                        timestamp: None,
                        position: Some(MessagePosition::Opaque { value: jid }),
                        metadata: BTreeMap::new(),
                    });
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
impl Tailer for SidekiqConnector {
    fn tail_mode(&self) -> TailMode {
        TailMode::PollingSnapshot
    }

    fn supported_start_points(&self) -> Vec<StartPointKind> {
        vec![StartPointKind::Latest]
    }

    async fn start(
        &self,
        source: &ResourceId,
        _options: TailOptions,
    ) -> connector_sdk::Result<TailHandle> {
        let (tx, rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let core = self.core.clone();
        let key = self.k(&format!("queue:{}", source.as_str()));

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(2));
            loop {
                tokio::select! {
                    _ = cancel_clone.cancelled() => {
                        let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                        break;
                    }
                    _ = interval.tick() => {
                        let mut cmd = redis::cmd("LRANGE");
                        cmd.arg(&key).arg(0).arg(24);
                        if let Ok(Value::Array(arr)) = core.query_value(&cmd).await {
                            let msgs: Vec<Message> = arr
                                .into_iter()
                                .filter_map(|v| value_to_string(&v))
                                .map(|raw| Message {
                                    id: None,
                                    key: None,
                                    headers: vec![],
                                    payload: raw.into_bytes(),
                                    timestamp: None,
                                    position: None,
                                    metadata: BTreeMap::new(),
                                })
                                .collect();
                            if !msgs.is_empty() && tx.send(TailEvent::Messages { messages: msgs, dropped: 0 }).await.is_err() {
                                break;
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
impl FailureStore for SidekiqConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        Ok(vec![
            FailureStoreInfo {
                id: ResourceId::new("retry"),
                name: "Retry Set".into(),
                target_resource: None,
                native: true,
                count: None,
            },
            FailureStoreInfo {
                id: ResourceId::new("dead"),
                name: "Dead Set".into(),
                target_resource: None,
                native: true,
                count: None,
            },
        ])
    }

    async fn list_failed(
        &self,
        store: &ResourceId,
        page: PageRequest,
    ) -> connector_sdk::Result<FailedPage> {
        let limit = PageRequest::bounded(page.limit, 100);
        let mut cmd = redis::cmd("ZRANGE");
        cmd.arg(self.k(store.as_str()))
            .arg(0)
            .arg((limit as isize) - 1);
        let val = self.core.query_value(&cmd).await?;
        let mut items = Vec::new();
        if let Value::Array(arr) = val {
            for (idx, v) in arr.into_iter().enumerate() {
                if let Some(raw) = value_to_string(&v) {
                    let parsed: serde_json::Value =
                        serde_json::from_str(&raw).unwrap_or(serde_json::Value::Null);
                    let jid = parsed
                        .get("jid")
                        .and_then(|j| j.as_str())
                        .map(String::from)
                        .unwrap_or_else(|| idx.to_string());
                    let reason = parsed
                        .get("error_message")
                        .and_then(|e| e.as_str())
                        .map(String::from);
                    let q = parsed
                        .get("queue")
                        .and_then(|q| q.as_str())
                        .map(ResourceId::new);
                    items.push(FailedItem {
                        reference: MessageRef {
                            id: jid.clone(),
                            position: None,
                            receipt: Some(raw.clone()),
                        },
                        message: Message {
                            id: Some(jid),
                            key: None,
                            headers: vec![],
                            payload: raw.into_bytes(),
                            timestamp: None,
                            position: None,
                            metadata: BTreeMap::new(),
                        },
                        reason,
                        error_detail: parsed
                            .get("error_class")
                            .and_then(|e| e.as_str())
                            .map(String::from),
                        attempts: parsed.get("retry_count").and_then(|r| r.as_u64()),
                        original_resource: q,
                        metadata: BTreeMap::new(),
                    });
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
            let Some(raw) = &item.receipt else {
                results.push(ItemResult {
                    reference: item.clone(),
                    outcome: ItemOutcome::Failed {
                        error: "Missing Sidekiq raw job payload".into(),
                    },
                });
                continue;
            };
            let parsed: serde_json::Value =
                serde_json::from_str(raw).unwrap_or(serde_json::Value::Null);
            let queue = parsed
                .get("queue")
                .and_then(|q| q.as_str())
                .unwrap_or("default");
            let mut lpush = redis::cmd("LPUSH");
            lpush.arg(self.k(&format!("queue:{queue}"))).arg(raw);
            match self.core.query_value(&lpush).await {
                Ok(_) => {
                    let mut zrem = redis::cmd("ZREM");
                    zrem.arg(self.k(store.as_str())).arg(raw);
                    let _ = self.core.query_value(&zrem).await;
                    results.push(ItemResult {
                        reference: item.clone(),
                        outcome: ItemOutcome::Ok,
                    });
                }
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
impl TopologyProvider for SidekiqConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        self.core.discover_topology().await
    }
}
