use async_trait::async_trait;
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, Browser, CapabilitySet, CompiledTailFilter,
    ConfigEntry, ConfigField, ConfigSchema, ConnectionInfo, Connector, ConnectorConfig,
    ConnectorError, ConnectorErrorKind, ConnectorFactory, ConnectorMetadata, FailedItem,
    FailedPage, FailureStore, FailureStoreInfo, FieldKind, FilterCapability, Header, ItemOutcome,
    ItemResult, Message, MessagePage, MessagePosition, MessageRef, NewMessage, Page, PageRequest,
    PublishResult, Publisher, Resource, ResourceDelete, ResourceDetails, ResourceDiscovery,
    ResourceId, ResourceKind, ResourcePage, ResourcePurge, RetryOptions, Secrets, StartPoint,
    StartPointKind, TailCapability, TailEvent, TailHandle, TailMode, TailOptions, Tailer,
    Topology, TopologyProvider,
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

struct BullQueueStats {
    wait: i64,
    active: i64,
    delayed: i64,
    failed: i64,
    completed: i64,
    paused: i64,
    prioritized: i64,
    waiting_children: i64,
    repeat: i64,
    is_paused: bool,
}

impl BullMqConnector {
    async fn int_query(&self, op: &str, key: &str) -> i64 {
        let mut cmd = redis::cmd(op);
        cmd.arg(key);
        match self.core.query_value(&cmd).await {
            Ok(Value::Int(i)) => i,
            _ => 0,
        }
    }

    async fn queue_stats(&self, queue: &str) -> BullQueueStats {
        let mut paused_cmd = redis::cmd("HEXISTS");
        paused_cmd.arg(self.key(queue, "meta")).arg("paused");
        let is_paused = matches!(self.core.query_value(&paused_cmd).await, Ok(Value::Int(1)));

        BullQueueStats {
            wait: self.int_query("LLEN", &self.key(queue, "wait")).await,
            active: self.int_query("LLEN", &self.key(queue, "active")).await,
            delayed: self.int_query("ZCARD", &self.key(queue, "delayed")).await,
            failed: self.int_query("ZCARD", &self.key(queue, "failed")).await,
            completed: self.int_query("ZCARD", &self.key(queue, "completed")).await,
            paused: self.int_query("LLEN", &self.key(queue, "paused")).await,
            prioritized: self.int_query("ZCARD", &self.key(queue, "prioritized")).await,
            waiting_children: self.int_query("ZCARD", &self.key(queue, "waiting-children")).await,
            repeat: self.int_query("ZCARD", &self.key(queue, "repeat")).await,
            is_paused,
        }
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
            resource_delete: true,
            resource_purge: true,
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
        let mut total_paused = 0i64;
        let mut total_prioritized = 0i64;
        let mut total_waiting_children = 0i64;
        let mut total_failed = 0i64;
        let mut total_completed = 0i64;
        let mut total_repeat = 0i64;
        let mut paused_queues = 0usize;
        let mut rows = Vec::new();
        let mut row_ids = Vec::new();
        let mut row_hl = Vec::new();
        let mut attention = Vec::new();

        for q in &queues {
            let st = self.queue_stats(&q.name).await;
            total_wait += st.wait;
            total_active += st.active;
            total_delayed += st.delayed;
            total_paused += st.paused;
            total_prioritized += st.prioritized;
            total_waiting_children += st.waiting_children;
            total_failed += st.failed;
            total_completed += st.completed;
            total_repeat += st.repeat;
            if st.is_paused {
                paused_queues += 1;
            }

            if st.failed > 0 && attention.len() < 5 {
                attention.push(AttentionItem {
                    resource_id: Some(q.name.clone()),
                    title: format!("BullMQ Queue '{}'", q.name),
                    detail: format!("{} failed job(s), {} waiting", st.failed, st.wait),
                    severity: "error".into(),
                    target_tab: Some("failures".into()),
                });
            }
            row_ids.push(Some(q.name.clone()));
            row_hl.push(if st.failed > 0 {
                Some("error".into())
            } else if st.is_paused {
                Some("warn".into())
            } else {
                None
            });
            rows.push(vec![
                q.name.clone(),
                if st.is_paused { "paused" } else { "active" }.into(),
                st.wait.to_string(),
                st.active.to_string(),
                st.delayed.to_string(),
                st.paused.to_string(),
                st.prioritized.to_string(),
                st.failed.to_string(),
                st.completed.to_string(),
                st.repeat.to_string(),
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
                value: if paused_queues > 0 {
                    format!("{} ({paused_queues} paused)", queues.len())
                } else {
                    queues.len().to_string()
                },
                tone: if paused_queues > 0 { Some("warn".into()) } else { None },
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
                label: "Paused".into(),
                value: total_paused.to_string(),
                tone: if total_paused > 0 { Some("warn".into()) } else { None },
            },
            OverviewStat {
                label: "Prioritized".into(),
                value: total_prioritized.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Waiting Children".into(),
                value: total_waiting_children.to_string(),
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
            OverviewStat {
                label: "Repeatable".into(),
                value: total_repeat.to_string(),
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
                    "Status".into(),
                    "Waiting".into(),
                    "Active".into(),
                    "Delayed".into(),
                    "Paused".into(),
                    "Prioritized".into(),
                    "Failed".into(),
                    "Completed".into(),
                    "Repeatable".into(),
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
impl ResourceDiscovery for BullMqConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let pattern = format!("{}:*", self.prefix);
        let keys = self.core.scan_keys(&pattern, 1000).await?;
        let prefix_colon = format!("{}:", self.prefix);
        const QUEUE_SUFFIXES: [&str; 11] = [
            ":meta",
            ":wait",
            ":active",
            ":delayed",
            ":failed",
            ":completed",
            ":paused",
            ":prioritized",
            ":waiting-children",
            ":repeat",
            ":id",
        ];
        let mut names = BTreeSet::new();
        for k in keys {
            if let Some(rest) = k.strip_prefix(&prefix_colon) {
                for sfx in QUEUE_SUFFIXES {
                    if let Some(q) = rest.strip_suffix(sfx) {
                        if !q.is_empty() && !q.contains(':') {
                            names.insert(q.to_string());
                        }
                        break;
                    }
                }
            }
        }
        let all_names: Vec<String> = names.into_iter().collect();
        let limit = PageRequest::bounded(page.limit, 200);
        let offset: usize = page.cursor.as_deref().and_then(|c| c.parse().ok()).unwrap_or(0);
        let slice: Vec<String> = all_names.iter().skip(offset).take(limit).cloned().collect();
        let mut items = Vec::with_capacity(slice.len());
        for q in slice {
            let st = self.queue_stats(&q).await;
            items.push(Resource {
                id: ResourceId::new(&q),
                kind: ResourceKind::JobQueue,
                name: q,
                parent: None,
                metadata: BTreeMap::from([
                    ("waiting".into(), serde_json::json!(st.wait)),
                    ("active".into(), serde_json::json!(st.active)),
                    ("delayed".into(), serde_json::json!(st.delayed)),
                    ("paused".into(), serde_json::json!(st.paused)),
                    ("prioritized".into(), serde_json::json!(st.prioritized)),
                    ("failed".into(), serde_json::json!(st.failed)),
                    ("completed".into(), serde_json::json!(st.completed)),
                    ("is_paused".into(), serde_json::json!(st.is_paused)),
                ]),
            });
        }
        let next_cursor = if offset + items.len() < all_names.len() {
            Some((offset + items.len()).to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }

    async fn describe(&self, id: &ResourceId) -> connector_sdk::Result<ResourceDetails> {
        let q = id.as_str();
        let st = self.queue_stats(q).await;
        let mut meta_cmd = redis::cmd("HGETALL");
        meta_cmd.arg(self.key(q, "meta"));
        let mut configs = vec![ConfigEntry {
            name: "status".into(),
            value: Some(if st.is_paused { "paused" } else { "active" }.into()),
            source: Some("queue".into()).unwrap(),
            is_read_only: true,
            is_sensitive: false,
        }];
        if let Ok(Value::Array(items)) = self.core.query_value(&meta_cmd).await {
            for pair in items.chunks_exact(2) {
                if let Some(k) = value_to_string(&pair[0]) {
                    configs.push(ConfigEntry {
                        name: k,
                        value: value_to_string(&pair[1]),
                        source: "meta".into(),
                        is_read_only: true,
                        is_sensitive: false,
                    });
                }
            }
        }
        Ok(ResourceDetails {
            resource: Resource {
                id: id.clone(),
                kind: ResourceKind::JobQueue,
                name: q.to_string(),
                parent: None,
                metadata: BTreeMap::new(),
            },
            attributes: BTreeMap::from([
                ("status".into(), serde_json::json!(if st.is_paused { "paused" } else { "active" })),
                ("waiting".into(), serde_json::json!(st.wait)),
                ("active".into(), serde_json::json!(st.active)),
                ("delayed".into(), serde_json::json!(st.delayed)),
                ("paused".into(), serde_json::json!(st.paused)),
                ("prioritized".into(), serde_json::json!(st.prioritized)),
                ("waiting_children".into(), serde_json::json!(st.waiting_children)),
                ("failed".into(), serde_json::json!(st.failed)),
                ("completed".into(), serde_json::json!(st.completed)),
                ("repeatable".into(), serde_json::json!(st.repeat)),
            ]),
            children: vec![],
            configs,
        })
    }
}

#[async_trait]
impl ResourcePurge for BullMqConnector {
    async fn purge(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let q = id.as_str();
        let mut cmd = redis::cmd("DEL");
        for sfx in [
            "wait",
            "paused",
            "delayed",
            "prioritized",
            "failed",
            "completed",
            "waiting-children",
        ] {
            cmd.arg(self.key(q, sfx));
        }
        self.core.query_value(&cmd).await.map(|_| ())
    }
}

#[async_trait]
impl ResourceDelete for BullMqConnector {
    async fn delete(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let q = id.as_str();
        let pattern = format!("{}:{q}:*", self.prefix);
        let keys = self.core.scan_keys(&pattern, 2000).await?;
        if keys.is_empty() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::NotFound,
                format!("BullMQ queue '{q}' not found"),
            ));
        }
        for chunk in keys.chunks(200) {
            let mut cmd = redis::cmd("DEL");
            for k in chunk {
                cmd.arg(k);
            }
            self.core.query_value(&cmd).await?;
        }
        Ok(())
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
        let q = source.as_str();
        let limit = PageRequest::bounded(query.page.limit, 100);
        let mut items = Vec::new();
        let mut seen = BTreeSet::new();

        let list_sources = [("wait", "waiting"), ("paused", "paused"), ("active", "active")];
        for (suffix, state_label) in list_sources {
            if items.len() >= limit {
                break;
            }
            let remaining = (limit - items.len()) as isize;
            let mut cmd = redis::cmd("LRANGE");
            cmd.arg(self.key(q, suffix)).arg(0).arg(remaining - 1);
            if let Ok(Value::Array(ids)) = self.core.query_value(&cmd).await {
                for id_v in ids {
                    if let Some(id) = value_to_string(&id_v) {
                        if seen.insert(id.clone()) {
                            if let Some(mut m) = self.fetch_job(q, &id).await {
                                m.headers.push(Header {
                                    key: "state".into(),
                                    value: state_label.as_bytes().to_vec(),
                                });
                                items.push(m);
                            }
                        }
                    }
                }
            }
        }

        let zset_sources = [
            ("prioritized", "prioritized", "ZRANGE"),
            ("delayed", "delayed", "ZRANGE"),
            ("completed", "completed", "ZREVRANGE"),
        ];
        for (suffix, state_label, op) in zset_sources {
            if items.len() >= limit {
                break;
            }
            let remaining = (limit - items.len()) as isize;
            let mut cmd = redis::cmd(op);
            cmd.arg(self.key(q, suffix)).arg(0).arg(remaining - 1);
            if let Ok(Value::Array(ids)) = self.core.query_value(&cmd).await {
                for id_v in ids {
                    if let Some(id) = value_to_string(&id_v) {
                        if seen.insert(id.clone()) {
                            if let Some(mut m) = self.fetch_job(q, &id).await {
                                m.headers.push(Header {
                                    key: "state".into(),
                                    value: state_label.as_bytes().to_vec(),
                                });
                                items.push(m);
                            }
                        }
                    }
                }
            }
        }

        Ok(Page {
            items,
            next_cursor: None,
        })
    }

    async fn delete_message(
        &self,
        source: &ResourceId,
        message_id: &str,
    ) -> connector_sdk::Result<()> {
        let q = source.as_str();
        if message_id == "state:completed" {
            let comp_key = self.key(q, "completed");
            let mut zrange = redis::cmd("ZRANGE");
            zrange.arg(&comp_key).arg(0).arg(-1);
            if let Ok(Value::Array(ids)) = self.core.query_value(&zrange).await {
                let job_keys: Vec<String> = ids
                    .into_iter()
                    .filter_map(|v| value_to_string(&v))
                    .map(|id| self.key(q, &id))
                    .collect();
                for chunk in job_keys.chunks(200) {
                    let mut del = redis::cmd("DEL");
                    for k in chunk {
                        del.arg(k);
                    }
                    let _ = self.core.query_value(&del).await;
                }
            }
            let mut del_comp = redis::cmd("DEL");
            del_comp.arg(&comp_key);
            self.core.query_value(&del_comp).await?;
            return Ok(());
        }
        let job_id = message_id.strip_prefix("job:").unwrap_or(message_id);
        for suffix in ["wait", "paused", "active"] {
            let mut cmd = redis::cmd("LREM");
            cmd.arg(self.key(q, suffix)).arg(0).arg(job_id);
            let _ = self.core.query_value(&cmd).await;
        }
        for suffix in ["prioritized", "delayed", "completed", "failed", "waiting-children"] {
            let mut cmd = redis::cmd("ZREM");
            cmd.arg(self.key(q, suffix)).arg(job_id);
            let _ = self.core.query_value(&cmd).await;
        }
        let mut del = redis::cmd("DEL");
        del.arg(self.key(q, job_id));
        self.core.query_value(&del).await?;
        Ok(())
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
        let queue_name = source.as_str().to_string();
        let prefix = self.prefix.clone();
        let events_key = self.key(&queue_name, "events");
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

                                                    let mut obj = serde_json::Map::new();
                                                    let mut event_name: Option<String> = None;
                                                    let mut job_id: Option<String> = None;
                                                    if let Value::Array(kv) = &parts[1] {
                                                        for pair in kv.chunks_exact(2) {
                                                            if let Some(k) = value_to_string(&pair[0]) {
                                                                let v = value_to_string(&pair[1]).unwrap_or_default();
                                                                if k == "event" {
                                                                    event_name = Some(v.clone());
                                                                } else if k == "jobId" {
                                                                    job_id = Some(v.clone());
                                                                }
                                                                let parsed = serde_json::from_str::<serde_json::Value>(&v)
                                                                    .unwrap_or(serde_json::Value::String(v));
                                                                obj.insert(k, parsed);
                                                            }
                                                        }
                                                    }

                                                    let mut headers = Vec::new();
                                                    if let Some(ref ev) = event_name {
                                                        headers.push(Header {
                                                            key: "event".into(),
                                                            value: ev.as_bytes().to_vec(),
                                                        });
                                                    }
                                                    if let Some(ref jid) = job_id {
                                                        headers.push(Header {
                                                            key: "jobId".into(),
                                                            value: jid.as_bytes().to_vec(),
                                                        });
                                                        let job_key = format!("{prefix}:{queue_name}:{jid}");
                                                        let mut hcmd = redis::cmd("HGETALL");
                                                        hcmd.arg(&job_key);
                                                        if let Ok(Value::Array(hitems)) = core.query_value(&hcmd).await {
                                                            for hpair in hitems.chunks_exact(2) {
                                                                if let Some(hk) = value_to_string(&hpair[0]) {
                                                                    if matches!(hk.as_str(), "name" | "data" | "failedReason" | "returnvalue") {
                                                                        let hv = value_to_string(&hpair[1]).unwrap_or_default();
                                                                        let parsed = if hk == "data" || hk == "returnvalue" {
                                                                            serde_json::from_str::<serde_json::Value>(&hv)
                                                                                .unwrap_or(serde_json::Value::String(hv))
                                                                        } else {
                                                                            serde_json::Value::String(hv)
                                                                        };
                                                                        obj.entry(hk).or_insert(parsed);
                                                                    }
                                                                }
                                                            }
                                                        }
                                                    }

                                                    let ts = id
                                                        .split('-')
                                                        .next()
                                                        .and_then(|ms| ms.parse::<i64>().ok());
                                                    let payload = serde_json::to_vec_pretty(&serde_json::Value::Object(obj))
                                                        .unwrap_or_else(|_| format!("{:?}", parts[1]).into_bytes());

                                                    let m = Message {
                                                        id: Some(id.clone()),
                                                        key: job_id.map(|j| j.into_bytes()),
                                                        headers,
                                                        payload,
                                                        timestamp: ts,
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
