use async_trait::async_trait;
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, Browser, CapabilitySet, CompiledTailFilter,
    ConfigEntry, ConfigField, ConfigSchema, ConnectionInfo, Connector, ConnectorConfig,
    ConnectorFactory, ConnectorMetadata, FailedItem, FailedPage, FailureStore, FailureStoreInfo,
    FieldKind, FilterCapability, ItemOutcome, ItemResult, Message, MessagePage, MessagePosition,
    MessageRef, NewMessage, Page, PageRequest, PublishResult, Publisher, Resource, ResourceDelete,
    ResourceDetails, ResourceDiscovery, ResourceId, ResourceKind, ResourcePage, ResourcePurge,
    RetryOptions, Secrets, StartPointKind, TailCapability, TailEvent, TailHandle, TailMode,
    TailOptions, Tailer, Topology, TopologyProvider,
};
use redis::Value;
use redis_core::{value_to_string, RedisConfig, RedisCore};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::mpsc,
};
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
            schemas: false,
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
        use connector_sdk::{OverviewStat, OverviewTable};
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
        let get_int = |key: String| async move {
            let mut cmd = redis::cmd("GET");
            cmd.arg(key);
            match self.core.query_value(&cmd).await {
                Ok(v) => value_to_string(&v).and_then(|s| s.parse::<i64>().ok()).unwrap_or(0),
                _ => 0,
            }
        };
        let scheduled = zcard(self.k("schedule")).await;
        let retries = zcard(self.k("retry")).await;
        let dead = zcard(self.k("dead")).await;
        let processed = get_int(self.k("stat:processed")).await;
        let total_failed = get_int(self.k("stat:failed")).await;

        let mut proc_cmd = redis::cmd("SMEMBERS");
        proc_cmd.arg(self.k("processes"));
        let mut proc_rows = Vec::new();
        if let Ok(Value::Array(procs)) = self.core.query_value(&proc_cmd).await {
            for p_val in procs {
                let Some(proc_id) = value_to_string(&p_val) else { continue };
                let mut hcmd = redis::cmd("HGETALL");
                hcmd.arg(self.k(&proc_id));
                if let Ok(Value::Array(kvs)) = self.core.query_value(&hcmd).await {
                    let mut info_json = String::new();
                    let mut busy = String::from("0");
                    let mut hash_concurrency = String::new();
                    for pair in kvs.chunks_exact(2) {
                        let Some(k) = value_to_string(&pair[0]) else { continue };
                        let v = value_to_string(&pair[1]).unwrap_or_default();
                        if k == "info" {
                            info_json = v;
                        } else if k == "busy" {
                            busy = v;
                        } else if k == "concurrency" {
                            hash_concurrency = v;
                        }
                    }
                    let parsed: serde_json::Value =
                        serde_json::from_str(&info_json).unwrap_or(serde_json::Value::Null);
                    let hostname = parsed
                        .get("hostname")
                        .and_then(|v| v.as_str())
                        .unwrap_or("—")
                        .to_string();
                    let concurrency = parsed
                        .get("concurrency")
                        .and_then(|v| v.as_u64())
                        .map(|n| n.to_string())
                        .or_else(|| (!hash_concurrency.is_empty()).then_some(hash_concurrency))
                        .unwrap_or_else(|| "—".into());
                    let q_list = parsed
                        .get("queues")
                        .and_then(|v| v.as_array())
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|x| x.as_str())
                                .collect::<Vec<_>>()
                                .join(", ")
                        })
                        .unwrap_or_else(|| "—".into());
                    proc_rows.push(vec![
                        proc_id,
                        hostname,
                        format!("{busy} / {concurrency}"),
                        q_list,
                    ]);
                }
            }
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
            OverviewStat {
                label: "Processed".into(),
                value: processed.to_string(),
                tone: Some("ok".into()),
            },
            OverviewStat {
                label: "Total Failed".into(),
                value: total_failed.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Active Processes".into(),
                value: proc_rows.len().to_string(),
                tone: None,
            },
        ];
        let mut tables = Vec::new();
        if !rows.is_empty() {
            tables.push(OverviewTable {
                title: "Sidekiq Queues".into(),
                columns: vec!["Queue".into(), "Waiting Jobs".into()],
                rows,
                row_resource_ids: row_ids,
                row_highlights: vec![],
            });
        }
        if !proc_rows.is_empty() {
            tables.push(OverviewTable {
                title: "Sidekiq Processes".into(),
                columns: vec![
                    "Process".into(),
                    "Hostname".into(),
                    "Busy / Concurrency".into(),
                    "Queues".into(),
                ],
                rows: proc_rows,
                row_resource_ids: vec![],
                row_highlights: vec![],
            });
        }
        self.core.info_overview(extra, tables, vec![]).await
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
                    let mut lcmd = redis::cmd("LLEN");
                    lcmd.arg(self.k(&format!("queue:{q}")));
                    let len = match self.core.query_value(&lcmd).await {
                        Ok(Value::Int(i)) => i,
                        _ => 0,
                    };
                    items.push(Resource {
                        id: ResourceId::new(&q),
                        kind: ResourceKind::JobQueue,
                        name: q,
                        parent: None,
                        metadata: BTreeMap::from([("size".into(), serde_json::json!(len))]),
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
        let q = id.as_str();
        let queue_key = self.k(&format!("queue:{q}"));
        let mut cmd = redis::cmd("LLEN");
        cmd.arg(&queue_key);
        let len = match self.core.query_value(&cmd).await {
            Ok(Value::Int(i)) => i,
            _ => 0,
        };

        // Compute queue latency from oldest job (tail of Sidekiq's FIFO list)
        let mut tail_cmd = redis::cmd("LINDEX");
        tail_cmd.arg(&queue_key).arg(-1);
        let mut latency_sec: Option<f64> = None;
        if let Ok(v) = self.core.query_value(&tail_cmd).await {
            if let Some(raw) = value_to_string(&v) {
                if let Ok(job) = serde_json::from_str::<serde_json::Value>(&raw) {
                    if let Some(enq) = job.get("enqueued_at").and_then(|x| x.as_f64()) {
                        let now_ms = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as i64;
                        let enq_ms = sidekiq_ts_to_ms(enq);
                        latency_sec = Some(((now_ms - enq_ms).max(0) as f64) / 1000.0);
                    }
                }
            }
        }

        let count_for_queue = |zset: &str| {
            let key = self.k(zset);
            let q_name = q.to_string();
            let core = self.core.clone();
            async move {
                let mut zcmd = redis::cmd("ZRANGE");
                zcmd.arg(&key).arg(0).arg(199);
                let mut count = 0usize;
                if let Ok(Value::Array(items)) = core.query_value(&zcmd).await {
                    for it in items {
                        if let Some(raw) = value_to_string(&it) {
                            if let Ok(job) = serde_json::from_str::<serde_json::Value>(&raw) {
                                if job.get("queue").and_then(|v| v.as_str()) == Some(q_name.as_str()) {
                                    count += 1;
                                }
                            }
                        }
                    }
                }
                count
            }
        };

        let scheduled_q = count_for_queue("schedule").await;
        let retries_q = count_for_queue("retry").await;
        let dead_q = count_for_queue("dead").await;

        let mut workers_q = 0usize;
        let mut proc_cmd = redis::cmd("SMEMBERS");
        proc_cmd.arg(self.k("processes"));
        if let Ok(Value::Array(procs)) = self.core.query_value(&proc_cmd).await {
            for p_val in procs {
                if let Some(proc_id) = value_to_string(&p_val) {
                    let mut hcmd = redis::cmd("HGET");
                    hcmd.arg(self.k(&proc_id)).arg("info");
                    if let Ok(v) = self.core.query_value(&hcmd).await {
                        if let Some(raw) = value_to_string(&v) {
                            if let Ok(info) = serde_json::from_str::<serde_json::Value>(&raw) {
                                if info
                                    .get("queues")
                                    .and_then(|x| x.as_array())
                                    .map(|arr| arr.iter().any(|x| x.as_str() == Some(q)))
                                    .unwrap_or(false)
                                {
                                    workers_q += 1;
                                }
                            }
                        }
                    }
                }
            }
        }

        let latency_str = latency_sec
            .map(|s| format!("{s:.2}s"))
            .unwrap_or_else(|| "0.00s".into());
        let configs = vec![
            ConfigEntry {
                name: "queue".into(),
                value: Some(q.to_string()),
                source: "sidekiq".into(),
                is_read_only: true,
                is_sensitive: false,
            },
            ConfigEntry {
                name: "waiting_jobs".into(),
                value: Some(len.to_string()),
                source: "sidekiq".into(),
                is_read_only: true,
                is_sensitive: false,
            },
            ConfigEntry {
                name: "latency".into(),
                value: Some(latency_str.clone()),
                source: "sidekiq".into(),
                is_read_only: true,
                is_sensitive: false,
            },
            ConfigEntry {
                name: "scheduled".into(),
                value: Some(scheduled_q.to_string()),
                source: "sidekiq".into(),
                is_read_only: true,
                is_sensitive: false,
            },
            ConfigEntry {
                name: "retries".into(),
                value: Some(retries_q.to_string()),
                source: "sidekiq".into(),
                is_read_only: true,
                is_sensitive: false,
            },
            ConfigEntry {
                name: "dead".into(),
                value: Some(dead_q.to_string()),
                source: "sidekiq".into(),
                is_read_only: true,
                is_sensitive: false,
            },
            ConfigEntry {
                name: "worker_processes".into(),
                value: Some(workers_q.to_string()),
                source: "sidekiq".into(),
                is_read_only: true,
                is_sensitive: false,
            },
            ConfigEntry {
                name: "namespace".into(),
                value: Some(self.ns.clone().unwrap_or_else(|| "(none)".into())),
                source: "connection".into(),
                is_read_only: true,
                is_sensitive: false,
            },
        ];
        Ok(ResourceDetails {
            resource: Resource {
                id: id.clone(),
                kind: ResourceKind::JobQueue,
                name: q.to_string(),
                parent: None,
                metadata: BTreeMap::from([("size".into(), serde_json::json!(len))]),
            },
            attributes: BTreeMap::from([
                ("size".into(), serde_json::json!(len)),
                ("latency".into(), serde_json::json!(latency_str)),
                ("scheduled".into(), serde_json::json!(scheduled_q)),
                ("retries".into(), serde_json::json!(retries_q)),
                ("dead".into(), serde_json::json!(dead_q)),
                ("workers".into(), serde_json::json!(workers_q)),
            ]),
            children: vec![],
            configs,
        })
    }
}

#[async_trait]
impl ResourcePurge for SidekiqConnector {
    async fn purge(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let mut cmd = redis::cmd("DEL");
        cmd.arg(self.k(&format!("queue:{}", id.as_str())));
        self.core.query_value(&cmd).await?;
        Ok(())
    }
}

#[async_trait]
impl ResourceDelete for SidekiqConnector {
    async fn delete(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let q = id.as_str();
        let mut srem = redis::cmd("SREM");
        srem.arg(self.k("queues")).arg(q);
        self.core.query_value(&srem).await?;
        let mut del = redis::cmd("DEL");
        del.arg(self.k(&format!("queue:{q}")));
        self.core.query_value(&del).await?;
        Ok(())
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
                    let ts = parsed
                        .get("enqueued_at")
                        .or_else(|| parsed.get("created_at"))
                        .and_then(|v| v.as_f64())
                        .map(sidekiq_ts_to_ms);
                    items.push(Message {
                        id: Some(jid.clone()),
                        key: parsed
                            .get("class")
                            .and_then(|c| c.as_str())
                            .map(|s| s.as_bytes().to_vec()),
                        headers: vec![],
                        payload: raw.into_bytes(),
                        timestamp: ts,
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
        TailMode::ReadOnly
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
        let (tx, rx) = mpsc::channel(64);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let core = self.core.clone();
        let key = self.k(&format!("queue:{}", source.as_str()));
        let cfg = self.core.config.clone();

        tokio::spawn(async move {
            let mut seen = std::collections::HashSet::new();
            let make_msg = |raw: String| -> (String, Message) {
                let parsed: serde_json::Value =
                    serde_json::from_str(&raw).unwrap_or(serde_json::Value::Null);
                let jid = parsed
                    .get("jid")
                    .and_then(|j| j.as_str())
                    .map(String::from)
                    .unwrap_or_else(|| raw.clone());
                let ts = parsed
                    .get("enqueued_at")
                    .or_else(|| parsed.get("created_at"))
                    .and_then(|t| t.as_f64())
                    .map(sidekiq_ts_to_ms);
                let msg = Message {
                    id: Some(jid.clone()),
                    key: parsed
                        .get("class")
                        .and_then(|c| c.as_str())
                        .map(|s| s.as_bytes().to_vec()),
                    headers: vec![],
                    payload: raw.into_bytes(),
                    timestamp: ts,
                    position: Some(MessagePosition::Opaque { value: jid.clone() }),
                    metadata: BTreeMap::new(),
                };
                (jid, msg)
            };

            // Try non-destructive Redis MONITOR stream first so we observe every LPUSH/RPUSH
            // even when Sidekiq workers pop jobs in <1ms.
            if !cfg.tls {
                if let Some(ep) = cfg.endpoints.first() {
                    if let Ok(stream) = TcpStream::connect(ep).await {
                        let (reader, mut writer) = stream.into_split();
                        let mut lines = BufReader::new(reader).lines();
                        let mut ok = true;

                        if let Some(ref pass) = cfg.password {
                            let auth_cmd = if let Some(ref user) = cfg.username {
                                format!(
                                    "*3\r\n$4\r\nAUTH\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                                    user.len(),
                                    user,
                                    pass.len(),
                                    pass
                                )
                            } else {
                                format!("*2\r\n$4\r\nAUTH\r\n${}\r\n{}\r\n", pass.len(), pass)
                            };
                            if writer.write_all(auth_cmd.as_bytes()).await.is_err()
                                || !matches!(lines.next_line().await, Ok(Some(l)) if l.starts_with("+OK"))
                            {
                                ok = false;
                            }
                        }

                        if ok && cfg.database != 0 {
                            let db = cfg.database.to_string();
                            let sel = format!("*2\r\n$6\r\nSELECT\r\n${}\r\n{}\r\n", db.len(), db);
                            if writer.write_all(sel.as_bytes()).await.is_err()
                                || !matches!(lines.next_line().await, Ok(Some(l)) if l.starts_with("+OK"))
                            {
                                ok = false;
                            }
                        }

                        if ok
                            && writer.write_all(b"*1\r\n$7\r\nMONITOR\r\n").await.is_ok()
                            && matches!(lines.next_line().await, Ok(Some(l)) if l.starts_with("+OK"))
                        {
                            loop {
                                tokio::select! {
                                    _ = cancel_clone.cancelled() => {
                                        let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                                        return;
                                    }
                                    res = lines.next_line() => {
                                        match res {
                                            Ok(Some(line)) => {
                                                let payloads = parse_monitor_push_line(&line, &key);
                                                let mut msgs = Vec::new();
                                                for raw in payloads {
                                                    let (jid, msg) = make_msg(raw);
                                                    if seen.insert(jid) && compiled.matches(&msg) {
                                                        msgs.push(msg);
                                                    }
                                                }
                                                if seen.len() > 2000 {
                                                    seen.clear();
                                                }
                                                if !msgs.is_empty()
                                                    && tx.send(TailEvent::Messages { messages: msgs, dropped: 0 }).await.is_err()
                                                {
                                                    return;
                                                }
                                            }
                                            _ => break,
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            // Fallback: 200ms LRANGE polling snapshot if MONITOR is unavailable
            let mut interval = tokio::time::interval(Duration::from_millis(200));
            loop {
                tokio::select! {
                    _ = cancel_clone.cancelled() => {
                        let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                        break;
                    }
                    _ = interval.tick() => {
                        let mut cmd = redis::cmd("LRANGE");
                        cmd.arg(&key).arg(0).arg(49);
                        if let Ok(Value::Array(arr)) = core.query_value(&cmd).await {
                            let mut msgs = Vec::new();
                            for v in arr {
                                let Some(raw) = value_to_string(&v) else { continue };
                                let (jid, msg) = make_msg(raw);
                                if seen.insert(jid) && compiled.matches(&msg) {
                                    msgs.push(msg);
                                }
                            }
                            if seen.len() > 2000 {
                                seen.clear();
                            }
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

fn sidekiq_ts_to_ms(v: f64) -> i64 {
    if v >= 1e12 {
        v as i64
    } else {
        (v * 1000.0) as i64
    }
}

fn parse_monitor_push_line(line: &str, queue_key: &str) -> Vec<String> {
    let Some(pos) = line.find("] ") else {
        return Vec::new();
    };
    let rest = &line[pos + 2..];
    let mut tokens = Vec::new();
    let mut chars = rest.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '"' {
            let mut s = String::new();
            while let Some(nc) = chars.next() {
                if nc == '\\' {
                    if let Some(esc) = chars.next() {
                        match esc {
                            'n' => s.push('\n'),
                            'r' => s.push('\r'),
                            't' => s.push('\t'),
                            '"' => s.push('"'),
                            '\\' => s.push('\\'),
                            other => {
                                s.push('\\');
                                s.push(other);
                            }
                        }
                    }
                } else if nc == '"' {
                    break;
                } else {
                    s.push(nc);
                }
            }
            tokens.push(s);
        }
    }
    if tokens.len() >= 3 {
        let cmd = tokens[0].to_ascii_lowercase();
        if (cmd == "lpush" || cmd == "rpush" || cmd == "lpushx" || cmd == "rpushx")
            && tokens[1] == queue_key
        {
            return tokens.into_iter().skip(2).collect();
        }
    }
    Vec::new()
}

#[cfg(test)]
mod tests {
    use super::parse_monitor_push_line;

    #[test]
    fn parses_sidekiq_lpush_monitor_line() {
        let line = r#"+1796172500.123 [0 127.0.0.1:5000] "LPUSH" "queue:broker-events" "{\"class\":\"DemoJob\",\"jid\":\"abc123\"}""#;
        let out = parse_monitor_push_line(line, "queue:broker-events");
        assert_eq!(out, vec![r#"{"class":"DemoJob","jid":"abc123"}"#]);
    }
}
