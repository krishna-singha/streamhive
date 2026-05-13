use async_trait::async_trait;
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, BrowseStart, Browser, CapabilitySet,
    CompiledTailFilter, ConfigEntry, ConfigSchema, ConnectionInfo, Connector, ConnectorConfig,
    ConnectorError, ConnectorErrorKind, ConnectorFactory, ConnectorMetadata, ConsumerGroupDetails,
    ConsumerGroupMember, ConsumerGroupPartitionOffset, ConsumerGroupSummary, CreateResource,
    FailedItem, FailedPage, FailureMapping, FailureStore, FailureStoreInfo, FilterCapability,
    Header, ItemOutcome, ItemResult, Message, MessagePage, MessagePosition, MessageRef,
    NewMessage, OffsetResetTarget, Page, PageRequest, PublishResult, Publisher, ResetOffsetsRequest,
    Resource, ResourceCreate, ResourceDelete, ResourceDetails, ResourceDiscovery, ResourceId,
    ResourceKind, ResourcePage, ResourcePurge, RetryOptions, Secrets, StartPoint, StartPointKind,
    TailCapability, TailEvent, TailHandle, TailMode, TailOptions, Tailer, Topology,
    TopologyProvider,
};
use redis::Value;
use redis_core::{value_to_string, RedisConfig, RedisCore};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct RedisStreamsConnectorFactory;

#[async_trait]
impl ConnectorFactory for RedisStreamsConnectorFactory {
    fn kind(&self) -> &'static str {
        "redis_streams"
    }

    fn display_name(&self) -> &'static str {
        "Redis Streams"
    }

    fn config_schema(&self) -> ConfigSchema {
        ConfigSchema {
            fields: RedisConfig::schema_fields(),
        }
    }

    async fn connect(
        &self,
        config: &ConnectorConfig,
        secrets: &Secrets,
    ) -> connector_sdk::Result<Arc<dyn Connector>> {
        let rc = RedisConfig::from_connector_config(config, secrets)?;
        let core = RedisCore::connect(rc).await?;
        Ok(Arc::new(RedisStreamsConnector {
            core,
            failure_mappings: config.failure_mappings.clone(),
        }))
    }
}

pub struct RedisStreamsConnector {
    core: RedisCore,
    failure_mappings: Vec<FailureMapping>,
}

#[async_trait]
impl Connector for RedisStreamsConnector {
    fn metadata(&self) -> ConnectorMetadata {
        ConnectorMetadata {
            kind: "redis_streams".into(),
            display_name: "Redis Streams".into(),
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
                seek_offset: false,
                seek_timestamp: true,
            }),
            tail: Some(TailCapability {
                mode: TailMode::ReadOnly,
                start_points: vec![
                    StartPointKind::Latest,
                    StartPointKind::Earliest,
                    StartPointKind::StreamId,
                    StartPointKind::Timestamp,
                ],
                partitions: false,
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
            failure_store: !self.failure_mappings.is_empty(),
            topology: true,
            jobs: false,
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
        let streams = self
            .list_resources(None, PageRequest { limit: 100, cursor: None })
            .await?
            .items;
        let dlq_map: BTreeMap<String, String> = self
            .failure_mappings
            .iter()
            .map(|m| (m.target.clone(), m.source.clone()))
            .collect();

        let mut total_entries: i64 = 0;
        let mut total_groups: usize = 0;
        let mut total_consumers: i64 = 0;
        let mut total_pending: i64 = 0;
        let mut total_lag: i64 = 0;
        let mut rows = Vec::new();
        let mut row_ids = Vec::new();
        let mut group_rows = Vec::new();
        for s in &streams {
            let mut cmd = redis::cmd("XLEN");
            cmd.arg(s.id.as_str());
            let len = match self.core.query_value(&cmd).await {
                Ok(Value::Int(i)) => i,
                _ => 0,
            };
            let groups = self.xinfo_groups(s.id.as_str()).await;
            let consumers: i64 = groups.iter().map(|g| g.consumers).sum();
            let pending: i64 = groups.iter().map(|g| g.pending).sum();
            let lag: i64 = groups.iter().filter_map(|g| g.lag).sum();
            total_entries += len;
            total_groups += groups.len();
            total_consumers += consumers;
            total_pending += pending;
            total_lag += lag;
            let dlq = dlq_map.get(&s.name).cloned().unwrap_or_else(|| "—".into());
            row_ids.push(Some(s.id.as_str().to_string()));
            rows.push(vec![
                s.name.clone(),
                len.to_string(),
                groups.len().to_string(),
                consumers.to_string(),
                pending.to_string(),
                lag.to_string(),
                dlq,
            ]);
            for g in groups {
                group_rows.push(vec![
                    s.name.clone(),
                    g.name,
                    g.consumers.to_string(),
                    g.pending.to_string(),
                    g.lag.map(|l| l.to_string()).unwrap_or_else(|| "—".into()),
                    g.last_delivered_id,
                ]);
            }
        }

        let extra = vec![
            OverviewStat {
                label: "Streams".into(),
                value: streams.len().to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Stored Entries".into(),
                value: total_entries.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Consumer Groups".into(),
                value: total_groups.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Consumers".into(),
                value: total_consumers.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Pending (PEL)".into(),
                value: total_pending.to_string(),
                tone: Some(if total_pending > 0 { "warn" } else { "ok" }.into()),
            },
            OverviewStat {
                label: "Total Lag".into(),
                value: total_lag.to_string(),
                tone: Some(if total_lag > 0 { "warn" } else { "ok" }.into()),
            },
        ];
        let mut tables = Vec::new();
        if !rows.is_empty() {
            tables.push(OverviewTable {
                title: "Streams".into(),
                columns: vec![
                    "Stream".into(),
                    "Length".into(),
                    "Groups".into(),
                    "Consumers".into(),
                    "Pending".into(),
                    "Lag".into(),
                    "Mapped DLQ".into(),
                ],
                rows,
                row_resource_ids: row_ids,
                row_highlights: vec![],
            });
        }
        if !group_rows.is_empty() {
            tables.push(OverviewTable {
                title: "Consumer Groups".into(),
                columns: vec![
                    "Stream".into(),
                    "Group".into(),
                    "Consumers".into(),
                    "Pending".into(),
                    "Lag".into(),
                    "Last Delivered ID".into(),
                ],
                rows: group_rows,
                row_resource_ids: vec![],
                row_highlights: vec![],
            });
        }
        self.core.info_overview(extra, tables, vec![]).await
    }

    async fn disconnect(&self) -> connector_sdk::Result<()> {
        Ok(())
    }

    async fn list_consumer_groups(&self) -> connector_sdk::Result<Vec<ConsumerGroupSummary>> {
        let streams = self
            .list_resources(None, PageRequest { limit: 200, cursor: None })
            .await?
            .items;
        let mut out = Vec::new();
        for s in streams {
            for g in self.xinfo_groups(s.id.as_str()).await {
                out.push(ConsumerGroupSummary {
                    id: format!("{}::{}", s.name, g.name),
                    state: if g.consumers > 0 {
                        "Active".into()
                    } else {
                        "Empty".into()
                    },
                    protocol_type: format!("pending: {}, lag: {}", g.pending, g.lag.unwrap_or(0)),
                    members: g.consumers as usize,
                });
            }
        }
        Ok(out)
    }

    async fn describe_consumer_group(
        &self,
        group_id: &str,
    ) -> connector_sdk::Result<ConsumerGroupDetails> {
        let (stream, group) = split_stream_group(group_id)?;
        let groups = self.xinfo_groups(stream).await;
        let g = groups
            .into_iter()
            .find(|g| g.name == group)
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    format!("Consumer group '{group}' not found on stream '{stream}'"),
                )
            })?;

        let consumers = self.xinfo_consumers(stream, group).await;
        let members = consumers
            .into_iter()
            .map(|c| ConsumerGroupMember {
                member_id: c.name,
                client_id: format!("pending={}", c.pending),
                client_host: format!("idle={}ms", c.idle_ms),
                assignments: vec![stream.to_string()],
            })
            .collect();

        let offsets = vec![ConsumerGroupPartitionOffset {
            topic: stream.to_string(),
            partition: 0,
            committed_offset: Some(g.entries_read),
            earliest_offset: 0,
            latest_offset: g.entries_read + g.lag.unwrap_or(0),
            lag: g.lag,
        }];

        Ok(ConsumerGroupDetails {
            id: group_id.to_string(),
            state: if g.consumers > 0 { "Active".into() } else { "Empty".into() },
            protocol_type: format!("last-delivered-id: {}", g.last_delivered_id),
            protocol: "redis-stream-group".into(),
            members,
            offsets,
        })
    }

    async fn delete_consumer_group(&self, group_id: &str) -> connector_sdk::Result<()> {
        let (stream, group) = split_stream_group(group_id)?;
        let mut cmd = redis::cmd("XGROUP");
        cmd.arg("DESTROY").arg(stream).arg(group);
        self.core.query_value(&cmd).await?;
        Ok(())
    }

    async fn reset_consumer_group_offsets(
        &self,
        group_id: &str,
        request: ResetOffsetsRequest,
    ) -> connector_sdk::Result<()> {
        let (stream, group) = split_stream_group(group_id)?;
        let id_arg = match request.target {
            OffsetResetTarget::Earliest => "0-0".to_string(),
            OffsetResetTarget::Latest => "$".to_string(),
            OffsetResetTarget::Offset { offset } => format!("{offset}-0"),
            OffsetResetTarget::Timestamp { timestamp_ms } => format!("{timestamp_ms}-0"),
        };
        let mut cmd = redis::cmd("XGROUP");
        cmd.arg("SETID").arg(stream).arg(group).arg(&id_arg);
        self.core.query_value(&cmd).await?;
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
impl ResourceDiscovery for RedisStreamsConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let keys = self.core.scan_keys("*", 500).await?;
        let mut streams = Vec::new();
        for k in keys {
            let mut cmd = redis::cmd("TYPE");
            cmd.arg(&k);
            if let Ok(val) = self.core.query_value(&cmd).await {
                if value_to_string(&val).as_deref() == Some("stream") {
                    let mut xlen = redis::cmd("XLEN");
                    xlen.arg(&k);
                    let len = match self.core.query_value(&xlen).await {
                        Ok(Value::Int(i)) => i,
                        _ => 0,
                    };
                    let groups = self.xinfo_groups(&k).await.len();
                    streams.push(Resource {
                        id: ResourceId::new(&k),
                        kind: ResourceKind::Stream,
                        name: k,
                        parent: None,
                        metadata: BTreeMap::from([
                            ("length".into(), serde_json::json!(len)),
                            ("groups".into(), serde_json::json!(groups)),
                        ]),
                    });
                }
            }
        }
        streams.sort_by(|a, b| a.name.cmp(&b.name));
        let limit = PageRequest::bounded(page.limit, 200);
        let offset: usize = page.cursor.as_deref().and_then(|c| c.parse().ok()).unwrap_or(0);
        let items: Vec<Resource> = streams.iter().skip(offset).take(limit).cloned().collect();
        let next_cursor = if offset + items.len() < streams.len() {
            Some((offset + items.len()).to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }

    async fn describe(&self, id: &ResourceId) -> connector_sdk::Result<ResourceDetails> {
        let stream = id.as_str();
        let mut cmd = redis::cmd("XLEN");
        cmd.arg(stream);
        let len_val = self.core.query_value(&cmd).await?;
        let len = match len_val {
            Value::Int(i) => i,
            _ => 0,
        };
        let groups = self.xinfo_groups(stream).await;
        let pending: i64 = groups.iter().map(|g| g.pending).sum();
        let mut configs = vec![
            ConfigEntry {
                name: "length".into(),
                value: Some(len.to_string()),
                source: "stream".into(),
                is_read_only: true,
                is_sensitive: false,
            },
            ConfigEntry {
                name: "consumer_groups".into(),
                value: Some(groups.len().to_string()),
                source: "stream".into(),
                is_read_only: true,
                is_sensitive: false,
            },
        ];
        let mut xinfo = redis::cmd("XINFO");
        xinfo.arg("STREAM").arg(stream);
        if let Ok(Value::Array(items)) = self.core.query_value(&xinfo).await {
            for pair in items.chunks_exact(2) {
                if let Some(k) = value_to_string(&pair[0]) {
                    if matches!(
                        k.as_str(),
                        "last-generated-id" | "max-deleted-entry-id" | "entries-added" | "radix-tree-keys" | "radix-tree-nodes"
                    ) {
                        configs.push(ConfigEntry {
                            name: k,
                            value: value_to_string(&pair[1]),
                            source: "xinfo".into(),
                            is_read_only: true,
                            is_sensitive: false,
                        });
                    }
                }
            }
        }
        Ok(ResourceDetails {
            resource: Resource {
                id: id.clone(),
                kind: ResourceKind::Stream,
                name: stream.to_string(),
                parent: None,
                metadata: BTreeMap::from([
                    ("length".into(), serde_json::json!(len)),
                    ("groups".into(), serde_json::json!(groups.len())),
                ]),
            },
            attributes: BTreeMap::from([
                ("length".into(), serde_json::json!(len)),
                ("groups".into(), serde_json::json!(groups.len())),
                ("pending".into(), serde_json::json!(pending)),
            ]),
            children: vec![],
            configs,
        })
    }
}

#[async_trait]
impl ResourceCreate for RedisStreamsConnector {
    async fn create(&self, request: CreateResource) -> connector_sdk::Result<Resource> {
        let mut cmd = redis::cmd("XGROUP");
        cmd.arg("CREATE")
            .arg(&request.name)
            .arg("streamhive-init")
            .arg("$")
            .arg("MKSTREAM");
        let _ = self.core.query_value(&cmd).await;
        let mut del_grp = redis::cmd("XGROUP");
        del_grp.arg("DESTROY").arg(&request.name).arg("streamhive-init");
        let _ = self.core.query_value(&del_grp).await;

        Ok(Resource {
            id: ResourceId::new(&request.name),
            kind: ResourceKind::Stream,
            name: request.name,
            parent: None,
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl ResourceDelete for RedisStreamsConnector {
    async fn delete(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let mut cmd = redis::cmd("DEL");
        cmd.arg(id.as_str());
        self.core.query_value(&cmd).await?;
        Ok(())
    }
}

#[async_trait]
impl ResourcePurge for RedisStreamsConnector {
    async fn purge(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let mut cmd = redis::cmd("XTRIM");
        cmd.arg(id.as_str()).arg("MAXLEN").arg(0);
        self.core.query_value(&cmd).await?;
        Ok(())
    }
}

#[async_trait]
impl Publisher for RedisStreamsConnector {
    async fn publish(
        &self,
        target: &ResourceId,
        message: NewMessage,
    ) -> connector_sdk::Result<PublishResult> {
        let mut cmd = redis::cmd("XADD");
        cmd.arg(target.as_str()).arg("*");
        if let Some(ref k) = message.key {
            cmd.arg("key").arg(k.as_slice());
        }
        cmd.arg("payload").arg(message.payload.as_slice());
        for h in &message.headers {
            cmd.arg(&h.key).arg(h.value.as_slice());
        }
        let val = self.core.query_value(&cmd).await?;
        let id = value_to_string(&val).unwrap_or_else(|| "*".into());
        Ok(PublishResult {
            id: Some(id.clone()),
            position: Some(MessagePosition::RedisStream { id }),
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl Browser for RedisStreamsConnector {
    fn browse_mode(&self) -> BrowseMode {
        BrowseMode::ReadOnly
    }

    async fn browse(
        &self,
        source: &ResourceId,
        query: BrowseQuery,
    ) -> connector_sdk::Result<MessagePage> {
        let limit = PageRequest::bounded(query.page.limit, 200);
        let (reverse, start_id) = match (&query.page.cursor, &query.start) {
            (Some(c), _) => (false, format!("({c}")),
            (None, Some(BrowseStart::Latest)) => (true, "+".into()),
            (None, Some(BrowseStart::StreamId { id })) => (false, id.clone()),
            (None, Some(BrowseStart::Timestamp { timestamp_ms })) => {
                (false, format!("{timestamp_ms}-0"))
            }
            _ => (false, "-".into()),
        };

        let mut cmd = if reverse {
            redis::cmd("XREVRANGE")
        } else {
            redis::cmd("XRANGE")
        };
        if reverse {
            cmd.arg(source.as_str()).arg(&start_id).arg("-");
        } else {
            cmd.arg(source.as_str()).arg(&start_id).arg("+");
        }
        cmd.arg("COUNT").arg(limit);

        let val = self.core.query_value(&cmd).await?;
        let items = parse_stream_entries(&val);
        let next_cursor = if items.len() == limit {
            items.last().and_then(|m| m.id.clone())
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
        let mut cmd = redis::cmd("XDEL");
        cmd.arg(source.as_str()).arg(message_id);
        self.core.query_value(&cmd).await?;
        Ok(())
    }
}

#[async_trait]
impl Tailer for RedisStreamsConnector {
    fn tail_mode(&self) -> TailMode {
        TailMode::ReadOnly
    }

    fn supported_start_points(&self) -> Vec<StartPointKind> {
        vec![
            StartPointKind::Latest,
            StartPointKind::Earliest,
            StartPointKind::StreamId,
            StartPointKind::Timestamp,
        ]
    }

    async fn start(
        &self,
        source: &ResourceId,
        options: TailOptions,
    ) -> connector_sdk::Result<TailHandle> {
        let compiled = CompiledTailFilter::compile(options.filter)?;
        let stream = source.as_str().to_string();
        let mut last_id = match options.start {
            StartPoint::Earliest => "0-0".to_string(),
            StartPoint::StreamId { value } => value,
            StartPoint::Timestamp { timestamp_ms } => format!("{timestamp_ms}-0"),
            _ => {
                // Resolve current tail ID once so messages arriving between XREAD
                // poll cycles are never skipped by repeating "$".
                let mut rev = redis::cmd("XREVRANGE");
                rev.arg(&stream).arg("+").arg("-").arg("COUNT").arg(1);
                match self.core.query_value(&rev).await {
                    Ok(val) => parse_stream_entries(&val)
                        .first()
                        .and_then(|m| m.id.clone())
                        .unwrap_or_else(|| "0-0".to_string()),
                    Err(_) => "$".to_string(),
                }
            }
        };

        let (tx, rx) = mpsc::channel(256);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let core = self.core.clone();

        tokio::spawn(async move {
            loop {
                if cancel_clone.is_cancelled() {
                    let _ = tx
                        .send(TailEvent::Ended {
                            reason: "Cancelled".into(),
                        })
                        .await;
                    break;
                }
                let mut cmd = redis::cmd("XREAD");
                cmd.arg("COUNT")
                    .arg(100)
                    .arg("BLOCK")
                    .arg(500)
                    .arg("STREAMS")
                    .arg(&stream)
                    .arg(&last_id);

                tokio::select! {
                    _ = cancel_clone.cancelled() => {
                        let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                        break;
                    }
                    res = core.query_value(&cmd) => {
                        match res {
                            Ok(val) => {
                                let msgs = parse_xread_response(&val);
                                if let Some(last) = msgs.last().and_then(|m| m.id.as_ref()) {
                                    last_id = last.clone();
                                }
                                let filtered: Vec<Message> = msgs.into_iter().filter(|m| compiled.matches(m)).collect();
                                if !filtered.is_empty() && tx.send(TailEvent::Messages { messages: filtered, dropped: 0 }).await.is_err() {
                                    break;
                                }
                            }
                            Err(e) => {
                                let _ = tx.send(TailEvent::Warning { message: e.message }).await;
                                tokio::time::sleep(Duration::from_millis(500)).await;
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
impl FailureStore for RedisStreamsConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        Ok(self
            .failure_mappings
            .iter()
            .map(|m| FailureStoreInfo {
                id: ResourceId::new(&m.source),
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
        let target = options
            .target_override
            .or_else(|| {
                self.failure_mappings
                    .iter()
                    .find(|m| m.source == store.as_str())
                    .map(|m| ResourceId::new(&m.target))
            })
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    "No target stream mapped",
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
                    Ok(_) => {
                        if options.delete_source {
                            let mut cmd = redis::cmd("XDEL");
                            cmd.arg(store.as_str()).arg(&item_ref.id);
                            let _ = self.core.query_value(&cmd).await;
                        }
                        results.push(ItemResult {
                            reference: item_ref.clone(),
                            outcome: ItemOutcome::Ok,
                        });
                    }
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
impl TopologyProvider for RedisStreamsConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        self.core.discover_topology().await
    }
}

struct StreamGroupInfo {
    name: String,
    consumers: i64,
    pending: i64,
    last_delivered_id: String,
    entries_read: i64,
    lag: Option<i64>,
}

struct StreamConsumerInfo {
    name: String,
    pending: i64,
    idle_ms: i64,
}

fn split_stream_group(group_id: &str) -> connector_sdk::Result<(&str, &str)> {
    group_id.split_once("::").ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "Redis Streams group ID must be in '<stream>::<group>' format",
        )
    })
}

fn value_to_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Int(i) => Some(*i),
        other => value_to_string(other).and_then(|s| s.parse().ok()),
    }
}

impl RedisStreamsConnector {
    async fn xinfo_groups(&self, stream: &str) -> Vec<StreamGroupInfo> {
        let mut cmd = redis::cmd("XINFO");
        cmd.arg("GROUPS").arg(stream);
        let Ok(Value::Array(groups)) = self.core.query_value(&cmd).await else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for g in groups {
            let Value::Array(kvs) = g else { continue };
            let mut info = StreamGroupInfo {
                name: String::new(),
                consumers: 0,
                pending: 0,
                last_delivered_id: "0-0".into(),
                entries_read: 0,
                lag: None,
            };
            for pair in kvs.chunks_exact(2) {
                let Some(k) = value_to_string(&pair[0]) else { continue };
                match k.as_str() {
                    "name" => info.name = value_to_string(&pair[1]).unwrap_or_default(),
                    "consumers" => info.consumers = value_to_i64(&pair[1]).unwrap_or(0),
                    "pending" => info.pending = value_to_i64(&pair[1]).unwrap_or(0),
                    "last-delivered-id" => {
                        info.last_delivered_id = value_to_string(&pair[1]).unwrap_or_else(|| "0-0".into())
                    }
                    "entries-read" => info.entries_read = value_to_i64(&pair[1]).unwrap_or(0),
                    "lag" => info.lag = value_to_i64(&pair[1]),
                    _ => {}
                }
            }
            if !info.name.is_empty() {
                out.push(info);
            }
        }
        out
    }

    async fn xinfo_consumers(&self, stream: &str, group: &str) -> Vec<StreamConsumerInfo> {
        let mut cmd = redis::cmd("XINFO");
        cmd.arg("CONSUMERS").arg(stream).arg(group);
        let Ok(Value::Array(consumers)) = self.core.query_value(&cmd).await else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for c in consumers {
            let Value::Array(kvs) = c else { continue };
            let mut info = StreamConsumerInfo {
                name: String::new(),
                pending: 0,
                idle_ms: 0,
            };
            for pair in kvs.chunks_exact(2) {
                let Some(k) = value_to_string(&pair[0]) else { continue };
                match k.as_str() {
                    "name" => info.name = value_to_string(&pair[1]).unwrap_or_default(),
                    "pending" => info.pending = value_to_i64(&pair[1]).unwrap_or(0),
                    "idle" => info.idle_ms = value_to_i64(&pair[1]).unwrap_or(0),
                    _ => {}
                }
            }
            if !info.name.is_empty() {
                out.push(info);
            }
        }
        out
    }
}

fn parse_xread_response(val: &Value) -> Vec<Message> {
    if let Value::Array(streams) = val {
        if let Some(Value::Array(pair)) = streams.first() {
            if pair.len() == 2 {
                return parse_stream_entries(&pair[1]);
            }
        }
    }
    Vec::new()
}

fn parse_stream_entries(val: &Value) -> Vec<Message> {
    let mut out = Vec::new();
    let Value::Array(entries) = val else {
        return out;
    };
    for entry in entries {
        let Value::Array(parts) = entry else {
            continue;
        };
        if parts.len() != 2 {
            continue;
        }
        let id = value_to_string(&parts[0]).unwrap_or_default();
        let ts = id
            .split('-')
            .next()
            .and_then(|s| s.parse::<i64>().ok());
        let mut headers = Vec::new();
        let mut payload = Vec::new();
        let mut key = None;

        if let Value::Array(kvs) = &parts[1] {
            for pair in kvs.chunks(2) {
                if pair.len() != 2 {
                    continue;
                }
                let k = value_to_string(&pair[0]).unwrap_or_default();
                let v_bytes = match &pair[1] {
                    Value::BulkString(b) => b.clone(),
                    other => value_to_string(other).unwrap_or_default().into_bytes(),
                };
                if k == "payload" && payload.is_empty() {
                    payload = v_bytes;
                } else if k == "key" && key.is_none() {
                    key = Some(v_bytes);
                } else {
                    headers.push(Header {
                        key: k,
                        value: v_bytes,
                    });
                }
            }
        }
        if payload.is_empty() && !headers.is_empty() {
            let obj: BTreeMap<String, String> = headers
                .iter()
                .map(|h| (h.key.clone(), String::from_utf8_lossy(&h.value).to_string()))
                .collect();
            payload = serde_json::to_vec(&obj).unwrap_or_default();
        }
        out.push(Message {
            id: Some(id.clone()),
            key,
            headers,
            payload,
            timestamp: ts,
            position: Some(MessagePosition::RedisStream { id }),
            metadata: BTreeMap::new(),
        });
    }
    out
}
