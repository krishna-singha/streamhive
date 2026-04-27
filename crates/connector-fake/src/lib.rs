use async_trait::async_trait;
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, BrowseStart, Browser, CapabilitySet,
    CompiledTailFilter, ConfigField, ConfigSchema, ConnectionInfo, Connector, ConnectorConfig,
    ConnectorError, ConnectorErrorKind, ConnectorFactory, ConnectorMetadata, CreateResource,
    FailedItem, FailedPage, FailureStore, FailureStoreInfo, FieldKind, FilterCapability, Header,
    Health, ItemOutcome, ItemResult, Message, MessagePage, MessagePosition, MessageRef, NewMessage,
    NodeRole, Page, PageRequest, PublishResult, Publisher, Resource, ResourceCreate,
    ResourceDelete, ResourceDetails, ResourceDiscovery, ResourceId, ResourceKind, ResourcePage,
    ResourcePurge, RetryOptions, Secrets, StartPoint, StartPointKind, TailCapability, TailEvent,
    TailHandle, TailMode, TailOptions, Tailer, Topology, TopologyEdge, TopologyKind,
    TopologyNode, TopologyProvider,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod tests;

pub struct FakeConnectorFactory;

#[async_trait]
impl ConnectorFactory for FakeConnectorFactory {
    fn kind(&self) -> &'static str {
        "fake"
    }

    fn display_name(&self) -> &'static str {
        "Demo / In-Memory Broker"
    }

    fn config_schema(&self) -> ConfigSchema {
        ConfigSchema {
            fields: vec![
                ConfigField {
                    key: "cluster_name".into(),
                    label: "Cluster Name".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: Some(serde_json::json!("local-demo")),
                    placeholder: Some("local-demo".into()),
                    options: vec![],
                    help: Some("Logical name for the in-memory demo deployment".into()),
                },
                ConfigField {
                    key: "seed_messages".into(),
                    label: "Seed Sample Messages".into(),
                    kind: FieldKind::Boolean,
                    required: false,
                    default_value: Some(serde_json::json!(true)),
                    placeholder: None,
                    options: vec![],
                    help: Some("Populate sample topics and dead-letter entries on connect".into()),
                },
            ],
        }
    }

    async fn connect(
        &self,
        config: &ConnectorConfig,
        _secrets: &Secrets,
    ) -> connector_sdk::Result<Arc<dyn Connector>> {
        let cluster_name = config
            .settings
            .get("cluster_name")
            .and_then(|v| v.as_str())
            .unwrap_or("local-demo")
            .to_string();
        let seed = config
            .settings
            .get("seed_messages")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        Ok(Arc::new(FakeConnector::new(cluster_name, seed)))
    }
}

struct TopicData {
    resource: Resource,
    messages: Vec<Message>,
}

pub struct FakeConnector {
    cluster_name: String,
    topics: Arc<RwLock<BTreeMap<String, TopicData>>>,
    dlq: Arc<RwLock<Vec<FailedItem>>>,
    tx: broadcast::Sender<(String, Message)>,
}

impl FakeConnector {
    pub fn new(cluster_name: String, seed: bool) -> Self {
        let (tx, _) = broadcast::channel(1024);
        let mut topics = BTreeMap::new();
        let mut dlq = Vec::new();

        if seed {
            let now = now_ms();
            let orders_res = Resource {
                id: ResourceId::new("orders"),
                kind: ResourceKind::Topic,
                name: "orders".into(),
                parent: None,
                metadata: BTreeMap::from([
                    ("partitions".into(), serde_json::json!(3)),
                    ("retention_ms".into(), serde_json::json!(604800000)),
                ]),
            };
            let orders_msgs = (0..12)
                .map(|i| {
                    let payload = serde_json::json!({
                        "order_id": format!("ord-{:04}", 1000 + i),
                        "amount": 19.99 + (i as f64) * 5.0,
                        "currency": "USD",
                        "status": if i % 4 == 0 { "priority" } else { "created" }
                    });
                    Message {
                        id: Some(format!("0:{i}")),
                        key: Some(format!("cust-{}", i % 4).into_bytes()),
                        headers: vec![Header {
                            key: "trace-id".into(),
                            value: format!("tr-{i:04}").into_bytes(),
                        }],
                        payload: serde_json::to_vec(&payload).unwrap_or_default(),
                        timestamp: Some(now - (12 - i) * 1000),
                        position: Some(MessagePosition::Kafka {
                            partition: (i % 3) as i32,
                            offset: i,
                        }),
                        metadata: BTreeMap::new(),
                    }
                })
                .collect();
            topics.insert(
                "orders".into(),
                TopicData {
                    resource: orders_res,
                    messages: orders_msgs,
                },
            );

            let payments_res = Resource {
                id: ResourceId::new("payments"),
                kind: ResourceKind::Topic,
                name: "payments".into(),
                parent: None,
                metadata: BTreeMap::from([("partitions".into(), serde_json::json!(2))]),
            };
            topics.insert(
                "payments".into(),
                TopicData {
                    resource: payments_res,
                    messages: vec![Message {
                        id: Some("0:0".into()),
                        key: Some(b"pay-901".to_vec()),
                        headers: vec![],
                        payload: br#"{"payment_id":"pay-901","ok":true}"#.to_vec(),
                        timestamp: Some(now - 5000),
                        position: Some(MessagePosition::Kafka {
                            partition: 0,
                            offset: 0,
                        }),
                        metadata: BTreeMap::new(),
                    }],
                },
            );

            dlq.push(FailedItem {
                reference: MessageRef {
                    id: "dlq-1".into(),
                    position: Some(MessagePosition::Kafka {
                        partition: 0,
                        offset: 0,
                    }),
                    receipt: None,
                },
                message: Message {
                    id: Some("dlq-1".into()),
                    key: Some(b"ord-9999".to_vec()),
                    headers: vec![Header {
                        key: "x-error".into(),
                        value: b"Downstream timeout".to_vec(),
                    }],
                    payload: br#"{"order_id":"ord-9999","amount":142.50}"#.to_vec(),
                    timestamp: Some(now - 30_000),
                    position: Some(MessagePosition::Kafka {
                        partition: 0,
                        offset: 0,
                    }),
                    metadata: BTreeMap::new(),
                },
                reason: Some("Downstream timeout".into()),
                error_detail: Some("HTTP 504 from inventory-service after 3 retries".into()),
                attempts: Some(3),
                original_resource: Some(ResourceId::new("orders")),
                metadata: BTreeMap::new(),
            });
        }

        Self {
            cluster_name,
            topics: Arc::new(RwLock::new(topics)),
            dlq: Arc::new(RwLock::new(dlq)),
            tx,
        }
    }
}

#[async_trait]
impl Connector for FakeConnector {
    fn metadata(&self) -> ConnectorMetadata {
        ConnectorMetadata {
            kind: "fake".into(),
            display_name: "Demo / In-Memory Broker".into(),
            version: Some("2.2.0-demo".into()),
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
            consumer_groups: false,
            failure_store: true,
            topology: true,
            jobs: false,
        }
    }

    async fn test(&self) -> connector_sdk::Result<ConnectionInfo> {
        Ok(ConnectionInfo {
            status: "connected".into(),
            version: Some("2.2.0-demo".into()),
            details: BTreeMap::from([("cluster".into(), serde_json::json!(self.cluster_name))]),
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
}

#[async_trait]
impl ResourceDiscovery for FakeConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let guard = self.topics.read().unwrap();
        let limit = PageRequest::bounded(page.limit, 200);
        let offset: usize = page
            .cursor
            .as_deref()
            .and_then(|c| c.parse().ok())
            .unwrap_or(0);
        let all: Vec<Resource> = guard.values().map(|t| t.resource.clone()).collect();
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
        let guard = self.topics.read().unwrap();
        let topic = guard
            .get(id.as_str())
            .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found"))?;
        Ok(ResourceDetails {
            resource: topic.resource.clone(),
            attributes: BTreeMap::from([(
                "message_count".into(),
                serde_json::json!(topic.messages.len()),
            )]),
            children: vec![],
            configs: vec![],
        })
    }
}

#[async_trait]
impl ResourceCreate for FakeConnector {
    async fn create(&self, request: CreateResource) -> connector_sdk::Result<Resource> {
        let mut guard = self.topics.write().unwrap();
        if guard.contains_key(&request.name) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Conflict,
                format!("Resource '{}' already exists", request.name),
            ));
        }
        let res = Resource {
            id: ResourceId::new(&request.name),
            kind: request.kind,
            name: request.name.clone(),
            parent: request.parent,
            metadata: request.options,
        };
        guard.insert(
            request.name,
            TopicData {
                resource: res.clone(),
                messages: Vec::new(),
            },
        );
        Ok(res)
    }
}

#[async_trait]
impl ResourceDelete for FakeConnector {
    async fn delete(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let mut guard = self.topics.write().unwrap();
        guard
            .remove(id.as_str())
            .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found"))?;
        Ok(())
    }
}

#[async_trait]
impl ResourcePurge for FakeConnector {
    async fn purge(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        let mut guard = self.topics.write().unwrap();
        let topic = guard
            .get_mut(id.as_str())
            .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found"))?;
        topic.messages.clear();
        Ok(())
    }
}

#[async_trait]
impl Publisher for FakeConnector {
    async fn publish(
        &self,
        target: &ResourceId,
        message: NewMessage,
    ) -> connector_sdk::Result<PublishResult> {
        let mut guard = self.topics.write().unwrap();
        let topic = guard
            .get_mut(target.as_str())
            .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found"))?;
        let offset = topic.messages.len() as i64;
        let pos = MessagePosition::Kafka {
            partition: 0,
            offset,
        };
        let msg = Message {
            id: Some(format!("0:{offset}")),
            key: message.key,
            headers: message.headers,
            payload: message.payload,
            timestamp: Some(now_ms()),
            position: Some(pos.clone()),
            metadata: message.attributes,
        };
        topic.messages.push(msg.clone());
        let _ = self.tx.send((target.as_str().to_string(), msg));
        Ok(PublishResult {
            id: Some(format!("0:{offset}")),
            position: Some(pos),
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl Browser for FakeConnector {
    fn browse_mode(&self) -> BrowseMode {
        BrowseMode::ReadOnly
    }

    async fn browse(
        &self,
        source: &ResourceId,
        query: BrowseQuery,
    ) -> connector_sdk::Result<MessagePage> {
        let guard = self.topics.read().unwrap();
        let topic = guard
            .get(source.as_str())
            .ok_or_else(|| ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found"))?;
        let limit = PageRequest::bounded(query.page.limit, 200);
        let start_idx: usize = match (&query.page.cursor, &query.start) {
            (Some(c), _) => c.parse().unwrap_or(0),
            (None, Some(BrowseStart::Offset { offset, .. })) => (*offset).max(0) as usize,
            (None, Some(BrowseStart::Latest)) => topic.messages.len().saturating_sub(limit),
            (None, Some(BrowseStart::Timestamp { timestamp_ms })) => topic
                .messages
                .iter()
                .position(|m| m.timestamp.unwrap_or(0) >= *timestamp_ms)
                .unwrap_or(topic.messages.len()),
            _ => 0,
        };

        let items: Vec<Message> = topic
            .messages
            .iter()
            .skip(start_idx)
            .take(limit)
            .cloned()
            .collect();
        let next_cursor = if start_idx + items.len() < topic.messages.len() {
            Some((start_idx + items.len()).to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }
}

#[async_trait]
impl Tailer for FakeConnector {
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
        let snapshot: Vec<Message> = {
            let guard = self.topics.read().unwrap();
            let topic = guard.get(source.as_str()).ok_or_else(|| {
                ConnectorError::new(ConnectorErrorKind::NotFound, "Topic not found")
            })?;
            match &options.start {
                StartPoint::Earliest => topic.messages.clone(),
                StartPoint::Offset { value } => {
                    let idx: usize = value.parse().unwrap_or(0);
                    topic.messages.iter().skip(idx).cloned().collect()
                }
                StartPoint::Timestamp { timestamp_ms } => topic
                    .messages
                    .iter()
                    .filter(|m| m.timestamp.unwrap_or(0) >= *timestamp_ms)
                    .cloned()
                    .collect(),
                _ => Vec::new(),
            }
        };

        let (tx, rx) = mpsc::channel(256);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let mut bcast = self.tx.subscribe();
        let target = source.as_str().to_string();

        tokio::spawn(async move {
            let initial: Vec<Message> = snapshot
                .into_iter()
                .filter(|m| compiled.matches(m))
                .collect();
            if !initial.is_empty() && tx.send(TailEvent::Messages { messages: initial, dropped: 0 }).await.is_err() {
                return;
            }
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
                    res = bcast.recv() => {
                        match res {
                            Ok((topic_name, msg)) if topic_name == target => {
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
                            Ok(_) => {}
                            Err(broadcast::error::RecvError::Closed) => break,
                            Err(broadcast::error::RecvError::Lagged(_)) => {}
                        }
                    }
                }
            }
        });

        Ok(TailHandle { rx, cancel })
    }
}

#[async_trait]
impl FailureStore for FakeConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        let count = self.dlq.read().unwrap().len() as u64;
        Ok(vec![FailureStoreInfo {
            id: ResourceId::new("orders.dlq"),
            name: "orders.dlq".into(),
            target_resource: Some(ResourceId::new("orders")),
            native: false,
            count: Some(count),
        }])
    }

    async fn list_failed(
        &self,
        _store: &ResourceId,
        page: PageRequest,
    ) -> connector_sdk::Result<FailedPage> {
        let guard = self.dlq.read().unwrap();
        let limit = PageRequest::bounded(page.limit, 200);
        let offset: usize = page
            .cursor
            .as_deref()
            .and_then(|c| c.parse().ok())
            .unwrap_or(0);
        let items: Vec<FailedItem> = guard.iter().skip(offset).take(limit).cloned().collect();
        let next_cursor = if offset + items.len() < guard.len() {
            Some((offset + items.len()).to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }

    async fn retry(
        &self,
        _store: &ResourceId,
        items: &[MessageRef],
        options: RetryOptions,
    ) -> connector_sdk::Result<Vec<ItemResult>> {
        let target = options
            .target_override
            .unwrap_or_else(|| ResourceId::new("orders"));
        let mut results = Vec::with_capacity(items.len());
        let delay = if options.rate_per_sec > 0 {
            Duration::from_secs_f64(1.0 / options.rate_per_sec as f64)
        } else {
            Duration::from_millis(50)
        };

        for item_ref in items {
            let found = {
                let guard = self.dlq.read().unwrap();
                guard
                    .iter()
                    .find(|f| f.reference.id == item_ref.id)
                    .cloned()
            };
            match found {
                Some(failed) => {
                    let pub_res = self
                        .publish(
                            &target,
                            NewMessage {
                                key: failed.message.key,
                                headers: failed.message.headers,
                                payload: failed.message.payload,
                                attributes: failed.message.metadata,
                            },
                        )
                        .await;
                    match pub_res {
                        Ok(_) => {
                            if options.delete_source {
                                let mut guard = self.dlq.write().unwrap();
                                guard.retain(|f| f.reference.id != item_ref.id);
                            }
                            results.push(ItemResult {
                                reference: item_ref.clone(),
                                outcome: ItemOutcome::Ok,
                            });
                        }
                        Err(e) => {
                            results.push(ItemResult {
                                reference: item_ref.clone(),
                                outcome: ItemOutcome::Failed { error: e.message },
                            });
                        }
                    }
                }
                None => results.push(ItemResult {
                    reference: item_ref.clone(),
                    outcome: ItemOutcome::Failed {
                        error: "Item not found in failure store".into(),
                    },
                }),
            }
            tokio::time::sleep(delay).await;
        }
        Ok(results)
    }
}

#[async_trait]
impl TopologyProvider for FakeConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        Ok(Topology {
            kind: TopologyKind::Cluster,
            id: Some(self.cluster_name.clone()),
            name: Some(self.cluster_name.clone()),
            nodes: vec![
                TopologyNode {
                    id: "node-1".into(),
                    name: Some("demo-broker-1".into()),
                    endpoint: Some("127.0.0.1:9092".into()),
                    role: Some(NodeRole::Controller),
                    health: Health::Healthy,
                    version: Some("2.2.0-demo".into()),
                    metadata: BTreeMap::new(),
                },
                TopologyNode {
                    id: "node-2".into(),
                    name: Some("demo-broker-2".into()),
                    endpoint: Some("127.0.0.1:9093".into()),
                    role: Some(NodeRole::Broker),
                    health: Health::Healthy,
                    version: Some("2.2.0-demo".into()),
                    metadata: BTreeMap::new(),
                },
            ],
            edges: vec![TopologyEdge {
                from: "node-1".into(),
                to: "node-2".into(),
                label: Some("replication".into()),
            }],
            metadata: BTreeMap::new(),
        })
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
