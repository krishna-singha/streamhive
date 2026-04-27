use async_trait::async_trait;
use aws_config::Region;
use aws_sdk_sqs::{types::QueueAttributeName, Client};
use connector_sdk::{
    BrowseCapability, BrowseMode, BrowseQuery, Browser, CapabilitySet, CompiledTailFilter,
    ConfigField, ConfigSchema, ConnectionInfo, Connector, ConnectorConfig, ConnectorError,
    ConnectorErrorKind, ConnectorFactory, ConnectorMetadata, CreateResource, FailedItem,
    FailedPage, FailureStore, FailureStoreInfo, FieldKind, FilterCapability, Health,
    ItemOutcome, ItemResult, Message, MessagePage, MessagePosition, MessageRef, NewMessage,
    NodeRole, Page, PageRequest, PublishResult, Publisher, Resource, ResourceCreate,
    ResourceDelete, ResourceDetails, ResourceDiscovery, ResourceId, ResourceKind, ResourcePage,
    ResourcePurge, RetryOptions, Secrets, StartPointKind, TailCapability, TailEvent, TailHandle,
    TailMode, TailOptions, Tailer, Topology, TopologyKind, TopologyNode, TopologyProvider,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub struct SqsConnectorFactory;

#[async_trait]
impl ConnectorFactory for SqsConnectorFactory {
    fn kind(&self) -> &'static str {
        "sqs"
    }

    fn display_name(&self) -> &'static str {
        "AWS SQS"
    }

    fn config_schema(&self) -> ConfigSchema {
        ConfigSchema {
            fields: vec![
                ConfigField {
                    key: "region".into(),
                    label: "AWS Region".into(),
                    kind: FieldKind::Text,
                    required: true,
                    default_value: Some(serde_json::json!("us-east-1")),
                    placeholder: Some("us-east-1".into()),
                    options: vec![],
                    help: None,
                },
                ConfigField {
                    key: "endpoint_url".into(),
                    label: "Custom Endpoint URL (LocalStack)".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: None,
                    placeholder: Some("http://127.0.0.1:4566".into()),
                    options: vec![],
                    help: Some("Leave empty for real AWS SQS".into()),
                },
            ],
        }
    }

    async fn connect(
        &self,
        config: &ConnectorConfig,
        _secrets: &Secrets,
    ) -> connector_sdk::Result<Arc<dyn Connector>> {
        let region = config
            .settings
            .get("region")
            .and_then(|v| v.as_str())
            .unwrap_or("us-east-1")
            .to_string();
        let endpoint = config
            .settings
            .get("endpoint_url")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let mut loader = aws_config::from_env().region(Region::new(region.clone()));
        if let Some(ref ep) = endpoint {
            loader = loader.endpoint_url(ep);
        }
        let sdk_cfg = loader.load().await;
        let client = Client::new(&sdk_cfg);

        Ok(Arc::new(SqsConnector {
            client,
            region,
            endpoint,
        }))
    }
}

pub struct SqsConnector {
    client: Client,
    region: String,
    endpoint: Option<String>,
}

#[async_trait]
impl Connector for SqsConnector {
    fn metadata(&self) -> ConnectorMetadata {
        ConnectorMetadata {
            kind: "sqs".into(),
            display_name: "AWS SQS".into(),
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
                max_page_size: 10,
                seek_offset: false,
                seek_timestamp: false,
            }),
            tail: Some(TailCapability {
                mode: TailMode::ReceiveAffectsDelivery,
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
        }
    }

    async fn test(&self) -> connector_sdk::Result<ConnectionInfo> {
        let out = self
            .client
            .list_queues()
            .max_results(1)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        Ok(ConnectionInfo {
            status: "connected".into(),
            version: None,
            details: BTreeMap::from([
                ("region".into(), serde_json::json!(self.region)),
                ("queues_sampled".into(), serde_json::json!(out.queue_urls().len())),
            ]),
        })
    }

    async fn overview(&self) -> connector_sdk::Result<connector_sdk::OverviewData> {
        use connector_sdk::{AttentionItem, OverviewData, OverviewStat, OverviewTable};
        let queues = self
            .list_resources(None, PageRequest { limit: 100, cursor: None })
            .await?
            .items;
        let mut std_count = 0usize;
        let mut fifo_count = 0usize;
        let mut total_visible = 0u64;
        let mut total_inflight = 0u64;
        let mut total_delayed = 0u64;
        let mut dlq_policy_count = 0usize;
        let mut rows = Vec::new();
        let mut row_ids = Vec::new();
        let mut attention = Vec::new();

        for q in &queues {
            let is_fifo = q.name.ends_with(".fifo");
            if is_fifo {
                fifo_count += 1;
            } else {
                std_count += 1;
            }
            let attrs = self
                .describe(&q.id)
                .await
                .map(|d| d.attributes)
                .unwrap_or_default();
            let get_u64 = |k: &str| {
                attrs
                    .get(k)
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0)
            };
            let vis = get_u64("ApproximateNumberOfMessages");
            let inf = get_u64("ApproximateNumberOfMessagesNotVisible");
            let del = get_u64("ApproximateNumberOfMessagesDelayed");
            let has_dlq = attrs.contains_key("RedrivePolicy");
            if has_dlq {
                dlq_policy_count += 1;
            }
            total_visible += vis;
            total_inflight += inf;
            total_delayed += del;

            if vis > 0 && attention.len() < 5 {
                attention.push(AttentionItem {
                    resource_id: Some(q.id.as_str().to_string()),
                    title: format!("SQS Queue '{}'", q.name),
                    detail: format!("{vis} approx visible, {inf} in-flight"),
                    severity: "warn".into(),
                    target_tab: Some("messages".into()),
                });
            }
            row_ids.push(Some(q.id.as_str().to_string()));
            rows.push(vec![
                q.name.clone(),
                if is_fifo { "FIFO" } else { "Standard" }.into(),
                vis.to_string(),
                inf.to_string(),
                del.to_string(),
                if has_dlq { "Configured" } else { "—" }.into(),
            ]);
        }

        let stats = vec![
            OverviewStat {
                label: "Region".into(),
                value: self.region.clone(),
                tone: Some("info".into()),
            },
            OverviewStat {
                label: "Queues".into(),
                value: queues.len().to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Standard / FIFO".into(),
                value: format!("{std_count} / {fifo_count}"),
                tone: None,
            },
            OverviewStat {
                label: "Approx Visible".into(),
                value: total_visible.to_string(),
                tone: Some(if total_visible > 0 { "warn" } else { "ok" }.into()),
            },
            OverviewStat {
                label: "Approx In-Flight".into(),
                value: total_inflight.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Approx Delayed".into(),
                value: total_delayed.to_string(),
                tone: None,
            },
            OverviewStat {
                label: "Queues w/ DLQ".into(),
                value: dlq_policy_count.to_string(),
                tone: None,
            },
        ];

        let tables = if rows.is_empty() {
            vec![]
        } else {
            vec![OverviewTable {
                title: "SQS Queues".into(),
                columns: vec![
                    "Name".into(),
                    "Type".into(),
                    "Visible".into(),
                    "In-Flight".into(),
                    "Delayed".into(),
                    "Dead-Letter Policy".into(),
                ],
                rows,
                row_resource_ids: row_ids,
                row_highlights: vec![],
            }]
        };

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
impl ResourceDiscovery for SqsConnector {
    async fn list_resources(
        &self,
        _parent: Option<&ResourceId>,
        page: PageRequest,
    ) -> connector_sdk::Result<ResourcePage> {
        let mut req = self
            .client
            .list_queues()
            .max_results(PageRequest::bounded(page.limit, 1000) as i32);
        if let Some(tok) = page.cursor {
            req = req.next_token(tok);
        }
        let out = req
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        let items = out
            .queue_urls()
            .iter()
            .map(|url| {
                let name = url.rsplit('/').next().unwrap_or(url).to_string();
                Resource {
                    id: ResourceId::new(url),
                    kind: ResourceKind::Queue,
                    name,
                    parent: None,
                    metadata: BTreeMap::from([("url".into(), serde_json::json!(url))]),
                }
            })
            .collect();
        Ok(Page {
            items,
            next_cursor: out.next_token().map(String::from),
        })
    }

    async fn describe(&self, id: &ResourceId) -> connector_sdk::Result<ResourceDetails> {
        let out = self
            .client
            .get_queue_attributes()
            .queue_url(id.as_str())
            .attribute_names(QueueAttributeName::All)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        let attrs: BTreeMap<String, serde_json::Value> = out
            .attributes()
            .map(|m| {
                m.iter()
                    .map(|(k, v)| (k.as_str().to_string(), serde_json::json!(v)))
                    .collect()
            })
            .unwrap_or_default();
        let name = id.as_str().rsplit('/').next().unwrap_or(id.as_str());
        Ok(ResourceDetails {
            resource: Resource {
                id: id.clone(),
                kind: ResourceKind::Queue,
                name: name.to_string(),
                parent: None,
                metadata: BTreeMap::new(),
            },
            attributes: attrs,
            children: vec![],
            configs: vec![],
        })
    }
}

#[async_trait]
impl ResourceCreate for SqsConnector {
    async fn create(&self, request: CreateResource) -> connector_sdk::Result<Resource> {
        let out = self
            .client
            .create_queue()
            .queue_name(&request.name)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        let url = out.queue_url().unwrap_or_default().to_string();
        Ok(Resource {
            id: ResourceId::new(&url),
            kind: ResourceKind::Queue,
            name: request.name,
            parent: None,
            metadata: BTreeMap::from([("url".into(), serde_json::json!(url))]),
        })
    }
}

#[async_trait]
impl ResourceDelete for SqsConnector {
    async fn delete(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        self.client
            .delete_queue()
            .queue_url(id.as_str())
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl ResourcePurge for SqsConnector {
    async fn purge(&self, id: &ResourceId) -> connector_sdk::Result<()> {
        self.client
            .purge_queue()
            .queue_url(id.as_str())
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(())
    }
}

#[async_trait]
impl Publisher for SqsConnector {
    async fn publish(
        &self,
        target: &ResourceId,
        message: NewMessage,
    ) -> connector_sdk::Result<PublishResult> {
        let body = String::from_utf8_lossy(&message.payload).to_string();
        let out = self
            .client
            .send_message()
            .queue_url(target.as_str())
            .message_body(body)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(PublishResult {
            id: out.message_id().map(String::from),
            position: None,
            metadata: BTreeMap::new(),
        })
    }
}

#[async_trait]
impl Browser for SqsConnector {
    fn browse_mode(&self) -> BrowseMode {
        BrowseMode::ReceiveAffectsDelivery
    }

    async fn browse(
        &self,
        source: &ResourceId,
        query: BrowseQuery,
    ) -> connector_sdk::Result<MessagePage> {
        let limit = PageRequest::bounded(query.page.limit, 10) as i32;
        let out = self
            .client
            .receive_message()
            .queue_url(source.as_str())
            .max_number_of_messages(limit)
            .wait_time_seconds(1)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let mut items = Vec::new();
        for m in out.messages() {
            if let Some(rh) = m.receipt_handle() {
                let _ = self
                    .client
                    .change_message_visibility()
                    .queue_url(source.as_str())
                    .receipt_handle(rh)
                    .visibility_timeout(0)
                    .send()
                    .await;
            }
            items.push(Message {
                id: m.message_id().map(String::from),
                key: None,
                headers: vec![],
                payload: m.body().unwrap_or_default().as_bytes().to_vec(),
                timestamp: None,
                position: m
                    .message_id()
                    .map(|id| MessagePosition::Opaque { value: id.to_string() }),
                metadata: BTreeMap::new(),
            });
        }
        Ok(Page {
            items,
            next_cursor: None,
        })
    }
}

#[async_trait]
impl Tailer for SqsConnector {
    fn tail_mode(&self) -> TailMode {
        TailMode::ReceiveAffectsDelivery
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
        let (tx, rx) = mpsc::channel(128);
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let client = self.client.clone();
        let url = source.as_str().to_string();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = cancel_clone.cancelled() => {
                        let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                        break;
                    }
                    res = client.receive_message().queue_url(&url).max_number_of_messages(10).wait_time_seconds(5).send() => {
                        if let Ok(out) = res {
                            let mut msgs = Vec::new();
                            for m in out.messages() {
                                if let Some(rh) = m.receipt_handle() {
                                    let _ = client.change_message_visibility().queue_url(&url).receipt_handle(rh).visibility_timeout(0).send().await;
                                }
                                let msg = Message {
                                    id: m.message_id().map(String::from),
                                    key: None,
                                    headers: vec![],
                                    payload: m.body().unwrap_or_default().as_bytes().to_vec(),
                                    timestamp: None,
                                    position: None,
                                    metadata: BTreeMap::new(),
                                };
                                if compiled.matches(&msg) {
                                    msgs.push(msg);
                                }
                            }
                            if !msgs.is_empty() && tx.send(TailEvent::Messages { messages: msgs, dropped: 0 }).await.is_err() {
                                break;
                            }
                        } else {
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            }
        });

        Ok(TailHandle { rx, cancel })
    }
}

#[async_trait]
impl FailureStore for SqsConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        let queues = self
            .list_resources(None, PageRequest::default())
            .await?
            .items;
        let dlqs = queues
            .into_iter()
            .filter(|q| q.name.to_lowercase().contains("dlq") || q.name.to_lowercase().contains("dead"))
            .map(|q| FailureStoreInfo {
                id: q.id,
                name: q.name,
                target_resource: None,
                native: true,
                count: None,
            })
            .collect();
        Ok(dlqs)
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
            .enumerate()
            .map(|(i, m)| FailedItem {
                reference: MessageRef {
                    id: m.id.clone().unwrap_or_else(|| i.to_string()),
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
            next_cursor: None,
        })
    }

    async fn retry(
        &self,
        store: &ResourceId,
        items: &[MessageRef],
        options: RetryOptions,
    ) -> connector_sdk::Result<Vec<ItemResult>> {
        // Attempt native SQS redrive first when no custom target override is given
        if options.target_override.is_none() {
            if let Ok(details) = self.describe(store).await {
                if let Some(arn) = details.attributes.get("QueueArn").and_then(|v| v.as_str()) {
                    if self
                        .client
                        .start_message_move_task()
                        .source_arn(arn)
                        .send()
                        .await
                        .is_ok()
                    {
                        return Ok(items
                            .iter()
                            .map(|r| ItemResult {
                                reference: r.clone(),
                                outcome: ItemOutcome::Ok,
                            })
                            .collect());
                    }
                }
            }
        }
        Ok(items
            .iter()
            .map(|r| ItemResult {
                reference: r.clone(),
                outcome: ItemOutcome::Unknown {
                    reason: "Provide target queue or configure SQS source QueueArn for native redrive".into(),
                },
            })
            .collect())
    }
}

#[async_trait]
impl TopologyProvider for SqsConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        Ok(Topology {
            kind: TopologyKind::ManagedService,
            id: Some(self.region.clone()),
            name: Some(format!("AWS SQS ({})", self.region)),
            nodes: vec![TopologyNode {
                id: "sqs-managed".into(),
                name: Some(format!("AWS SQS ({})", self.region)),
                endpoint: self.endpoint.clone(),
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
