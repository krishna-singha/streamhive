use async_trait::async_trait;
use aws_config::Region;
use aws_sdk_sqs::{
    config::Credentials,
    types::{
        ChangeMessageVisibilityBatchRequestEntry, Message as SqsMessage, MessageAttributeValue,
        MessageSystemAttributeName, QueueAttributeName,
    },
    Client,
};
use connector_sdk::{
    AttentionItem, BrowseCapability, BrowseMode, BrowseQuery, Browser, CapabilitySet,
    CompiledTailFilter, ConfigEntry, ConfigField, ConfigSchema, ConnectionInfo, Connector,
    ConnectorConfig, ConnectorError, ConnectorErrorKind, ConnectorFactory, ConnectorMetadata,
    CreateResource, FailedItem, FailedPage, FailureStore, FailureStoreInfo, FieldKind,
    FilterCapability, Header, Health, ItemOutcome, ItemResult, Message, MessagePage,
    MessagePosition, MessageRef, NewMessage, NodeRole, OverviewData, OverviewStat, OverviewTable,
    Page, PageRequest, PublishResult, Publisher, Resource, ResourceCreate, ResourceDelete,
    ResourceDetails, ResourceDiscovery, ResourceId, ResourceKind, ResourcePage, ResourcePurge,
    RetryOptions, Secrets, StartPointKind, TailCapability, TailEvent, TailHandle, TailMode,
    TailOptions, Tailer, Topology, TopologyEdge, TopologyKind, TopologyNode, TopologyProvider,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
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
                ConfigField {
                    key: "access_key_id".into(),
                    label: "Access Key ID".into(),
                    kind: FieldKind::Text,
                    required: false,
                    default_value: None,
                    placeholder: Some("Optional (uses AWS credential chain or 'test' for local)".into()),
                    options: vec![],
                    help: Some("Optional AWS Access Key ID".into()),
                },
                ConfigField {
                    key: "secret_access_key".into(),
                    label: "Secret Access Key".into(),
                    kind: FieldKind::Secret,
                    required: false,
                    default_value: None,
                    placeholder: None,
                    options: vec![],
                    help: Some("Optional AWS Secret Access Key".into()),
                },
            ],
        }
    }

    async fn connect(
        &self,
        config: &ConnectorConfig,
        secrets: &Secrets,
    ) -> connector_sdk::Result<Arc<dyn Connector>> {
        let region = config
            .settings
            .get("region")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("us-east-1")
            .to_string();
        let endpoint = config
            .settings
            .get("endpoint_url")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        let access_key = config
            .settings
            .get("access_key_id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| secrets.get("access_key_id").map(String::from));
        let secret_key = secrets
            .get("secret_access_key")
            .map(String::from)
            .or_else(|| {
                config
                    .settings
                    .get("secret_access_key")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
            });

        let mut loader =
            aws_config::defaults(aws_config::BehaviorVersion::latest()).region(Region::new(region.clone()));
        if let Some(ref ep) = endpoint {
            loader = loader.endpoint_url(ep);
        }

        if let (Some(ak), Some(sk)) = (access_key, secret_key) {
            loader = loader.credentials_provider(Credentials::new(
                ak,
                sk,
                None,
                None,
                "streamhive-config",
            ));
        } else if endpoint.is_some()
            && std::env::var("AWS_ACCESS_KEY_ID").is_err()
            && std::env::var("AWS_PROFILE").is_err()
        {
            // LocalStack / ElasticMQ work with dummy credentials when none are configured.
            loader = loader.credentials_provider(Credentials::new(
                "test",
                "test",
                None,
                None,
                "streamhive-local-emulator",
            ));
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

fn queue_name_from_url(url: &str) -> String {
    url.rsplit('/').next().unwrap_or(url).to_string()
}

fn parse_redrive_policy(raw: Option<&str>) -> Option<(String, Option<u64>)> {
    let raw = raw?;
    let val: serde_json::Value = serde_json::from_str(raw).ok()?;
    let target_arn = val.get("deadLetterTargetArn")?.as_str()?.to_string();
    let max_receive = val
        .get("maxReceiveCount")
        .and_then(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()));
    Some((target_arn, max_receive))
}

fn is_dlq_name(name: &str) -> bool {
    let lower = name.to_lowercase();
    let base = lower.strip_suffix(".fifo").unwrap_or(&lower);
    base.ends_with("-dlq")
        || base.ends_with("_dlq")
        || base.ends_with(".dlq")
        || base.ends_with("-dead")
        || base.ends_with(".dead")
        || base.ends_with("-dlt")
        || base.ends_with(".dlt")
        || base.contains("dlq")
        || base.contains("dead-letter")
        || base.contains("dead_letter")
}

fn infer_source_name_from_dlq(dlq_name: &str) -> Option<String> {
    let (base, suffix) = if let Some(b) = dlq_name.strip_suffix(".fifo") {
        (b, ".fifo")
    } else {
        (dlq_name, "")
    };
    for pat in ["-dlq", "_dlq", ".dlq", "-dead", ".dead", "-dlt", ".dlt"] {
        if let Some(stem) = base.strip_suffix(pat) {
            if !stem.is_empty() {
                return Some(format!("{stem}{suffix}"));
            }
        }
    }
    None
}

fn sqs_message_to_sdk(m: &SqsMessage) -> Message {
    let sys = m.attributes();
    let mut metadata = BTreeMap::new();

    if let Some(rh) = m.receipt_handle() {
        metadata.insert("receipt_handle".into(), serde_json::json!(rh));
    }
    if let Some(md5) = m.md5_of_body() {
        metadata.insert("md5_of_body".into(), serde_json::json!(md5));
    }

    let mut key: Option<Vec<u8>> = None;
    let mut timestamp: Option<i64> = None;
    let mut seq_num: Option<String> = None;

    if let Some(attrs) = sys {
        if let Some(ts) = attrs
            .get(&MessageSystemAttributeName::SentTimestamp)
            .and_then(|s| s.parse::<i64>().ok())
        {
            timestamp = Some(ts);
            metadata.insert("sent_timestamp".into(), serde_json::json!(ts));
        }
        if let Some(rc) = attrs
            .get(&MessageSystemAttributeName::ApproximateReceiveCount)
            .and_then(|s| s.parse::<u64>().ok())
        {
            metadata.insert("approximate_receive_count".into(), serde_json::json!(rc));
        }
        if let Some(gid) = attrs.get(&MessageSystemAttributeName::MessageGroupId) {
            key = Some(gid.as_bytes().to_vec());
            metadata.insert("message_group_id".into(), serde_json::json!(gid));
        }
        if let Some(seq) = attrs.get(&MessageSystemAttributeName::SequenceNumber) {
            seq_num = Some(seq.clone());
            metadata.insert("sequence_number".into(), serde_json::json!(seq));
        }
        if let Some(dedup) = attrs.get(&MessageSystemAttributeName::MessageDeduplicationId) {
            metadata.insert("message_deduplication_id".into(), serde_json::json!(dedup));
        }
    }

    let mut headers = Vec::new();
    if let Some(msg_attrs) = m.message_attributes() {
        for (k, v) in msg_attrs {
            let val = if let Some(s) = v.string_value() {
                s.as_bytes().to_vec()
            } else if let Some(b) = v.binary_value() {
                b.as_ref().to_vec()
            } else {
                Vec::new()
            };
            headers.push(Header {
                key: k.clone(),
                value: val,
            });
        }
        headers.sort_by(|a, b| a.key.cmp(&b.key));
    }

    let position = seq_num
        .or_else(|| m.message_id().map(String::from))
        .map(|value| MessagePosition::Opaque { value });

    Message {
        id: m.message_id().map(String::from),
        key,
        headers,
        payload: m.body().unwrap_or_default().as_bytes().to_vec(),
        timestamp,
        position,
        metadata,
    }
}

async fn reset_visibility_batch(client: &Client, queue_url: &str, receipt_handles: &[String]) {
    for (chunk_idx, chunk) in receipt_handles.chunks(10).enumerate() {
        let entries: Vec<ChangeMessageVisibilityBatchRequestEntry> = chunk
            .iter()
            .enumerate()
            .filter_map(|(i, rh)| {
                ChangeMessageVisibilityBatchRequestEntry::builder()
                    .id(format!("r_{chunk_idx}_{i}"))
                    .receipt_handle(rh)
                    .visibility_timeout(0)
                    .build()
                    .ok()
            })
            .collect();
        if !entries.is_empty() {
            let _ = client
                .change_message_visibility_batch()
                .queue_url(queue_url)
                .set_entries(Some(entries))
                .send()
                .await;
        }
    }
}

impl SqsConnector {
    async fn fetch_queue_attributes(
        &self,
        queue_url: &str,
    ) -> connector_sdk::Result<BTreeMap<String, serde_json::Value>> {
        let out = self
            .client
            .get_queue_attributes()
            .queue_url(queue_url)
            .attribute_names(QueueAttributeName::All)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;
        Ok(out
            .attributes()
            .map(|m| {
                m.iter()
                    .map(|(k, v)| (k.as_str().to_string(), serde_json::json!(v)))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn peek_queue_messages(
        &self,
        queue_url: &str,
        limit: usize,
    ) -> connector_sdk::Result<Vec<Message>> {
        let target = limit.clamp(1, 100);
        let mut collected = Vec::new();
        let mut seen_ids = HashSet::new();
        let mut receipt_handles = Vec::new();
        let mut empty_polls = 0usize;

        while collected.len() < target && empty_polls < 2 {
            let batch_size = (target - collected.len()).min(10) as i32;
            let wait_secs = if collected.is_empty() && empty_polls == 0 {
                1
            } else {
                0
            };
            let out = self
                .client
                .receive_message()
                .queue_url(queue_url)
                .max_number_of_messages(batch_size)
                .wait_time_seconds(wait_secs)
                .visibility_timeout(15)
                .message_system_attribute_names(MessageSystemAttributeName::All)
                .message_attribute_names("All")
                .send()
                .await
                .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

            let msgs = out.messages();
            if msgs.is_empty() {
                empty_polls += 1;
                continue;
            }

            let mut added_any = false;
            for m in msgs {
                if let Some(rh) = m.receipt_handle() {
                    receipt_handles.push(rh.to_string());
                }
                let id_key = m.message_id().unwrap_or_default().to_string();
                if id_key.is_empty() || seen_ids.insert(id_key) {
                    collected.push(sqs_message_to_sdk(m));
                    added_any = true;
                }
            }
            if !added_any {
                break;
            }
        }

        if !receipt_handles.is_empty() {
            reset_visibility_batch(&self.client, queue_url, &receipt_handles).await;
        }

        Ok(collected)
    }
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
                max_page_size: 100,
                seek_offset: false,
                seek_timestamp: false,
            }),
            tail: Some(TailCapability {
                mode: TailMode::PollingSnapshot,
                start_points: vec![StartPointKind::Latest],
                partitions: false,
                filters: FilterCapability {
                    key: true,
                    headers: true,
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
            schemas: false,
        }
    }

    async fn test(&self) -> connector_sdk::Result<ConnectionInfo> {
        let out = self
            .client
            .list_queues()
            .max_results(100)
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Connection, e.to_string()))?;
        let mut details = BTreeMap::from([
            ("region".into(), serde_json::json!(self.region)),
            ("queues".into(), serde_json::json!(out.queue_urls().len())),
        ]);
        if let Some(ref ep) = self.endpoint {
            details.insert("endpoint".into(), serde_json::json!(ep));
        }
        Ok(ConnectionInfo {
            status: "connected".into(),
            version: None,
            details,
        })
    }

    async fn overview(&self) -> connector_sdk::Result<OverviewData> {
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
        let mut dlq_queues_count = 0usize;
        let mut dlq_messages_total = 0u64;
        let mut long_poll_count = 0usize;
        let mut encrypted_count = 0usize;
        let mut rows = Vec::new();
        let mut row_ids = Vec::new();
        let mut row_highlights = Vec::new();
        let mut attention = Vec::new();

        let mut all_attrs = Vec::with_capacity(queues.len());
        let mut referenced_dlq_arns = HashSet::new();

        for q in &queues {
            let attrs = self.fetch_queue_attributes(q.id.as_str()).await.unwrap_or_default();
            if let Some((arn, _)) =
                parse_redrive_policy(attrs.get("RedrivePolicy").and_then(|v| v.as_str()))
            {
                referenced_dlq_arns.insert(arn);
            }
            all_attrs.push(attrs);
        }

        for (q, attrs) in queues.iter().zip(all_attrs.iter()) {
            let is_fifo = q.name.ends_with(".fifo")
                || attrs
                    .get("FifoQueue")
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| s.eq_ignore_ascii_case("true"));
            if is_fifo {
                fifo_count += 1;
            } else {
                std_count += 1;
            }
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
            let vis_timeout = get_u64("VisibilityTimeout");
            let retention_secs = get_u64("MessageRetentionPeriod");
            let delay_secs = get_u64("DelaySeconds");
            let wait_secs = get_u64("ReceiveMessageWaitTimeSeconds");
            let max_size_bytes = get_u64("MaximumMessageSize");
            let has_kms = attrs
                .get("KmsMasterKeyId")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.is_empty());
            let has_sse_sqs = attrs
                .get("SqsManagedSseEnabled")
                .and_then(|v| v.as_str())
                .is_some_and(|s| s.eq_ignore_ascii_case("true"));
            if wait_secs > 0 {
                long_poll_count += 1;
            }
            if has_kms || has_sse_sqs {
                encrypted_count += 1;
            }
            let arn = attrs.get("QueueArn").and_then(|v| v.as_str()).unwrap_or("");
            let is_dlq = referenced_dlq_arns.contains(arn) || is_dlq_name(&q.name);

            let redrive = parse_redrive_policy(attrs.get("RedrivePolicy").and_then(|v| v.as_str()));
            if redrive.is_some() {
                dlq_policy_count += 1;
            }
            if is_dlq {
                dlq_queues_count += 1;
                dlq_messages_total += vis;
            }

            total_visible += vis;
            total_inflight += inf;
            total_delayed += del;

            if is_dlq && vis > 0 && attention.len() < 5 {
                attention.push(AttentionItem {
                    resource_id: Some(q.id.as_str().to_string()),
                    title: format!("Dead-Letter Queue '{}'", q.name),
                    detail: format!("{vis} dead-lettered message(s) waiting"),
                    severity: "error".into(),
                    target_tab: Some("dead-letters".into()),
                });
            } else if vis > 0 && attention.len() < 5 {
                attention.push(AttentionItem {
                    resource_id: Some(q.id.as_str().to_string()),
                    title: format!("SQS Queue '{}'", q.name),
                    detail: format!("{vis} approx visible, {inf} in-flight"),
                    severity: "warn".into(),
                    target_tab: Some("messages".into()),
                });
            } else if inf > 0 && attention.len() < 5 {
                attention.push(AttentionItem {
                    resource_id: Some(q.id.as_str().to_string()),
                    title: format!("SQS Queue '{}'", q.name),
                    detail: format!("{inf} message(s) currently in-flight"),
                    severity: "info".into(),
                    target_tab: Some("messages".into()),
                });
            }

            let dlq_label = match redrive {
                Some((_, Some(max_rc))) => format!("maxReceive={max_rc}"),
                Some((_, None)) => "Configured".into(),
                None if is_dlq => "DLQ".into(),
                None => "—".into(),
            };
            let retention_label = if retention_secs >= 86400 {
                format!("{}d", retention_secs / 86400)
            } else if retention_secs > 0 {
                format!("{retention_secs}s")
            } else {
                "—".into()
            };

            row_ids.push(Some(q.id.as_str().to_string()));
            row_highlights.push(if is_dlq && vis > 0 {
                Some("error".into())
            } else if vis > 0 {
                Some("warn".into())
            } else {
                None
            });
            let max_size_label = if max_size_bytes >= 1024 {
                format!("{} KB", max_size_bytes / 1024)
            } else if max_size_bytes > 0 {
                format!("{max_size_bytes} B")
            } else {
                "—".into()
            };
            let enc_label = if has_kms {
                "KMS"
            } else if has_sse_sqs {
                "SSE-SQS"
            } else {
                "None"
            };

            rows.push(vec![
                q.name.clone(),
                if is_fifo { "FIFO" } else { "Standard" }.into(),
                vis.to_string(),
                inf.to_string(),
                del.to_string(),
                format!("{vis_timeout}s"),
                retention_label,
                format!("{delay_secs}s"),
                format!("{wait_secs}s"),
                max_size_label,
                enc_label.into(),
                dlq_label,
            ]);
        }

        let total_messages = total_visible + total_inflight + total_delayed;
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
                label: "Total Messages".into(),
                value: total_messages.to_string(),
                tone: Some(if total_messages > 0 { "info" } else { "ok" }.into()),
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
                label: "Dead-Letter Messages".into(),
                value: dlq_messages_total.to_string(),
                tone: Some(if dlq_messages_total > 0 { "error" } else { "ok" }.into()),
            },
            OverviewStat {
                label: "DLQs / w/ Policy".into(),
                value: format!("{dlq_queues_count} / {dlq_policy_count}"),
                tone: None,
            },
            OverviewStat {
                label: "Long-Poll Queues".into(),
                value: format!("{long_poll_count} / {}", queues.len()),
                tone: None,
            },
            OverviewStat {
                label: "Encrypted Queues".into(),
                value: format!("{encrypted_count} / {}", queues.len()),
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
                    "Visibility".into(),
                    "Retention".into(),
                    "Delay".into(),
                    "Long Poll".into(),
                    "Max Size".into(),
                    "Encryption".into(),
                    "Dead-Letter".into(),
                ],
                rows,
                row_resource_ids: row_ids,
                row_highlights,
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
                let name = queue_name_from_url(url);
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
        let attrs = self.fetch_queue_attributes(id.as_str()).await?;
        let name = queue_name_from_url(id.as_str());
        let config_keys = [
            ("VisibilityTimeout", false),
            ("MessageRetentionPeriod", false),
            ("DelaySeconds", false),
            ("MaximumMessageSize", false),
            ("ReceiveMessageWaitTimeSeconds", false),
            ("FifoQueue", true),
            ("ContentBasedDeduplication", false),
            ("RedrivePolicy", false),
            ("QueueArn", true),
        ];
        let configs = config_keys
            .iter()
            .filter_map(|(k, ro)| {
                attrs.get(*k).map(|v| ConfigEntry {
                    name: (*k).to_string(),
                    value: Some(v.as_str().map(String::from).unwrap_or_else(|| v.to_string())),
                    source: "queue_attribute".into(),
                    is_read_only: *ro,
                    is_sensitive: false,
                })
            })
            .collect();

        Ok(ResourceDetails {
            resource: Resource {
                id: id.clone(),
                kind: ResourceKind::Queue,
                name,
                parent: None,
                metadata: BTreeMap::from([("url".into(), serde_json::json!(id.as_str()))]),
            },
            attributes: attrs,
            children: vec![],
            configs,
        })
    }
}

#[async_trait]
impl ResourceCreate for SqsConnector {
    async fn create(&self, request: CreateResource) -> connector_sdk::Result<Resource> {
        let mut req = self.client.create_queue().queue_name(&request.name);
        let mut attrs = HashMap::new();

        if request.name.ends_with(".fifo") {
            attrs.insert(QueueAttributeName::FifoQueue, "true".to_string());
        }

        let supported = [
            ("FifoQueue", QueueAttributeName::FifoQueue),
            (
                "ContentBasedDeduplication",
                QueueAttributeName::ContentBasedDeduplication,
            ),
            ("VisibilityTimeout", QueueAttributeName::VisibilityTimeout),
            (
                "MessageRetentionPeriod",
                QueueAttributeName::MessageRetentionPeriod,
            ),
            ("DelaySeconds", QueueAttributeName::DelaySeconds),
            ("MaximumMessageSize", QueueAttributeName::MaximumMessageSize),
            (
                "ReceiveMessageWaitTimeSeconds",
                QueueAttributeName::ReceiveMessageWaitTimeSeconds,
            ),
            ("RedrivePolicy", QueueAttributeName::RedrivePolicy),
        ];

        for (key, attr_name) in supported {
            if let Some(val) = request.options.get(key) {
                let s = match val {
                    serde_json::Value::String(s) => s.clone(),
                    serde_json::Value::Bool(b) => b.to_string(),
                    serde_json::Value::Number(n) => n.to_string(),
                    other => other.to_string(),
                };
                attrs.insert(attr_name, s);
            }
        }

        if !attrs.is_empty() {
            req = req.set_attributes(Some(attrs));
        }

        let out = req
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
        let mut req = self
            .client
            .send_message()
            .queue_url(target.as_str())
            .message_body(body);

        if !message.headers.is_empty() {
            let mut attrs = HashMap::new();
            for h in &message.headers {
                let mut builder = MessageAttributeValue::builder();
                if let Ok(s) = std::str::from_utf8(&h.value) {
                    builder = builder.data_type("String").string_value(s);
                } else {
                    builder = builder
                        .data_type("Binary")
                        .binary_value(aws_sdk_sqs::primitives::Blob::new(h.value.clone()));
                }
                if let Ok(val) = builder.build() {
                    attrs.insert(h.key.clone(), val);
                }
            }
            if !attrs.is_empty() {
                req = req.set_message_attributes(Some(attrs));
            }
        }

        let is_fifo = target.as_str().ends_with(".fifo");
        let group_id = message
            .key
            .as_deref()
            .and_then(|k| std::str::from_utf8(k).ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .or_else(|| {
                message
                    .attributes
                    .get("message_group_id")
                    .and_then(|v| v.as_str())
                    .map(String::from)
            });

        if let Some(gid) = group_id {
            req = req.message_group_id(gid);
        } else if is_fifo {
            req = req.message_group_id("default");
        }

        if let Some(dedup) = message
            .attributes
            .get("message_deduplication_id")
            .and_then(|v| v.as_str())
        {
            req = req.message_deduplication_id(dedup);
        }

        let out = req
            .send()
            .await
            .map_err(|e| ConnectorError::new(ConnectorErrorKind::Broker, e.to_string()))?;

        let mut metadata = BTreeMap::new();
        if let Some(seq) = out.sequence_number() {
            metadata.insert("sequence_number".into(), serde_json::json!(seq));
        }

        Ok(PublishResult {
            id: out.message_id().map(String::from),
            position: out
                .sequence_number()
                .map(|s| MessagePosition::Opaque { value: s.to_string() }),
            metadata,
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
        let limit = PageRequest::bounded(query.page.limit, 100);
        let items = self.peek_queue_messages(source.as_str(), limit).await?;
        Ok(Page {
            items,
            next_cursor: None,
        })
    }
}

#[async_trait]
impl Tailer for SqsConnector {
    fn tail_mode(&self) -> TailMode {
        TailMode::PollingSnapshot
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
            let mut seen_ids: HashSet<String> = HashSet::new();
            loop {
                tokio::select! {
                    _ = cancel_clone.cancelled() => {
                        let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                        break;
                    }
                    res = client
                        .receive_message()
                        .queue_url(&url)
                        .max_number_of_messages(10)
                        .wait_time_seconds(5)
                        .message_system_attribute_names(MessageSystemAttributeName::All)
                        .message_attribute_names("All")
                        .send() => {
                        if let Ok(out) = res {
                            let mut receipt_handles = Vec::new();
                            let mut msgs = Vec::new();
                            let mut saw_any = false;
                            for m in out.messages() {
                                saw_any = true;
                                if let Some(rh) = m.receipt_handle() {
                                    receipt_handles.push(rh.to_string());
                                }
                                let msg_id = m.message_id().unwrap_or_default().to_string();
                                let is_new = msg_id.is_empty() || seen_ids.insert(msg_id);
                                if seen_ids.len() > 10_000 {
                                    seen_ids.clear();
                                }
                                if !is_new {
                                    continue;
                                }
                                let msg = sqs_message_to_sdk(m);
                                if compiled.matches(&msg) {
                                    msgs.push(msg);
                                }
                            }
                            if !receipt_handles.is_empty() {
                                reset_visibility_batch(&client, &url, &receipt_handles).await;
                            }
                            let emitted = !msgs.is_empty();
                            if emitted && tx.send(TailEvent::Messages { messages: msgs, dropped: 0 }).await.is_err() {
                                break;
                            }
                            // Avoid tight-looping and incrementing ApproximateReceiveCount
                            // when all visible messages have already been emitted.
                            if saw_any && !emitted {
                                tokio::select! {
                                    _ = cancel_clone.cancelled() => {
                                        let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                                        break;
                                    }
                                    _ = tokio::time::sleep(Duration::from_millis(1500)) => {}
                                }
                            }
                        } else {
                            tokio::select! {
                                _ = cancel_clone.cancelled() => {
                                    let _ = tx.send(TailEvent::Ended { reason: "Cancelled".into() }).await;
                                    break;
                                }
                                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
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
impl FailureStore for SqsConnector {
    async fn list_failure_stores(&self) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
        let queues = self
            .list_resources(None, PageRequest { limit: 100, cursor: None })
            .await?
            .items;

        let mut arn_to_url: HashMap<String, ResourceId> = HashMap::new();
        let mut name_to_url: HashMap<String, ResourceId> = HashMap::new();
        let mut dlq_to_source: HashMap<String, ResourceId> = HashMap::new();
        let mut queue_attrs: HashMap<String, BTreeMap<String, serde_json::Value>> = HashMap::new();

        for q in &queues {
            name_to_url.insert(q.name.clone(), q.id.clone());
            if let Ok(attrs) = self.fetch_queue_attributes(q.id.as_str()).await {
                if let Some(arn) = attrs.get("QueueArn").and_then(|v| v.as_str()) {
                    arn_to_url.insert(arn.to_string(), q.id.clone());
                }
                queue_attrs.insert(q.id.as_str().to_string(), attrs);
            }
        }

        for q in &queues {
            if let Some(attrs) = queue_attrs.get(q.id.as_str()) {
                if let Some((dlq_arn, _)) =
                    parse_redrive_policy(attrs.get("RedrivePolicy").and_then(|v| v.as_str()))
                {
                    if let Some(dlq_url) = arn_to_url.get(&dlq_arn) {
                        dlq_to_source.insert(dlq_url.as_str().to_string(), q.id.clone());
                    }
                }
            }
        }

        let mut stores = Vec::new();
        for q in queues {
            let source_from_policy = dlq_to_source.get(q.id.as_str()).cloned();
            if source_from_policy.is_none() && !is_dlq_name(&q.name) {
                continue;
            }
            let target_resource = source_from_policy.or_else(|| {
                infer_source_name_from_dlq(&q.name).and_then(|n| name_to_url.get(&n).cloned())
            });
            let count = queue_attrs
                .get(q.id.as_str())
                .and_then(|a| a.get("ApproximateNumberOfMessages"))
                .and_then(|v| v.as_str())
                .and_then(|s| s.parse::<u64>().ok());

            stores.push(FailureStoreInfo {
                id: q.id,
                name: q.name,
                target_resource,
                native: true,
                count,
            });
        }

        Ok(stores)
    }

    async fn list_failed(
        &self,
        store: &ResourceId,
        page: PageRequest,
    ) -> connector_sdk::Result<FailedPage> {
        let limit = PageRequest::bounded(page.limit, 100);
        let msgs = self.peek_queue_messages(store.as_str(), limit).await?;
        let items = msgs
            .into_iter()
            .enumerate()
            .map(|(i, m)| {
                let receipt = m
                    .metadata
                    .get("receipt_handle")
                    .and_then(|v| v.as_str())
                    .map(String::from);
                let attempts = m
                    .metadata
                    .get("approximate_receive_count")
                    .and_then(|v| v.as_u64());
                let reason = m
                    .headers
                    .iter()
                    .find(|h| h.key.eq_ignore_ascii_case("x-failure-reason"))
                    .map(|h| String::from_utf8_lossy(&h.value).to_string())
                    .or_else(|| Some("Dead-lettered".into()));

                FailedItem {
                    reference: MessageRef {
                        id: m.id.clone().unwrap_or_else(|| i.to_string()),
                        position: m.position.clone(),
                        receipt,
                    },
                    message: m,
                    reason,
                    error_detail: None,
                    attempts,
                    original_resource: None,
                    metadata: BTreeMap::new(),
                }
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
        let target = match options.target_override.clone() {
            Some(t) => Some(t),
            None => self
                .list_failure_stores()
                .await?
                .into_iter()
                .find(|s| s.id == *store)
                .and_then(|s| s.target_resource),
        };

        let Some(target_queue) = target else {
            // Fallback to native AWS StartMessageMoveTask if no target queue is known.
            if let Ok(attrs) = self.fetch_queue_attributes(store.as_str()).await {
                if let Some(arn) = attrs.get("QueueArn").and_then(|v| v.as_str()) {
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
            return Ok(items
                .iter()
                .map(|r| ItemResult {
                    reference: r.clone(),
                    outcome: ItemOutcome::Unknown {
                        reason: "Provide target queue or configure RedrivePolicy on source queue"
                            .into(),
                    },
                })
                .collect());
        };

        let current_msgs = self.peek_queue_messages(store.as_str(), 100).await?;
        let mut by_id: HashMap<String, Message> = HashMap::new();
        for m in current_msgs {
            if let Some(ref id) = m.id {
                by_id.insert(id.clone(), m);
            }
        }

        let mut results = Vec::with_capacity(items.len());
        for item in items {
            let Some(msg) = by_id.get(&item.id) else {
                results.push(ItemResult {
                    reference: item.clone(),
                    outcome: ItemOutcome::Failed {
                        error: "Message not found in DLQ".into(),
                    },
                });
                continue;
            };

            let mut attributes = BTreeMap::new();
            if let Some(dedup) = msg
                .metadata
                .get("message_deduplication_id")
                .and_then(|v| v.as_str())
            {
                attributes.insert(
                    "message_deduplication_id".into(),
                    serde_json::json!(dedup),
                );
            }

            let new_msg = NewMessage {
                key: msg.key.clone(),
                headers: msg.headers.clone(),
                payload: msg.payload.clone(),
                attributes,
            };

            match self.publish(&target_queue, new_msg).await {
                Ok(_) => {
                    if options.delete_source {
                        let receipt = item.receipt.as_deref().or_else(|| {
                            msg.metadata.get("receipt_handle").and_then(|v| v.as_str())
                        });
                        if let Some(rh) = receipt {
                            if let Err(e) = self
                                .client
                                .delete_message()
                                .queue_url(store.as_str())
                                .receipt_handle(rh)
                                .send()
                                .await
                            {
                                results.push(ItemResult {
                                    reference: item.clone(),
                                    outcome: ItemOutcome::Failed {
                                        error: format!("Republished, but delete failed: {e}"),
                                    },
                                });
                                continue;
                            }
                        }
                    }
                    results.push(ItemResult {
                        reference: item.clone(),
                        outcome: ItemOutcome::Ok,
                    });
                }
                Err(e) => {
                    results.push(ItemResult {
                        reference: item.clone(),
                        outcome: ItemOutcome::Failed {
                            error: e.to_string(),
                        },
                    });
                }
            }
        }

        Ok(results)
    }
}

#[async_trait]
impl TopologyProvider for SqsConnector {
    async fn topology(&self) -> connector_sdk::Result<Topology> {
        let queues = self
            .list_resources(None, PageRequest { limit: 100, cursor: None })
            .await?
            .items;

        let mut nodes = Vec::with_capacity(queues.len());
        let mut edges = Vec::new();
        let mut arn_to_id: HashMap<String, String> = HashMap::new();
        let mut redrives: Vec<(String, String, Option<u64>)> = Vec::new();

        for q in &queues {
            let attrs = self.fetch_queue_attributes(q.id.as_str()).await.unwrap_or_default();
            if let Some(arn) = attrs.get("QueueArn").and_then(|v| v.as_str()) {
                arn_to_id.insert(arn.to_string(), q.id.as_str().to_string());
            }
            if let Some((dlq_arn, max_rc)) =
                parse_redrive_policy(attrs.get("RedrivePolicy").and_then(|v| v.as_str()))
            {
                redrives.push((q.id.as_str().to_string(), dlq_arn, max_rc));
            }
            let mut metadata = BTreeMap::new();
            if let Some(vis) = attrs
                .get("ApproximateNumberOfMessages")
                .and_then(|v| v.as_str())
            {
                metadata.insert("visible".into(), serde_json::json!(vis));
            }
            if let Some(fifo) = attrs.get("FifoQueue").and_then(|v| v.as_str()) {
                metadata.insert("fifo".into(), serde_json::json!(fifo == "true"));
            }
            nodes.push(TopologyNode {
                id: q.id.as_str().to_string(),
                name: Some(q.name.clone()),
                endpoint: Some(q.id.as_str().to_string()),
                role: Some(NodeRole::Managed),
                health: Health::Healthy,
                version: None,
                metadata,
            });
        }

        for (from_id, dlq_arn, max_rc) in redrives {
            if let Some(to_id) = arn_to_id.get(&dlq_arn) {
                let label = max_rc.map(|n| format!("DLQ (maxReceiveCount: {n})"));
                edges.push(TopologyEdge {
                    from: from_id,
                    to: to_id.clone(),
                    label,
                });
            }
        }

        if nodes.is_empty() {
            nodes.push(TopologyNode {
                id: "sqs-managed".into(),
                name: Some(format!("AWS SQS ({})", self.region)),
                endpoint: self.endpoint.clone(),
                role: Some(NodeRole::Managed),
                health: Health::Healthy,
                version: None,
                metadata: BTreeMap::new(),
            });
        }

        Ok(Topology {
            kind: TopologyKind::ManagedService,
            id: Some(self.region.clone()),
            name: Some(format!("AWS SQS ({})", self.region)),
            nodes,
            edges,
            metadata: BTreeMap::new(),
        })
    }
}
