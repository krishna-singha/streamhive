use connector_sdk::{
    BrowseQuery, ConnectorConfig, ConnectorFactory, CreateResource, Header, NewMessage,
    PageRequest, ResourceKind, RetryOptions, Secrets, StartPoint, TailFilter, TailOptions,
};
use connector_sqs::SqsConnectorFactory;
use std::{collections::BTreeMap, time::Duration};

#[tokio::test]
#[ignore = "requires LocalStack SQS at http://127.0.0.1:4566"]
async fn sqs_connector_live_suite() {
    let endpoint =
        std::env::var("SQS_ENDPOINT_URL").unwrap_or_else(|_| "http://127.0.0.1:4566".into());
    let mut settings = BTreeMap::new();
    settings.insert("region".into(), serde_json::json!("us-east-1"));
    settings.insert("endpoint_url".into(), serde_json::json!(endpoint));

    let cfg = ConnectorConfig {
        settings,
        failure_mappings: vec![],
    };

    let factory = SqsConnectorFactory;
    let conn = factory
        .connect(&cfg, &Secrets::default())
        .await
        .expect("connect to LocalStack SQS");

    let info = conn.test().await.expect("test connection");
    assert_eq!(info.status, "connected");

    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let dlq_name = format!("streamhive-sqs-it-{suffix}-dlq");
    let main_name = format!("streamhive-sqs-it-{suffix}");
    let fifo_name = format!("streamhive-sqs-it-{suffix}.fifo");

    let creator = conn.as_resource_create().unwrap();
    let disc = conn.as_resource_discovery().unwrap();

    // 1. Create DLQ, get its ARN, and create main queue with RedrivePolicy + FIFO queue
    let dlq = creator
        .create(CreateResource {
            kind: ResourceKind::Queue,
            name: dlq_name.clone(),
            parent: None,
            options: BTreeMap::new(),
        })
        .await
        .expect("create dlq");

    let dlq_desc = disc.describe(&dlq.id).await.expect("describe dlq");
    assert!(!dlq_desc.configs.is_empty());
    let dlq_arn = dlq_desc
        .attributes
        .get("QueueArn")
        .and_then(|v| v.as_str())
        .expect("dlq QueueArn")
        .to_string();

    let redrive_policy = serde_json::json!({
        "deadLetterTargetArn": dlq_arn,
        "maxReceiveCount": 3
    })
    .to_string();

    let main_q = creator
        .create(CreateResource {
            kind: ResourceKind::Queue,
            name: main_name.clone(),
            parent: None,
            options: BTreeMap::from([(
                "RedrivePolicy".into(),
                serde_json::json!(redrive_policy),
            )]),
        })
        .await
        .expect("create main queue");

    let fifo_q = creator
        .create(CreateResource {
            kind: ResourceKind::Queue,
            name: fifo_name.clone(),
            parent: None,
            options: BTreeMap::from([(
                "ContentBasedDeduplication".into(),
                serde_json::json!("true"),
            )]),
        })
        .await
        .expect("create fifo queue");

    // 2. Publish messages with headers to main queue and FIFO queue
    let publisher = conn.as_publisher().unwrap();
    publisher
        .publish(
            &main_q.id,
            NewMessage {
                key: None,
                headers: vec![Header {
                    key: "trace-id".into(),
                    value: b"abc-123".to_vec(),
                }],
                payload: br#"{"event":"sqs-test"}"#.to_vec(),
                attributes: BTreeMap::new(),
            },
        )
        .await
        .expect("publish standard");

    publisher
        .publish(
            &fifo_q.id,
            NewMessage {
                key: Some(b"group-1".to_vec()),
                headers: vec![],
                payload: br#"{"event":"sqs-fifo"}"#.to_vec(),
                attributes: BTreeMap::new(),
            },
        )
        .await
        .expect("publish fifo");

    // 3. Browse standard & FIFO queues (verify headers, timestamp, key, non-destructive reset)
    let browser = conn.as_browser().unwrap();
    let page = browser
        .browse(
            &main_q.id,
            BrowseQuery {
                page: PageRequest {
                    limit: 10,
                    cursor: None,
                },
                start: None,
                partition: None,
            },
        )
        .await
        .expect("browse main");
    assert_eq!(page.items.len(), 1);
    assert!(page.items[0].timestamp.is_some());
    assert!(page.items[0]
        .headers
        .iter()
        .any(|h| h.key == "trace-id" && h.value == b"abc-123"));

    let fifo_page = browser
        .browse(
            &fifo_q.id,
            BrowseQuery {
                page: PageRequest {
                    limit: 10,
                    cursor: None,
                },
                start: None,
                partition: None,
            },
        )
        .await
        .expect("browse fifo");
    assert_eq!(fifo_page.items.len(), 1);
    assert_eq!(fifo_page.items[0].key.as_deref(), Some(b"group-1".as_slice()));

    // 4. Tailer test
    let tailer = conn.as_tailer().unwrap();
    let mut handle = tailer
        .start(
            &main_q.id,
            TailOptions {
                start: StartPoint::Latest,
                filter: TailFilter::default(),
                partition: None,
            },
        )
        .await
        .expect("start tailer");
    let ev = tokio::time::timeout(Duration::from_secs(5), handle.rx.recv())
        .await
        .expect("tailer timeout")
        .expect("tailer event");
    match ev {
        connector_sdk::TailEvent::Messages { messages, .. } => {
            assert!(!messages.is_empty());
        }
        other => panic!("unexpected tail event: {other:?}"),
    }
    handle.cancel.cancel();

    // 5. FailureStore (publish directly to DLQ, list, and retry back to main_q)
    publisher
        .publish(
            &dlq.id,
            NewMessage {
                key: None,
                headers: vec![Header {
                    key: "x-failure-reason".into(),
                    value: b"simulated error".to_vec(),
                }],
                payload: br#"{"failed":true}"#.to_vec(),
                attributes: BTreeMap::new(),
            },
        )
        .await
        .expect("publish to dlq");

    let fs = conn.as_failure_store().unwrap();
    let stores = fs.list_failure_stores().await.expect("list failure stores");
    let found_dlq = stores.iter().find(|s| s.id == dlq.id).expect("dlq discovered");
    assert_eq!(found_dlq.target_resource.as_ref(), Some(&main_q.id));

    let failed = fs
        .list_failed(&dlq.id, PageRequest { limit: 10, cursor: None })
        .await
        .expect("list failed");
    assert_eq!(failed.items.len(), 1);
    assert_eq!(failed.items[0].reason.as_deref(), Some("simulated error"));
    assert!(failed.items[0].reference.receipt.is_some());

    let retry_res = fs
        .retry(
            &dlq.id,
            &[failed.items[0].reference.clone()],
            RetryOptions::default(),
        )
        .await
        .expect("retry failed item");
    assert!(matches!(
        retry_res[0].outcome,
        connector_sdk::ItemOutcome::Ok
    ));

    // 6. Overview & Topology
    let ov = conn.overview().await.expect("overview");
    assert!(!ov.stats.is_empty());
    assert!(!ov.tables.is_empty());

    let topo = conn.as_topology_provider().unwrap().topology().await.expect("topology");
    assert!(topo.nodes.len() >= 3);
    assert!(!topo.edges.is_empty());

    // 7. Cleanup
    conn.as_resource_purge()
        .unwrap()
        .purge(&main_q.id)
        .await
        .expect("purge main");
    let deleter = conn.as_resource_delete().unwrap();
    deleter.delete(&main_q.id).await.expect("delete main");
    deleter.delete(&dlq.id).await.expect("delete dlq");
    deleter.delete(&fifo_q.id).await.expect("delete fifo");
}
