use connector_kafka::KafkaConnectorFactory;
use connector_sdk::{
    BrowseQuery, BrowseStart, ConnectorConfig, ConnectorFactory, CreateResource, NewMessage,
    ResourceId, ResourceKind, Secrets, StartPoint, TailFilter, TailOptions, UpdateResource,
};
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "requires live Kafka cluster (set KAFKA_BOOTSTRAP or run on localhost:9094)"]
async fn kafka_live_integration_suite() {
    let bootstrap =
        std::env::var("KAFKA_BOOTSTRAP").unwrap_or_else(|_| "localhost:9094".to_string());
    let mut settings = BTreeMap::new();
    settings.insert("bootstrap_servers".into(), serde_json::json!([bootstrap]));

    let factory = KafkaConnectorFactory;
    let conn = factory
        .connect(
            &ConnectorConfig {
                settings,
                failure_mappings: vec![],
            },
            &Secrets::default(),
        )
        .await
        .expect("connect");

    let info = conn.test().await.expect("test");
    assert_eq!(info.status, "connected");

    let ov = conn.overview().await.expect("overview");
    assert!(!ov.stats.is_empty());

    let topic_name = format!(
        "streamhive-it-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    );
    let tid = ResourceId::new(&topic_name);

    // Create topic with 2 partitions
    let created = conn
        .as_resource_create()
        .unwrap()
        .create(CreateResource {
            kind: ResourceKind::Topic,
            name: topic_name.clone(),
            parent: None,
            options: BTreeMap::from([("partitions".into(), serde_json::json!(2))]),
        })
        .await
        .expect("create topic");
    assert_eq!(created.name, topic_name);

    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    // Increase partitions to 3
    let updated = conn
        .as_resource_update()
        .unwrap()
        .update(
            &tid,
            UpdateResource {
                options: BTreeMap::from([("increase_partitions".into(), serde_json::json!(3))]),
            },
        )
        .await
        .expect("increase partitions");
    assert_eq!(updated.children.len(), 3);

    // Publish and browse
    conn.as_publisher()
        .unwrap()
        .publish(
            &tid,
            NewMessage {
                key: Some(b"it-key".to_vec()),
                headers: vec![],
                payload: br#"{"integration":true}"#.to_vec(),
                attributes: BTreeMap::new(),
            },
        )
        .await
        .expect("publish");

    let page = conn
        .as_browser()
        .unwrap()
        .browse(
            &tid,
            BrowseQuery {
                start: Some(BrowseStart::Earliest),
                ..Default::default()
            },
        )
        .await
        .expect("browse");
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].payload, br#"{"integration":true}"#);

    // Read-only live tail from earliest + cancel
    let mut handle = conn
        .as_tailer()
        .unwrap()
        .start(
            &tid,
            TailOptions {
                start: StartPoint::Earliest,
                partition: None,
                filter: TailFilter::default(),
            },
        )
        .await
        .expect("tail start");
    let ev = tokio::time::timeout(std::time::Duration::from_secs(5), handle.rx.recv())
        .await
        .expect("tail recv timeout")
        .expect("tail event");
    match ev {
        connector_sdk::TailEvent::Messages { messages, .. } => {
            assert!(!messages.is_empty());
        }
        other => panic!("Unexpected tail event: {other:?}"),
    }
    handle.cancel.cancel();

    // Purge (delete_records)
    conn.as_resource_purge()
        .unwrap()
        .purge(&tid)
        .await
        .expect("purge");

    // Delete topic
    conn.as_resource_delete()
        .unwrap()
        .delete(&tid)
        .await
        .expect("delete");
    conn.disconnect().await.expect("disconnect");
}
