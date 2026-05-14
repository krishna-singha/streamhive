use connector_nats::NatsConnectorFactory;
use connector_sdk::{
    BrowseQuery, ConnectorConfig, ConnectorFactory, CreateResource, NewMessage, PageRequest,
    ResourceId, ResourceKind, Secrets,
};
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "requires live NATS JetStream at nats://127.0.0.1:4222"]
async fn nats_connector_live_suite() {
    let url = std::env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".into());
    let mut settings = BTreeMap::new();
    settings.insert("urls".into(), serde_json::json!([url]));

    let cfg = ConnectorConfig {
        settings,
        failure_mappings: vec![],
    };

    let factory = NatsConnectorFactory;
    let conn = factory
        .connect(&cfg, &Secrets::default())
        .await
        .expect("connect to NATS");

    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let stream_name = format!("streamhive_it_{suffix}");
    let subject = format!("{stream_name}.events");

    let res = conn
        .as_resource_create()
        .unwrap()
        .create(CreateResource {
            kind: ResourceKind::Stream,
            name: stream_name.clone(),
            parent: None,
            options: BTreeMap::from([("subjects".into(), serde_json::json!([subject]))]),
        })
        .await
        .expect("create stream");

    conn.as_publisher()
        .unwrap()
        .publish(
            &ResourceId::new(&subject),
            NewMessage {
                key: None,
                headers: vec![],
                payload: br#"{"ok":true}"#.to_vec(),
                attributes: BTreeMap::new(),
            },
        )
        .await
        .expect("publish");

    let page = conn
        .as_browser()
        .unwrap()
        .browse(
            &res.id,
            BrowseQuery {
                page: PageRequest { limit: 10, cursor: None },
                start: None,
                partition: None,
            },
        )
        .await
        .expect("browse");
    assert_eq!(page.items.len(), 1);
    let seq = page.items[0].id.clone().unwrap();
    conn.as_browser()
        .unwrap()
        .delete_message(&res.id, &seq)
        .await
        .expect("delete_message");

    let _ = conn.overview().await.expect("overview");
    let _ = conn.list_consumer_groups().await.expect("list_consumer_groups");

    conn.as_resource_purge().unwrap().purge(&res.id).await.expect("purge");
    conn.as_resource_delete().unwrap().delete(&res.id).await.expect("delete");
}
