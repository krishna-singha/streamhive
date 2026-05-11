use connector_bullmq::BullMqConnectorFactory;
use connector_sdk::{
    BrowseQuery, ConnectorConfig, ConnectorFactory, NewMessage, PageRequest, ResourceId, Secrets,
};
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "requires live Redis at 127.0.0.1:6379"]
async fn bullmq_connector_live_suite() {
    let endpoint = std::env::var("REDIS_ENDPOINT").unwrap_or_else(|_| "127.0.0.1:6379".into());
    let mut settings = BTreeMap::new();
    settings.insert("mode".into(), serde_json::json!("standalone"));
    settings.insert("endpoints".into(), serde_json::json!([endpoint]));
    settings.insert("database".into(), serde_json::json!(0));
    settings.insert("tls".into(), serde_json::json!(false));
    settings.insert("prefix".into(), serde_json::json!("bull"));

    let cfg = ConnectorConfig {
        settings,
        failure_mappings: vec![],
    };

    let factory = BullMqConnectorFactory;
    let conn = factory
        .connect(&cfg, &Secrets::default())
        .await
        .expect("connect to Redis");

    let ov = conn.overview().await.expect("overview");
    assert!(!ov.stats.is_empty());

    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let q_name = format!("streamhive-bull-it-{suffix}");
    let q_id = ResourceId::new(&q_name);

    // Publish 2 jobs into wait
    let pub_api = conn.as_publisher().unwrap();
    for i in 1..=2 {
        pub_api
            .publish(
                &q_id,
                NewMessage {
                    key: Some(format!("job-{i}").into_bytes()),
                    headers: vec![],
                    payload: format!(r#"{{"step":{i}}}"#).into_bytes(),
                    attributes: BTreeMap::new(),
                },
            )
            .await
            .expect("publish job");
    }

    // ResourceDiscovery: list & describe
    let disc = conn.as_resource_discovery().unwrap();
    let resources = disc
        .list_resources(None, PageRequest { limit: 100, cursor: None })
        .await
        .expect("list_resources");
    assert!(resources.items.iter().any(|r| r.name == q_name));
    let desc = disc.describe(&q_id).await.expect("describe");
    assert_eq!(desc.attributes.get("waiting"), Some(&serde_json::json!(2)));

    // Browse non-destructively (verifies state header is attached)
    let page = conn
        .as_browser()
        .unwrap()
        .browse(
            &q_id,
            BrowseQuery {
                page: PageRequest { limit: 10, cursor: None },
                start: None,
                partition: None,
            },
        )
        .await
        .expect("browse");
    assert_eq!(page.items.len(), 2);
    assert!(page.items[0].headers.iter().any(|h| h.key == "state"));

    // Purge & Delete cleanup
    conn.as_resource_purge().unwrap().purge(&q_id).await.expect("purge");
    let desc_after_purge = disc.describe(&q_id).await.expect("describe after purge");
    assert_eq!(
        desc_after_purge.attributes.get("waiting"),
        Some(&serde_json::json!(0))
    );
    conn.as_resource_delete().unwrap().delete(&q_id).await.expect("delete");
}
