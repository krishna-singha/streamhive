use connector_sdk::{
    BrowseQuery, ConnectorConfig, ConnectorFactory, NewMessage, PageRequest, ResourceId, Secrets,
};
use connector_sidekiq::SidekiqConnectorFactory;
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "requires live Redis at 127.0.0.1:6381"]
async fn sidekiq_connector_live_suite() {
    let endpoint = std::env::var("REDIS_ENDPOINT").unwrap_or_else(|_| "127.0.0.1:6381".into());
    let mut settings = BTreeMap::new();
    settings.insert("mode".into(), serde_json::json!("standalone"));
    settings.insert("endpoints".into(), serde_json::json!([endpoint]));
    settings.insert("database".into(), serde_json::json!(0));
    settings.insert("tls".into(), serde_json::json!(false));

    let cfg = ConnectorConfig {
        settings,
        failure_mappings: vec![],
    };

    let factory = SidekiqConnectorFactory;
    let conn = factory
        .connect(&cfg, &Secrets::default())
        .await
        .expect("connect to Sidekiq Redis");

    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let q_name = format!("streamhive_sq_it_{suffix}");
    let q_id = ResourceId::new(&q_name);

    // Publish 2 Sidekiq jobs
    let pub_api = conn.as_publisher().unwrap();
    for i in 1..=2 {
        pub_api
            .publish(
                &q_id,
                NewMessage {
                    key: Some(b"DemoWorker".to_vec()),
                    headers: vec![],
                    payload: format!(r#"{{"args":[{i}]}}"#).into_bytes(),
                    attributes: BTreeMap::new(),
                },
            )
            .await
            .expect("publish");
    }

    // Overview, List, Describe
    let ov = conn.overview().await.expect("overview");
    assert!(!ov.stats.is_empty());

    let disc = conn.as_resource_discovery().unwrap();
    let list = disc
        .list_resources(None, PageRequest { limit: 100, cursor: None })
        .await
        .expect("list_resources");
    assert!(list.items.iter().any(|r| r.name == q_name));

    let desc = disc.describe(&q_id).await.expect("describe");
    assert_eq!(desc.attributes.get("size"), Some(&serde_json::json!(2)));
    assert!(!desc.configs.is_empty());

    // Browse non-destructively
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

    // Purge & Delete cleanup
    conn.as_resource_purge().unwrap().purge(&q_id).await.expect("purge");
    let desc_after = disc.describe(&q_id).await.expect("describe after purge");
    assert_eq!(desc_after.attributes.get("size"), Some(&serde_json::json!(0)));
    conn.as_resource_delete().unwrap().delete(&q_id).await.expect("delete");
}
