use connector_pubsub::PubSubConnectorFactory;
use connector_sdk::{
    BrowseQuery, ConnectorConfig, ConnectorFactory, CreateResource, NewMessage, PageRequest,
    ResourceKind, Secrets,
};
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "requires Pub/Sub emulator at http://127.0.0.1:8085"]
async fn pubsub_connector_live_suite() {
    let emulator =
        std::env::var("PUBSUB_EMULATOR_URL").unwrap_or_else(|_| "http://127.0.0.1:8085".into());
    let mut settings = BTreeMap::new();
    settings.insert("project_id".into(), serde_json::json!("demo-project"));
    settings.insert("emulator_url".into(), serde_json::json!(emulator));

    let cfg = ConnectorConfig {
        settings,
        failure_mappings: vec![],
    };

    let factory = PubSubConnectorFactory;
    let conn = factory
        .connect(&cfg, &Secrets::default())
        .await
        .expect("connect to Pub/Sub emulator");

    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let topic_name = format!("streamhive-ps-it-{suffix}");
    let sub_name = format!("streamhive-ps-sub-{suffix}");

    let creator = conn.as_resource_create().unwrap();
    let topic = creator
        .create(CreateResource {
            kind: ResourceKind::Topic,
            name: topic_name.clone(),
            parent: None,
            options: BTreeMap::new(),
        })
        .await
        .expect("create topic");

    let sub = creator
        .create(CreateResource {
            kind: ResourceKind::Subscription,
            name: sub_name.clone(),
            parent: None,
            options: BTreeMap::from([("topic".into(), serde_json::json!(topic_name))]),
        })
        .await
        .expect("create subscription");

    conn.as_publisher()
        .unwrap()
        .publish(
            &topic.id,
            NewMessage {
                key: None,
                headers: vec![],
                payload: br#"{"event":"ps-test"}"#.to_vec(),
                attributes: BTreeMap::new(),
            },
        )
        .await
        .expect("publish");

    let page = conn
        .as_browser()
        .unwrap()
        .browse(
            &sub.id,
            BrowseQuery {
                page: PageRequest { limit: 10, cursor: None },
                start: None,
                partition: None,
            },
        )
        .await
        .expect("browse");
    assert!(!page.items.is_empty());

    let disc = conn.as_resource_discovery().unwrap();
    let t_desc = disc.describe(&topic.id).await.expect("describe topic");
    assert!(!t_desc.children.is_empty());
    let s_desc = disc.describe(&sub.id).await.expect("describe sub");
    assert!(!s_desc.configs.is_empty());

    conn.as_resource_purge().unwrap().purge(&sub.id).await.expect("purge sub");
    let deleter = conn.as_resource_delete().unwrap();
    deleter.delete(&sub.id).await.expect("delete sub");
    deleter.delete(&topic.id).await.expect("delete topic");
}
