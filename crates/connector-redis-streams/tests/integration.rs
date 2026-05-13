use connector_redis_streams::RedisStreamsConnectorFactory;
use connector_sdk::{
    BrowseQuery, ConnectorConfig, ConnectorFactory, CreateResource, NewMessage, OffsetResetTarget,
    PageRequest, ResetOffsetsRequest, ResourceKind, Secrets,
};
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "requires live Redis at 127.0.0.1:6379"]
async fn redis_streams_connector_live_suite() {
    let endpoint = std::env::var("REDIS_ENDPOINT").unwrap_or_else(|_| "127.0.0.1:6379".into());
    let mut settings = BTreeMap::new();
    settings.insert("mode".into(), serde_json::json!("standalone"));
    settings.insert("endpoints".into(), serde_json::json!([endpoint]));
    settings.insert("database".into(), serde_json::json!(0));
    settings.insert("tls".into(), serde_json::json!(false));

    let cfg = ConnectorConfig {
        settings,
        failure_mappings: vec![],
    };

    let factory = RedisStreamsConnectorFactory;
    let conn = factory
        .connect(&cfg, &Secrets::default())
        .await
        .expect("connect to Redis");

    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let stream_name = format!("streamhive-rs-it-{suffix}");

    // Create stream
    let res = conn
        .as_resource_create()
        .unwrap()
        .create(CreateResource {
            kind: ResourceKind::Stream,
            name: stream_name.clone(),
            parent: None,
            options: BTreeMap::new(),
        })
        .await
        .expect("create stream");

    // Publish 2 entries
    let pub_api = conn.as_publisher().unwrap();
    for i in 1..=2 {
        pub_api
            .publish(
                &res.id,
                NewMessage {
                    key: Some(format!("k-{i}").into_bytes()),
                    headers: vec![],
                    payload: format!(r#"{{"n":{i}}}"#).into_bytes(),
                    attributes: BTreeMap::new(),
                },
            )
            .await
            .expect("publish");
    }

    // Browse & delete 1 entry
    let browser = conn.as_browser().unwrap();
    let page = browser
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
    assert!(page.items.len() >= 2);
    let first_id = page.items[0].id.clone().unwrap();
    browser
        .delete_message(&res.id, &first_id)
        .await
        .expect("XDEL entry");

    // Create a consumer group via Redis XGROUP CREATE, then test list/describe/reset/delete
    let client = redis::Client::open(format!("redis://{endpoint}/")).unwrap();
    let mut rconn = client.get_multiplexed_async_connection().await.unwrap();
    let _: () = redis::cmd("XGROUP")
        .arg("CREATE")
        .arg(&stream_name)
        .arg("it-group")
        .arg("0-0")
        .query_async(&mut rconn)
        .await
        .expect("XGROUP CREATE");

    let groups = conn.list_consumer_groups().await.expect("list_consumer_groups");
    let gid = format!("{stream_name}::it-group");
    assert!(groups.iter().any(|g| g.id == gid));

    let details = conn
        .describe_consumer_group(&gid)
        .await
        .expect("describe_consumer_group");
    assert_eq!(details.id, gid);

    conn.reset_consumer_group_offsets(
        &gid,
        ResetOffsetsRequest {
            topic: stream_name.clone(),
            partition: None,
            target: OffsetResetTarget::Latest,
        },
    )
    .await
    .expect("reset_consumer_group_offsets");

    conn.delete_consumer_group(&gid)
        .await
        .expect("delete_consumer_group");

    // Overview & Describe
    let ov = conn.overview().await.expect("overview");
    assert!(!ov.stats.is_empty());
    let desc = conn
        .as_resource_discovery()
        .unwrap()
        .describe(&res.id)
        .await
        .expect("describe");
    assert!(!desc.configs.is_empty());

    // Live Tail (Latest + Publish)
    let tailer = conn.as_tailer().unwrap();
    let mut handle = tailer
        .start(
            &res.id,
            connector_sdk::TailOptions {
                start: connector_sdk::StartPoint::Latest,
                partition: None,
                filter: Default::default(),
            },
        )
        .await
        .expect("start tail");
    pub_api
        .publish(
            &res.id,
            NewMessage {
                key: None,
                headers: vec![],
                payload: br#"{"live":true}"#.to_vec(),
                attributes: BTreeMap::new(),
            },
        )
        .await
        .expect("publish live");
    let ev = tokio::time::timeout(std::time::Duration::from_secs(3), handle.rx.recv())
        .await
        .expect("tail recv timeout")
        .expect("tail channel closed");
    match ev {
        connector_sdk::TailEvent::Messages { messages, .. } => {
            assert!(!messages.is_empty());
        }
        other => panic!("unexpected tail event: {other:?}"),
    }
    handle.cancel.cancel();

    // Purge & Delete cleanup
    conn.as_resource_purge().unwrap().purge(&res.id).await.expect("purge");
    conn.as_resource_delete().unwrap().delete(&res.id).await.expect("delete");
}
