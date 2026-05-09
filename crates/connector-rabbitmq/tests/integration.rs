use connector_rabbitmq::RabbitMqConnectorFactory;
use connector_sdk::{
    BrowseQuery, ConnectorConfig, ConnectorFactory, CreateResource, MessageRef,
    NewMessage, PageRequest, ResourceId, ResourceKind, RetryOptions, Secrets,
};
use std::collections::BTreeMap;

#[tokio::test]
#[ignore = "requires live RabbitMQ at amqp://127.0.0.1:5672 and management API at http://127.0.0.1:15672"]
async fn rabbitmq_connector_live_suite() {
    let amqp_url = std::env::var("RABBITMQ_URL").unwrap_or_else(|_| "amqp://127.0.0.1:5672".into());
    let mgmt_url =
        std::env::var("RABBITMQ_MGMT_URL").unwrap_or_else(|_| "http://127.0.0.1:15672".into());
    let username = std::env::var("RABBITMQ_USER").unwrap_or_else(|_| "trace".into());
    let password = std::env::var("RABBITMQ_PASS").unwrap_or_else(|_| "trace123".into());

    let mut settings = BTreeMap::new();
    settings.insert("amqp_urls".into(), serde_json::json!([amqp_url]));
    settings.insert("management_url".into(), serde_json::json!(mgmt_url));
    settings.insert("vhost".into(), serde_json::json!("/"));
    settings.insert("username".into(), serde_json::json!(username));

    let mut secrets = Secrets::default();
    secrets.insert("password", password);

    let cfg = ConnectorConfig {
        settings,
        failure_mappings: vec![],
    };

    let factory = RabbitMqConnectorFactory;
    let conn = factory.connect(&cfg, &secrets).await.expect("connect");

    // Overview & Topology
    let ov = conn.overview().await.expect("overview");
    assert!(!ov.stats.is_empty());
    let topo = conn
        .as_topology_provider()
        .unwrap()
        .topology()
        .await
        .expect("topology");
    assert!(!topo.nodes.is_empty());
    assert!(topo.nodes[0].endpoint.is_some());

    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let q_name = format!("streamhive-it-{suffix}");
    let dlq_name = format!("{q_name}.DLQ");
    let ex_name = format!("streamhive-it-ex-{suffix}");

    let creator = conn.as_resource_create().unwrap();
    let q_res = creator
        .create(CreateResource {
            kind: ResourceKind::Queue,
            name: q_name.clone(),
            parent: None,
            options: BTreeMap::from([("durable".into(), serde_json::json!(true))]),
        })
        .await
        .expect("create queue");
    let dlq_res = creator
        .create(CreateResource {
            kind: ResourceKind::Queue,
            name: dlq_name.clone(),
            parent: None,
            options: BTreeMap::from([("durable".into(), serde_json::json!(true))]),
        })
        .await
        .expect("create dlq");
    let ex_res = creator
        .create(CreateResource {
            kind: ResourceKind::Exchange,
            name: ex_name.clone(),
            parent: None,
            options: BTreeMap::from([
                ("durable".into(), serde_json::json!(false)),
                ("type".into(), serde_json::json!("topic")),
            ]),
        })
        .await
        .expect("create exchange");

    // Describe queue & exchange
    let disc = conn.as_resource_discovery().unwrap();
    let q_desc = disc.describe(&q_res.id).await.expect("describe queue");
    assert_eq!(q_desc.resource.name, q_name);
    assert!(!q_desc.configs.is_empty());

    let ex_desc = disc.describe(&ex_res.id).await.expect("describe exchange");
    assert_eq!(ex_desc.resource.name, ex_name);

    // Publish and non-destructive browse (twice to verify messages are NOT consumed)
    let pub_api = conn.as_publisher().unwrap();
    pub_api
        .publish(
            &q_res.id,
            NewMessage {
                key: None,
                headers: vec![],
                payload: b"hello-rabbit-1".to_vec(),
                attributes: BTreeMap::new(),
            },
        )
        .await
        .expect("publish to queue");

    let browser = conn.as_browser().unwrap();
    let page1 = browser
        .browse(
            &q_res.id,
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
        .expect("browse 1");
    assert_eq!(page1.items.len(), 1);
    let page2 = browser
        .browse(
            &q_res.id,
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
        .expect("browse 2");
    assert_eq!(page2.items.len(), 1);

    // DLQ: publish 2 items to DLQ, list, retry 1 to q_res, discard 1
    for id in ["it-dlq-1", "it-dlq-2"] {
        pub_api
            .publish(
                &dlq_res.id,
                NewMessage {
                    key: None,
                    headers: vec![],
                    payload: format!("payload-{id}").into_bytes(),
                    attributes: BTreeMap::from([("message_id".into(), serde_json::json!(id))]),
                },
            )
            .await
            .expect("publish dlq");
    }

    let fs = conn.as_failure_store().unwrap();
    let failed = fs
        .list_failed(
            &dlq_res.id,
            PageRequest {
                limit: 10,
                cursor: None,
            },
        )
        .await
        .expect("list_failed");
    assert_eq!(failed.items.len(), 2);

    let retry_res = fs
        .retry(
            &dlq_res.id,
            &[MessageRef {
                id: failed.items[0].reference.id.clone(),
                position: None,
                receipt: None,
            }],
            RetryOptions {
                target_override: Some(q_res.id.clone()),
                delete_source: true,
                rate_per_sec: 0,
            },
        )
        .await
        .expect("retry");
    assert_eq!(retry_res.len(), 1);

    // Purge & Delete cleanup
    conn.as_resource_purge()
        .unwrap()
        .purge(&q_res.id)
        .await
        .expect("purge");
    let deleter = conn.as_resource_delete().unwrap();
    deleter.delete(&q_res.id).await.expect("delete queue");
    deleter.delete(&dlq_res.id).await.expect("delete dlq");
    deleter
        .delete(&ResourceId::new(format!("exchange:{ex_name}")))
        .await
        .expect("delete exchange");
}
