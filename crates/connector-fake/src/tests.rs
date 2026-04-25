#[cfg(test)]
mod tests {
    use crate::FakeConnectorFactory;
    use connector_sdk::{
        BrowseQuery, ConnectorConfig, ConnectorFactory, CreateResource, NewMessage, PageRequest,
        ResourceId, ResourceKind, RetryOptions, Secrets, StartPoint, TailFilter, TailOptions,
    };

    #[tokio::test]
    async fn fake_connector_conformance_suite() {
        let mut secrets = Secrets::default();
        secrets.insert("password", "super-secret-value");
        let debug_str = format!("{secrets:?}");
        assert!(!debug_str.contains("super-secret-value"));

        let factory = FakeConnectorFactory;
        let conn = factory
            .connect(&ConnectorConfig::default(), &secrets)
            .await
            .unwrap();
        let caps = conn.capabilities();
        assert!(caps.resource_discovery && caps.publish && caps.browse.is_some());

        // Discovery & CRUD
        let disc = conn.as_resource_discovery().unwrap();
        let page = disc.list_resources(None, PageRequest::default()).await.unwrap();
        assert!(!page.items.is_empty());

        let creator = conn.as_resource_create().unwrap();
        let created = creator
            .create(CreateResource {
                kind: ResourceKind::Topic,
                name: "conformance-topic".into(),
                parent: None,
                options: Default::default(),
            })
            .await
            .unwrap();
        assert_eq!(created.name, "conformance-topic");

        // Publish & Browse
        let publisher = conn.as_publisher().unwrap();
        publisher
            .publish(
                &created.id,
                NewMessage {
                    key: Some(b"k1".to_vec()),
                    headers: vec![],
                    payload: b"hello-conformance".to_vec(),
                    attributes: Default::default(),
                },
            )
            .await
            .unwrap();

        let browser = conn.as_browser().unwrap();
        let msgs = browser
            .browse(&created.id, BrowseQuery::default())
            .await
            .unwrap();
        assert_eq!(msgs.items.len(), 1);
        assert_eq!(msgs.items[0].payload, b"hello-conformance");

        // Tailer + Cancellation
        let tailer = conn.as_tailer().unwrap();
        let mut handle = tailer
            .start(
                &created.id,
                TailOptions {
                    start: StartPoint::Earliest,
                    partition: None,
                    filter: TailFilter::default(),
                },
            )
            .await
            .unwrap();
        let ev = handle.rx.recv().await.unwrap();
        match ev {
            connector_sdk::TailEvent::Messages { messages, .. } => {
                assert_eq!(messages.len(), 1);
            }
            _ => panic!("Expected messages"),
        }
        handle.cancel.cancel();

        // FailureStore
        let fs = conn.as_failure_store().unwrap();
        let stores = fs.list_failure_stores().await.unwrap();
        assert!(!stores.is_empty());
        let failed = fs
            .list_failed(&stores[0].id, PageRequest::default())
            .await
            .unwrap();
        assert!(!failed.items.is_empty());
        let res = fs
            .retry(
                &stores[0].id,
                &[failed.items[0].reference.clone()],
                RetryOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(res.len(), 1);

        // Topology
        let topo = conn.as_topology_provider().unwrap().topology().await.unwrap();
        assert!(!topo.nodes.is_empty());

        // Delete
        conn.as_resource_delete()
            .unwrap()
            .delete(&ResourceId::new("conformance-topic"))
            .await
            .unwrap();
        conn.disconnect().await.unwrap();
    }
}
