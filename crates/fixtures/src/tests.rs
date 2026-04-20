#[cfg(test)]
mod tests {
    use crate::*;
    use connector_sdk::{Header, Message, MessagePosition};
    use tempfile::tempdir;

    #[test]
    fn binary_round_trip_and_integrity_checks() {
        let dir = tempdir().unwrap();
        let msgs = vec![
            Message {
                id: Some("1".into()),
                key: None,
                headers: vec![Header {
                    key: "bin".into(),
                    value: vec![0, 255, 1, 2],
                }],
                payload: vec![0xde, 0xad, 0xbe, 0xef, 0x00],
                timestamp: Some(1764583200000),
                position: Some(MessagePosition::Kafka {
                    partition: 0,
                    offset: 42,
                }),
                metadata: Default::default(),
            },
            Message {
                id: Some("2".into()),
                key: Some(vec![]), // empty key != null key
                headers: vec![],
                payload: vec![], // empty payload
                timestamp: None,
                position: None,
                metadata: Default::default(),
            },
        ];

        let manifest = capture_messages(
            dir.path(),
            "orders-test",
            "kafka",
            "orders",
            &msgs,
            &CaptureLimits::default(),
        )
        .unwrap();
        assert_eq!(manifest.message_count, 2);

        let (_, decoded) = verify_and_load(dir.path(), "orders-test").unwrap();
        assert_eq!(decoded.len(), 2);
        assert!(decoded[0].key.is_none());
        assert_eq!(decoded[0].payload, vec![0xde, 0xad, 0xbe, 0xef, 0x00]);
        assert_eq!(decoded[1].key, Some(vec![]));
        assert!(decoded[1].payload.is_empty());

        // Tamper with NDJSON -> must fail integrity check
        let (ndjson_path, _) = fixture_paths(dir.path(), "orders-test");
        let mut bytes = std::fs::read(&ndjson_path).unwrap();
        bytes.push(b' ');
        std::fs::write(&ndjson_path, bytes).unwrap();
        assert!(verify_and_load(dir.path(), "orders-test").is_err());
    }
}
