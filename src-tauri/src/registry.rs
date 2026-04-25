use connector_bullmq::BullMqConnectorFactory;
use connector_fake::FakeConnectorFactory;
use connector_kafka::KafkaConnectorFactory;
use connector_nats::NatsConnectorFactory;
use connector_pubsub::PubSubConnectorFactory;
use connector_rabbitmq::RabbitMqConnectorFactory;
use connector_redis_streams::RedisStreamsConnectorFactory;
use connector_sdk::{ConfigSchema, ConnectorFactory};
use connector_sidekiq::SidekiqConnectorFactory;
use connector_sqs::SqsConnectorFactory;
use serde::Serialize;
use std::{collections::BTreeMap, sync::Arc};

#[derive(Debug, Clone, Serialize)]
pub struct ConnectorDescriptor {
    pub kind: String,
    pub display_name: String,
    pub config_schema: ConfigSchema,
}

pub struct ConnectorRegistry {
    factories: BTreeMap<String, Arc<dyn ConnectorFactory>>,
}

impl ConnectorRegistry {
    pub fn new() -> Self {
        let mut reg = Self {
            factories: BTreeMap::new(),
        };
        reg.register(Arc::new(FakeConnectorFactory));
        reg.register(Arc::new(KafkaConnectorFactory));
        reg.register(Arc::new(RabbitMqConnectorFactory));
        reg.register(Arc::new(RedisStreamsConnectorFactory));
        reg.register(Arc::new(BullMqConnectorFactory));
        reg.register(Arc::new(SidekiqConnectorFactory));
        reg.register(Arc::new(NatsConnectorFactory));
        reg.register(Arc::new(SqsConnectorFactory));
        reg.register(Arc::new(PubSubConnectorFactory));
        reg
    }

    pub fn register(&mut self, factory: Arc<dyn ConnectorFactory>) {
        self.factories.insert(factory.kind().to_string(), factory);
    }

    pub fn get(&self, kind: &str) -> Option<Arc<dyn ConnectorFactory>> {
        self.factories.get(kind).cloned()
    }

    pub fn descriptors(&self) -> Vec<ConnectorDescriptor> {
        self.factories
            .values()
            .map(|f| ConnectorDescriptor {
                kind: f.kind().to_string(),
                display_name: f.display_name().to_string(),
                config_schema: f.config_schema(),
            })
            .collect()
    }
}
