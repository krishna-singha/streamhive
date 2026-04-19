use crate::{
    error::Result,
    message::{NewMessage, PublishResult},
    resource::ResourceId,
};
use async_trait::async_trait;

#[async_trait]
pub trait Publisher: Send + Sync {
    async fn publish(&self, target: &ResourceId, message: NewMessage) -> Result<PublishResult>;
}
