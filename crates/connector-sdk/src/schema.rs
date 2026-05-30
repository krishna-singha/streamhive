use crate::error::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SchemaFormat {
    Avro,
    Json,
    Protobuf,
}

impl Default for SchemaFormat {
    fn default() -> Self {
        Self::Avro
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaReference {
    pub name: String,
    pub subject: String,
    pub version: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaSummary {
    pub subject: String,
    pub latest_version: i32,
    pub id: i32,
    pub format: SchemaFormat,
    #[serde(default)]
    pub versions: Vec<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaDetails {
    pub subject: String,
    pub version: i32,
    pub id: i32,
    pub format: SchemaFormat,
    pub schema: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<String>,
    #[serde(default)]
    pub references: Vec<SchemaReference>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterSchemaRequest {
    pub subject: String,
    #[serde(default)]
    pub format: SchemaFormat,
    pub schema: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterSchemaResult {
    pub id: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i32>,
}

#[async_trait]
pub trait SchemaRegistry: Send + Sync {
    async fn list_schemas(&self) -> Result<Vec<SchemaSummary>>;

    async fn describe_schema(&self, subject: &str, version: Option<i32>) -> Result<SchemaDetails>;

    async fn register_schema(&self, request: RegisterSchemaRequest) -> Result<RegisterSchemaResult>;

    async fn delete_schema(&self, subject: &str) -> Result<Vec<i32>>;

    async fn get_schema_by_id(&self, id: i32) -> Result<SchemaDetails>;
}
