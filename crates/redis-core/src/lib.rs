use connector_sdk::{
    AttentionItem, ConfigField, ConnectorConfig, ConnectorError, ConnectorErrorKind, FieldKind,
    Health, NodeRole, OverviewData, OverviewStat, OverviewTable, Result, Secrets, Topology,
    TopologyKind, TopologyNode,
};
use redis::{
    aio::ConnectionManager,
    cluster::ClusterClient,
    cluster_async::ClusterConnection,
    Cmd, Value,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RedisMode {
    Standalone,
    Sentinel,
    Cluster,
}

#[derive(Debug, Clone)]
pub struct RedisConfig {
    pub mode: RedisMode,
    pub endpoints: Vec<String>,
    pub master_name: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub tls: bool,
    pub database: i64,
}

impl RedisConfig {
    pub fn schema_fields() -> Vec<ConfigField> {
        vec![
            ConfigField {
                key: "mode".into(),
                label: "Deployment Mode".into(),
                kind: FieldKind::Select,
                required: true,
                default_value: Some(serde_json::json!("standalone")),
                placeholder: None,
                options: vec!["standalone".into(), "sentinel".into(), "cluster".into()],
                help: None,
            },
            ConfigField {
                key: "endpoints".into(),
                label: "Redis Endpoints".into(),
                kind: FieldKind::StringList,
                required: true,
                default_value: Some(serde_json::json!(["127.0.0.1:6379"])),
                placeholder: Some("127.0.0.1:6379".into()),
                options: vec![],
                help: Some("Host:port list (single for standalone, seeds for sentinel/cluster)".into()),
            },
            ConfigField {
                key: "master_name".into(),
                label: "Sentinel Master Name".into(),
                kind: FieldKind::Text,
                required: false,
                default_value: None,
                placeholder: Some("mymaster".into()),
                options: vec![],
                help: Some("Required only in Sentinel mode".into()),
            },
            ConfigField {
                key: "database".into(),
                label: "Database (Standalone/Sentinel)".into(),
                kind: FieldKind::Number,
                required: false,
                default_value: Some(serde_json::json!(0)),
                placeholder: Some("0".into()),
                options: vec![],
                help: None,
            },
            ConfigField {
                key: "tls".into(),
                label: "Use TLS".into(),
                kind: FieldKind::Boolean,
                required: false,
                default_value: Some(serde_json::json!(false)),
                placeholder: None,
                options: vec![],
                help: None,
            },
            ConfigField {
                key: "username".into(),
                label: "Username".into(),
                kind: FieldKind::Text,
                required: false,
                default_value: None,
                placeholder: None,
                options: vec![],
                help: None,
            },
            ConfigField {
                key: "password".into(),
                label: "Password".into(),
                kind: FieldKind::Secret,
                required: false,
                default_value: None,
                placeholder: None,
                options: vec![],
                help: None,
            },
        ]
    }

    pub fn from_connector_config(config: &ConnectorConfig, secrets: &Secrets) -> Result<Self> {
        let mode = match config
            .settings
            .get("mode")
            .and_then(|v| v.as_str())
            .unwrap_or("standalone")
        {
            "sentinel" => RedisMode::Sentinel,
            "cluster" => RedisMode::Cluster,
            _ => RedisMode::Standalone,
        };
        let endpoints: Vec<String> = config
            .settings
            .get("endpoints")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::trim))
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .collect()
            })
            .unwrap_or_default();
        if endpoints.is_empty() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "At least one Redis endpoint is required",
            ));
        }
        let master_name = config
            .settings
            .get("master_name")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let database = config
            .settings
            .get("database")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let tls = config
            .settings
            .get("tls")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let username = config
            .settings
            .get("username")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);
        let password = secrets
            .get("password")
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from);

        Ok(Self {
            mode,
            endpoints,
            master_name,
            username,
            password,
            tls,
            database,
        })
    }

    pub fn build_url(&self, endpoint: &str, include_db: bool) -> String {
        if endpoint.starts_with("redis://") || endpoint.starts_with("rediss://") {
            return endpoint.to_string();
        }
        let scheme = if self.tls { "rediss" } else { "redis" };
        let auth = match (&self.username, &self.password) {
            (Some(u), Some(p)) => format!("{}:{}@", urlencoding::encode(u), urlencoding::encode(p)),
            (None, Some(p)) => format!(":{}@", urlencoding::encode(p)),
            _ => String::new(),
        };
        if include_db {
            format!("{scheme}://{auth}{endpoint}/{}", self.database)
        } else {
            format!("{scheme}://{auth}{endpoint}")
        }
    }
}

#[derive(Clone)]
pub enum RedisBackend {
    Single(ConnectionManager),
    Cluster(ClusterConnection),
}

#[derive(Clone)]
pub struct RedisCore {
    pub config: RedisConfig,
    pub backend: RedisBackend,
}

impl RedisCore {
    pub async fn connect(config: RedisConfig) -> Result<Self> {
        match config.mode {
            RedisMode::Standalone => {
                let url = config.build_url(&config.endpoints[0], true);
                let client = redis::Client::open(url).map_err(map_redis_err)?;
                let mgr = ConnectionManager::new(client).await.map_err(map_redis_err)?;
                Ok(Self {
                    config,
                    backend: RedisBackend::Single(mgr),
                })
            }
            RedisMode::Sentinel => {
                let master = config.master_name.clone().ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::InvalidRequest,
                        "Sentinel master_name is required",
                    )
                })?;
                let urls: Vec<String> = config
                    .endpoints
                    .iter()
                    .map(|e| config.build_url(e, false))
                    .collect();
                let mut sentinel =
                    redis::sentinel::Sentinel::build(urls).map_err(map_redis_err)?;
                let client = sentinel
                    .master_for(&master, None)
                    .map_err(map_redis_err)?;
                let mgr = ConnectionManager::new(client).await.map_err(map_redis_err)?;
                Ok(Self {
                    config,
                    backend: RedisBackend::Single(mgr),
                })
            }
            RedisMode::Cluster => {
                let urls: Vec<String> = config
                    .endpoints
                    .iter()
                    .map(|e| config.build_url(e, false))
                    .collect();
                let client = ClusterClient::new(urls).map_err(map_redis_err)?;
                let conn = client.get_async_connection().await.map_err(map_redis_err)?;
                Ok(Self {
                    config,
                    backend: RedisBackend::Cluster(conn),
                })
            }
        }
    }

    pub async fn query_value(&self, cmd: &Cmd) -> Result<Value> {
        match &self.backend {
            RedisBackend::Single(mgr) => {
                let mut conn = mgr.clone();
                cmd.query_async(&mut conn).await.map_err(map_redis_err)
            }
            RedisBackend::Cluster(conn) => {
                let mut c = conn.clone();
                cmd.query_async(&mut c).await.map_err(map_redis_err)
            }
        }
    }

    pub async fn ping(&self) -> Result<String> {
        let val = self.query_value(&redis::cmd("PING")).await?;
        Ok(value_to_string(&val).unwrap_or_else(|| "PONG".into()))
    }

    pub async fn info_overview(
        &self,
        extra_stats: Vec<OverviewStat>,
        tables: Vec<OverviewTable>,
        attention: Vec<AttentionItem>,
    ) -> Result<OverviewData> {
        let val = self.query_value(&redis::cmd("INFO")).await?;
        let raw = value_to_string(&val).unwrap_or_default();
        let mut parsed = BTreeMap::new();
        for line in raw.lines() {
            if let Some((k, v)) = line.split_once(':') {
                parsed.insert(k.trim().to_string(), v.trim().to_string());
            }
        }
        let mut stats = vec![
            OverviewStat {
                label: "Mode".into(),
                value: format!("{:?}", self.config.mode),
                tone: Some("info".into()),
            },
            OverviewStat {
                label: "Redis Version".into(),
                value: parsed
                    .get("redis_version")
                    .cloned()
                    .unwrap_or_else(|| "—".into()),
                tone: None,
            },
            OverviewStat {
                label: "Uptime".into(),
                value: parsed
                    .get("uptime_in_seconds")
                    .map(|s| format!("{s}s"))
                    .unwrap_or_else(|| "—".into()),
                tone: None,
            },
            OverviewStat {
                label: "Connected Clients".into(),
                value: parsed
                    .get("connected_clients")
                    .cloned()
                    .unwrap_or_else(|| "—".into()),
                tone: None,
            },
            OverviewStat {
                label: "Used Memory".into(),
                value: parsed
                    .get("used_memory_human")
                    .cloned()
                    .unwrap_or_else(|| "—".into()),
                tone: None,
            },
        ];
        stats.extend(extra_stats);
        Ok(OverviewData {
            refreshed_at_ms: 0,
            latency_ms: 0,
            attention,
            stats,
            tables,
        })
    }

    pub async fn scan_keys(&self, pattern: &str, limit: usize) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut cursor = "0".to_string();
        for _ in 0..20 {
            let mut cmd = redis::cmd("SCAN");
            cmd.arg(&cursor).arg("MATCH").arg(pattern).arg("COUNT").arg(200);
            let val = self.query_value(&cmd).await?;
            if let Value::Array(mut arr) = val {
                if arr.len() == 2 {
                    cursor = value_to_string(&arr[0]).unwrap_or_else(|| "0".into());
                    if let Value::Array(batch) = arr.remove(1) {
                        for item in batch {
                            if let Some(k) = value_to_string(&item) {
                                keys.push(k);
                                if keys.len() >= limit {
                                    return Ok(keys);
                                }
                            }
                        }
                    }
                }
            }
            if cursor == "0" {
                break;
            }
        }
        Ok(keys)
    }

    pub async fn discover_topology(&self) -> Result<Topology> {
        match self.config.mode {
            RedisMode::Standalone => Ok(Topology {
                kind: TopologyKind::Standalone,
                id: None,
                name: Some("Redis Standalone".into()),
                nodes: vec![TopologyNode {
                    id: "standalone".into(),
                    name: Some("Primary".into()),
                    endpoint: Some(self.config.endpoints[0].clone()),
                    role: Some(NodeRole::Primary),
                    health: Health::Healthy,
                    version: None,
                    metadata: BTreeMap::new(),
                }],
                edges: vec![],
                metadata: BTreeMap::new(),
            }),
            RedisMode::Sentinel => Ok(Topology {
                kind: TopologyKind::Sentinel,
                id: self.config.master_name.clone(),
                name: Some(format!(
                    "Redis Sentinel ({})",
                    self.config.master_name.as_deref().unwrap_or("master")
                )),
                nodes: self
                    .config
                    .endpoints
                    .iter()
                    .enumerate()
                    .map(|(i, ep)| TopologyNode {
                        id: format!("sentinel-{i}"),
                        name: Some(format!("Sentinel {i}")),
                        endpoint: Some(ep.clone()),
                        role: Some(NodeRole::Sentinel),
                        health: Health::Healthy,
                        version: None,
                        metadata: BTreeMap::new(),
                    })
                    .collect(),
                edges: vec![],
                metadata: BTreeMap::new(),
            }),
            RedisMode::Cluster => Ok(Topology {
                kind: TopologyKind::Cluster,
                id: None,
                name: Some("Redis Cluster".into()),
                nodes: self
                    .config
                    .endpoints
                    .iter()
                    .enumerate()
                    .map(|(i, ep)| TopologyNode {
                        id: format!("seed-{i}"),
                        name: Some(format!("Cluster Node {i}")),
                        endpoint: Some(ep.clone()),
                        role: Some(NodeRole::Primary),
                        health: Health::Healthy,
                        version: None,
                        metadata: BTreeMap::new(),
                    })
                    .collect(),
                edges: vec![],
                metadata: BTreeMap::new(),
            }),
        }
    }
}

pub fn map_redis_err(err: redis::RedisError) -> ConnectorError {
    let kind = if err.is_connection_dropped() || err.is_io_error() {
        ConnectorErrorKind::Connection
    } else if err.is_timeout() {
        ConnectorErrorKind::Timeout
    } else {
        ConnectorErrorKind::Broker
    };
    ConnectorError::new(kind, err.to_string())
}

pub fn value_to_string(v: &Value) -> Option<String> {
    match v {
        Value::SimpleString(s) => Some(s.clone()),
        Value::BulkString(b) => Some(String::from_utf8_lossy(b).to_string()),
        Value::Int(i) => Some(i.to_string()),
        _ => None,
    }
}
