use crate::{
    registry::ConnectorDescriptor,
    state::{ActiveTail, AppState, ConnectedSession},
};
use connector_sdk::{
    BrowseMode, BrowseQuery, CapabilitySet, ConnectionInfo, ConnectorConfig, ConnectorError,
    ConnectorErrorKind, ConnectorMetadata, CreateResource, FailedPage, FailureStoreInfo,
    ItemResult, MessagePage, MessageRef, NewMessage, OverviewData, PageRequest, PublishResult, Resource,
    ResourceDetails, ResourceId, ResourcePage, RetryOptions, TailEvent, TailMode, TailOptions,
    Topology, UpdateResource,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc, time::{Duration, Instant}};
use store::{ConnectionFile, ConnectionSummary, SecretStore};
use tauri::{ipc::Channel, State};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

fn map_store_err(err: store::StoreError) -> ConnectorError {
    let kind = match &err {
        store::StoreError::NotFound(_) => ConnectorErrorKind::NotFound,
        store::StoreError::ExternalConflict(_) => ConnectorErrorKind::Conflict,
        store::StoreError::InvalidPath(_) | store::StoreError::FileTooLarge => {
            ConnectorErrorKind::InvalidRequest
        }
        _ => ConnectorErrorKind::Other,
    };
    ConnectorError::new(kind, err.to_string())
}

async fn with_timeout<T, F>(dur: Duration, fut: F) -> connector_sdk::Result<T>
where
    F: std::future::Future<Output = connector_sdk::Result<T>>,
{
    tokio::time::timeout(dur, fut)
        .await
        .map_err(|_| ConnectorError::new(ConnectorErrorKind::Timeout, "Request timed out"))?
}

#[derive(Debug, Serialize)]
pub struct ConnectedSessionInfo {
    pub connection_id: String,
    pub metadata: ConnectorMetadata,
    pub capabilities: CapabilitySet,
    pub read_only: bool,
    pub allow_side_effect_reads: bool,
}

#[derive(Debug, Deserialize)]
pub struct SaveConnectionPayload {
    pub connection: ConnectionFile,
    #[serde(default)]
    pub secrets: BTreeMap<String, String>,
    #[serde(default)]
    pub clear_secrets: Vec<String>,
    #[serde(default)]
    pub expected_hash: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SaveConnectionResult {
    pub connection: ConnectionFile,
    pub file_hash: String,
}

#[tauri::command]
pub fn get_workspace_path(state: State<'_, AppState>) -> String {
    state
        .workspace
        .read()
        .unwrap()
        .root()
        .to_string_lossy()
        .to_string()
}

#[tauri::command]
pub fn list_connector_types(state: State<'_, AppState>) -> Vec<ConnectorDescriptor> {
    state.registry.descriptors()
}

#[tauri::command]
pub fn list_connections(state: State<'_, AppState>) -> connector_sdk::Result<Vec<ConnectionSummary>> {
    state
        .workspace
        .read()
        .unwrap()
        .list_connections()
        .map_err(map_store_err)
}

#[tauri::command]
pub fn load_connection(
    state: State<'_, AppState>,
    id: String,
) -> connector_sdk::Result<SaveConnectionResult> {
    let (connection, file_hash) = state
        .workspace
        .read()
        .unwrap()
        .load_connection(&id)
        .map_err(map_store_err)?;
    Ok(SaveConnectionResult {
        connection,
        file_hash,
    })
}

#[tauri::command]
pub fn save_connection(
    state: State<'_, AppState>,
    payload: SaveConnectionPayload,
) -> connector_sdk::Result<SaveConnectionResult> {
    let mut conn = payload.connection;
    for field in &payload.clear_secrets {
        SecretStore::clear_secret(&conn.id, field).map_err(map_store_err)?;
    }
    for (field, value) in &payload.secrets {
        if !value.is_empty() {
            SecretStore::set_secret(&conn.id, field, value).map_err(map_store_err)?;
            if !conn.secret_fields.contains(field) {
                conn.secret_fields.push(field.clone());
            }
        }
    }
    let file_hash = state
        .workspace
        .read()
        .unwrap()
        .save_connection(&conn, payload.expected_hash.as_deref())
        .map_err(map_store_err)?;
    Ok(SaveConnectionResult {
        connection: conn,
        file_hash,
    })
}

#[tauri::command]
pub fn delete_connection(state: State<'_, AppState>, id: String) -> connector_sdk::Result<()> {
    state.cancel_tails_for_connection(&id);
    state.sessions.write().unwrap().remove(&id);
    let loaded = state.workspace.read().unwrap().load_connection(&id);
    if let Ok((conn, _)) = loaded {
        let _ = SecretStore::clear_all_for_connection(&id, &conn.secret_fields);
    }
    state
        .workspace
        .read()
        .unwrap()
        .delete_connection(&id)
        .map_err(map_store_err)
}

#[tauri::command]
pub fn duplicate_connection(
    state: State<'_, AppState>,
    id: String,
) -> connector_sdk::Result<SaveConnectionResult> {
    let (connection, file_hash) = state
        .workspace
        .read()
        .unwrap()
        .duplicate_connection(&id)
        .map_err(map_store_err)?;
    Ok(SaveConnectionResult {
        connection,
        file_hash,
    })
}

#[tauri::command]
pub async fn test_connection(
    state: State<'_, AppState>,
    id: String,
) -> connector_sdk::Result<ConnectionInfo> {
    let (conn_file, _) = state
        .workspace
        .read()
        .unwrap()
        .load_connection(&id)
        .map_err(map_store_err)?;
    let factory = state
        .registry
        .get(&conn_file.connector_type)
        .ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                format!("Unknown connector type '{}'", conn_file.connector_type),
            )
        })?;
    let secrets =
        SecretStore::load_secrets(&conn_file.id, &conn_file.secret_fields).map_err(map_store_err)?;
    let config = ConnectorConfig {
        settings: conn_file.config,
        failure_mappings: conn_file.failure_mappings,
    };
    let connector = with_timeout(CONNECT_TIMEOUT, factory.connect(&config, &secrets)).await?;
    let info = with_timeout(REQUEST_TIMEOUT, connector.test()).await?;
    let _ = connector.disconnect().await;
    Ok(info)
}

#[tauri::command]
pub async fn connect_connection(
    state: State<'_, AppState>,
    id: String,
) -> connector_sdk::Result<ConnectedSessionInfo> {
    if let Some(existing) = state.sessions.read().unwrap().get(&id).cloned() {
        return Ok(ConnectedSessionInfo {
            connection_id: id,
            metadata: existing.connector.metadata(),
            capabilities: existing.connector.capabilities(),
            read_only: existing.file.read_only,
            allow_side_effect_reads: existing.file.allow_side_effect_reads,
        });
    }

    let (conn_file, _) = state
        .workspace
        .read()
        .unwrap()
        .load_connection(&id)
        .map_err(map_store_err)?;
    let factory = state
        .registry
        .get(&conn_file.connector_type)
        .ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                format!("Unknown connector type '{}'", conn_file.connector_type),
            )
        })?;
    let secrets =
        SecretStore::load_secrets(&conn_file.id, &conn_file.secret_fields).map_err(map_store_err)?;
    let config = ConnectorConfig {
        settings: conn_file.config.clone(),
        failure_mappings: conn_file.failure_mappings.clone(),
    };
    let connector = with_timeout(CONNECT_TIMEOUT, factory.connect(&config, &secrets)).await?;
    if let Err(err) = with_timeout(CONNECT_TIMEOUT, connector.test()).await {
        let _ = connector.disconnect().await;
        return Err(err);
    }
    let metadata = connector.metadata();
    let capabilities = connector.capabilities();
    let session = Arc::new(ConnectedSession {
        connection_id: id.clone(),
        file: conn_file.clone(),
        connector,
        opened_at: Instant::now(),
    });
    state.sessions.write().unwrap().insert(id.clone(), session);
    Ok(ConnectedSessionInfo {
        connection_id: id,
        metadata,
        capabilities,
        read_only: conn_file.read_only,
        allow_side_effect_reads: conn_file.allow_side_effect_reads,
    })
}

#[tauri::command]
pub async fn disconnect_connection(
    state: State<'_, AppState>,
    id: String,
) -> connector_sdk::Result<()> {
    state.cancel_tails_for_connection(&id);
    let session = state.sessions.write().unwrap().remove(&id);
    if let Some(sess) = session {
        let _ = with_timeout(REQUEST_TIMEOUT, sess.connector.disconnect()).await;
    }
    Ok(())
}

#[tauri::command]
pub async fn list_resources(
    state: State<'_, AppState>,
    connection_id: String,
    parent: Option<ResourceId>,
    page: PageRequest,
) -> connector_sdk::Result<ResourcePage> {
    let session = state.get_session(&connection_id)?;
    let discovery = session
        .connector
        .as_resource_discovery()
        .ok_or_else(|| ConnectorError::unsupported("list_resources"))?;
    with_timeout(
        REQUEST_TIMEOUT,
        discovery.list_resources(parent.as_ref(), page),
    )
    .await
}

#[tauri::command]
pub async fn describe_resource(
    state: State<'_, AppState>,
    connection_id: String,
    id: ResourceId,
) -> connector_sdk::Result<ResourceDetails> {
    let session = state.get_session(&connection_id)?;
    let discovery = session
        .connector
        .as_resource_discovery()
        .ok_or_else(|| ConnectorError::unsupported("describe_resource"))?;
    with_timeout(REQUEST_TIMEOUT, discovery.describe(&id)).await
}

#[tauri::command]
pub async fn create_resource(
    state: State<'_, AppState>,
    connection_id: String,
    request: CreateResource,
) -> connector_sdk::Result<Resource> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("create_resource"));
    }
    let creator = session
        .connector
        .as_resource_create()
        .ok_or_else(|| ConnectorError::unsupported("create_resource"))?;
    with_timeout(REQUEST_TIMEOUT, creator.create(request)).await
}

#[tauri::command]
pub async fn update_resource(
    state: State<'_, AppState>,
    connection_id: String,
    id: ResourceId,
    request: UpdateResource,
) -> connector_sdk::Result<ResourceDetails> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("update_resource"));
    }
    let updater = session
        .connector
        .as_resource_update()
        .ok_or_else(|| ConnectorError::unsupported("update_resource"))?;
    with_timeout(REQUEST_TIMEOUT, updater.update(&id, request)).await
}

#[tauri::command]
pub async fn delete_resource(
    state: State<'_, AppState>,
    connection_id: String,
    id: ResourceId,
) -> connector_sdk::Result<()> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("delete_resource"));
    }
    let deleter = session
        .connector
        .as_resource_delete()
        .ok_or_else(|| ConnectorError::unsupported("delete_resource"))?;
    with_timeout(REQUEST_TIMEOUT, deleter.delete(&id)).await
}

#[tauri::command]
pub async fn purge_resource(
    state: State<'_, AppState>,
    connection_id: String,
    id: ResourceId,
) -> connector_sdk::Result<()> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("purge_resource"));
    }
    let purger = session
        .connector
        .as_resource_purge()
        .ok_or_else(|| ConnectorError::unsupported("purge_resource"))?;
    with_timeout(REQUEST_TIMEOUT, purger.purge(&id)).await
}

#[tauri::command]
pub async fn delete_message(
    state: State<'_, AppState>,
    connection_id: String,
    source: ResourceId,
    message_id: String,
) -> connector_sdk::Result<()> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("delete_message"));
    }
    let browser = session
        .connector
        .as_browser()
        .ok_or_else(|| ConnectorError::unsupported("delete_message"))?;
    with_timeout(REQUEST_TIMEOUT, browser.delete_message(&source, &message_id)).await
}

#[tauri::command]
pub async fn browse_messages(
    state: State<'_, AppState>,
    connection_id: String,
    source: ResourceId,
    query: BrowseQuery,
) -> connector_sdk::Result<MessagePage> {
    let session = state.get_session(&connection_id)?;
    let browser = session
        .connector
        .as_browser()
        .ok_or_else(|| ConnectorError::unsupported("browse"))?;
    if session.file.read_only
        && browser.browse_mode() == BrowseMode::ReceiveAffectsDelivery
        && !session.file.allow_side_effect_reads
    {
        return Err(ConnectorError::read_only(
            "browse (side-effectful receive disabled on read-only connection)",
        ));
    }
    with_timeout(REQUEST_TIMEOUT, browser.browse(&source, query)).await
}

#[tauri::command]
pub async fn publish_message(
    state: State<'_, AppState>,
    connection_id: String,
    target: ResourceId,
    message: NewMessage,
) -> connector_sdk::Result<PublishResult> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("publish"));
    }
    let publisher = session
        .connector
        .as_publisher()
        .ok_or_else(|| ConnectorError::unsupported("publish"))?;
    with_timeout(REQUEST_TIMEOUT, publisher.publish(&target, message)).await
}

#[tauri::command]
pub async fn start_tail(
    state: State<'_, AppState>,
    connection_id: String,
    source: ResourceId,
    options: TailOptions,
    on_event: Channel<TailEvent>,
) -> connector_sdk::Result<String> {
    let session = state.get_session(&connection_id)?;
    let tailer = session
        .connector
        .as_tailer()
        .ok_or_else(|| ConnectorError::unsupported("tail"))?;
    if session.file.read_only
        && tailer.tail_mode() == TailMode::ReceiveAffectsDelivery
        && !session.file.allow_side_effect_reads
    {
        return Err(ConnectorError::read_only(
            "tail (side-effectful receive disabled on read-only connection)",
        ));
    }

    let handle = with_timeout(CONNECT_TIMEOUT, tailer.start(&source, options)).await?;
    let tail_id = uuid::Uuid::new_v4().to_string();
    state.tails.write().unwrap().insert(
        tail_id.clone(),
        ActiveTail {
            connection_id,
            cancel: handle.cancel.clone(),
        },
    );

    let mut rx = handle.rx;
    let cancel = handle.cancel;
    tokio::spawn(async move {
        while let Some(ev) = rx.recv().await {
            if on_event.send(ev).is_err() {
                cancel.cancel();
                break;
            }
        }
    });

    Ok(tail_id)
}

#[tauri::command]
pub fn stop_tail(state: State<'_, AppState>, tail_id: String) -> connector_sdk::Result<()> {
    if let Some(tail) = state.tails.write().unwrap().remove(&tail_id) {
        tail.cancel.cancel();
    }
    Ok(())
}

#[tauri::command]
pub async fn list_failure_stores(
    state: State<'_, AppState>,
    connection_id: String,
) -> connector_sdk::Result<Vec<FailureStoreInfo>> {
    let session = state.get_session(&connection_id)?;
    let fs = session
        .connector
        .as_failure_store()
        .ok_or_else(|| ConnectorError::unsupported("failure_store"))?;
    with_timeout(REQUEST_TIMEOUT, fs.list_failure_stores()).await
}

#[tauri::command]
pub async fn list_failed_items(
    state: State<'_, AppState>,
    connection_id: String,
    store: ResourceId,
    page: PageRequest,
) -> connector_sdk::Result<FailedPage> {
    let session = state.get_session(&connection_id)?;
    let fs = session
        .connector
        .as_failure_store()
        .ok_or_else(|| ConnectorError::unsupported("failure_store"))?;
    with_timeout(REQUEST_TIMEOUT, fs.list_failed(&store, page)).await
}

#[tauri::command]
pub async fn retry_failed_items(
    state: State<'_, AppState>,
    connection_id: String,
    store: ResourceId,
    items: Vec<MessageRef>,
    options: RetryOptions,
) -> connector_sdk::Result<Vec<ItemResult>> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("retry_failed_items"));
    }
    let fs = session
        .connector
        .as_failure_store()
        .ok_or_else(|| ConnectorError::unsupported("failure_store"))?;
    with_timeout(
        Duration::from_secs(120),
        fs.retry(&store, &items, options),
    )
    .await
}

#[tauri::command]
pub async fn get_overview(
    state: State<'_, AppState>,
    connection_id: String,
) -> connector_sdk::Result<OverviewData> {
    let session = state.get_session(&connection_id)?;
    let start = Instant::now();
    let mut data = with_timeout(REQUEST_TIMEOUT, session.connector.overview()).await?;
    data.latency_ms = start.elapsed().as_millis() as u64;
    data.refreshed_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    Ok(data)
}

#[tauri::command]
pub async fn list_consumer_groups(
    state: State<'_, AppState>,
    connection_id: String,
) -> connector_sdk::Result<Vec<connector_sdk::ConsumerGroupSummary>> {
    let session = state.get_session(&connection_id)?;
    with_timeout(REQUEST_TIMEOUT, session.connector.list_consumer_groups()).await
}

#[tauri::command]
pub async fn describe_consumer_group(
    state: State<'_, AppState>,
    connection_id: String,
    group_id: String,
) -> connector_sdk::Result<connector_sdk::ConsumerGroupDetails> {
    let session = state.get_session(&connection_id)?;
    with_timeout(
        REQUEST_TIMEOUT,
        session.connector.describe_consumer_group(&group_id),
    )
    .await
}

#[tauri::command]
pub async fn delete_consumer_group(
    state: State<'_, AppState>,
    connection_id: String,
    group_id: String,
) -> connector_sdk::Result<()> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("delete_consumer_group"));
    }
    with_timeout(
        REQUEST_TIMEOUT,
        session.connector.delete_consumer_group(&group_id),
    )
    .await
}

#[tauri::command]
pub async fn reset_consumer_group_offsets(
    state: State<'_, AppState>,
    connection_id: String,
    group_id: String,
    request: connector_sdk::ResetOffsetsRequest,
) -> connector_sdk::Result<()> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("reset_consumer_group_offsets"));
    }
    with_timeout(
        REQUEST_TIMEOUT,
        session
            .connector
            .reset_consumer_group_offsets(&group_id, request),
    )
    .await
}

#[tauri::command]
pub async fn describe_broker(
    state: State<'_, AppState>,
    connection_id: String,
    broker_id: String,
) -> connector_sdk::Result<connector_sdk::BrokerDetails> {
    let session = state.get_session(&connection_id)?;
    with_timeout(REQUEST_TIMEOUT, session.connector.describe_broker(&broker_id)).await
}

#[tauri::command]
pub async fn update_broker_config(
    state: State<'_, AppState>,
    connection_id: String,
    broker_id: String,
    configs: BTreeMap<String, String>,
) -> connector_sdk::Result<()> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("update_broker_config"));
    }
    with_timeout(
        REQUEST_TIMEOUT,
        session.connector.update_broker_config(&broker_id, configs),
    )
    .await
}

#[tauri::command]
pub async fn get_topology(
    state: State<'_, AppState>,
    connection_id: String,
) -> connector_sdk::Result<Topology> {
    let session = state.get_session(&connection_id)?;
    let tp = session
        .connector
        .as_topology_provider()
        .ok_or_else(|| ConnectorError::unsupported("topology"))?;
    with_timeout(REQUEST_TIMEOUT, tp.topology()).await
}

#[tauri::command]
pub fn list_fixtures(state: State<'_, AppState>) -> connector_sdk::Result<Vec<fixtures::FixtureSummary>> {
    let dir = state.workspace.read().unwrap().fixtures_dir();
    fixtures::list_fixtures(&dir)
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))
}

#[tauri::command]
pub async fn capture_fixture(
    state: State<'_, AppState>,
    connection_id: String,
    source: ResourceId,
    name: String,
    max_messages: Option<usize>,
) -> connector_sdk::Result<fixtures::FixtureManifest> {
    let session = state.get_session(&connection_id)?;
    let browser = session
        .connector
        .as_browser()
        .ok_or_else(|| ConnectorError::unsupported("browse"))?;
    if session.file.read_only
        && browser.browse_mode() == BrowseMode::ReceiveAffectsDelivery
        && !session.file.allow_side_effect_reads
    {
        return Err(ConnectorError::read_only(
            "capture_fixture (side-effectful receive disabled on read-only connection)",
        ));
    }
    let limit = max_messages.unwrap_or(500).min(10_000);
    let mut collected = Vec::new();
    let mut cursor: Option<String> = None;
    while collected.len() < limit {
        let remaining = limit - collected.len();
        let page = with_timeout(
            REQUEST_TIMEOUT,
            browser.browse(
                &source,
                BrowseQuery {
                    page: PageRequest {
                        limit: remaining.min(200),
                        cursor: cursor.clone(),
                    },
                    start: Some(connector_sdk::BrowseStart::Earliest),
                    partition: None,
                },
            ),
        )
        .await?;
        let got = page.items.len();
        collected.extend(page.items);
        match page.next_cursor {
            Some(next) if got > 0 => cursor = Some(next),
            _ => break,
        }
    }
    let dir = state.workspace.read().unwrap().fixtures_dir();
    let limits = fixtures::CaptureLimits {
        max_messages: limit,
        ..Default::default()
    };
    fixtures::capture_messages(
        &dir,
        &name,
        &session.metadata_kind(),
        source.as_str(),
        &collected,
        &limits,
    )
    .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))
}

#[tauri::command]
pub fn verify_fixture(
    state: State<'_, AppState>,
    name: String,
) -> connector_sdk::Result<fixtures::FixtureManifest> {
    let dir = state.workspace.read().unwrap().fixtures_dir();
    let (manifest, _) = fixtures::verify_and_load(&dir, &name)
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::InvalidRequest, e.to_string()))?;
    Ok(manifest)
}

#[tauri::command]
pub fn export_fixture_ndjson(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    name: String,
) -> connector_sdk::Result<String> {
    use tauri::Manager;
    let dir = state.workspace.read().unwrap().fixtures_dir();
    let (ndjson_path, _) = fixtures::resolve_existing_fixture_paths(&dir, &name);
    if !ndjson_path.exists() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::NotFound,
            format!("Fixture '{name}.ndjson' not found"),
        ));
    }
    let downloads_dir = app.path().download_dir().map_err(|e| {
        ConnectorError::new(
            ConnectorErrorKind::Other,
            format!("Could not locate Downloads folder: {e}"),
        )
    })?;
    std::fs::create_dir_all(&downloads_dir)
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))?;

    let file_stem = ndjson_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("fixture");
    let mut dest = downloads_dir.join(format!("{file_stem}.ndjson"));
    let mut counter = 1usize;
    while dest.exists() {
        dest = downloads_dir.join(format!("{file_stem}-{counter}.ndjson"));
        counter += 1;
    }

    std::fs::copy(&ndjson_path, &dest)
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))?;
    Ok(dest.to_string_lossy().to_string())
}

#[tauri::command]
pub fn delete_fixture(state: State<'_, AppState>, name: String) -> connector_sdk::Result<()> {
    let dir = state.workspace.read().unwrap().fixtures_dir();
    fixtures::delete_fixture(&dir, &name)
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::NotFound, e.to_string()))
}

#[tauri::command]
pub async fn list_schemas(
    state: State<'_, AppState>,
    connection_id: String,
) -> connector_sdk::Result<Vec<connector_sdk::SchemaSummary>> {
    let session = state.get_session(&connection_id)?;
    let sr = session
        .connector
        .as_schema_registry()
        .ok_or_else(|| ConnectorError::unsupported("schema_registry"))?;
    with_timeout(REQUEST_TIMEOUT, sr.list_schemas()).await
}

#[tauri::command]
pub async fn describe_schema(
    state: State<'_, AppState>,
    connection_id: String,
    subject: String,
    version: Option<i32>,
) -> connector_sdk::Result<connector_sdk::SchemaDetails> {
    let session = state.get_session(&connection_id)?;
    let sr = session
        .connector
        .as_schema_registry()
        .ok_or_else(|| ConnectorError::unsupported("schema_registry"))?;
    with_timeout(REQUEST_TIMEOUT, sr.describe_schema(&subject, version)).await
}

#[tauri::command]
pub async fn register_schema(
    state: State<'_, AppState>,
    connection_id: String,
    request: connector_sdk::RegisterSchemaRequest,
) -> connector_sdk::Result<connector_sdk::RegisterSchemaResult> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("register_schema"));
    }
    let sr = session
        .connector
        .as_schema_registry()
        .ok_or_else(|| ConnectorError::unsupported("schema_registry"))?;
    with_timeout(REQUEST_TIMEOUT, sr.register_schema(request)).await
}

#[tauri::command]
pub async fn delete_schema(
    state: State<'_, AppState>,
    connection_id: String,
    subject: String,
) -> connector_sdk::Result<Vec<i32>> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only {
        return Err(ConnectorError::read_only("delete_schema"));
    }
    let sr = session
        .connector
        .as_schema_registry()
        .ok_or_else(|| ConnectorError::unsupported("schema_registry"))?;
    with_timeout(REQUEST_TIMEOUT, sr.delete_schema(&subject)).await
}

#[tauri::command]
pub async fn get_schema_by_id(
    state: State<'_, AppState>,
    connection_id: String,
    id: i32,
) -> connector_sdk::Result<connector_sdk::SchemaDetails> {
    let session = state.get_session(&connection_id)?;
    let sr = session
        .connector
        .as_schema_registry()
        .ok_or_else(|| ConnectorError::unsupported("schema_registry"))?;
    with_timeout(REQUEST_TIMEOUT, sr.get_schema_by_id(id)).await
}

#[tauri::command]
pub async fn replay_fixture(
    state: State<'_, AppState>,
    connection_id: String,
    target: ResourceId,
    name: String,
    options: fixtures::ReplayOptions,
) -> connector_sdk::Result<fixtures::ReplayReport> {
    let session = state.get_session(&connection_id)?;
    if session.file.read_only && !options.dry_run {
        return Err(ConnectorError::read_only("replay_fixture"));
    }
    let publisher = session
        .connector
        .as_publisher()
        .ok_or_else(|| ConnectorError::unsupported("publish"))?;
    let dir = state.workspace.read().unwrap().fixtures_dir();
    let cancel = tokio_util::sync::CancellationToken::new();
    fixtures::replay_fixture(&dir, &name, publisher, &target, &options, cancel)
        .await
        .map_err(|e| ConnectorError::new(ConnectorErrorKind::Other, e.to_string()))
}
