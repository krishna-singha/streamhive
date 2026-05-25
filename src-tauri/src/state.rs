use crate::registry::ConnectorRegistry;
use connector_sdk::{Connector, ConnectorError, ConnectorErrorKind, Result};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, RwLock},
    time::Instant,
};
use store::{ConnectionFile, WorkspaceStore};
use tokio_util::sync::CancellationToken;

pub struct ConnectedSession {
    #[allow(dead_code)]
    pub connection_id: String,
    pub file: ConnectionFile,
    pub connector: Arc<dyn Connector>,
    #[allow(dead_code)]
    pub opened_at: Instant,
}

impl ConnectedSession {
    pub fn metadata_kind(&self) -> String {
        self.connector.metadata().kind
    }
}

pub struct ActiveTail {
    pub connection_id: String,
    pub cancel: CancellationToken,
}

pub struct AppState {
    pub workspace: RwLock<WorkspaceStore>,
    pub registry: Arc<ConnectorRegistry>,
    pub sessions: RwLock<HashMap<String, Arc<ConnectedSession>>>,
    pub tails: RwLock<HashMap<String, ActiveTail>>,
}

impl AppState {
    pub fn new(workspace_dir: PathBuf) -> std::result::Result<Self, String> {
        let store = WorkspaceStore::new(workspace_dir).map_err(|e| e.to_string())?;
        Ok(Self {
            workspace: RwLock::new(store),
            registry: Arc::new(ConnectorRegistry::new()),
            sessions: RwLock::new(HashMap::new()),
            tails: RwLock::new(HashMap::new()),
        })
    }

    pub fn get_session(&self, connection_id: &str) -> Result<Arc<ConnectedSession>> {
        self.sessions
            .read()
            .unwrap()
            .get(connection_id)
            .cloned()
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Connection,
                    format!("Connection '{connection_id}' is not connected"),
                )
            })
    }

    pub fn cancel_tails_for_connection(&self, connection_id: &str) {
        let mut tails = self.tails.write().unwrap();
        let keys: Vec<String> = tails
            .iter()
            .filter(|(_, t)| t.connection_id == connection_id)
            .map(|(k, _)| k.clone())
            .collect();
        for k in keys {
            if let Some(t) = tails.remove(&k) {
                t.cancel.cancel();
            }
        }
    }

    pub fn cancel_all_tails(&self) {
        let mut tails = self.tails.write().unwrap();
        for (_, t) in tails.drain() {
            t.cancel.cancel();
        }
    }
}
