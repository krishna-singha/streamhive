use crate::connection::{ConnectionFile, ConnectionSummary, MAX_CONNECTION_FILE_BYTES};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Connection file exceeds 1 MiB limit")]
    FileTooLarge,
    #[error("Connection '{0}' not found")]
    NotFound(String),
    #[error("Conflict: connection file '{0}' was modified externally on disk")]
    ExternalConflict(String),
    #[error("Invalid path or folder name: {0}")]
    InvalidPath(String),
    #[error("Keyring error: {0}")]
    Keyring(String),
}

pub type Result<T> = std::result::Result<T, StoreError>;

pub struct WorkspaceStore {
    root: PathBuf,
}

impl WorkspaceStore {
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        fs::create_dir_all(root.join("connections"))?;
        fs::create_dir_all(root.join("fixtures"))?;
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn connections_dir(&self) -> PathBuf {
        self.root.join("connections")
    }

    pub fn fixtures_dir(&self) -> PathBuf {
        self.root.join("fixtures")
    }

    fn sanitize_segment(s: &str) -> String {
        let cleaned: String = s
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '-'
                }
            })
            .collect();
        let trimmed = cleaned.trim_matches('-').to_lowercase();
        if trimmed.is_empty() {
            "connection".to_string()
        } else {
            trimmed
        }
    }

    fn connection_path(&self, conn: &ConnectionFile) -> Result<PathBuf> {
        let mut dir = self.connections_dir();
        if let Some(ref folder) = conn.folder {
            let trimmed = folder.trim();
            if !trimmed.is_empty() {
                for part in trimmed.split('/') {
                    if part == ".." || part == "." || part.contains('\\') {
                        return Err(StoreError::InvalidPath(folder.clone()));
                    }
                    if !part.is_empty() {
                        dir.push(Self::sanitize_segment(part));
                    }
                }
            }
        }
        let slug = Self::sanitize_segment(&conn.name);
        let short_id = &conn.id[..conn.id.len().min(8)];
        Ok(dir.join(format!("{slug}-{short_id}.json")))
    }

    fn find_connection_file(&self, id: &str) -> Result<Option<PathBuf>> {
        let base = self.connections_dir();
        if !base.exists() {
            return Ok(None);
        }
        let mut stack = vec![base];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(&dir)? {
                let entry = entry?;
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().and_then(|e| e.to_str()) == Some("json") {
                    if let Ok((conn, _)) = Self::read_checked(&path) {
                        if conn.id == id {
                            return Ok(Some(path));
                        }
                    }
                }
            }
        }
        Ok(None)
    }

    fn read_checked(path: &Path) -> Result<(ConnectionFile, String)> {
        let meta = fs::metadata(path)?;
        if meta.len() as usize > MAX_CONNECTION_FILE_BYTES {
            return Err(StoreError::FileTooLarge);
        }
        let bytes = fs::read(path)?;
        if bytes.len() > MAX_CONNECTION_FILE_BYTES {
            return Err(StoreError::FileTooLarge);
        }
        let hash = hex_sha256(&bytes);
        let conn: ConnectionFile = serde_json::from_slice(&bytes)?;
        Ok((conn, hash))
    }

    pub fn list_connections(&self) -> Result<Vec<ConnectionSummary>> {
        let base = self.connections_dir();
        if !base.exists() {
            return Ok(Vec::new());
        }
        let mut results = Vec::new();
        let mut stack = vec![base];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(&dir)? {
                let entry = entry?;
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().and_then(|e| e.to_str()) == Some("json") {
                    if let Ok((conn, hash)) = Self::read_checked(&path) {
                        results.push(ConnectionSummary {
                            id: conn.id,
                            name: conn.name,
                            folder: conn.folder,
                            connector_type: conn.connector_type,
                            environment: conn.environment,
                            read_only: conn.read_only,
                            allow_side_effect_reads: conn.allow_side_effect_reads,
                            file_hash: hash,
                        });
                    }
                }
            }
        }
        results.sort_by(|a, b| a.name.to_lowercase().cmp(&b.name.to_lowercase()));
        Ok(results)
    }

    pub fn load_connection(&self, id: &str) -> Result<(ConnectionFile, String)> {
        let path = self
            .find_connection_file(id)?
            .ok_or_else(|| StoreError::NotFound(id.to_string()))?;
        Self::read_checked(&path)
    }

    pub fn save_connection(
        &self,
        conn: &ConnectionFile,
        expected_hash: Option<&str>,
    ) -> Result<String> {
        let existing_path = self.find_connection_file(&conn.id)?;
        if let (Some(ref path), Some(expected)) = (&existing_path, expected_hash) {
            let (_, current_hash) = Self::read_checked(path)?;
            if current_hash != expected {
                return Err(StoreError::ExternalConflict(conn.id.clone()));
            }
        }

        let target_path = self.connection_path(conn)?;
        if let Some(parent) = target_path.parent() {
            fs::create_dir_all(parent)?;
        }

        let json = serde_json::to_vec_pretty(conn)?;
        if json.len() > MAX_CONNECTION_FILE_BYTES {
            return Err(StoreError::FileTooLarge);
        }
        let new_hash = hex_sha256(&json);

        let parent = target_path.parent().unwrap_or_else(|| self.root());
        let mut tmp = NamedTempFile::new_in(parent)?;
        tmp.write_all(&json)?;
        tmp.write_all(b"\n")?;
        tmp.flush()?;
        tmp.as_file().sync_all()?;
        tmp.persist(&target_path).map_err(|e| StoreError::Io(e.error))?;

        // If renamed or moved to another folder, remove the old file.
        if let Some(old_path) = existing_path {
            if old_path != target_path {
                let _ = fs::remove_file(old_path);
            }
        }

        Ok(new_hash)
    }

    pub fn delete_connection(&self, id: &str) -> Result<()> {
        let path = self
            .find_connection_file(id)?
            .ok_or_else(|| StoreError::NotFound(id.to_string()))?;
        fs::remove_file(path)?;
        Ok(())
    }

    pub fn duplicate_connection(&self, id: &str) -> Result<(ConnectionFile, String)> {
        let (mut conn, _) = self.load_connection(id)?;
        conn.id = uuid::Uuid::new_v4().to_string();
        conn.name = format!("{} (Copy)", conn.name);
        let hash = self.save_connection(&conn, None)?;
        Ok((conn, hash))
    }
}

fn hex_sha256(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    let digest = hasher.finalize();
    digest.iter().map(|b| format!("{b:02x}")).collect()
}
