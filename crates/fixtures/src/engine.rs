use crate::codec::{
    decode_message, encode_message, hex_digest, FixtureHeader, FixtureManifest, FixtureRecord,
    FixtureSource, FIXTURE_VERSION,
};
use chrono::Utc;
use connector_sdk::{Message, NewMessage, Publisher, ResourceId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::NamedTempFile;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Error)]
pub enum FixtureError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Integrity error: {0}")]
    Integrity(String),
    #[error("Fixture '{0}' not found")]
    NotFound(String),
    #[error("Cancelled")]
    Cancelled,
}

pub type Result<T> = std::result::Result<T, FixtureError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CaptureLimits {
    pub max_messages: usize,
    pub max_bytes: usize,
    pub max_duration_secs: u64,
}

impl Default for CaptureLimits {
    fn default() -> Self {
        Self {
            max_messages: 10_000,
            max_bytes: 64 * 1024 * 1024,
            max_duration_secs: 600,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FixtureSummary {
    pub name: String,
    pub status: String,
    pub message_count: Option<u64>,
    pub byte_size: Option<u64>,
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connector: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayOptions {
    pub messages_per_sec: u32,
    pub preserve_timing: bool,
    pub speed_multiplier: f64,
    pub max_gap_ms: u64,
    pub stop_on_error: bool,
    pub start_index: usize,
    pub dry_run: bool,
}

impl Default for ReplayOptions {
    fn default() -> Self {
        Self {
            messages_per_sec: 50,
            preserve_timing: false,
            speed_multiplier: 1.0,
            max_gap_ms: 5_000,
            stop_on_error: true,
            start_index: 0,
            dry_run: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayReport {
    pub total_records: usize,
    pub sent: usize,
    pub failed: usize,
    pub dry_run: bool,
}

fn summarize_fixture(stem: String, manifest_path: &Path) -> FixtureSummary {
    if manifest_path.exists() {
        if let Ok(bytes) = fs::read(manifest_path) {
            if let Ok(m) = serde_json::from_slice::<FixtureManifest>(&bytes) {
                return FixtureSummary {
                    name: stem,
                    status: "valid".into(),
                    message_count: Some(m.message_count),
                    byte_size: Some(m.byte_size),
                    created_at: Some(m.created_at),
                    connector: m.connector,
                    resource: m.resource,
                };
            }
        }
        FixtureSummary {
            name: stem,
            status: "corrupt_manifest".into(),
            message_count: None,
            byte_size: None,
            created_at: None,
            connector: None,
            resource: None,
        }
    } else {
        FixtureSummary {
            name: stem,
            status: "incomplete".into(),
            message_count: None,
            byte_size: None,
            created_at: None,
            connector: None,
            resource: None,
        }
    }
}

pub fn list_fixtures(fixtures_dir: &Path) -> Result<Vec<FixtureSummary>> {
    if !fixtures_dir.exists() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for entry in fs::read_dir(fixtures_dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            if let Some(stem) = path.file_name().and_then(|s| s.to_str()).map(String::from) {
                let (ndjson_path, manifest_path) = fixture_paths(fixtures_dir, &stem);
                if ndjson_path.exists() {
                    out.push(summarize_fixture(stem, &manifest_path));
                }
            }
        } else if path.extension().and_then(|e| e.to_str()) == Some("ndjson") {
            let stem = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("fixture")
                .to_string();
            let manifest_path = fixtures_dir.join(format!("{stem}.manifest.json"));
            out.push(summarize_fixture(stem, &manifest_path));
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

pub fn capture_messages(
    fixtures_dir: &Path,
    name: &str,
    connector: &str,
    resource: &str,
    messages: &[Message],
    limits: &CaptureLimits,
) -> Result<FixtureManifest> {
    let safe_name = sanitize_name(name);
    let ndjson_name = format!("{safe_name}.ndjson");
    let (ndjson_path, manifest_path) = fixture_paths(fixtures_dir, &safe_name);
    let fixture_dir = ndjson_path.parent().unwrap_or(fixtures_dir);
    fs::create_dir_all(fixture_dir)?;

    let created_at = Utc::now().to_rfc3339();
    let header = FixtureHeader {
        kind: "header".into(),
        version: FIXTURE_VERSION,
        created_at: created_at.clone(),
        source: FixtureSource {
            connector: connector.to_string(),
            resource: resource.to_string(),
        },
    };

    let mut tmp_ndjson = NamedTempFile::new_in(fixture_dir)?;
    let mut hasher = Sha256::new();
    let mut total_bytes: u64 = 0;
    let mut count: u64 = 0;

    let mut write_line = |line: &[u8], bytes_acc: &mut u64| -> Result<()> {
        tmp_ndjson.write_all(line)?;
        tmp_ndjson.write_all(b"\n")?;
        hasher.update(line);
        hasher.update(b"\n");
        *bytes_acc += (line.len() + 1) as u64;
        Ok(())
    };

    let header_bytes = serde_json::to_vec(&header)?;
    write_line(&header_bytes, &mut total_bytes)?;

    for msg in messages.iter().take(limits.max_messages) {
        let rec = encode_message(msg);
        let line = serde_json::to_vec(&rec)?;
        if total_bytes as usize + line.len() + 1 > limits.max_bytes {
            break;
        }
        write_line(&line, &mut total_bytes)?;
        count += 1;
    }

    tmp_ndjson.flush()?;
    tmp_ndjson.as_file().sync_all()?;
    tmp_ndjson
        .persist(&ndjson_path)
        .map_err(|e| FixtureError::Io(e.error))?;

    let manifest = FixtureManifest {
        version: FIXTURE_VERSION,
        fixture: ndjson_name,
        sha256: hex_digest(hasher.finalize().as_slice()),
        message_count: count,
        byte_size: total_bytes,
        created_at,
        connector: Some(connector.to_string()),
        resource: Some(resource.to_string()),
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
    let mut tmp_manifest = NamedTempFile::new_in(fixture_dir)?;
    tmp_manifest.write_all(&manifest_bytes)?;
    tmp_manifest.write_all(b"\n")?;
    tmp_manifest.flush()?;
    tmp_manifest.as_file().sync_all()?;
    tmp_manifest
        .persist(&manifest_path)
        .map_err(|e| FixtureError::Io(e.error))?;

    Ok(manifest)
}

pub fn verify_and_load(fixtures_dir: &Path, name: &str) -> Result<(FixtureManifest, Vec<Message>)> {
    let safe_name = sanitize_name(name);
    let (ndjson_path, manifest_path) = resolve_existing_fixture_paths(fixtures_dir, &safe_name);
    if !ndjson_path.exists() || !manifest_path.exists() {
        return Err(FixtureError::NotFound(safe_name));
    }

    let manifest: FixtureManifest = serde_json::from_slice(&fs::read(&manifest_path)?)?;
    if manifest.version != FIXTURE_VERSION {
        return Err(FixtureError::Integrity(format!(
            "Unsupported manifest version {}",
            manifest.version
        )));
    }

    // Verify whole-file SHA-256
    let mut file = File::open(&ndjson_path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 16384];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let actual_sha = hex_digest(hasher.finalize().as_slice());
    if actual_sha != manifest.sha256 {
        return Err(FixtureError::Integrity(
            "Whole-file SHA-256 mismatch".into(),
        ));
    }

    let reader = BufReader::new(File::open(&ndjson_path)?);
    let mut lines = reader.lines();
    let first = lines
        .next()
        .ok_or_else(|| FixtureError::Integrity("Empty fixture".into()))??;
    let header: FixtureHeader = serde_json::from_str(&first)?;
    if header.kind != "header" || header.version != FIXTURE_VERSION {
        return Err(FixtureError::Integrity("Invalid fixture header".into()));
    }

    let mut messages = Vec::with_capacity(manifest.message_count as usize);
    for line in lines {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let rec: FixtureRecord = serde_json::from_str(&line)?;
        let msg = decode_message(&rec).map_err(FixtureError::Integrity)?;
        messages.push(msg);
    }

    Ok((manifest, messages))
}

pub async fn replay_fixture(
    fixtures_dir: &Path,
    name: &str,
    publisher: &dyn Publisher,
    target: &ResourceId,
    options: &ReplayOptions,
    cancel: CancellationToken,
) -> Result<ReplayReport> {
    let (_manifest, messages) = verify_and_load(fixtures_dir, name)?;
    let slice = messages.get(options.start_index..).unwrap_or(&[]);
    if options.dry_run {
        return Ok(ReplayReport {
            total_records: slice.len(),
            sent: 0,
            failed: 0,
            dry_run: true,
        });
    }

    let mut sent = 0usize;
    let mut failed = 0usize;
    let rate_delay = if options.messages_per_sec > 0 {
        Duration::from_secs_f64(1.0 / options.messages_per_sec as f64)
    } else {
        Duration::ZERO
    };
    let mut prev_ts: Option<i64> = None;

    for msg in slice {
        if cancel.is_cancelled() {
            return Err(FixtureError::Cancelled);
        }

        if options.preserve_timing {
            if let (Some(p), Some(cur)) = (prev_ts, msg.timestamp) {
                if cur > p {
                    let raw_ms = (cur - p) as f64 / options.speed_multiplier.max(0.1);
                    let capped_ms = (raw_ms as u64).min(options.max_gap_ms);
                    if capped_ms > 0 {
                        tokio::select! {
                            _ = cancel.cancelled() => return Err(FixtureError::Cancelled),
                            _ = tokio::time::sleep(Duration::from_millis(capped_ms)) => {}
                        }
                    }
                }
            }
            prev_ts = msg.timestamp;
        } else if !rate_delay.is_zero() && sent > 0 {
            tokio::select! {
                _ = cancel.cancelled() => return Err(FixtureError::Cancelled),
                _ = tokio::time::sleep(rate_delay) => {}
            }
        }

        let new_msg = NewMessage {
            key: msg.key.clone(),
            headers: msg.headers.clone(),
            payload: msg.payload.clone(),
            attributes: Default::default(),
        };
        match publisher.publish(target, new_msg).await {
            Ok(_) => sent += 1,
            Err(_) => {
                failed += 1;
                if options.stop_on_error {
                    break;
                }
            }
        }
    }

    Ok(ReplayReport {
        total_records: slice.len(),
        sent,
        failed,
        dry_run: false,
    })
}

fn sanitize_name(name: &str) -> String {
    let s: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = s.trim_matches('-');
    if trimmed.is_empty() {
        "fixture".into()
    } else {
        trimmed.to_string()
    }
}

pub fn delete_fixture(fixtures_dir: &Path, name: &str) -> Result<()> {
    let s = sanitize_name(name);
    let mut removed = false;
    let folder = fixtures_dir.join(&s);
    if folder.is_dir() {
        fs::remove_dir_all(&folder)?;
        removed = true;
    }
    let flat_ndjson = fixtures_dir.join(format!("{s}.ndjson"));
    if flat_ndjson.exists() {
        fs::remove_file(&flat_ndjson)?;
        removed = true;
    }
    let flat_manifest = fixtures_dir.join(format!("{s}.manifest.json"));
    if flat_manifest.exists() {
        fs::remove_file(&flat_manifest)?;
        removed = true;
    }
    if !removed {
        return Err(FixtureError::NotFound(s));
    }
    Ok(())
}

pub fn fixture_paths(fixtures_dir: &Path, name: &str) -> (PathBuf, PathBuf) {
    let s = sanitize_name(name);
    let folder = fixtures_dir.join(&s);
    (
        folder.join(format!("{s}.ndjson")),
        folder.join(format!("{s}.manifest.json")),
    )
}

pub fn resolve_existing_fixture_paths(fixtures_dir: &Path, name: &str) -> (PathBuf, PathBuf) {
    let (folder_ndjson, folder_manifest) = fixture_paths(fixtures_dir, name);
    if folder_ndjson.exists() || folder_manifest.exists() {
        return (folder_ndjson, folder_manifest);
    }
    let s = sanitize_name(name);
    (
        fixtures_dir.join(format!("{s}.ndjson")),
        fixtures_dir.join(format!("{s}.manifest.json")),
    )
}
