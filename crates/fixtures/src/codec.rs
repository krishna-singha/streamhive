use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use connector_sdk::{Header, Message, MessagePosition};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const FIXTURE_VERSION: u32 = 2;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Base64Bytes {
    pub base64: String,
}

impl Base64Bytes {
    pub fn encode(bytes: &[u8]) -> Self {
        Self {
            base64: B64.encode(bytes),
        }
    }

    pub fn decode(&self) -> Result<Vec<u8>, base64::DecodeError> {
        B64.decode(&self.base64)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FixtureSource {
    pub connector: String,
    pub resource: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FixtureHeader {
    #[serde(rename = "type")]
    pub kind: String,
    pub version: u32,
    pub created_at: String,
    pub source: FixtureSource,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FixtureRecord {
    #[serde(rename = "type")]
    pub kind: String,
    pub key: Option<Base64Bytes>,
    pub headers: Vec<(String, Base64Bytes)>,
    pub payload: Base64Bytes,
    pub timestamp: Option<i64>,
    pub source_position: Option<MessagePosition>,
    pub record_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FixtureManifest {
    pub version: u32,
    pub fixture: String,
    pub sha256: String,
    pub message_count: u64,
    pub byte_size: u64,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connector: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<String>,
}

pub fn compute_record_sha256(
    key: Option<&[u8]>,
    headers: &[Header],
    payload: &[u8],
    timestamp: Option<i64>,
    source_position: Option<&MessagePosition>,
) -> String {
    let mut h = Sha256::new();
    match key {
        Some(k) => {
            h.update(b"K1");
            h.update((k.len() as u64).to_le_bytes());
            h.update(k);
        }
        None => h.update(b"K0"),
    }
    h.update((headers.len() as u64).to_le_bytes());
    for hdr in headers {
        h.update((hdr.key.len() as u64).to_le_bytes());
        h.update(hdr.key.as_bytes());
        h.update((hdr.value.len() as u64).to_le_bytes());
        h.update(&hdr.value);
    }
    h.update((payload.len() as u64).to_le_bytes());
    h.update(payload);
    match timestamp {
        Some(ts) => {
            h.update(b"T1");
            h.update(ts.to_le_bytes());
        }
        None => h.update(b"T0"),
    }
    if let Some(pos) = source_position {
        let pos_json = serde_json::to_vec(pos).unwrap_or_default();
        h.update(b"P1");
        h.update((pos_json.len() as u64).to_le_bytes());
        h.update(&pos_json);
    } else {
        h.update(b"P0");
    }
    hex_digest(h.finalize().as_slice())
}

pub fn encode_message(msg: &Message) -> FixtureRecord {
    let record_sha256 = compute_record_sha256(
        msg.key.as_deref(),
        &msg.headers,
        &msg.payload,
        msg.timestamp,
        msg.position.as_ref(),
    );
    FixtureRecord {
        kind: "message".into(),
        key: msg.key.as_deref().map(Base64Bytes::encode),
        headers: msg
            .headers
            .iter()
            .map(|h| (h.key.clone(), Base64Bytes::encode(&h.value)))
            .collect(),
        payload: Base64Bytes::encode(&msg.payload),
        timestamp: msg.timestamp,
        source_position: msg.position.clone(),
        record_sha256,
    }
}

pub fn decode_message(rec: &FixtureRecord) -> Result<Message, String> {
    let key = match &rec.key {
        Some(k) => Some(k.decode().map_err(|e| format!("Invalid key base64: {e}"))?),
        None => None,
    };
    let mut headers = Vec::with_capacity(rec.headers.len());
    for (k, v) in &rec.headers {
        let val = v.decode().map_err(|e| format!("Invalid header base64: {e}"))?;
        headers.push(Header {
            key: k.clone(),
            value: val,
        });
    }
    let payload = rec
        .payload
        .decode()
        .map_err(|e| format!("Invalid payload base64: {e}"))?;

    let expected = compute_record_sha256(
        key.as_deref(),
        &headers,
        &payload,
        rec.timestamp,
        rec.source_position.as_ref(),
    );
    if expected != rec.record_sha256 {
        return Err("Record SHA-256 mismatch".into());
    }

    Ok(Message {
        id: None,
        key,
        headers,
        payload,
        timestamp: rec.timestamp,
        position: rec.source_position.clone(),
        metadata: Default::default(),
    })
}

pub fn hex_digest(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
