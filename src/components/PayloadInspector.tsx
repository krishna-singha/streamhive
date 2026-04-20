import { useMemo, useState } from "react";
import { Copy, Download } from "lucide-react";
import type { Message, MessagePosition } from "../types/streamhive";
import {
  bytesToBase64,
  bytesToHexDump,
  bytesToUtf8,
  formatBytes,
  formatTimestamp,
  PREVIEW_LIMIT_BYTES,
  tryPrettyJson,
} from "../utils/payload";

type ViewMode = "json" | "text" | "hex" | "base64";

export function formatPosition(pos?: MessagePosition | null): string {
  if (!pos) return "—";
  switch (pos.kind) {
    case "kafka":
      return `p${pos.partition}:${pos.offset}`;
    case "redis_stream":
      return pos.id;
    case "jet_stream":
      return `#${pos.sequence}`;
    case "bull_mq_event":
      return pos.id;
    case "opaque":
      return pos.value;
  }
}

export function PayloadInspector({
  message,
  onClose,
}: {
  message: Message | null;
  onClose?: () => void;
}) {
  const [mode, setMode] = useState<ViewMode>("json");
  const [showFull, setShowFull] = useState(false);

  const previewBytes = useMemo(() => {
    if (!message) return [];
    if (showFull || message.payload.length <= PREVIEW_LIMIT_BYTES) {
      return message.payload;
    }
    return message.payload.slice(0, PREVIEW_LIMIT_BYTES);
  }, [message, showFull]);

  const rendered = useMemo(() => {
    if (!message) return "";
    if (mode === "json") {
      return tryPrettyJson(previewBytes) ?? bytesToUtf8(previewBytes);
    }
    if (mode === "text") return bytesToUtf8(previewBytes);
    if (mode === "hex") return bytesToHexDump(previewBytes);
    return bytesToBase64(previewBytes);
  }, [message, mode, previewBytes]);

  if (!message) {
    return (
      <div className="inspector-pane">
        <div className="empty-state">Select a message to inspect its payload</div>
      </div>
    );
  }

  const isTruncated =
    !showFull && message.payload.length > PREVIEW_LIMIT_BYTES;

  const handleCopy = () => {
    navigator.clipboard.writeText(rendered);
  };

  const handleSave = () => {
    const blob = new Blob([new Uint8Array(message.payload)], {
      type: "application/octet-stream",
    });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `message-${message.id ?? "payload"}.bin`;
    a.click();
    URL.revokeObjectURL(url);
  };

  return (
    <div className="inspector-pane">
      <div className="toolbar" style={{ justifyContent: "space-between" }}>
        <div style={{ display: "flex", gap: 4 }}>
          {(["json", "text", "hex", "base64"] as ViewMode[]).map((m) => (
            <button
              key={m}
              className={`btn ${mode === m ? "btn-primary" : ""}`}
              onClick={() => setMode(m)}
            >
              {m.toUpperCase()}
            </button>
          ))}
        </div>
        <div style={{ display: "flex", gap: 4 }}>
          <button className="btn" onClick={handleCopy} title="Copy">
            <Copy size={13} />
          </button>
          <button className="btn" onClick={handleSave} title="Save raw bytes">
            <Download size={13} />
          </button>
          {onClose && (
            <button className="btn" onClick={onClose}>
              ×
            </button>
          )}
        </div>
      </div>

      <div
        style={{
          padding: "8px 12px",
          borderBottom: "1px solid var(--border)",
          fontSize: 12,
          display: "grid",
          gridTemplateColumns: "80px 1fr",
          gap: "4px 8px",
        }}
      >
        <span style={{ color: "var(--text-muted)" }}>ID / Pos</span>
        <span className="mono truncate">
          {message.id ?? "—"} ({formatPosition(message.position)})
        </span>
        <span style={{ color: "var(--text-muted)" }}>Time</span>
        <span className="mono">{formatTimestamp(message.timestamp)}</span>
        <span style={{ color: "var(--text-muted)" }}>Size</span>
        <span className="mono">{formatBytes(message.payload.length)}</span>
        {message.key && (
          <>
            <span style={{ color: "var(--text-muted)" }}>Key</span>
            <span className="mono truncate">{bytesToUtf8(message.key)}</span>
          </>
        )}
      </div>

      {message.headers.length > 0 && (
        <div
          style={{
            padding: "6px 12px",
            borderBottom: "1px solid var(--border)",
            maxHeight: 110,
            overflowY: "auto",
            fontSize: 11,
          }}
        >
          <div style={{ color: "var(--text-muted)", marginBottom: 4 }}>
            Headers ({message.headers.length})
          </div>
          {message.headers.map((h, idx) => (
            <div key={idx} className="mono" style={{ display: "flex", gap: 8 }}>
              <span style={{ color: "var(--accent)" }}>{h.key}:</span>
              <span className="truncate">{bytesToUtf8(h.value)}</span>
            </div>
          ))}
        </div>
      )}

      {isTruncated && (
        <div className="banner banner-warn">
          <span>
            Showing first 64 KiB of {formatBytes(message.payload.length)}.
          </span>
          <button className="btn" onClick={() => setShowFull(true)}>
            Load Full
          </button>
        </div>
      )}

      <pre
        className="mono"
        style={{
          flex: 1,
          margin: 0,
          padding: 12,
          overflow: "auto",
          fontSize: 12,
          whiteSpace: "pre-wrap",
          wordBreak: "break-word",
        }}
      >
        {rendered}
      </pre>
    </div>
  );
}
