import { useState } from "react";
import { Send, Lock } from "lucide-react";
import { api } from "../../api/client";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo } from "../../types/streamhive";
import { utf8ToBytes } from "../../utils/payload";

export function PublishTab({ session }: { session: ConnectedSessionInfo }) {
  const { selectedResourceId, setError, setStatus } = useAppStore();
  const [keyText, setKeyText] = useState("");
  const [headersText, setHeadersText] = useState("");
  const [payloadText, setPayloadText] = useState('{\n  "event": "test",\n  "ok": true\n}');
  const [sending, setSending] = useState(false);
  const [lastResult, setLastResult] = useState<string | null>(null);

  if (!selectedResourceId) {
    return <div className="empty-state">Select a target resource in the left sidebar to publish.</div>;
  }

  const handlePublish = async () => {
    setSending(true);
    setLastResult(null);
    try {
      const headers = headersText
        .split("\n")
        .map((line) => line.trim())
        .filter(Boolean)
        .map((line) => {
          const idx = line.indexOf(":");
          if (idx === -1) return { key: line, value: [] };
          return {
            key: line.slice(0, idx).trim(),
            value: utf8ToBytes(line.slice(idx + 1).trim()),
          };
        });

      const res = await api.publishMessage(session.connection_id, selectedResourceId, {
        key: keyText ? utf8ToBytes(keyText) : null,
        headers,
        payload: utf8ToBytes(payloadText),
        attributes: {},
      });
      setLastResult(`Published (${res.id ?? "ok"})`);
      setStatus(`Published to ${selectedResourceId}`);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setSending(false);
    }
  };

  return (
    <div style={{ padding: 16, display: "flex", flexDirection: "column", gap: 12, overflowY: "auto" }}>
      {session.read_only && (
        <div className="banner banner-warn" style={{ borderRadius: 6 }}>
          <span style={{ display: "flex", alignItems: "center", gap: 6 }}>
            <Lock size={14} /> Connection is in Read-Only mode. Publishing is blocked in Rust.
          </span>
        </div>
      )}

      <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
        <span style={{ color: "var(--text-muted)" }}>Target Resource:</span>
        <span className="badge badge-blue mono">{selectedResourceId}</span>
      </div>

      <label>
        <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 4 }}>Key (optional)</div>
        <input
          className="input mono"
          style={{ width: "100%" }}
          value={keyText}
          onChange={(e) => setKeyText(e.target.value)}
          placeholder="e.g. customer-123"
        />
      </label>

      <label>
        <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 4 }}>
          Headers (optional, one per line: key: value)
        </div>
        <textarea
          className="textarea mono"
          rows={3}
          style={{ width: "100%" }}
          value={headersText}
          onChange={(e) => setHeadersText(e.target.value)}
          placeholder="trace-id: abc-123"
        />
      </label>

      <label style={{ flex: 1, display: "flex", flexDirection: "column" }}>
        <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 4 }}>Payload (UTF-8 / JSON)</div>
        <textarea
          className="textarea mono"
          rows={10}
          style={{ width: "100%", flex: 1 }}
          value={payloadText}
          onChange={(e) => setPayloadText(e.target.value)}
        />
      </label>

      <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
        <button
          className="btn btn-primary"
          disabled={session.read_only || sending}
          onClick={handlePublish}
        >
          <Send size={13} /> {sending ? "Publishing..." : "Publish Message"}
        </button>
        {lastResult && <span className="badge badge-green">{lastResult}</span>}
      </div>
    </div>
  );
}
