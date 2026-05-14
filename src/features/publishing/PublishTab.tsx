import { useMemo, useState } from "react";
import { Send, Lock } from "lucide-react";
import { api } from "../../api/client";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo } from "../../types/streamhive";
import { utf8ToBytes } from "../../utils/payload";

export function PublishTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, selectedResourceId, selectResource, setError, setStatus } =
    useAppStore();
  const [keyText, setKeyText] = useState("");
  const [headersText, setHeadersText] = useState("");
  const [payloadText, setPayloadText] = useState('{\n  "event": "test",\n  "ok": true\n}');
  const [customNatsSubject, setCustomNatsSubject] = useState("demo.events");
  const [sending, setSending] = useState(false);
  const [lastResult, setLastResult] = useState<string | null>(null);

  const publishableResources = useMemo(() => {
    const all = resourcesByConn[session.connection_id] ?? [];
    return all.filter(
      (r) =>
        !r.metadata?.internal &&
        !r.name.startsWith("__") &&
        r.name !== "_schemas" &&
        !r.name.startsWith("_confluent")
    );
  }, [resourcesByConn, session.connection_id]);

  const effectiveTarget = useMemo(() => {
    if (
      selectedResourceId &&
      publishableResources.some((r) => r.id === selectedResourceId)
    ) {
      return selectedResourceId;
    }
    return publishableResources[0]?.id ?? null;
  }, [selectedResourceId, publishableResources]);

  const isNats = session.metadata.kind === "nats";
  const resolvedTarget =
    effectiveTarget ?? (isNats && customNatsSubject.trim() ? `subject:${customNatsSubject.trim()}` : null);

  if (!resolvedTarget && !isNats) {
    return (
      <div className="empty-state">
        No publishable resources found. Create a topic/queue first.
      </div>
    );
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

      if (!resolvedTarget) return;
      const res = await api.publishMessage(session.connection_id, resolvedTarget, {
        key: keyText ? utf8ToBytes(keyText) : null,
        headers,
        payload: utf8ToBytes(payloadText),
        attributes: {},
      });
      setLastResult(`Published (${res.id ?? "ok"})`);
      setStatus(`Published to ${resolvedTarget}`);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setSending(false);
    }
  };

  return (
    <div className="tab-scroll">
      {session.read_only && (
        <div className="banner banner-warn" style={{ borderRadius: 6 }}>
          <span style={{ display: "flex", alignItems: "center", gap: 6 }}>
            <Lock size={14} /> Connection is in Read-Only mode. Publishing is blocked in Rust.
          </span>
        </div>
      )}

      <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
        <span style={{ color: "var(--text-muted)" }}>
          {publishableResources.length > 0 ? "Target Resource:" : "Core NATS Subject:"}
        </span>
        {publishableResources.length > 0 ? (
          <select
            className="select mono"
            style={{ minWidth: 260 }}
            value={effectiveTarget ?? ""}
            onChange={(e) => selectResource(e.target.value)}
          >
            {publishableResources.map((r) => (
              <option key={r.id} value={r.id}>
                {r.name} ({r.kind})
              </option>
            ))}
          </select>
        ) : (
          <input
            className="input mono"
            style={{ minWidth: 260 }}
            value={customNatsSubject}
            onChange={(e) => setCustomNatsSubject(e.target.value)}
            placeholder="e.g. orders.created"
          />
        )}
      </div>

      <label style={{ display: "block" }}>
        <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 4 }}>Key (optional)</div>
        <input
          className="input mono"
          style={{ width: "100%" }}
          value={keyText}
          onChange={(e) => setKeyText(e.target.value)}
          placeholder="e.g. customer-123"
        />
      </label>

      <label style={{ display: "block" }}>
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

      <label style={{ display: "block" }}>
        <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 4 }}>Payload (UTF-8 / JSON)</div>
        <textarea
          className="textarea mono"
          rows={10}
          style={{ width: "100%" }}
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
