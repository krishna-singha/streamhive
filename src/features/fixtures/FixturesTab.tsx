import { useEffect, useState } from "react";
import { CheckCircle2, Download, RefreshCw, Save, Trash2 } from "lucide-react";
import { api } from "../../api/client";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo, FixtureSummary } from "../../types/streamhive";
import { formatBytes } from "../../utils/payload";

function makeFixtureName(resourceName?: string): string {
  const base =
    (resourceName || "capture")
      .replace(/[^a-zA-Z0-9_-]+/g, "-")
      .replace(/^-+|-+$/g, "")
      .slice(0, 32) || "capture";
  const now = new Date();
  const pad = (n: number) => String(n).padStart(2, "0");
  const stamp = `${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}-${pad(
    now.getHours()
  )}${pad(now.getMinutes())}${pad(now.getSeconds())}`;
  return `${base}-${stamp}`;
}

export function FixturesTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, selectedResourceId, selectResource, setError, setStatus } =
    useAppStore();
  const resources = (resourcesByConn[session.connection_id] ?? []).filter(
    (r) =>
      !r.metadata?.internal &&
      !r.name.startsWith("__") &&
      r.name !== "_schemas" &&
      !r.name.startsWith("_confluent")
  );
  const selectedRes =
    (selectedResourceId && resources.find((r) => r.id === selectedResourceId)) ||
    resources[0] ||
    null;
  const effectiveResourceId = selectedRes?.id ?? null;

  const [fixtures, setFixtures] = useState<FixtureSummary[]>([]);
  const [captureName, setCaptureName] = useState(() => makeFixtureName(selectedRes?.name));
  const [maxMsgs, setMaxMsgs] = useState(200);
  const [notice, setNotice] = useState<{ kind: "ok" | "error"; text: string } | null>(null);

  const refresh = async () => {
    try {
      const list = await api.listFixtures();
      setFixtures(list);
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  useEffect(() => {
    setNotice(null);
    refresh();
  }, [session.connection_id]);

  useEffect(() => {
    setCaptureName(makeFixtureName(selectedRes?.name));
  }, [effectiveResourceId]);

  const brokerFixtures = fixtures.filter(
    (f) => f.connector === session.metadata.kind
  );

  const handleCapture = async () => {
    if (!effectiveResourceId || !captureName.trim()) return;
    const name = captureName.trim();
    if (fixtures.some((f) => f.name === name)) {
      setNotice({
        kind: "error",
        text: `Fixture '${name}.ndjson' already exists. Choose a different name.`,
      });
      return;
    }
    try {
      const m = await api.captureFixture(
        session.connection_id,
        effectiveResourceId,
        name,
        maxMsgs
      );
      const msg =
        m.message_count === 0
          ? `Captured 0 messages from '${selectedRes?.name ?? effectiveResourceId}' (resource is empty)`
          : `Captured ${m.message_count} messages into '${name}/' (${formatBytes(m.byte_size)})`;
      setStatus(msg);
      setNotice({ kind: "ok", text: msg });
      setCaptureName(makeFixtureName(selectedRes?.name));
      await refresh();
    } catch (e) {
      const err = extractErrorMessage(e);
      setError(err);
      setNotice({ kind: "error", text: `Capture failed: ${err}` });
    }
  };

  const handleVerify = async (name: string) => {
    try {
      const m = await api.verifyFixture(name);
      const msg = `Verified '${name}.ndjson' (${m.message_count} records, SHA-256 ok)`;
      setStatus(msg);
      setNotice({ kind: "ok", text: msg });
    } catch (e) {
      const err = extractErrorMessage(e);
      setError(err);
      setNotice({ kind: "error", text: `Verification failed: ${err}` });
    }
  };

  const handleDownload = async (name: string) => {
    try {
      const savedPath = await api.exportFixtureNdjson(name);
      const msg = `Downloaded '${name}.ndjson' to ${savedPath}`;
      setStatus(msg);
      setNotice({ kind: "ok", text: msg });
    } catch (e) {
      const err = extractErrorMessage(e);
      setError(err);
      setNotice({ kind: "error", text: `Download failed: ${err}` });
    }
  };

  const handleDelete = async (name: string) => {
    try {
      await api.deleteFixture(name);
      const msg = `Deleted fixture '${name}'`;
      setStatus(msg);
      setNotice({ kind: "ok", text: msg });
      await refresh();
    } catch (e) {
      const err = extractErrorMessage(e);
      setError(err);
      setNotice({ kind: "error", text: `Delete failed: ${err}` });
    }
  };

  return (
    <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
      <div className="toolbar">
        <select
          className="select mono"
          style={{ maxWidth: 220 }}
          value={effectiveResourceId ?? ""}
          onChange={(e) => selectResource(e.target.value)}
        >
          {resources.length === 0 ? (
            <option value="">No resources</option>
          ) : (
            resources.map((r) => (
              <option key={r.id} value={r.id}>
                {r.name}
              </option>
            ))
          )}
        </select>
        <input
          className="input mono"
          style={{ width: 230 }}
          value={captureName}
          onChange={(e) => setCaptureName(e.target.value)}
          placeholder="fixture-name"
        />
        <input
          type="number"
          className="input mono"
          style={{ width: 75 }}
          value={maxMsgs}
          min={1}
          max={10000}
          onChange={(e) => setMaxMsgs(Number(e.target.value) || 100)}
        />
        <button
          className="btn btn-primary"
          disabled={!effectiveResourceId || !session.capabilities.browse}
          onClick={handleCapture}
        >
          <Save size={13} /> Capture
        </button>

        <button className="btn" onClick={refresh} style={{ marginLeft: "auto" }}>
          <RefreshCw size={13} /> Refresh
        </button>
      </div>

      {notice && (
        <div
          className={`banner ${notice.kind === "error" ? "banner-error" : ""}`}
          style={
            notice.kind === "ok"
              ? { background: "rgba(16, 185, 129, 0.12)", color: "#6ee7b7" }
              : undefined
          }
        >
          <span className="truncate" title={notice.text}>
            {notice.text}
          </span>
          <button className="btn-icon" onClick={() => setNotice(null)}>
            ×
          </button>
        </div>
      )}

      <div className="tab-scroll">
        {brokerFixtures.length === 0 ? (
          <div className="empty-state">
            No {session.metadata.display_name} fixtures captured yet. Select a resource and click Capture.
          </div>
        ) : (
          brokerFixtures.map((f) => (
            <div
              key={f.name}
              className="card"
              style={{ display: "flex", alignItems: "center", justifyContent: "space-between" }}
            >
              <div>
                <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                  <span className="mono" style={{ fontWeight: 600 }}>
                    {f.name}.ndjson
                  </span>
                  <span className={`badge ${f.status === "valid" ? "badge-green" : "badge-red"}`}>
                    {f.status}
                  </span>
                  {f.resource && (
                    <span className="badge mono" style={{ fontSize: 10 }}>
                      {f.resource}
                    </span>
                  )}
                </div>
                <div style={{ fontSize: 12, color: "var(--text-muted)", marginTop: 2 }}>
                  {f.message_count ?? "?"} messages •{" "}
                  {f.byte_size != null ? formatBytes(f.byte_size) : "—"}
                </div>
              </div>
              <div style={{ display: "flex", gap: 6 }}>
                <button className="btn" onClick={() => handleVerify(f.name)}>
                  <CheckCircle2 size={13} /> Verify SHA-256
                </button>
                <button className="btn btn-primary" onClick={() => handleDownload(f.name)}>
                  <Download size={13} /> Download
                </button>
                <button className="btn btn-danger" onClick={() => handleDelete(f.name)}>
                  <Trash2 size={13} /> Delete
                </button>
              </div>
            </div>
          ))
        )}
      </div>
    </div>
  );
}
