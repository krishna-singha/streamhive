import { useEffect, useState } from "react";
import { CheckCircle2, Download, RefreshCw, Save } from "lucide-react";
import { api } from "../../api/client";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo, FixtureSummary } from "../../types/streamhive";
import { formatBytes } from "../../utils/payload";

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
  const effectiveResourceId =
    (selectedResourceId && resources.some((r) => r.id === selectedResourceId)
      ? selectedResourceId
      : resources[0]?.id) ?? null;

  const [fixtures, setFixtures] = useState<FixtureSummary[]>([]);
  const [captureName, setCaptureName] = useState("capture-sample");
  const [maxMsgs, setMaxMsgs] = useState(200);

  const refresh = async () => {
    try {
      const list = await api.listFixtures();
      setFixtures(list);
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  useEffect(() => {
    refresh();
  }, []);

  const handleCapture = async () => {
    if (!effectiveResourceId || !captureName.trim()) return;
    try {
      const m = await api.captureFixture(
        session.connection_id,
        effectiveResourceId,
        captureName.trim(),
        maxMsgs
      );
      if (m.message_count === 0) {
        setStatus(
          `Captured 0 messages from '${effectiveResourceId}' (resource is empty)`
        );
      } else {
        setStatus(
          `Captured ${m.message_count} messages from '${effectiveResourceId}' (${formatBytes(
            m.byte_size
          )})`
        );
      }
      await refresh();
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  const handleVerify = async (name: string) => {
    try {
      const m = await api.verifyFixture(name);
      setStatus(`Verified '${name}' (${m.message_count} records, SHA-256 ok)`);
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  const handleDownload = async (name: string) => {
    try {
      const content = await api.readFixtureNdjson(name);
      const blob = new Blob([content], { type: "application/x-ndjson" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `${name}.ndjson`;
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
      setStatus(`Downloaded '${name}.ndjson'`);
    } catch (e) {
      setError(extractErrorMessage(e));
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
          style={{ width: 160 }}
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

      <div className="tab-scroll">
        {fixtures.length === 0 ? (
          <div className="empty-state">
            No NDJSON fixtures captured yet. Select a resource and click Capture.
          </div>
        ) : (
          fixtures.map((f) => (
            <div
              key={f.name}
              className="card"
              style={{ display: "flex", alignItems: "center", justifyContent: "space-between" }}
            >
              <div>
                <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                  <span className="mono" style={{ fontWeight: 600 }}>{f.name}.ndjson</span>
                  <span className={`badge ${f.status === "valid" ? "badge-green" : "badge-red"}`}>
                    {f.status}
                  </span>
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
              </div>
            </div>
          ))
        )}
      </div>
    </div>
  );
}
