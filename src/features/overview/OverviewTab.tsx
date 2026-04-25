import { useEffect, useState } from "react";
import { Activity, ShieldAlert, CheckCircle2, RefreshCw } from "lucide-react";
import { api } from "../../api/client";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type {
  ConnectedSessionInfo,
  ConnectionInfo,
  OverviewData,
} from "../../types/streamhive";

export function OverviewTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, setError } = useAppStore();
  const [overview, setOverview] = useState<OverviewData | null>(null);
  const [loadingOverview, setLoadingOverview] = useState(false);
  const [testResult, setTestResult] = useState<ConnectionInfo | null>(null);
  const [testing, setTesting] = useState(false);

  const resources = resourcesByConn[session.connection_id] ?? [];
  const caps = session.capabilities;

  const loadOverview = async () => {
    setLoadingOverview(true);
    try {
      const data = await api.getOverview(session.connection_id);
      setOverview(data);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoadingOverview(false);
    }
  };

  useEffect(() => {
    loadOverview();
  }, [session.connection_id]);

  const handleTest = async () => {
    setTesting(true);
    try {
      const info = await api.testConnection(session.connection_id);
      setTestResult(info);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setTesting(false);
    }
  };

  return (
    <div style={{ padding: 16, overflowY: "auto", display: "flex", flexDirection: "column", gap: 14 }}>
      <div className="card" style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
        <div>
          <div style={{ fontSize: 16, fontWeight: 600 }}>{session.metadata.display_name}</div>
          <div style={{ color: "var(--text-muted)", fontSize: 12 }}>
            Kind: <span className="mono">{session.metadata.kind}</span>
            {session.metadata.version ? ` • v${session.metadata.version}` : ""}
            {` • ${resources.length} resource(s) discovered`}
          </div>
        </div>
        <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
          {session.read_only && (
            <span className="badge badge-amber">
              <ShieldAlert size={12} /> Read-Only Enforced
            </span>
          )}
          <button className="btn" onClick={loadOverview} disabled={loadingOverview}>
            <RefreshCw size={13} /> {loadingOverview ? "Refreshing..." : "Refresh"}
          </button>
          <button className="btn" onClick={handleTest} disabled={testing}>
            <Activity size={13} /> {testing ? "Testing..." : "Test Connection"}
          </button>
        </div>
      </div>

      {testResult && (
        <div className="card" style={{ borderColor: "rgba(34, 197, 94, 0.35)" }}>
          <div style={{ display: "flex", alignItems: "center", gap: 6, color: "#86efac", fontWeight: 600 }}>
            <CheckCircle2 size={14} /> {testResult.status}
          </div>
          <pre className="mono" style={{ margin: "6px 0 0", fontSize: 12, color: "var(--text-muted)" }}>
            {JSON.stringify(testResult.details, null, 2)}
          </pre>
        </div>
      )}

      {overview && overview.stats.length > 0 && (
        <div
          style={{
            display: "grid",
            gridTemplateColumns: "repeat(auto-fill, minmax(175px, 1fr))",
            gap: 10,
          }}
        >
          {overview.stats.map((st, idx) => {
            const color =
              st.tone === "ok"
                ? "#86efac"
                : st.tone === "warn"
                ? "#fcd34d"
                : st.tone === "error"
                ? "#fca5a5"
                : st.tone === "info"
                ? "#93c5fd"
                : "var(--text)";
            return (
              <div key={idx} className="card" style={{ padding: "10px 12px" }}>
                <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 4 }}>
                  {st.label}
                </div>
                <div className="mono" style={{ fontSize: 17, fontWeight: 600, color }}>
                  {st.value}
                </div>
              </div>
            );
          })}
        </div>
      )}

      {overview?.tables.map((tbl, tIdx) => (
        <div key={tIdx} className="card" style={{ padding: 0, overflow: "hidden" }}>
          <div
            style={{
              padding: "9px 12px",
              fontWeight: 600,
              borderBottom: "1px solid var(--border)",
              background: "var(--bg-elevated)",
            }}
          >
            {tbl.title}
          </div>
          <div style={{ overflowX: "auto" }}>
            <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
              <thead>
                <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)" }}>
                  {tbl.columns.map((col, cIdx) => (
                    <th key={cIdx} style={{ textAlign: "left", padding: "7px 12px", fontWeight: 600 }}>
                      {col}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {tbl.rows.map((row, rIdx) => (
                  <tr key={rIdx} style={{ borderBottom: "1px solid var(--border)" }}>
                    {row.map((cell, cIdx) => (
                      <td key={cIdx} className="mono" style={{ padding: "7px 12px" }}>
                        {cell}
                      </td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      ))}

      <div className="card">
        <div style={{ fontWeight: 600, marginBottom: 8 }}>Advertised Capabilities</div>
        <div style={{ display: "flex", flexWrap: "wrap", gap: 6 }}>
          <span className={`badge ${caps.resource_discovery ? "badge-green" : ""}`}>
            Discovery: {caps.resource_discovery ? "Yes" : "No"}
          </span>
          <span className={`badge ${caps.resource_create ? "badge-green" : ""}`}>
            Create: {caps.resource_create ? "Yes" : "No"}
          </span>
          <span className={`badge ${caps.resource_delete ? "badge-green" : ""}`}>
            Delete: {caps.resource_delete ? "Yes" : "No"}
          </span>
          <span className={`badge ${caps.resource_purge ? "badge-green" : ""}`}>
            Purge: {caps.resource_purge ? "Yes" : "No"}
          </span>
          <span className={`badge ${caps.publish ? "badge-green" : ""}`}>
            Publish: {caps.publish ? "Yes" : "No"}
          </span>
          <span className={`badge ${caps.browse ? "badge-blue" : ""}`}>
            Browse: {caps.browse ? caps.browse.mode : "No"}
          </span>
          <span className={`badge ${caps.tail ? "badge-blue" : ""}`}>
            Tail: {caps.tail ? caps.tail.mode : "No"}
          </span>
          <span className={`badge ${caps.failure_store ? "badge-green" : ""}`}>
            Failure Store: {caps.failure_store ? "Yes" : "No"}
          </span>
          <span className={`badge ${caps.topology ? "badge-green" : ""}`}>
            Topology: {caps.topology ? "Yes" : "No"}
          </span>
        </div>
      </div>
    </div>
  );
}
