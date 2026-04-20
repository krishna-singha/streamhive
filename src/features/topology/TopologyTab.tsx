import { useEffect, useState } from "react";
import { RefreshCw, Server } from "lucide-react";
import { api } from "../../api/client";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo, Topology } from "../../types/streamhive";

export function TopologyTab({ session }: { session: ConnectedSessionInfo }) {
  const { setError } = useAppStore();
  const [topology, setTopology] = useState<Topology | null>(null);
  const [loading, setLoading] = useState(false);

  const load = async () => {
    setLoading(true);
    try {
      const data = await api.getTopology(session.connection_id);
      setTopology(data);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    load();
  }, [session.connection_id]);

  if (!topology) {
    return (
      <div className="empty-state">
        {loading ? "Loading deployment topology..." : "No topology data"}
      </div>
    );
  }

  return (
    <div style={{ padding: 16, overflowY: "auto", display: "flex", flexDirection: "column", gap: 14 }}>
      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
        <div>
          <span style={{ fontSize: 15, fontWeight: 600 }}>
            {topology.name ?? topology.id ?? "Deployment Topology"}
          </span>{" "}
          <span className="badge badge-blue">{topology.kind}</span>
        </div>
        <button className="btn" onClick={load} disabled={loading}>
          <RefreshCw size={13} /> Refresh
        </button>
      </div>

      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(260px, 1fr))", gap: 12 }}>
        {topology.nodes.map((node) => (
          <div key={node.id} className="card">
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 6 }}>
              <span style={{ display: "flex", alignItems: "center", gap: 6, fontWeight: 600 }}>
                <Server size={14} /> {node.name ?? node.id}
              </span>
              <span
                className={`badge ${
                  node.health === "healthy"
                    ? "badge-green"
                    : node.health === "degraded"
                    ? "badge-amber"
                    : "badge-red"
                }`}
              >
                {node.health}
              </span>
            </div>
            <div className="mono" style={{ fontSize: 12, color: "var(--text-muted)" }}>
              <div>Role: {node.role ?? "—"}</div>
              <div>Endpoint: {node.endpoint ?? "—"}</div>
              {node.version && <div>Version: {node.version}</div>}
            </div>
          </div>
        ))}
      </div>

      {topology.edges.length > 0 && (
        <div className="card">
          <div style={{ fontWeight: 600, marginBottom: 6 }}>Topology Links</div>
          {topology.edges.map((e, i) => (
            <div key={i} className="mono" style={{ fontSize: 12, color: "var(--text-muted)" }}>
              {e.from} → {e.to} {e.label ? `(${e.label})` : ""}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
