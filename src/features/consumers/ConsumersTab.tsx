import { useEffect, useState } from "react";
import { RefreshCw } from "lucide-react";
import { api } from "../../api/client";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo, ConsumerGroupSummary } from "../../types/streamhive";

export function ConsumersTab({ session }: { session: ConnectedSessionInfo }) {
  const { setError } = useAppStore();
  const [groups, setGroups] = useState<ConsumerGroupSummary[]>([]);
  const [loading, setLoading] = useState(false);

  const load = async () => {
    setLoading(true);
    try {
      const list = await api.listConsumerGroups(session.connection_id);
      setGroups(list);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    load();
  }, [session.connection_id]);

  return (
    <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
      <div className="toolbar">
        <span style={{ fontWeight: 600 }}>Consumer Groups ({groups.length})</span>
        <button className="btn" onClick={load} disabled={loading} style={{ marginLeft: "auto" }}>
          <RefreshCw size={13} /> {loading ? "Loading..." : "Refresh"}
        </button>
      </div>

      <div className="tab-scroll">
        {groups.length === 0 ? (
          <div className="empty-state">
            {loading ? "Loading consumer groups..." : "No consumer groups found."}
          </div>
        ) : (
          <div className="card" style={{ padding: 0, overflow: "hidden" }}>
            <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
              <thead>
                <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)", background: "var(--bg-elevated)" }}>
                  <th style={{ textAlign: "left", padding: "8px 12px" }}>Group ID</th>
                  <th style={{ textAlign: "left", padding: "8px 12px" }}>State</th>
                  <th style={{ textAlign: "left", padding: "8px 12px" }}>Protocol</th>
                  <th style={{ textAlign: "left", padding: "8px 12px" }}>Members</th>
                </tr>
              </thead>
              <tbody>
                {groups.map((g) => (
                  <tr key={g.id} style={{ borderBottom: "1px solid var(--border)" }}>
                    <td className="mono" style={{ padding: "7px 12px", fontWeight: 500 }}>{g.id}</td>
                    <td style={{ padding: "7px 12px" }}>
                      <span className={`badge ${g.state.toLowerCase() === "stable" ? "badge-green" : ""}`}>
                        {g.state || "—"}
                      </span>
                    </td>
                    <td className="mono" style={{ padding: "7px 12px", color: "var(--text-muted)" }}>
                      {g.protocol_type || "—"}
                    </td>
                    <td className="mono" style={{ padding: "7px 12px" }}>{g.members}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}
