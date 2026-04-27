import { useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertTriangle,
  ArrowDown,
  ArrowUp,
  CheckCircle2,
  Clock,
  RefreshCw,
  ShieldAlert,
} from "lucide-react";
import { api } from "../../api/client";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { extractErrorMessage, type MainTabId, useAppStore } from "../../stores/useAppStore";
import type {
  AttentionItem,
  BrokerDetails,
  ConnectedSessionInfo,
  ConnectionInfo,
  OverviewData,
  ResourceDetails,
} from "../../types/streamhive";
import { formatTimestamp } from "../../utils/payload";

export function OverviewTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, selectResource, setActiveTab, setError, setStatus } = useAppStore();
  const [overview, setOverview] = useState<OverviewData | null>(null);
  const [loadingOverview, setLoadingOverview] = useState(false);
  const [testResult, setTestResult] = useState<ConnectionInfo | null>(null);
  const [testing, setTesting] = useState(false);
  const [sortBy, setSortBy] = useState<Record<number, { col: number; asc: boolean }>>({});
  const [drilldown, setDrilldown] = useState<ResourceDetails | null>(null);
  const [brokerDetails, setBrokerDetails] = useState<BrokerDetails | null>(null);
  const [configFilter, setConfigFilter] = useState("");
  const [editedConfigs, setEditedConfigs] = useState<Record<string, string>>({});
  const [confirmSaveConfig, setConfirmSaveConfig] = useState(false);
  const [savingConfig, setSavingConfig] = useState(false);
  const [loadingDrill, setLoadingDrill] = useState(false);

  const resources = resourcesByConn[session.connection_id] ?? [];
  const caps = session.capabilities;

  const resourceCountsByKind = useMemo(() => {
    const counts: Record<string, number> = {};
    for (const r of resources) {
      counts[r.kind] = (counts[r.kind] ?? 0) + 1;
    }
    return Object.entries(counts)
      .map(([k, v]) => `${v} ${k}(s)`)
      .join(", ");
  }, [resources]);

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
    setDrilldown(null);
    setBrokerDetails(null);
    setEditedConfigs({});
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

  const handleAttentionClick = (item: AttentionItem) => {
    if (item.resource_id) {
      selectResource(item.resource_id);
    }
    if (item.target_tab === "messages" || item.target_tab === "failures") {
      setActiveTab(item.target_tab as MainTabId);
    }
  };

  const handleRowClick = async (resourceId?: string | null) => {
    if (!resourceId) return;
    setLoadingDrill(true);
    try {
      if (resourceId.startsWith("broker:")) {
        setDrilldown(null);
        const bd = await api.describeBroker(session.connection_id, resourceId);
        setBrokerDetails(bd);
        setEditedConfigs({});
      } else {
        setBrokerDetails(null);
        const details = await api.describeResource(session.connection_id, resourceId);
        setDrilldown(details);
      }
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoadingDrill(false);
    }
  };

  const handleSaveBrokerConfigs = async () => {
    if (!brokerDetails || Object.keys(editedConfigs).length === 0) return;
    setConfirmSaveConfig(false);
    setSavingConfig(true);
    try {
      await api.updateBrokerConfig(
        session.connection_id,
        brokerDetails.id,
        editedConfigs
      );
      setStatus(`Updated ${Object.keys(editedConfigs).length} config(s) on Broker ${brokerDetails.id}`);
      const refreshed = await api.describeBroker(session.connection_id, brokerDetails.id);
      setBrokerDetails(refreshed);
      setEditedConfigs({});
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setSavingConfig(false);
    }
  };

  const toggleSort = (tableIdx: number, colIdx: number) => {
    setSortBy((prev) => {
      const cur = prev[tableIdx];
      if (cur && cur.col === colIdx) {
        return { ...prev, [tableIdx]: { col: colIdx, asc: !cur.asc } };
      }
      return { ...prev, [tableIdx]: { col: colIdx, asc: true } };
    });
  };

  return (
    <div className="tab-scroll">
      {/* Header + Freshness */}
      <div className="card" style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 12, flexWrap: "wrap" }}>
        <div>
          <div style={{ fontSize: 16, fontWeight: 600 }}>{session.metadata.display_name}</div>
          <div style={{ color: "var(--text-muted)", fontSize: 12, display: "flex", alignItems: "center", gap: 10, flexWrap: "wrap", marginTop: 2 }}>
            <span>
              Kind: <span className="mono">{session.metadata.kind}</span>
              {session.metadata.version ? ` • v${session.metadata.version}` : ""}
            </span>
            <span>• Discovered: {resourceCountsByKind || `${resources.length} resource(s)`}</span>
            {overview && overview.refreshed_at_ms > 0 && (
              <span style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                <Clock size={11} /> Last Refreshed: {formatTimestamp(overview.refreshed_at_ms)} ({overview.latency_ms} ms)
              </span>
            )}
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

      {/* Needs Attention */}
      {overview && overview.attention.length > 0 && (
        <div className="card" style={{ borderColor: "rgba(245, 158, 11, 0.4)" }}>
          <div style={{ display: "flex", alignItems: "center", gap: 6, fontWeight: 600, color: "#fcd34d", marginBottom: 8 }}>
            <AlertTriangle size={14} /> Needs Attention ({overview.attention.length})
          </div>
          <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
            {overview.attention.map((item, idx) => (
              <div
                key={idx}
                onClick={() => handleAttentionClick(item)}
                style={{
                  display: "flex",
                  justifyContent: "space-between",
                  alignItems: "center",
                  padding: "7px 10px",
                  borderRadius: 5,
                  cursor: "pointer",
                  background:
                    item.severity === "error"
                      ? "rgba(239, 68, 68, 0.1)"
                      : "rgba(245, 158, 11, 0.08)",
                  border: "1px solid var(--border)",
                }}
              >
                <div>
                  <span style={{ fontWeight: 600 }}>{item.title}</span>
                  <span style={{ color: "var(--text-muted)", marginLeft: 8 }}>{item.detail}</span>
                </div>
                <span className={`badge ${item.severity === "error" ? "badge-red" : "badge-amber"}`}>
                  {item.target_tab ? `Open ${item.target_tab} →` : item.severity}
                </span>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Metric Cards */}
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

      {/* Sortable Resource / Broker Tables */}
      {overview?.tables.map((tbl, tIdx) => {
        const sort = sortBy[tIdx];
        const indexedRows = tbl.rows.map((row, origIdx) => ({
          row,
          resId: tbl.row_resource_ids?.[origIdx] ?? null,
          hl: tbl.row_highlights?.[origIdx] ?? null,
        }));
        if (sort) {
          indexedRows.sort((a, b) => {
            const av = a.row[sort.col] ?? "";
            const bv = b.row[sort.col] ?? "";
            const an = Number(av.replace(/[%+,]/g, ""));
            const bn = Number(bv.replace(/[%+,]/g, ""));
            const cmp =
              !Number.isNaN(an) && !Number.isNaN(bn) && av !== "" && bv !== ""
                ? an - bn
                : av.localeCompare(bv);
            return sort.asc ? cmp : -cmp;
          });
        }
        const clickable = indexedRows.some((r) => !!r.resId);

        return (
          <div key={tIdx} className="card" style={{ padding: 0, overflow: "hidden" }}>
            <div
              style={{
                padding: "9px 12px",
                fontWeight: 600,
                borderBottom: "1px solid var(--border)",
                background: "var(--bg-elevated)",
                display: "flex",
                justifyContent: "space-between",
              }}
            >
              <span>{tbl.title}</span>
              {clickable && (
                <span style={{ fontSize: 11, color: "var(--text-muted)", fontWeight: 400 }}>
                  Click a row to inspect details
                </span>
              )}
            </div>
            <div style={{ overflowX: "auto" }}>
              <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
                <thead>
                  <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)" }}>
                    {tbl.columns.map((col, cIdx) => (
                      <th
                        key={cIdx}
                        onClick={() => toggleSort(tIdx, cIdx)}
                        style={{
                          textAlign: "left",
                          padding: "7px 12px",
                          fontWeight: 600,
                          cursor: "pointer",
                          userSelect: "none",
                        }}
                      >
                        <span style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                          {col}
                          {sort?.col === cIdx &&
                            (sort.asc ? <ArrowUp size={11} /> : <ArrowDown size={11} />)}
                        </span>
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {indexedRows.map(({ row, resId, hl }, rIdx) => (
                    <tr
                      key={rIdx}
                      onClick={() => handleRowClick(resId)}
                      style={{
                        borderBottom: "1px solid var(--border)",
                        cursor: resId ? "pointer" : "default",
                        background:
                          hl === "error"
                            ? "rgba(239, 68, 68, 0.08)"
                            : hl === "warn"
                            ? "rgba(245, 158, 11, 0.08)"
                            : undefined,
                      }}
                    >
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
        );
      })}

      {/* Broker Details & Config Editor */}
      {brokerDetails && (
        <div className="card" style={{ borderColor: "var(--accent)" }}>
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 10 }}>
            <div>
              <span style={{ fontWeight: 600, fontSize: 14 }}>
                Broker {brokerDetails.id}
              </span>
              {brokerDetails.host && (
                <span className="mono" style={{ color: "var(--text-muted)", marginLeft: 8, fontSize: 12 }}>
                  {brokerDetails.host}:{brokerDetails.port ?? ""}
                </span>
              )}
            </div>
            <div style={{ display: "flex", gap: 6 }}>
              {Object.keys(editedConfigs).length > 0 && (
                <button
                  className="btn btn-primary"
                  disabled={session.read_only || savingConfig}
                  onClick={() => setConfirmSaveConfig(true)}
                >
                  {savingConfig ? "Saving..." : `Save ${Object.keys(editedConfigs).length} Change(s)`}
                </button>
              )}
              <button className="btn" onClick={() => setBrokerDetails(null)}>
                Close
              </button>
            </div>
          </div>

          {Object.keys(brokerDetails.metrics).length > 0 && (
            <div style={{ display: "flex", flexWrap: "wrap", gap: 8, marginBottom: 12 }}>
              {Object.entries(brokerDetails.metrics).map(([k, v]) => (
                <div key={k} className="badge badge-blue mono">
                  {k}: {String(v)}
                </div>
              ))}
            </div>
          )}

          <div style={{ marginBottom: 8, display: "flex", alignItems: "center", gap: 8 }}>
            <input
              className="input"
              style={{ width: 260 }}
              placeholder="Filter broker configs..."
              value={configFilter}
              onChange={(e) => setConfigFilter(e.target.value)}
            />
            <span style={{ fontSize: 11, color: "var(--text-muted)" }}>
              {brokerDetails.configs.length} config entries
            </span>
          </div>

          <div style={{ maxHeight: 320, overflow: "auto", border: "1px solid var(--border)", borderRadius: 5 }}>
            <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
              <thead>
                <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)", background: "var(--bg-elevated)" }}>
                  <th style={{ textAlign: "left", padding: "6px 10px" }}>Config Name</th>
                  <th style={{ textAlign: "left", padding: "6px 10px" }}>Value</th>
                  <th style={{ textAlign: "left", padding: "6px 10px" }}>Source</th>
                </tr>
              </thead>
              <tbody>
                {brokerDetails.configs
                  .filter((c) => !configFilter.trim() || c.name.toLowerCase().includes(configFilter.trim().toLowerCase()))
                  .map((c) => {
                    const isDirty = c.name in editedConfigs;
                    const displayVal = isDirty ? editedConfigs[c.name] : (c.value ?? "");
                    const editable = !c.is_read_only && !c.is_sensitive && !session.read_only;
                    return (
                      <tr key={c.name} style={{ borderBottom: "1px solid var(--border)" }}>
                        <td className="mono" style={{ padding: "5px 10px" }}>{c.name}</td>
                        <td style={{ padding: "4px 10px" }}>
                          {editable ? (
                            <input
                              className="input mono"
                              style={{
                                width: "100%",
                                padding: "3px 6px",
                                borderColor: isDirty ? "var(--accent)" : undefined,
                              }}
                              value={displayVal}
                              onChange={(e) => {
                                const next = e.target.value;
                                setEditedConfigs((prev) => {
                                  const copy = { ...prev };
                                  if (next === (c.value ?? "")) {
                                    delete copy[c.name];
                                  } else {
                                    copy[c.name] = next;
                                  }
                                  return copy;
                                });
                              }}
                            />
                          ) : (
                            <span className="mono" style={{ color: "var(--text-muted)" }}>
                              {c.value ?? "—"}
                            </span>
                          )}
                        </td>
                        <td className="mono" style={{ padding: "5px 10px", color: "var(--text-muted)", fontSize: 11 }}>
                          {c.source} {c.is_read_only ? "(read-only)" : ""}
                        </td>
                      </tr>
                    );
                  })}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* Row Drill-Down Panel */}
      {(loadingDrill || drilldown) && (
        <div className="card" style={{ borderColor: "var(--accent)" }}>
          <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
            <span style={{ fontWeight: 600 }}>
              {loadingDrill
                ? "Loading resource details..."
                : `Resource Details: ${drilldown?.resource.name} (${drilldown?.resource.kind})`}
            </span>
            <div style={{ display: "flex", gap: 6 }}>
              {drilldown && (
                <button
                  className="btn btn-primary"
                  onClick={() => {
                    selectResource(drilldown.resource.id);
                    setActiveTab("messages");
                  }}
                >
                  Browse Messages →
                </button>
              )}
              <button className="btn" onClick={() => setDrilldown(null)}>
                Close
              </button>
            </div>
          </div>
          {drilldown && (
            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              {Object.keys(drilldown.attributes).length > 0 && (
                <pre className="mono" style={{ margin: 0, fontSize: 12, color: "var(--text-muted)", maxHeight: 180, overflow: "auto" }}>
                  {JSON.stringify(drilldown.attributes, null, 2)}
                </pre>
              )}
              {drilldown.children.length > 0 && (
                <div style={{ overflowX: "auto" }}>
                  <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
                    <thead>
                      <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)" }}>
                        <th style={{ textAlign: "left", padding: "5px 8px" }}>Child</th>
                        <th style={{ textAlign: "left", padding: "5px 8px" }}>Kind</th>
                        <th style={{ textAlign: "left", padding: "5px 8px" }}>Metadata</th>
                      </tr>
                    </thead>
                    <tbody>
                      {drilldown.children.map((ch) => (
                        <tr key={ch.id} style={{ borderBottom: "1px solid var(--border)" }}>
                          <td className="mono" style={{ padding: "5px 8px" }}>{ch.name}</td>
                          <td className="mono" style={{ padding: "5px 8px" }}>{ch.kind}</td>
                          <td className="mono" style={{ padding: "5px 8px", color: "var(--text-muted)" }}>
                            {JSON.stringify(ch.metadata)}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </div>
          )}
        </div>
      )}

      {/* Advertised Capabilities */}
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

      {confirmSaveConfig && brokerDetails && (
        <ConfirmDialog
          title={`Update Broker ${brokerDetails.id} Configs`}
          description={`Apply ${Object.keys(editedConfigs).length} dynamic config change(s) to Broker ${brokerDetails.id}: ${Object.keys(editedConfigs).join(", ")}`}
          confirmLabel="Apply Changes"
          danger={false}
          onConfirm={handleSaveBrokerConfigs}
          onCancel={() => setConfirmSaveConfig(false)}
        />
      )}
    </div>
  );
}
