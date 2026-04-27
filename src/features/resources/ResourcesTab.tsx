import { useMemo, useState } from "react";
import { Database, Info, Radio, RefreshCw, Send } from "lucide-react";
import { api } from "../../api/client";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo, ResourceDetails } from "../../types/streamhive";

export function ResourcesTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, loadResources, selectResource, setActiveTab, setError, setStatus } =
    useAppStore();
  const [filter, setFilter] = useState("");
  const [details, setDetails] = useState<ResourceDetails | null>(null);
  const [loadingDetails, setLoadingDetails] = useState(false);
  const [configFilter, setConfigFilter] = useState("");
  const [editedConfigs, setEditedConfigs] = useState<Record<string, string>>({});
  const [confirmSave, setConfirmSave] = useState(false);
  const [saving, setSaving] = useState(false);

  const resources = resourcesByConn[session.connection_id] ?? [];
  const filtered = useMemo(() => {
    const q = filter.trim().toLowerCase();
    if (!q) return resources;
    return resources.filter((r) => r.name.toLowerCase().includes(q));
  }, [resources, filter]);

  const handleDescribe = async (id: string) => {
    setLoadingDetails(true);
    try {
      const d = await api.describeResource(session.connection_id, id);
      setDetails(d);
      setEditedConfigs({});
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoadingDetails(false);
    }
  };

  const handleSaveConfigs = async () => {
    if (!details || Object.keys(editedConfigs).length === 0) return;
    setConfirmSave(false);
    setSaving(true);
    try {
      const updated = await api.updateResource(
        session.connection_id,
        details.resource.id,
        { configs: editedConfigs }
      );
      setDetails(updated);
      setEditedConfigs({});
      setStatus(`Updated ${Object.keys(editedConfigs).length} config(s) on ${details.resource.name}`);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setSaving(false);
    }
  };

  return (
    <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
      <div className="toolbar">
        <input
          className="input"
          style={{ width: 240 }}
          placeholder="Filter resources..."
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
        />
        <button className="btn" onClick={() => loadResources(session.connection_id)}>
          <RefreshCw size={13} /> Refresh
        </button>
        <span style={{ marginLeft: "auto", color: "var(--text-muted)", fontSize: 12 }}>
          {filtered.length} of {resources.length}
        </span>
      </div>

      <div className="tab-scroll">
        <div className="card" style={{ padding: 0, overflow: "hidden" }}>
          <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
            <thead>
              <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)", background: "var(--bg-elevated)" }}>
                <th style={{ textAlign: "left", padding: "8px 12px" }}>Name</th>
                <th style={{ textAlign: "left", padding: "8px 12px" }}>Kind</th>
                <th style={{ textAlign: "left", padding: "8px 12px" }}>Metadata</th>
                <th style={{ textAlign: "right", padding: "8px 12px" }}>Actions</th>
              </tr>
            </thead>
            <tbody>
              {filtered.map((r) => (
                <tr key={r.id} style={{ borderBottom: "1px solid var(--border)" }}>
                  <td className="mono" style={{ padding: "7px 12px", fontWeight: 500 }}>
                    {r.name}
                  </td>
                  <td style={{ padding: "7px 12px" }}>
                    <span className="badge">{r.kind}</span>
                  </td>
                  <td className="mono" style={{ padding: "7px 12px", color: "var(--text-muted)" }}>
                    {Object.keys(r.metadata).length > 0 ? JSON.stringify(r.metadata) : "—"}
                  </td>
                  <td style={{ padding: "7px 12px", textAlign: "right", whiteSpace: "nowrap" }}>
                    <div style={{ display: "inline-flex", gap: 4 }}>
                      <button className="btn" onClick={() => handleDescribe(r.id)}>
                        <Info size={12} /> Details
                      </button>
                      {session.capabilities.browse && (
                        <button
                          className="btn"
                          onClick={() => {
                            selectResource(r.id);
                            setActiveTab("messages");
                          }}
                        >
                          <Database size={12} /> Browse
                        </button>
                      )}
                      {session.capabilities.publish && (
                        <button
                          className="btn"
                          onClick={() => {
                            selectResource(r.id);
                            setActiveTab("publish");
                          }}
                        >
                          <Send size={12} /> Publish
                        </button>
                      )}
                      {session.capabilities.tail && (
                        <button
                          className="btn"
                          onClick={() => {
                            selectResource(r.id);
                            setActiveTab("tail");
                          }}
                        >
                          <Radio size={12} /> Tail
                        </button>
                      )}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        {(loadingDetails || details) && (
          <div className="card" style={{ borderColor: "var(--accent)" }}>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 8 }}>
              <span style={{ fontWeight: 600 }}>
                {loadingDetails ? "Loading details..." : `${details?.resource.name} (${details?.resource.kind})`}
              </span>
              <div style={{ display: "flex", gap: 6 }}>
                {Object.keys(editedConfigs).length > 0 && (
                  <button
                    className="btn btn-primary"
                    disabled={session.read_only || saving}
                    onClick={() => setConfirmSave(true)}
                  >
                    {saving ? "Saving..." : `Save ${Object.keys(editedConfigs).length} Change(s)`}
                  </button>
                )}
                <button className="btn" onClick={() => setDetails(null)}>
                  Close
                </button>
              </div>
            </div>

            {details && (
              <>
                {Object.keys(details.attributes).length > 0 && (
                  <pre className="mono" style={{ margin: "0 0 10px", fontSize: 12, color: "var(--text-muted)" }}>
                    {JSON.stringify(details.attributes, null, 2)}
                  </pre>
                )}

                {details.children.length > 0 && (
                  <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12, marginBottom: 12 }}>
                    <thead>
                      <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)" }}>
                        <th style={{ textAlign: "left", padding: "5px 8px" }}>Child</th>
                        <th style={{ textAlign: "left", padding: "5px 8px" }}>Kind</th>
                        <th style={{ textAlign: "left", padding: "5px 8px" }}>Metadata</th>
                      </tr>
                    </thead>
                    <tbody>
                      {details.children.map((ch) => (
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
                )}

                {details.configs && details.configs.length > 0 && (
                  <div>
                    <div style={{ marginBottom: 6, display: "flex", alignItems: "center", gap: 8 }}>
                      <input
                        className="input"
                        style={{ width: 240 }}
                        placeholder="Filter topic configs..."
                        value={configFilter}
                        onChange={(e) => setConfigFilter(e.target.value)}
                      />
                      <span style={{ fontSize: 11, color: "var(--text-muted)" }}>
                        {details.configs.length} config entries
                      </span>
                    </div>
                    <div style={{ maxHeight: 300, overflow: "auto", border: "1px solid var(--border)", borderRadius: 5 }}>
                      <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
                        <thead>
                          <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)", background: "var(--bg-elevated)" }}>
                            <th style={{ textAlign: "left", padding: "6px 10px" }}>Config Name</th>
                            <th style={{ textAlign: "left", padding: "6px 10px" }}>Value</th>
                            <th style={{ textAlign: "left", padding: "6px 10px" }}>Source</th>
                          </tr>
                        </thead>
                        <tbody>
                          {details.configs
                            .filter((c) => !configFilter.trim() || c.name.toLowerCase().includes(configFilter.trim().toLowerCase()))
                            .map((c) => {
                              const isDirty = c.name in editedConfigs;
                              const displayVal = isDirty ? editedConfigs[c.name] : (c.value ?? "");
                              const editable = !c.is_read_only && !c.is_sensitive && !session.read_only && session.capabilities.resource_update;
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
              </>
            )}
          </div>
        )}
      </div>

      {confirmSave && details && (
        <ConfirmDialog
          title={`Update ${details.resource.name} Configs`}
          description={`Apply ${Object.keys(editedConfigs).length} config change(s): ${Object.keys(editedConfigs).join(", ")}`}
          confirmLabel="Apply Changes"
          danger={false}
          onConfirm={handleSaveConfigs}
          onCancel={() => setConfirmSave(false)}
        />
      )}
    </div>
  );
}
