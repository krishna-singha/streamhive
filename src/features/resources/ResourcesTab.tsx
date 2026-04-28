import { useMemo, useState } from "react";
import {
  Database,
  MoreVertical,
  Radio,
  RefreshCw,
  RotateCcw,
  Send,
  Trash2,
} from "lucide-react";
import { api } from "../../api/client";
import { ConfigTable } from "../../components/ConfigTable";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo, Resource, ResourceDetails } from "../../types/streamhive";

export function ResourcesTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, loadResources, selectResource, setActiveTab, setError, setStatus } =
    useAppStore();
  const [filter, setFilter] = useState("");
  const [showInternal, setShowInternal] = useState(true);
  const [details, setDetails] = useState<ResourceDetails | null>(null);
  const [loadingDetails, setLoadingDetails] = useState(false);
  const [openMenuId, setOpenMenuId] = useState<string | null>(null);
  const [confirmAction, setConfirmAction] = useState<{
    type: "delete" | "purge" | "recreate";
    resource: Resource;
  } | null>(null);

  const resources = resourcesByConn[session.connection_id] ?? [];
  const isInternal = (r: Resource) =>
    Boolean(r.metadata?.internal) ||
    r.name.startsWith("__") ||
    r.name === "_schemas" ||
    r.name.startsWith("_confluent");

  const filtered = useMemo(() => {
    const q = filter.trim().toLowerCase();
    return resources.filter((r) => {
      if (!showInternal && isInternal(r)) return false;
      if (q && !r.name.toLowerCase().includes(q)) return false;
      return true;
    });
  }, [resources, filter, showInternal]);

  const handleDescribe = async (id: string) => {
    setLoadingDetails(true);
    try {
      const d = await api.describeResource(session.connection_id, id);
      setDetails(d);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoadingDetails(false);
    }
  };

  const handleSaveTopicConfig = async (name: string, newValue: string) => {
    if (!details) return;
    try {
      const updated = await api.updateResource(
        session.connection_id,
        details.resource.id,
        { configs: { [name]: newValue } }
      );
      setDetails(updated);
      setStatus(`Updated '${name}' on ${details.resource.name}`);
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  const handleConfirm = async () => {
    if (!confirmAction) return;
    const { type, resource } = confirmAction;
    setConfirmAction(null);
    try {
      if (type === "delete") {
        await api.deleteResource(session.connection_id, resource.id);
        if (details?.resource.id === resource.id) setDetails(null);
        await loadResources(session.connection_id);
        setStatus(`Deleted '${resource.name}'`);
      } else if (type === "purge") {
        await api.purgeResource(session.connection_id, resource.id);
        setStatus(`Cleared messages in '${resource.name}'`);
      } else if (type === "recreate") {
        const partitions = Number(resource.metadata?.partitions) || 1;
        await api.deleteResource(session.connection_id, resource.id);
        await api.createResource(session.connection_id, {
          kind: resource.kind,
          name: resource.name,
          options: { partitions },
        });
        await loadResources(session.connection_id);
        setStatus(`Recreated '${resource.name}' (${partitions} partition(s))`);
      }
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  return (
    <div
      style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}
      onClick={() => openMenuId && setOpenMenuId(null)}
    >
      <div className="toolbar">
        <input
          className="input"
          style={{ width: 240 }}
          placeholder="Filter resources..."
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
        />
        <label style={{ display: "flex", alignItems: "center", gap: 5, fontSize: 12 }}>
          <input
            type="checkbox"
            checked={showInternal}
            onChange={(e) => setShowInternal(e.target.checked)}
          />
          Show internal
        </label>
        <button className="btn" onClick={() => loadResources(session.connection_id)}>
          <RefreshCw size={13} /> Refresh
        </button>
        <span style={{ marginLeft: "auto", color: "var(--text-muted)", fontSize: 12 }}>
          {filtered.length} of {resources.length}
        </span>
      </div>

      <div className="tab-scroll">
        <div className="card" style={{ padding: 0, overflow: "visible" }}>
          <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
            <thead>
              <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)", background: "var(--bg-elevated)" }}>
                <th style={{ textAlign: "left", padding: "8px 12px" }}>Name</th>
                <th style={{ textAlign: "left", padding: "8px 12px" }}>Kind</th>
                <th style={{ textAlign: "left", padding: "8px 12px" }}>Metadata</th>
                <th style={{ textAlign: "right", padding: "8px 12px", width: 56 }}></th>
              </tr>
            </thead>
            <tbody>
              {filtered.map((r) => {
                const internal = isInternal(r);
                const isSelected = details?.resource.id === r.id;
                return (
                  <tr
                    key={r.id}
                    onClick={() => handleDescribe(r.id)}
                    style={{
                      borderBottom: "1px solid var(--border)",
                      cursor: "pointer",
                      background: isSelected ? "var(--bg-active)" : undefined,
                    }}
                  >
                    <td className="mono" style={{ padding: "7px 12px", fontWeight: 500 }}>
                      <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
                        {r.name}
                        {internal && (
                          <span className="badge badge-amber" style={{ fontSize: 10 }}>
                            internal
                          </span>
                        )}
                      </span>
                    </td>
                    <td style={{ padding: "7px 12px" }}>
                      <span className="badge">{r.kind}</span>
                    </td>
                    <td className="mono" style={{ padding: "7px 12px", color: "var(--text-muted)" }}>
                      {r.metadata?.partitions != null
                        ? `partitions: ${r.metadata.partitions}`
                        : Object.keys(r.metadata).length > 0
                        ? JSON.stringify(r.metadata)
                        : "—"}
                    </td>
                    <td
                      style={{ padding: "4px 10px", textAlign: "right", position: "relative" }}
                      onClick={(e) => e.stopPropagation()}
                    >
                      {!internal && (
                        <>
                          <button
                            className="btn-icon"
                            title="Actions"
                            onClick={() =>
                              setOpenMenuId((cur) => (cur === r.id ? null : r.id))
                            }
                          >
                            <MoreVertical size={15} />
                          </button>
                          {openMenuId === r.id && (
                            <div
                              style={{
                                position: "absolute",
                                right: 10,
                                top: 28,
                                zIndex: 30,
                                minWidth: 175,
                                background: "var(--bg-elevated)",
                                border: "1px solid var(--border-strong)",
                                borderRadius: 6,
                                padding: 4,
                                boxShadow: "0 10px 25px rgba(0,0,0,0.45)",
                                display: "flex",
                                flexDirection: "column",
                                gap: 2,
                                textAlign: "left",
                              }}
                            >
                              {session.capabilities.browse && (
                                <button
                                  className="tree-row"
                                  style={{ border: "none", background: "transparent", width: "100%" }}
                                  onClick={() => {
                                    setOpenMenuId(null);
                                    selectResource(r.id);
                                    setActiveTab("messages");
                                  }}
                                >
                                  <span className="tree-row-left">
                                    <Database size={12} /> Browse Messages
                                  </span>
                                </button>
                              )}
                              {session.capabilities.publish && !session.read_only && (
                                <button
                                  className="tree-row"
                                  style={{ border: "none", background: "transparent", width: "100%" }}
                                  onClick={() => {
                                    setOpenMenuId(null);
                                    selectResource(r.id);
                                    setActiveTab("publish");
                                  }}
                                >
                                  <span className="tree-row-left">
                                    <Send size={12} /> Publish Message
                                  </span>
                                </button>
                              )}
                              {session.capabilities.tail && (
                                <button
                                  className="tree-row"
                                  style={{ border: "none", background: "transparent", width: "100%" }}
                                  onClick={() => {
                                    setOpenMenuId(null);
                                    selectResource(r.id);
                                    setActiveTab("tail");
                                  }}
                                >
                                  <span className="tree-row-left">
                                    <Radio size={12} /> Live Tail
                                  </span>
                                </button>
                              )}
                              {session.capabilities.resource_purge && !session.read_only && (
                                <button
                                  className="tree-row"
                                  style={{ border: "none", background: "transparent", width: "100%", color: "#fcd34d" }}
                                  onClick={() => {
                                    setOpenMenuId(null);
                                    setConfirmAction({ type: "purge", resource: r });
                                  }}
                                >
                                  <span className="tree-row-left">
                                    <Trash2 size={12} /> Clear Messages
                                  </span>
                                </button>
                              )}
                              {session.capabilities.resource_delete &&
                                session.capabilities.resource_create &&
                                !session.read_only && (
                                  <button
                                    className="tree-row"
                                    style={{ border: "none", background: "transparent", width: "100%", color: "#fcd34d" }}
                                    onClick={() => {
                                      setOpenMenuId(null);
                                      setConfirmAction({ type: "recreate", resource: r });
                                    }}
                                  >
                                    <span className="tree-row-left">
                                      <RotateCcw size={12} /> Recreate
                                    </span>
                                  </button>
                                )}
                              {session.capabilities.resource_delete && !session.read_only && (
                                <button
                                  className="tree-row"
                                  style={{ border: "none", background: "transparent", width: "100%", color: "#fca5a5" }}
                                  onClick={() => {
                                    setOpenMenuId(null);
                                    setConfirmAction({ type: "delete", resource: r });
                                  }}
                                >
                                  <span className="tree-row-left">
                                    <Trash2 size={12} /> Delete
                                  </span>
                                </button>
                              )}
                            </div>
                          )}
                        </>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>

        {(loadingDetails || details) && (
          <div className="card" style={{ borderColor: "var(--accent)" }}>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 10 }}>
              <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                <span style={{ fontWeight: 600, fontSize: 14 }}>
                  {loadingDetails ? "Loading details..." : `${details?.resource.name} (${details?.resource.kind})`}
                </span>
                {details && isInternal(details.resource) && (
                  <span className="badge badge-amber">internal</span>
                )}
              </div>
              <div style={{ display: "flex", gap: 6 }}>
                {details && session.capabilities.browse && (
                  <button
                    className="btn"
                    onClick={() => {
                      selectResource(details.resource.id);
                      setActiveTab("messages");
                    }}
                  >
                    <Database size={12} /> Browse
                  </button>
                )}
                {details && session.capabilities.tail && (
                  <button
                    className="btn"
                    onClick={() => {
                      selectResource(details.resource.id);
                      setActiveTab("tail");
                    }}
                  >
                    <Radio size={12} /> Live Tail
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
                  <div style={{ marginBottom: 12 }}>
                    <div style={{ fontWeight: 600, fontSize: 12, marginBottom: 6 }}>
                      Partitions / Children ({details.children.length})
                    </div>
                    <div style={{ maxHeight: 240, overflow: "auto", border: "1px solid var(--border)", borderRadius: 5 }}>
                      <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
                        <thead>
                          <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)", background: "var(--bg-elevated)" }}>
                            <th style={{ textAlign: "left", padding: "6px 10px" }}>Partition</th>
                            <th style={{ textAlign: "left", padding: "6px 10px" }}>Leader</th>
                            <th style={{ textAlign: "left", padding: "6px 10px" }}>Replicas</th>
                            <th style={{ textAlign: "left", padding: "6px 10px" }}>ISR</th>
                            <th style={{ textAlign: "left", padding: "6px 10px" }}>Earliest Offset</th>
                            <th style={{ textAlign: "left", padding: "6px 10px" }}>Latest Offset</th>
                          </tr>
                        </thead>
                        <tbody>
                          {details.children.map((ch) => (
                            <tr key={ch.id} style={{ borderBottom: "1px solid var(--border)" }}>
                              <td className="mono" style={{ padding: "5px 10px" }}>{ch.name}</td>
                              <td className="mono" style={{ padding: "5px 10px" }}>
                                {ch.metadata?.leader != null ? String(ch.metadata.leader) : "—"}
                              </td>
                              <td className="mono" style={{ padding: "5px 10px" }}>
                                {ch.metadata?.replicas ? JSON.stringify(ch.metadata.replicas) : "—"}
                              </td>
                              <td className="mono" style={{ padding: "5px 10px" }}>
                                {ch.metadata?.isr ? JSON.stringify(ch.metadata.isr) : "—"}
                              </td>
                              <td className="mono" style={{ padding: "5px 10px" }}>
                                {ch.metadata?.earliest_offset != null ? String(ch.metadata.earliest_offset) : "—"}
                              </td>
                              <td className="mono" style={{ padding: "5px 10px" }}>
                                {ch.metadata?.latest_offset != null ? String(ch.metadata.latest_offset) : "—"}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  </div>
                )}

                {details.configs && details.configs.length > 0 && (
                  <ConfigTable
                    configs={details.configs}
                    canEdit={
                      !isInternal(details.resource) &&
                      !session.read_only &&
                      session.capabilities.resource_update
                    }
                    placeholder="Filter topic configs..."
                    onSaveEntry={handleSaveTopicConfig}
                  />
                )}
              </>
            )}
          </div>
        )}
      </div>

      {confirmAction && (
        <ConfirmDialog
          title={
            confirmAction.type === "delete"
              ? "Delete Resource"
              : confirmAction.type === "purge"
              ? "Clear Messages"
              : "Recreate Resource"
          }
          description={`This will ${confirmAction.type} '${confirmAction.resource.name}'.`}
          confirmLabel="Confirm"
          requireText={confirmAction.resource.name}
          onConfirm={handleConfirm}
          onCancel={() => setConfirmAction(null)}
        />
      )}
    </div>
  );
}
