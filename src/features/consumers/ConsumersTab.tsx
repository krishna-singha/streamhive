import { useEffect, useMemo, useState } from "react";
import { ArrowLeft, MoreVertical, RefreshCw, RotateCcw, Trash2 } from "lucide-react";
import { api } from "../../api/client";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type {
  ConnectedSessionInfo,
  ConsumerGroupDetails,
  ConsumerGroupSummary,
  OffsetResetTarget,
} from "../../types/streamhive";

export function ConsumersTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, setError, setStatus } = useAppStore();
  const [groups, setGroups] = useState<ConsumerGroupSummary[]>([]);
  const [filter, setFilter] = useState("");
  const [loading, setLoading] = useState(false);
  const [details, setDetails] = useState<ConsumerGroupDetails | null>(null);
  const [loadingDetails, setLoadingDetails] = useState(false);
  const [openMenuId, setOpenMenuId] = useState<string | null>(null);
  const [confirmDelete, setConfirmDelete] = useState<string | null>(null);

  // Offset reset form state
  const [resetTopic, setResetTopic] = useState("");
  const [resetPartition, setResetPartition] = useState("");
  const [resetKind, setResetKind] = useState<"earliest" | "latest" | "offset" | "timestamp">("latest");
  const [resetArg, setResetArg] = useState("");
  const [confirmReset, setConfirmReset] = useState(false);

  const isInternalGroup = (id: string) =>
    id.startsWith("__") || id.startsWith("_confluent");

  const userTopics = useMemo(
    () =>
      (resourcesByConn[session.connection_id] ?? []).filter(
        (r) =>
          !r.metadata?.internal &&
          !r.name.startsWith("__") &&
          r.name !== "_schemas" &&
          !r.name.startsWith("_confluent")
      ),
    [resourcesByConn, session.connection_id]
  );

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
    setDetails(null);
    load();
  }, [session.connection_id]);

  const handleDescribe = async (groupId: string) => {
    setLoadingDetails(true);
    try {
      const d = await api.describeConsumerGroup(session.connection_id, groupId);
      setDetails(d);
      const firstTopic = d.offsets[0]?.topic ?? userTopics[0]?.name ?? "";
      setResetTopic(firstTopic);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoadingDetails(false);
    }
  };

  const handleDelete = async () => {
    if (!confirmDelete) return;
    const gid = confirmDelete;
    setConfirmDelete(null);
    try {
      await api.deleteConsumerGroup(session.connection_id, gid);
      if (details?.id === gid) setDetails(null);
      setStatus(`Deleted consumer group '${gid}'`);
      await load();
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  const handleResetOffsets = async () => {
    if (!details || !resetTopic) return;
    setConfirmReset(false);
    let target: OffsetResetTarget = { kind: "latest" };
    if (resetKind === "earliest") target = { kind: "earliest" };
    else if (resetKind === "offset") {
      target = { kind: "offset", offset: Number(resetArg) || 0 };
    } else if (resetKind === "timestamp") {
      const ms = Date.parse(resetArg) || Number(resetArg) || 0;
      target = { kind: "timestamp", timestamp_ms: ms };
    }
    const partition =
      resetPartition.trim() === "" ? null : Number(resetPartition.trim());

    try {
      await api.resetConsumerGroupOffsets(session.connection_id, details.id, {
        topic: resetTopic,
        partition: Number.isNaN(partition) ? null : partition,
        target,
      });
      setStatus(`Reset offsets for group '${details.id}' on '${resetTopic}'`);
      await handleDescribe(details.id);
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  if (loadingDetails || details) {
    const totalLag = (details?.offsets ?? []).reduce(
      (acc, o) => acc + (o.lag ?? 0),
      0
    );

    return (
      <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
        <div className="toolbar">
          <button className="btn" onClick={() => setDetails(null)}>
            <ArrowLeft size={13} /> Back
          </button>
          <span className="mono" style={{ fontWeight: 600, fontSize: 14 }}>
            {loadingDetails ? "Loading..." : details?.id}
          </span>
          {details && (
            <span
              className={`badge ${
                details.state.toLowerCase() === "stable" ||
                details.state.toLowerCase() === "active"
                  ? "badge-green"
                  : ""
              }`}
            >
              {details.state || "—"}
            </span>
          )}
          {details && (
            <div style={{ marginLeft: "auto", display: "flex", gap: 6 }}>
              <button className="btn" onClick={() => handleDescribe(details.id)}>
                <RefreshCw size={12} /> Refresh
              </button>
              {!session.read_only && !isInternalGroup(details.id) && (
                <button
                  className="btn btn-danger"
                  onClick={() => setConfirmDelete(details.id)}
                >
                  <Trash2 size={12} /> Delete Group
                </button>
              )}
            </div>
          )}
        </div>

        <div className="tab-scroll">
          {loadingDetails && !details ? (
            <div className="empty-state">Loading consumer group details...</div>
          ) : details ? (
            <>
              <div className="stat-grid">
                <div className="card" style={{ padding: "10px 12px" }}>
                  <div style={{ fontSize: 11, color: "var(--text-muted)" }}>State</div>
                  <div className="mono" style={{ fontSize: 16, fontWeight: 600 }}>
                    {details.state || "—"}
                  </div>
                </div>
                <div className="card" style={{ padding: "10px 12px" }}>
                  <div style={{ fontSize: 11, color: "var(--text-muted)" }}>
                    {session.metadata.kind === "redis_streams"
                      ? "Last Delivered ID"
                      : session.metadata.kind === "nats"
                        ? "Deliver Policy"
                        : "Protocol"}
                  </div>
                  <div className="mono" style={{ fontSize: 16, fontWeight: 600 }}>
                    {details.protocol_type} {details.protocol ? `(${details.protocol})` : ""}
                  </div>
                </div>
                <div className="card" style={{ padding: "10px 12px" }}>
                  <div style={{ fontSize: 11, color: "var(--text-muted)" }}>Consumers</div>
                  <div className="mono" style={{ fontSize: 16, fontWeight: 600 }}>
                    {details.members.length}
                  </div>
                </div>
                <div className="card" style={{ padding: "10px 12px" }}>
                  <div style={{ fontSize: 11, color: "var(--text-muted)" }}>Total Lag</div>
                  <div
                    className="mono"
                    style={{
                      fontSize: 16,
                      fontWeight: 600,
                      color: totalLag > 0 ? "#fcd34d" : "#86efac",
                    }}
                  >
                    {totalLag}
                  </div>
                </div>
              </div>

              {/* Consumers / Members */}
              <div className="card" style={{ padding: 0, overflow: "hidden" }}>
                <div
                  style={{
                    padding: "8px 12px",
                    fontWeight: 600,
                    borderBottom: "1px solid var(--border)",
                    background: "var(--bg-elevated)",
                  }}
                >
                  Consumers ({details.members.length})
                </div>
                {details.members.length === 0 ? (
                  <div style={{ padding: 12, color: "var(--text-muted)", fontSize: 12 }}>
                    No active consumer members in this group.
                  </div>
                ) : (
                  <div style={{ overflowX: "auto" }}>
                    <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
                      <thead>
                        <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)" }}>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>
                            {session.metadata.kind === "redis_streams" ? "Consumer Name" : "Consumer ID"}
                          </th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>
                            {session.metadata.kind === "redis_streams" ? "Pending" : "Client ID"}
                          </th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>
                            {session.metadata.kind === "redis_streams" ? "Idle" : "Host"}
                          </th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>
                            {session.metadata.kind === "redis_streams" ? "Stream" : "Assignment"}
                          </th>
                        </tr>
                      </thead>
                      <tbody>
                        {details.members.map((m) => (
                          <tr key={m.member_id} style={{ borderBottom: "1px solid var(--border)" }}>
                            <td className="mono" style={{ padding: "6px 12px" }}>{m.member_id}</td>
                            <td className="mono" style={{ padding: "6px 12px" }}>{m.client_id}</td>
                            <td className="mono" style={{ padding: "6px 12px" }}>{m.client_host}</td>
                            <td className="mono" style={{ padding: "6px 12px", color: "var(--text-muted)" }}>
                              {m.assignments.join(", ") || "—"}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>

              {/* Reset / Edit Offsets */}
              {!session.read_only && !isInternalGroup(details.id) && (
                <div className="card">
                  <div style={{ fontWeight: 600, fontSize: 13, marginBottom: 8 }}>
                    Reset / Edit Offsets
                  </div>
                  <div style={{ display: "flex", flexWrap: "wrap", gap: 8, alignItems: "center" }}>
                    <select
                      className="select mono"
                      value={resetTopic}
                      onChange={(e) => setResetTopic(e.target.value)}
                    >
                      {userTopics.map((t) => (
                        <option key={t.id} value={t.name}>
                          {t.name}
                        </option>
                      ))}
                    </select>
                    <input
                      className="input mono"
                      style={{ width: 120 }}
                      placeholder="Partition (all)"
                      value={resetPartition}
                      onChange={(e) => setResetPartition(e.target.value)}
                    />
                    <select
                      className="select"
                      value={resetKind}
                      onChange={(e) =>
                        setResetKind(e.target.value as typeof resetKind)
                      }
                    >
                      <option value="latest">Latest</option>
                      <option value="earliest">Earliest</option>
                      <option value="offset">Specific Offset</option>
                      <option value="timestamp">Timestamp</option>
                    </select>
                    {(resetKind === "offset" || resetKind === "timestamp") && (
                      <input
                        className="input mono"
                        style={{ width: 170 }}
                        placeholder={resetKind === "offset" ? "Offset" : "ISO date or ms"}
                        value={resetArg}
                        onChange={(e) => setResetArg(e.target.value)}
                      />
                    )}
                    <button
                      className="btn btn-primary"
                      disabled={!resetTopic}
                      onClick={() => setConfirmReset(true)}
                    >
                      <RotateCcw size={12} /> Reset Offsets
                    </button>
                  </div>
                </div>
              )}

              {/* Partition Offsets & Lag */}
              <div className="card" style={{ padding: 0, overflow: "hidden" }}>
                <div
                  style={{
                    padding: "8px 12px",
                    fontWeight: 600,
                    borderBottom: "1px solid var(--border)",
                    background: "var(--bg-elevated)",
                  }}
                >
                  Partition Offsets & Lag ({details.offsets.length})
                </div>
                {details.offsets.length === 0 ? (
                  <div style={{ padding: 12, color: "var(--text-muted)", fontSize: 12 }}>
                    No committed offsets found for this group.
                  </div>
                ) : (
                  <div style={{ overflowX: "auto" }}>
                    <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
                      <thead>
                        <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)" }}>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Topic</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Partition</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Committed</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Earliest</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Latest</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Lag</th>
                        </tr>
                      </thead>
                      <tbody>
                        {details.offsets.map((o) => (
                          <tr
                            key={`${o.topic}:${o.partition}`}
                            style={{ borderBottom: "1px solid var(--border)" }}
                          >
                            <td className="mono" style={{ padding: "6px 12px" }}>{o.topic}</td>
                            <td className="mono" style={{ padding: "6px 12px" }}>{o.partition}</td>
                            <td className="mono" style={{ padding: "6px 12px" }}>
                              {o.committed_offset ?? "—"}
                            </td>
                            <td className="mono" style={{ padding: "6px 12px" }}>{o.earliest_offset}</td>
                            <td className="mono" style={{ padding: "6px 12px" }}>{o.latest_offset}</td>
                            <td
                              className="mono"
                              style={{
                                padding: "6px 12px",
                                color: (o.lag ?? 0) > 0 ? "#fcd34d" : "#86efac",
                              }}
                            >
                              {o.lag ?? "—"}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>
            </>
          ) : null}
        </div>

        {confirmDelete && (
          <ConfirmDialog
            title="Delete Consumer Group"
            description={`Delete consumer group '${confirmDelete}'? Active consumers must be stopped first.`}
            confirmLabel="Delete Group"
            requireText={confirmDelete}
            onConfirm={handleDelete}
            onCancel={() => setConfirmDelete(null)}
          />
        )}

        {confirmReset && (
          <ConfirmDialog
            title="Reset Consumer Group Offsets"
            description={`Reset offsets for group '${details?.id}' on topic '${resetTopic}' (${
              resetPartition.trim() === "" ? "all partitions" : `partition ${resetPartition}`
            }) to '${resetKind}'?`}
            confirmLabel="Reset Offsets"
            danger={false}
            onConfirm={handleResetOffsets}
            onCancel={() => setConfirmReset(false)}
          />
        )}
      </div>
    );
  }

  const filtered = groups.filter(
    (g) => !filter.trim() || g.id.toLowerCase().includes(filter.trim().toLowerCase())
  );

  return (
    <div
      style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}
      onClick={() => openMenuId && setOpenMenuId(null)}
    >
      <div className="toolbar">
        <input
          className="input"
          style={{ width: 240 }}
          placeholder="Filter consumer groups..."
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
        />
        <button className="btn" onClick={load} disabled={loading} style={{ marginLeft: "auto" }}>
          <RefreshCw size={13} /> {loading ? "Loading..." : "Refresh"}
        </button>
      </div>

      <div className="tab-scroll">
        {filtered.length === 0 ? (
          <div className="empty-state">
            {loading ? "Loading consumer groups..." : "No consumer groups found."}
          </div>
        ) : (
          <div className="card" style={{ padding: 0, overflow: "visible" }}>
            <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
              <thead>
                <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)", background: "var(--bg-elevated)" }}>
                  <th style={{ textAlign: "left", padding: "8px 12px" }}>Group ID</th>
                  <th style={{ textAlign: "left", padding: "8px 12px" }}>State</th>
                  <th style={{ textAlign: "left", padding: "8px 12px" }}>Protocol</th>
                  <th style={{ textAlign: "left", padding: "8px 12px" }}>Members</th>
                  <th style={{ textAlign: "right", padding: "8px 12px", width: 52 }}></th>
                </tr>
              </thead>
              <tbody>
                {filtered.map((g) => (
                  <tr
                    key={g.id}
                    onClick={() => handleDescribe(g.id)}
                    style={{ borderBottom: "1px solid var(--border)", cursor: "pointer" }}
                  >
                    <td className="mono" style={{ padding: "7px 12px", fontWeight: 500 }}>
                      <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
                        {g.id}
                        {isInternalGroup(g.id) && (
                          <span className="badge badge-amber" style={{ fontSize: 10 }}>
                            internal
                          </span>
                        )}
                      </span>
                    </td>
                    <td style={{ padding: "7px 12px" }}>
                      <span className={`badge ${g.state.toLowerCase() === "stable" ? "badge-green" : ""}`}>
                        {g.state || "—"}
                      </span>
                    </td>
                    <td className="mono" style={{ padding: "7px 12px", color: "var(--text-muted)" }}>
                      {g.protocol_type || "—"}
                    </td>
                    <td className="mono" style={{ padding: "7px 12px" }}>{g.members}</td>
                    <td
                      style={{ padding: "4px 10px", textAlign: "right", position: "relative" }}
                      onClick={(e) => e.stopPropagation()}
                    >
                      {!session.read_only && !isInternalGroup(g.id) && (
                        <>
                          <button
                            className="btn-icon"
                            title="Actions"
                            onClick={() =>
                              setOpenMenuId((cur) => (cur === g.id ? null : g.id))
                            }
                          >
                            <MoreVertical size={15} />
                          </button>
                          {openMenuId === g.id && (
                            <div
                              style={{
                                position: "absolute",
                                right: 10,
                                top: 28,
                                zIndex: 30,
                                minWidth: 160,
                                background: "var(--bg-elevated)",
                                border: "1px solid var(--border-strong)",
                                borderRadius: 6,
                                padding: 4,
                                boxShadow: "0 10px 25px rgba(0,0,0,0.45)",
                                textAlign: "left",
                              }}
                            >
                              <button
                                className="tree-row"
                                style={{ border: "none", background: "transparent", width: "100%", color: "#fca5a5" }}
                                onClick={() => {
                                  setOpenMenuId(null);
                                  setConfirmDelete(g.id);
                                }}
                              >
                                <span className="tree-row-left">
                                  <Trash2 size={12} /> Delete Group
                                </span>
                              </button>
                            </div>
                          )}
                        </>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {confirmDelete && (
        <ConfirmDialog
          title="Delete Consumer Group"
          description={`Delete consumer group '${confirmDelete}'? Active consumers must be stopped first.`}
          confirmLabel="Delete Group"
          requireText={confirmDelete}
          onConfirm={handleDelete}
          onCancel={() => setConfirmDelete(null)}
        />
      )}
    </div>
  );
}
