import { useMemo, useState } from "react";
import {
  ArrowLeft,
  Database,
  MoreVertical,
  Plus,
  Radio,
  RefreshCw,
  RotateCcw,
  Trash2,
} from "lucide-react";
import { api } from "../../api/client";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo, Resource, ResourceDetails, ResourceKind } from "../../types/streamhive";

const KIND_LABELS: Record<string, string> = {
  queue: "Queues",
  stream: "Streams",
  exchange: "Exchanges",
  topic: "Topics",
  subject: "Subjects",
  subscription: "Subscriptions",
  job_queue: "Job Queues",
};

function formatResourceMetadata(r: Resource): string {
  const m = r.metadata ?? {};
  if (m.partitions != null) {
    return `partitions: ${m.partitions}`;
  }
  if (r.kind === "queue" || r.kind === "stream") {
    const parts: string[] = [];
    if (m.queue_type) parts.push(String(m.queue_type));
    if (m.messages != null) parts.push(`${m.messages} msgs`);
    if (m.consumers != null) parts.push(`${m.consumers} consumers`);
    if (m.durable != null) parts.push(m.durable ? "durable" : "transient");
    if (parts.length > 0) return parts.join(" · ");
  }
  if (r.kind === "exchange") {
    const parts: string[] = [];
    if (m.type) parts.push(String(m.type));
    if (m.durable != null) parts.push(m.durable ? "durable" : "transient");
    if (parts.length > 0) return parts.join(" · ");
  }
  if (r.kind === "job_queue" && m.waiting != null) {
    const parts = [
      m.is_paused ? "paused" : "active",
      `${m.waiting} waiting`,
      `${m.active ?? 0} active`,
      `${m.delayed ?? 0} delayed`,
      `${m.failed ?? 0} failed`,
      `${m.completed ?? 0} completed`,
    ];
    return parts.join(" · ");
  }
  if (r.kind === "job_queue" && m.size != null) {
    return `${m.size} waiting jobs`;
  }
  if (r.kind === "stream" && m.length != null) {
    const parts = [`${m.length} entries`];
    if (m.groups != null) parts.push(`${m.groups} groups`);
    return parts.join(" · ");
  }
  return Object.keys(m).length > 0 ? JSON.stringify(m) : "—";
}

export function ResourcesTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, loadResources, selectResource, setActiveTab, setError, setStatus } =
    useAppStore();
  const [filter, setFilter] = useState("");
  const [kindFilter, setKindFilter] = useState<"all" | ResourceKind>("all");
  const [showInternal, setShowInternal] = useState(true);
  const [details, setDetails] = useState<ResourceDetails | null>(null);
  const [loadingDetails, setLoadingDetails] = useState(false);
  const [openMenuId, setOpenMenuId] = useState<string | null>(null);
  const [openPartMenuId, setOpenPartMenuId] = useState<string | null>(null);
  const [newPartitionCount, setNewPartitionCount] = useState<string>("");
  const [confirmIncreaseParts, setConfirmIncreaseParts] = useState(false);
  const [confirmAction, setConfirmAction] = useState<{
    type: "delete" | "purge" | "recreate";
    resource: Resource;
  } | null>(null);
  const [showCreate, setShowCreate] = useState(false);
  const [createKind, setCreateKind] = useState<ResourceKind>(
    session.metadata.kind === "kafka" ? "topic" : "queue"
  );
  const [createName, setCreateName] = useState("");
  const [createDurable, setCreateDurable] = useState(true);
  const [createExchangeType, setCreateExchangeType] = useState("topic");
  const [createPartitions, setCreatePartitions] = useState(1);
  const [createSubjects, setCreateSubjects] = useState("");
  const [createPubSubTopic, setCreatePubSubTopic] = useState("");
  const [creating, setCreating] = useState(false);

  const resources = resourcesByConn[session.connection_id] ?? [];
  const isInternal = (r: Resource) =>
    Boolean(r.metadata?.internal) ||
    r.name.startsWith("__") ||
    r.name === "_schemas" ||
    r.name.startsWith("_confluent");

  const isDlq = (r: Resource) => {
    const lower = r.name.toLowerCase();
    return (
      !isInternal(r) &&
      [".dlq", "-dlq", "_dlq", ".dead", "-dead", ".dlt"].some((sfx) =>
        lower.endsWith(sfx)
      )
    );
  };

  const availableKinds = useMemo(() => {
    const order = ["queue", "stream", "exchange", "topic", "subject", "subscription", "job_queue"];
    const present = Array.from(new Set(resources.map((r) => r.kind)));
    return present.sort((a, b) => {
      const ia = order.indexOf(a);
      const ib = order.indexOf(b);
      return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
    });
  }, [resources]);

  const baseFiltered = useMemo(() => {
    const q = filter.trim().toLowerCase();
    return resources.filter((r) => {
      if (!showInternal && isInternal(r)) return false;
      if (q && !r.name.toLowerCase().includes(q)) return false;
      return true;
    });
  }, [resources, filter, showInternal]);

  const filtered = useMemo(() => {
    if (kindFilter === "all") return baseFiltered;
    return baseFiltered.filter((r) => r.kind === kindFilter);
  }, [baseFiltered, kindFilter]);

  const handleDescribe = async (id: string) => {
    setLoadingDetails(true);
    try {
      const d = await api.describeResource(session.connection_id, id);
      setDetails(d);
      setNewPartitionCount(String(d.children.length + 1));
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoadingDetails(false);
    }
  };

  const handleIncreasePartitions = async () => {
    if (!details) return;
    setConfirmIncreaseParts(false);
    const target = Number(newPartitionCount);
    if (Number.isNaN(target) || target <= details.children.length) {
      setError(`New partition count must be greater than ${details.children.length}`);
      return;
    }
    try {
      const updated = await api.updateResource(
        session.connection_id,
        details.resource.id,
        { increase_partitions: target }
      );
      setDetails(updated);
      setNewPartitionCount(String(updated.children.length + 1));
      await loadResources(session.connection_id);
      setStatus(`Increased '${details.resource.name}' to ${updated.children.length} partitions`);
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
        if (details) {
          await handleDescribe(details.resource.id);
        }
      } else if (type === "recreate") {
        const partitions = Number(resource.metadata?.partitions) || 1;
        const opts: Record<string, unknown> =
          session.metadata.kind === "kafka"
            ? { partitions }
            : session.metadata.kind === "nats" && Array.isArray(resource.metadata?.subjects)
              ? { subjects: resource.metadata.subjects }
              : {};
        await api.deleteResource(session.connection_id, resource.id);
        await api.createResource(session.connection_id, {
          kind: resource.kind,
          name: resource.name,
          options: opts,
        });
        await loadResources(session.connection_id);
        setStatus(`Recreated '${resource.name}'`);
      }
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  // Dedicated full-screen Details view when a topic/resource is clicked
  if (loadingDetails || details) {
    const totalApproxMsgs = (details?.children ?? []).reduce((acc, ch) => {
      const low = Number(ch.metadata?.earliest_offset ?? 0);
      const high = Number(ch.metadata?.latest_offset ?? 0);
      return acc + Math.max(0, high - low);
    }, 0);

    return (
      <div
        style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}
        onClick={() => openPartMenuId && setOpenPartMenuId(null)}
      >
        <div className="toolbar">
          <button
            className="btn"
            onClick={() => setDetails(null)}
          >
            <ArrowLeft size={13} /> Back
          </button>
          <span className="mono" style={{ fontWeight: 600, fontSize: 14 }}>
            {loadingDetails ? "Loading..." : details?.resource.name}
          </span>
          {details && (
            <span className="badge">{details.resource.kind}</span>
          )}
          {details && isInternal(details.resource) && (
            <span className="badge badge-amber">internal</span>
          )}
          {details && (
            <div style={{ marginLeft: "auto", display: "flex", gap: 6 }}>
              <button className="btn" onClick={() => handleDescribe(details.resource.id)}>
                <RefreshCw size={12} /> Refresh
              </button>
              {session.capabilities.browse &&
                details.resource.kind !== "exchange" &&
                details.resource.kind !== "subject" &&
                !(session.metadata.kind === "pubsub" && details.resource.kind === "topic") && (
                <button
                  className="btn btn-primary"
                  onClick={() => {
                    selectResource(details.resource.id);
                    setActiveTab("messages");
                  }}
                >
                  <Database size={12} /> Browse Messages
                </button>
              )}
              {session.capabilities.tail && (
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
            </div>
          )}
        </div>

        <div className="tab-scroll">
          {loadingDetails && !details ? (
            <div className="empty-state">Loading resource details...</div>
          ) : details ? (
            <>
              {(() => {
                const cfgVal = (name: string) =>
                  details.configs?.find((c) => c.name === name)?.value ?? null;
                const cleanupPolicy = cfgVal("cleanup.policy");
                const segmentBytes = cfgVal("segment.bytes");
                const retentionMs = cfgVal("retention.ms");
                const rf = details.attributes?.replication_factor;
                const urp = details.attributes?.urp;
                const isr = details.attributes?.in_sync_replicas;
                const totalRep = details.attributes?.total_replicas;
                const topicType = details.attributes?.type;

                const isBindings = details.children.some((c) => c.kind === "binding");
                const statCards: { label: string; value: string; color?: string }[] = [];
                if (details.children.length > 0 && !isBindings) {
                  statCards.push({ label: "Partitions", value: String(details.children.length) });
                }
                if (isBindings) {
                  statCards.push({ label: "Bindings", value: String(details.children.length) });
                }
                if (rf != null) {
                  statCards.push({ label: "Replication Factor", value: String(rf) });
                }
                if (urp != null) {
                  statCards.push({
                    label: "URP",
                    value: String(urp),
                    color: Number(urp) === 0 ? "#86efac" : "#fcd34d",
                  });
                }
                if (isr != null && totalRep != null) {
                  statCards.push({
                    label: "In Sync Replicas",
                    value: `${isr} of ${totalRep}`,
                    color: Number(isr) === Number(totalRep) ? "#86efac" : "#fcd34d",
                  });
                }
                if (topicType != null) {
                  statCards.push({
                    label: "Type",
                    value: String(topicType),
                    color: "#93c5fd",
                  });
                }
                if (details.attributes?.messages_ready != null) {
                  const ready = Number(details.attributes.messages_ready);
                  statCards.push({
                    label: "Ready",
                    value: String(ready),
                    color: ready > 0 ? "#fcd34d" : "#86efac",
                  });
                }
                if (details.attributes?.messages_unacknowledged != null) {
                  statCards.push({
                    label: "Unacked",
                    value: String(details.attributes.messages_unacknowledged),
                  });
                }
                if (details.attributes?.messages != null) {
                  statCards.push({
                    label: "Total Messages",
                    value: String(details.attributes.messages),
                  });
                }
                if (details.attributes?.consumers != null) {
                  statCards.push({
                    label: "Consumers",
                    value: String(details.attributes.consumers),
                  });
                }
                if (details.attributes?.durable != null) {
                  statCards.push({
                    label: "Durable",
                    value: details.attributes.durable ? "yes" : "no",
                  });
                }
                if (details.attributes?.bytes != null) {
                  const b = Number(details.attributes.bytes);
                  statCards.push({
                    label: "Stored Bytes",
                    value: b >= 1024 * 1024 ? `${(b / (1024 * 1024)).toFixed(1)} MiB` : b >= 1024 ? `${(b / 1024).toFixed(1)} KiB` : `${b} B`,
                  });
                }
                if (details.attributes?.first_seq != null && details.attributes?.last_seq != null) {
                  statCards.push({
                    label: "Sequence Range",
                    value: `${details.attributes.first_seq} – ${details.attributes.last_seq}`,
                  });
                }
                if (details.attributes?.storage != null) {
                  statCards.push({
                    label: "Storage",
                    value: String(details.attributes.storage),
                  });
                }
                if (details.attributes?.retention != null) {
                  statCards.push({
                    label: "Retention",
                    value: String(details.attributes.retention),
                  });
                }
                if (details.attributes?.replicas != null) {
                  statCards.push({
                    label: "Replicas",
                    value: String(details.attributes.replicas),
                  });
                }
                if (details.attributes?.backing_streams != null && String(details.attributes.backing_streams) !== "") {
                  statCards.push({
                    label: "Backing Streams",
                    value: String(details.attributes.backing_streams),
                  });
                }
                if (details.attributes?.source_topic != null) {
                  statCards.push({
                    label: "Source Topic",
                    value: String(details.attributes.source_topic),
                  });
                }
                if (details.attributes?.ack_deadline_secs != null) {
                  statCards.push({
                    label: "Ack Deadline",
                    value: `${details.attributes.ack_deadline_secs}s`,
                  });
                }
                if (details.attributes?.retain_acked != null) {
                  statCards.push({
                    label: "Retain Acked",
                    value: details.attributes.retain_acked ? "yes" : "no",
                  });
                }
                if (details.attributes?.linked_subscriptions != null) {
                  statCards.push({
                    label: "Subscriptions",
                    value: String(details.attributes.linked_subscriptions),
                  });
                }
                if (details.attributes?.size != null) {
                  statCards.push({
                    label: "Waiting Jobs",
                    value: String(details.attributes.size),
                  });
                }
                if (details.attributes?.latency != null) {
                  statCards.push({
                    label: "Queue Latency",
                    value: String(details.attributes.latency),
                  });
                }
                if (details.attributes?.scheduled != null) {
                  statCards.push({
                    label: "Scheduled",
                    value: String(details.attributes.scheduled),
                  });
                }
                if (details.attributes?.retries != null) {
                  const r = Number(details.attributes.retries);
                  statCards.push({
                    label: "Retries",
                    value: String(r),
                    color: r > 0 ? "#fcd34d" : "#86efac",
                  });
                }
                if (details.attributes?.dead != null) {
                  const d = Number(details.attributes.dead);
                  statCards.push({
                    label: "Dead Jobs",
                    value: String(d),
                    color: d > 0 ? "#fca5a5" : "#86efac",
                  });
                }
                if (details.attributes?.workers != null) {
                  statCards.push({
                    label: "Workers",
                    value: String(details.attributes.workers),
                  });
                }
                if (details.attributes?.length != null) {
                  statCards.push({
                    label: "Entries",
                    value: String(details.attributes.length),
                  });
                }
                if (details.attributes?.groups != null) {
                  statCards.push({
                    label: "Consumer Groups",
                    value: String(details.attributes.groups),
                  });
                }
                if (details.attributes?.pending != null) {
                  const p = Number(details.attributes.pending);
                  statCards.push({
                    label: "Pending (PEL)",
                    value: String(p),
                    color: p > 0 ? "#fcd34d" : "#86efac",
                  });
                }
                if (details.attributes?.status != null) {
                  const st = String(details.attributes.status);
                  statCards.push({
                    label: "Status",
                    value: st,
                    color: st === "paused" ? "#fcd34d" : "#86efac",
                  });
                }
                for (const [k, label, color] of [
                  ["waiting", "Waiting", undefined],
                  ["active", "Active", "#93c5fd"],
                  ["delayed", "Delayed", undefined],
                  ["paused", "Paused", undefined],
                  ["prioritized", "Prioritized", undefined],
                  ["waiting_children", "Waiting Children", undefined],
                  ["failed", "Failed", "#fca5a5"],
                  ["completed", "Completed", "#86efac"],
                  ["repeatable", "Repeatable", undefined],
                ] as const) {
                  if (details.attributes?.[k] != null) {
                    const val = Number(details.attributes[k]);
                    statCards.push({
                      label,
                      value: String(val),
                      color: k === "failed" && val === 0 ? "#86efac" : color,
                    });
                  }
                }
                if (details.attributes?.state != null) {
                  statCards.push({
                    label: "State",
                    value: String(details.attributes.state),
                    color: details.attributes.state === "running" ? "#86efac" : "#fcd34d",
                  });
                }
                if (details.attributes?.node != null) {
                  statCards.push({
                    label: "Node",
                    value: String(details.attributes.node),
                  });
                }
                if (details.attributes?.memory != null) {
                  const mib = Number(details.attributes.memory) / (1024 * 1024);
                  statCards.push({
                    label: "Memory",
                    value: mib >= 1 ? `${mib.toFixed(1)} MiB` : `${Math.round(Number(details.attributes.memory) / 1024)} KiB`,
                  });
                }
                if (details.children.length > 0 && !isBindings) {
                  statCards.push({ label: "Offset Range Total", value: String(totalApproxMsgs) });
                }
                if (cleanupPolicy) {
                  statCards.push({ label: "Clean Up Policy", value: cleanupPolicy });
                }
                if (retentionMs) {
                  const ms = Number(retentionMs);
                  const fmt =
                    !Number.isNaN(ms) && ms > 0
                      ? ms >= 86400000
                        ? `${(ms / 86400000).toFixed(1)}d`
                        : `${Math.round(ms / 60000)}m`
                      : retentionMs;
                  statCards.push({ label: "Retention", value: fmt });
                }
                if (segmentBytes) {
                  const b = Number(segmentBytes);
                  const fmt =
                    !Number.isNaN(b) && b >= 1024 * 1024
                      ? `${(b / (1024 * 1024)).toFixed(0)} MiB`
                      : segmentBytes;
                  statCards.push({ label: "Segment Size", value: fmt });
                }

                if (statCards.length === 0) return null;
                return (
                  <div className="stat-grid">
                    {statCards.map((sc) => (
                      <div key={sc.label} className="card" style={{ padding: "10px 12px" }}>
                        <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 4 }}>
                          {sc.label}
                        </div>
                        <div
                          className="mono"
                          style={{ fontSize: 16, fontWeight: 600, color: sc.color ?? "var(--text)" }}
                        >
                          {sc.value}
                        </div>
                      </div>
                    ))}
                  </div>
                );
              })()}

              {(() => {
                const cardKeys = new Set([
                  "replication_factor",
                  "urp",
                  "in_sync_replicas",
                  "total_replicas",
                  "type",
                  "messages_ready",
                  "messages_unacknowledged",
                  "messages",
                  "consumers",
                  "durable",
                  "state",
                  "node",
                  "memory",
                  "auto_delete",
                  "internal",
                  "exclusive",
                  "status",
                  "waiting",
                  "active",
                  "delayed",
                  "paused",
                  "prioritized",
                  "waiting_children",
                  "failed",
                  "completed",
                  "repeatable",
                  "length",
                  "groups",
                  "pending",
                  "bytes",
                  "first_seq",
                  "last_seq",
                  "storage",
                  "retention",
                  "replicas",
                  "subjects",
                  "subject",
                  "backing_streams",
                  "size",
                  "latency",
                  "scheduled",
                  "retries",
                  "dead",
                  "workers",
                  "source_topic",
                  "ack_deadline_secs",
                  "retain_acked",
                  "linked_subscriptions",
                ]);
                const extraAttrs = Object.fromEntries(
                  Object.entries(details.attributes).filter(([k]) => !cardKeys.has(k))
                );
                if (Object.keys(extraAttrs).length === 0) return null;
                return (
                  <div className="card">
                    <div style={{ fontWeight: 600, fontSize: 12, marginBottom: 6 }}>Attributes</div>
                    <pre className="mono" style={{ margin: 0, fontSize: 12, color: "var(--text-muted)" }}>
                      {JSON.stringify(extraAttrs, null, 2)}
                    </pre>
                  </div>
                );
              })()}

              {details.children.length > 0 && details.children.some((c) => c.kind === "binding") && (
                <div className="card" style={{ padding: 0, overflow: "visible" }}>
                  <div
                    style={{
                      padding: "8px 12px",
                      fontWeight: 600,
                      borderBottom: "1px solid var(--border)",
                      background: "var(--bg-elevated)",
                    }}
                  >
                    Bindings ({details.children.length})
                  </div>
                  <div style={{ overflowX: "auto" }}>
                    <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
                      <thead>
                        <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)" }}>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Source</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Destination</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Routing Key</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Type</th>
                        </tr>
                      </thead>
                      <tbody>
                        {details.children.map((ch) => (
                          <tr key={ch.id} style={{ borderBottom: "1px solid var(--border)" }}>
                            <td className="mono" style={{ padding: "6px 12px" }}>
                              {String(ch.metadata?.source ?? "—")}
                            </td>
                            <td className="mono" style={{ padding: "6px 12px" }}>
                              {String(ch.metadata?.destination ?? ch.name)}
                            </td>
                            <td className="mono" style={{ padding: "6px 12px", color: "var(--text-muted)" }}>
                              {String(ch.metadata?.routing_key ?? "") || "(empty)"}
                            </td>
                            <td style={{ padding: "6px 12px" }}>
                              <span className="badge">{String(ch.metadata?.destination_type ?? "queue")}</span>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}

              {details.children.length > 0 && !details.children.some((c) => c.kind === "binding") && (
                <div className="card" style={{ padding: 0, overflow: "visible" }}>
                  <div
                    style={{
                      padding: "8px 12px",
                      fontWeight: 600,
                      borderBottom: "1px solid var(--border)",
                      background: "var(--bg-elevated)",
                      display: "flex",
                      justifyContent: "space-between",
                      alignItems: "center",
                    }}
                  >
                    <span>Partitions ({details.children.length})</span>
                    {!isInternal(details.resource) &&
                      !session.read_only &&
                      session.capabilities.resource_update && (
                        <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                          <input
                            type="number"
                            className="input mono"
                            style={{ width: 68, padding: "3px 6px" }}
                            min={details.children.length + 1}
                            value={newPartitionCount}
                            onChange={(e) => setNewPartitionCount(e.target.value)}
                          />
                          <button
                            className="btn"
                            onClick={() => setConfirmIncreaseParts(true)}
                          >
                            + Set Partitions
                          </button>
                        </div>
                      )}
                  </div>
                  <div style={{ overflowX: "auto" }}>
                    <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
                      <thead>
                        <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)" }}>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Partition</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Leader</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Replicas</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>ISR</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Earliest Offset</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Latest Offset</th>
                          <th style={{ textAlign: "right", padding: "6px 12px", width: 48 }}></th>
                        </tr>
                      </thead>
                      <tbody>
                        {details.children.map((ch) => {
                          const canPurgePart =
                            !isInternal(details.resource) &&
                            session.capabilities.resource_purge &&
                            !session.read_only;
                          return (
                            <tr key={ch.id} style={{ borderBottom: "1px solid var(--border)" }}>
                              <td className="mono" style={{ padding: "6px 12px" }}>{ch.name}</td>
                              <td className="mono" style={{ padding: "6px 12px" }}>
                                {ch.metadata?.leader != null ? String(ch.metadata.leader) : "—"}
                              </td>
                              <td className="mono" style={{ padding: "6px 12px" }}>
                                {ch.metadata?.replicas ? JSON.stringify(ch.metadata.replicas) : "—"}
                              </td>
                              <td className="mono" style={{ padding: "6px 12px" }}>
                                {ch.metadata?.isr ? JSON.stringify(ch.metadata.isr) : "—"}
                              </td>
                              <td className="mono" style={{ padding: "6px 12px" }}>
                                {ch.metadata?.earliest_offset != null ? String(ch.metadata.earliest_offset) : "—"}
                              </td>
                              <td className="mono" style={{ padding: "6px 12px" }}>
                                {ch.metadata?.latest_offset != null ? String(ch.metadata.latest_offset) : "—"}
                              </td>
                              <td
                                style={{ padding: "4px 10px", textAlign: "right", position: "relative" }}
                                onClick={(e) => e.stopPropagation()}
                              >
                                {canPurgePart && (
                                  <>
                                    <button
                                      className="btn-icon"
                                      title="Partition Actions"
                                      onClick={() =>
                                        setOpenPartMenuId((cur) => (cur === ch.id ? null : ch.id))
                                      }
                                    >
                                      <MoreVertical size={14} />
                                    </button>
                                    {openPartMenuId === ch.id && (
                                      <div
                                        style={{
                                          position: "absolute",
                                          right: 10,
                                          top: 26,
                                          zIndex: 30,
                                          minWidth: 165,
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
                                          style={{ border: "none", background: "transparent", width: "100%", color: "#fcd34d" }}
                                          onClick={() => {
                                            setOpenPartMenuId(null);
                                            setConfirmAction({ type: "purge", resource: ch });
                                          }}
                                        >
                                          <span className="tree-row-left">
                                            <Trash2 size={12} /> Clear Messages
                                          </span>
                                        </button>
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
                </div>
              )}

              {(details.configs?.length ?? 0) > 0 && (
                <div className="card" style={{ padding: 0, overflow: "visible" }}>
                  <div
                    style={{
                      padding: "8px 12px",
                      fontWeight: 600,
                      borderBottom: "1px solid var(--border)",
                      background: "var(--bg-elevated)",
                    }}
                  >
                    Configuration & Arguments ({details.configs?.length ?? 0})
                  </div>
                  <div style={{ overflowX: "auto" }}>
                    <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12 }}>
                      <thead>
                        <tr style={{ borderBottom: "1px solid var(--border)", color: "var(--text-muted)" }}>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Name</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Value</th>
                          <th style={{ textAlign: "left", padding: "6px 12px" }}>Source</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(details.configs ?? []).map((cfg) => (
                          <tr key={cfg.name} style={{ borderBottom: "1px solid var(--border)" }}>
                            <td className="mono" style={{ padding: "6px 12px", fontWeight: 500 }}>
                              {cfg.name}
                            </td>
                            <td className="mono" style={{ padding: "6px 12px", color: "var(--text-muted)" }}>
                              {cfg.value}
                            </td>
                            <td style={{ padding: "6px 12px" }}>
                              {cfg.source ? (
                                <span className="badge" style={{ fontSize: 10 }}>
                                  {cfg.source}
                                </span>
                              ) : (
                                "—"
                              )}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}
            </>
          ) : null}
        </div>

        {confirmAction && (
          <ConfirmDialog
            title="Clear Messages"
            description={`This will delete all records up to the latest offset in '${confirmAction.resource.name}'.`}
            confirmLabel="Clear Messages"
            requireText={confirmAction.resource.name}
            onConfirm={handleConfirm}
            onCancel={() => setConfirmAction(null)}
          />
        )}

        {confirmIncreaseParts && details && (
          <ConfirmDialog
            title="Increase Partition Count"
            description={`Increase '${details.resource.name}' from ${details.children.length} to ${newPartitionCount} partitions? Partition count cannot be decreased afterward.`}
            confirmLabel="Increase Partitions"
            danger={false}
            onConfirm={handleIncreasePartitions}
            onCancel={() => setConfirmIncreaseParts(false)}
          />
        )}
      </div>
    );
  }

  const renderResourceTable = (rows: Resource[], sectionTitle?: string) => (
    <div key={sectionTitle ?? "all"} className="card" style={{ padding: 0, overflow: "visible", marginBottom: sectionTitle ? 14 : 0 }}>
      {sectionTitle && (
        <div
          style={{
            padding: "8px 12px",
            borderBottom: "1px solid var(--border)",
            fontSize: 12,
            fontWeight: 600,
            color: "var(--text)",
            display: "flex",
            justifyContent: "space-between",
            alignItems: "center",
          }}
        >
          <span>{sectionTitle}</span>
          <span className="badge" style={{ fontSize: 10 }}>
            {rows.length}
          </span>
        </div>
      )}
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
          {rows.map((r) => {
            const internal = isInternal(r);
            const isExchange = r.kind === "exchange";
            const isSubject = r.kind === "subject";
            const isPubSubTopic = session.metadata.kind === "pubsub" && r.kind === "topic";
            const noBrowseOrMutate = isExchange || isSubject || isPubSubTopic;
            return (
              <tr
                key={r.id}
                onClick={() => handleDescribe(r.id)}
                style={{
                  borderBottom: "1px solid var(--border)",
                  cursor: "pointer",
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
                    {isDlq(r) && (
                      <span className="badge badge-red" style={{ fontSize: 10 }}>
                        dlq
                      </span>
                    )}
                  </span>
                </td>
                <td style={{ padding: "7px 12px" }}>
                  <span className="badge">{r.kind}</span>
                </td>
                <td className="mono" style={{ padding: "7px 12px", color: "var(--text-muted)" }}>
                  {formatResourceMetadata(r)}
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
                          {session.capabilities.browse && !noBrowseOrMutate && (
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
                          {session.capabilities.resource_purge && !noBrowseOrMutate && !session.read_only && (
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
                            !isSubject &&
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
                          {session.capabilities.resource_delete && !isSubject && !session.read_only && (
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
  );

  return (
    <div
      style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}
      onClick={() => openMenuId && setOpenMenuId(null)}
    >
      <div className="toolbar" style={{ flexWrap: "wrap", gap: 8 }}>
        <input
          className="input"
          style={{ width: 220 }}
          placeholder="Filter resources..."
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
        />
        {availableKinds.length > 1 && (
          <div className="seg-control" style={{ width: "auto" }}>
            <button
              type="button"
              className={`seg-btn ${kindFilter === "all" ? "active" : ""}`}
              onClick={() => setKindFilter("all")}
            >
              All ({baseFiltered.length})
            </button>
            {availableKinds.map((k) => {
              const count = baseFiltered.filter((r) => r.kind === k).length;
              return (
                <button
                  key={k}
                  type="button"
                  className={`seg-btn ${kindFilter === k ? "active" : ""}`}
                  onClick={() => setKindFilter(k)}
                >
                  {KIND_LABELS[k] ?? k} ({count})
                </button>
              );
            })}
          </div>
        )}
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
        {session.capabilities.resource_create && !session.read_only && (
          <button
            className="btn btn-primary"
            onClick={() => {
              setCreateName("");
              setCreateKind(
                session.metadata.kind === "kafka"
                  ? "topic"
                  : session.metadata.kind === "nats"
                    ? "stream"
                    : "queue"
              );
              setShowCreate(true);
            }}
          >
            <Plus size={13} /> Create
          </button>
        )}
        <span style={{ marginLeft: "auto", color: "var(--text-muted)", fontSize: 12 }}>
          {filtered.length} of {resources.length}
        </span>
      </div>

      <div className="tab-scroll">
        {kindFilter === "all" && availableKinds.length > 1 ? (
          availableKinds
            .map((k) => ({
              kind: k,
              rows: filtered.filter((r) => r.kind === k),
            }))
            .filter((g) => g.rows.length > 0)
            .map((g) => renderResourceTable(g.rows, KIND_LABELS[g.kind] ?? g.kind))
        ) : (
          renderResourceTable(filtered)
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

      {showCreate && (
        <div className="modal-backdrop">
          <div className="modal-card" style={{ width: 420 }}>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 12 }}>
              <h3 style={{ margin: 0, fontSize: 15 }}>Create Resource</h3>
              <button className="btn-icon" onClick={() => setShowCreate(false)}>
                ×
              </button>
            </div>
            <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
              {session.metadata.kind === "rabbitmq" && (
                <div>
                  <div className="field-label">Resource Kind</div>
                  <div className="seg-control">
                    <button
                      type="button"
                      className={`seg-btn ${createKind === "queue" ? "active" : ""}`}
                      onClick={() => setCreateKind("queue")}
                    >
                      Queue
                    </button>
                    <button
                      type="button"
                      className={`seg-btn ${createKind === "exchange" ? "active" : ""}`}
                      onClick={() => setCreateKind("exchange")}
                    >
                      Exchange
                    </button>
                  </div>
                </div>
              )}

              {session.metadata.kind === "pubsub" && (
                <div>
                  <div className="field-label">Resource Kind</div>
                  <div className="seg-control">
                    <button
                      type="button"
                      className={`seg-btn ${createKind === "topic" ? "active" : ""}`}
                      onClick={() => setCreateKind("topic")}
                    >
                      Topic
                    </button>
                    <button
                      type="button"
                      className={`seg-btn ${createKind === "subscription" ? "active" : ""}`}
                      onClick={() => setCreateKind("subscription")}
                    >
                      Subscription
                    </button>
                  </div>
                </div>
              )}

              <label>
                <div className="field-label">Name</div>
                <input
                  className="input mono"
                  style={{ width: "100%" }}
                  placeholder={createKind === "exchange" ? "e.g. orders.events" : "e.g. orders"}
                  value={createName}
                  onChange={(e) => setCreateName(e.target.value)}
                />
              </label>

              {session.metadata.kind === "rabbitmq" && createKind === "exchange" && (
                <div>
                  <div className="field-label">Exchange Type</div>
                  <div className="seg-control">
                    {["topic", "direct", "fanout", "headers"].map((t) => (
                      <button
                        key={t}
                        type="button"
                        className={`seg-btn ${createExchangeType === t ? "active" : ""}`}
                        onClick={() => setCreateExchangeType(t)}
                      >
                        {t}
                      </button>
                    ))}
                  </div>
                </div>
              )}

              {session.metadata.kind === "rabbitmq" && (
                <label style={{ display: "flex", alignItems: "center", gap: 6, cursor: "pointer" }}>
                  <input
                    type="checkbox"
                    checked={createDurable}
                    onChange={(e) => setCreateDurable(e.target.checked)}
                  />
                  <span>Durable</span>
                </label>
              )}

              {session.metadata.kind === "kafka" && (
                <label>
                  <div className="field-label">Partitions</div>
                  <input
                    type="number"
                    className="input mono"
                    style={{ width: "100%" }}
                    min={1}
                    value={createPartitions}
                    onChange={(e) => setCreatePartitions(Math.max(1, Number(e.target.value) || 1))}
                  />
                </label>
              )}

              {session.metadata.kind === "nats" && (
                <label>
                  <div className="field-label">Subjects (comma-separated, optional)</div>
                  <input
                    className="input mono"
                    style={{ width: "100%" }}
                    placeholder="Defaults to <name>.*"
                    value={createSubjects}
                    onChange={(e) => setCreateSubjects(e.target.value)}
                  />
                </label>
              )}

              {session.metadata.kind === "pubsub" && createKind === "subscription" && (
                <label>
                  <div className="field-label">Source Topic Name</div>
                  <input
                    className="input mono"
                    style={{ width: "100%" }}
                    placeholder="e.g. orders"
                    value={createPubSubTopic}
                    onChange={(e) => setCreatePubSubTopic(e.target.value)}
                  />
                </label>
              )}

              <div style={{ display: "flex", justifyContent: "flex-end", gap: 8, marginTop: 6 }}>
                <button className="btn" onClick={() => setShowCreate(false)}>
                  Cancel
                </button>
                <button
                  className="btn btn-primary"
                  disabled={creating || !createName.trim()}
                  onClick={async () => {
                    setCreating(true);
                    try {
                      const options: Record<string, unknown> =
                        session.metadata.kind === "rabbitmq"
                          ? createKind === "exchange"
                            ? { durable: createDurable, type: createExchangeType }
                            : { durable: createDurable }
                          : session.metadata.kind === "kafka"
                            ? { partitions: createPartitions }
                            : session.metadata.kind === "nats" && createSubjects.trim()
                              ? {
                                  subjects: createSubjects
                                    .split(",")
                                    .map((s) => s.trim())
                                    .filter(Boolean),
                                }
                              : session.metadata.kind === "pubsub" && createKind === "subscription"
                                ? { topic: createPubSubTopic.trim() }
                                : {};
                      await api.createResource(session.connection_id, {
                        kind: createKind,
                        name: createName.trim(),
                        options,
                      });
                      await loadResources(session.connection_id);
                      setStatus(`Created ${createKind} '${createName.trim()}'`);
                      setShowCreate(false);
                    } catch (e) {
                      setError(extractErrorMessage(e));
                    } finally {
                      setCreating(false);
                    }
                  }}
                >
                  {creating ? "Creating..." : "Create"}
                </button>
              </div>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
