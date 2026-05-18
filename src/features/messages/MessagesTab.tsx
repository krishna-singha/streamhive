import { useEffect, useRef, useState } from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { RefreshCw, Trash2 } from "lucide-react";
import { api } from "../../api/client";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { formatPosition, PayloadInspector } from "../../components/PayloadInspector";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { BrowseStart, ConnectedSessionInfo, Message } from "../../types/streamhive";
import { bytesToUtf8, formatTimestamp } from "../../utils/payload";

export function MessagesTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, selectedResourceId, selectResource, setError, setStatus } = useAppStore();
  const resources = (resourcesByConn[session.connection_id] ?? []).filter((r) => {
    const lower = r.name.toLowerCase();
    const internal =
      Boolean(r.metadata?.internal) ||
      r.name.startsWith("__") ||
      r.name === "_schemas" ||
      r.name.startsWith("_confluent");
    const dlq = [".dlq", "-dlq", "_dlq", ".dead", "-dead", ".dlt"].some((sfx) =>
      lower.endsWith(sfx)
    );
    return (
      !internal &&
      !dlq &&
      r.kind !== "exchange" &&
      !(session.metadata.kind === "pubsub" && r.kind === "topic")
    );
  });
  const effectiveResourceId =
    (selectedResourceId && resources.some((r) => r.id === selectedResourceId)
      ? selectedResourceId
      : resources[0]?.id) ?? null;
  const [messages, setMessages] = useState<Message[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [selectedIdx, setSelectedIdx] = useState<number | null>(null);
  const [bullStatusFilter, setBullStatusFilter] = useState<string>("latest");
  const [confirmClearAll, setConfirmClearAll] = useState(false);
  const [confirmClearCompleted, setConfirmClearCompleted] = useState(false);
  const [startKind, setStartKind] = useState<"earliest" | "latest" | "offset" | "timestamp">("earliest");
  const [partitionFilter, setPartitionFilter] = useState<string>("");
  const [offsetVal, setOffsetVal] = useState("0");
  const [timestampVal, setTimestampVal] = useState("");
  const [loading, setLoading] = useState(false);

  const getMsgState = (m: Message): string | null => {
    const h = m.headers.find((hdr) => hdr.key === "state");
    return h ? bytesToUtf8(h.value) : null;
  };

  const visibleMessages =
    session.metadata.kind !== "bullmq" || bullStatusFilter === "latest"
      ? session.metadata.kind === "bullmq"
        ? [...messages].sort((a, b) => (b.timestamp ?? 0) - (a.timestamp ?? 0))
        : messages
      : messages.filter((m) => getMsgState(m) === bullStatusFilter);

  const parentRef = useRef<HTMLDivElement>(null);
  const rowVirtualizer = useVirtualizer({
    count: visibleMessages.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => 32,
    overscan: 12,
  });

  const browseCap = session.capabilities.browse;

  const fetchPage = async (cursor: string | null, append: boolean) => {
    if (!effectiveResourceId) return;
    setLoading(true);
    try {
      let start: BrowseStart | null = null;
      if (!cursor) {
        if (startKind === "earliest") start = { kind: "earliest" };
        else if (startKind === "latest") start = { kind: "latest" };
        else if (startKind === "offset") {
          start = { kind: "offset", offset: Number(offsetVal) || 0 };
        } else if (startKind === "timestamp") {
          const ms = Date.parse(timestampVal) || Number(timestampVal) || 0;
          start = { kind: "timestamp", timestamp_ms: ms };
        }
      }
      const page = await api.browseMessages(session.connection_id, effectiveResourceId, {
        cursor,
        limit: 100,
        start,
        partition: partitionFilter === "" ? null : Number(partitionFilter),
      });
      setMessages((prev) => (append ? [...prev, ...page.items] : page.items));
      setNextCursor(page.next_cursor ?? null);
      if (!append) setSelectedIdx(page.items.length > 0 ? 0 : null);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (effectiveResourceId) {
      fetchPage(null, false);
    } else {
      setMessages([]);
      setNextCursor(null);
      setSelectedIdx(null);
    }
  }, [session.connection_id, effectiveResourceId]);

  if (!effectiveResourceId) {
    return (
      <div className="empty-state">
        No resources found on this connection. Refresh or create a resource first.
      </div>
    );
  }

  return (
    <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
      <div className="toolbar">
        <select
          className="select mono"
          style={{ maxWidth: 240 }}
          value={effectiveResourceId}
          onChange={(e) => selectResource(e.target.value)}
        >
          {resources.map((r) => (
            <option key={r.id} value={r.id}>
              {r.name}
            </option>
          ))}
        </select>
        <select
          className="select"
          value={startKind}
          onChange={(e) => setStartKind(e.target.value as typeof startKind)}
        >
          <option value="earliest">From Earliest</option>
          <option value="latest">From Latest</option>
          {browseCap?.seek_offset && <option value="offset">From Offset</option>}
          {browseCap?.seek_timestamp && <option value="timestamp">From Timestamp</option>}
        </select>
        {(() => {
          const activeRes = resources.find((r) => r.id === effectiveResourceId);
          const partCount = Number(activeRes?.metadata?.partitions ?? 0);
          if (partCount <= 1) return null;
          return (
            <select
              className="select mono"
              value={partitionFilter}
              onChange={(e) => setPartitionFilter(e.target.value)}
            >
              <option value="">All Partitions</option>
              {Array.from({ length: partCount }, (_, i) => (
                <option key={i} value={String(i)}>
                  Partition {i}
                </option>
              ))}
            </select>
          );
        })()}
        {startKind === "offset" && (
          <input
            className="input mono"
            style={{ width: 90 }}
            value={offsetVal}
            onChange={(e) => setOffsetVal(e.target.value)}
            placeholder="Offset"
          />
        )}
        {startKind === "timestamp" && (
          <input
            className="input mono"
            style={{ width: 190 }}
            value={timestampVal}
            onChange={(e) => setTimestampVal(e.target.value)}
            placeholder="ISO date or epoch ms"
          />
        )}
        <button className="btn btn-primary" onClick={() => fetchPage(null, false)} disabled={loading}>
          <RefreshCw size={13} /> {loading ? "Loading..." : "Browse"}
        </button>
        {nextCursor && (
          <button className="btn" onClick={() => fetchPage(nextCursor, true)} disabled={loading}>
            Load Next Page
          </button>
        )}
        {session.metadata.kind === "bullmq" && !session.read_only && effectiveResourceId && (
          <button
            className="btn"
            onClick={() => setConfirmClearCompleted(true)}
            disabled={loading}
          >
            <Trash2 size={13} /> Clear Completed
          </button>
        )}
        {session.capabilities.resource_purge && !session.read_only && effectiveResourceId && (
          <button
            className="btn btn-danger"
            onClick={() => setConfirmClearAll(true)}
            disabled={loading}
          >
            <Trash2 size={13} /> Clear All
          </button>
        )}
        <span style={{ marginLeft: "auto", color: "var(--text-muted)", fontSize: 12 }}>
          {visibleMessages.length} loaded
        </span>
      </div>

      {session.metadata.kind === "bullmq" && (
        <div
          className="toolbar"
          style={{ paddingTop: 4, paddingBottom: 6, borderTop: "none", gap: 6, flexWrap: "wrap" }}
        >
          <div className="seg-control" style={{ width: "auto" }}>
            {[
              { id: "latest", label: "Latest" },
              { id: "active", label: "Active" },
              { id: "waiting", label: "Waiting" },
              { id: "waiting-children", label: "Waiting Children" },
              { id: "prioritized", label: "Prioritized" },
              { id: "completed", label: "Completed" },
              { id: "failed", label: "Failed" },
              { id: "delayed", label: "Delayed" },
              { id: "paused", label: "Paused" },
            ].map((tab) => {
              const count =
                tab.id === "latest"
                  ? messages.length
                  : messages.filter((m) => getMsgState(m) === tab.id).length;
              return (
                <button
                  key={tab.id}
                  type="button"
                  className={`seg-btn ${bullStatusFilter === tab.id ? "active" : ""}`}
                  onClick={() => {
                    setBullStatusFilter(tab.id);
                    setSelectedIdx(null);
                  }}
                >
                  {tab.label}
                  {count > 0 ? ` (${count})` : ""}
                </button>
              );
            })}
          </div>
        </div>
      )}

      <div className="split-pane">
        <div ref={parentRef} className="table-wrap">
          <div className="msg-row msg-header">
            <span>Timestamp</span>
            <span>Position</span>
            <span>Key</span>
            <span>Payload Preview</span>
          </div>
          <div style={{ height: rowVirtualizer.getTotalSize(), position: "relative" }}>
            {rowVirtualizer.getVirtualItems().map((vRow) => {
              const msg = visibleMessages[vRow.index];
              const preview = bytesToUtf8(msg.payload.slice(0, 160));
              const stateTag = getMsgState(msg);
              const stateClass =
                stateTag === "completed"
                  ? "badge badge-green"
                  : stateTag === "failed"
                    ? "badge badge-red"
                    : stateTag === "waiting" ||
                        stateTag === "delayed" ||
                        stateTag === "paused" ||
                        stateTag === "waiting-children"
                      ? "badge badge-amber"
                      : "badge";
              const canDeleteOne =
                (session.metadata.kind === "bullmq" ||
                  session.metadata.kind === "redis_streams" ||
                  session.metadata.kind === "nats") &&
                !session.read_only &&
                !!msg.id;
              return (
                <div
                  key={vRow.index}
                  className={`msg-row ${selectedIdx === vRow.index ? "selected" : ""}`}
                  style={{
                    position: "absolute",
                    top: 0,
                    left: 0,
                    width: "100%",
                    transform: `translateY(${vRow.start}px)`,
                  }}
                  onClick={() => setSelectedIdx(vRow.index)}
                >
                  <span className="mono truncate" style={{ color: "var(--text-muted)" }}>
                    {formatTimestamp(msg.timestamp)}
                  </span>
                  <span className="mono truncate">{formatPosition(msg.position)}</span>
                  <span className="mono truncate" style={{ color: "var(--accent)" }}>
                    {msg.key ? bytesToUtf8(msg.key) : "—"}
                  </span>
                  <span
                    className="mono truncate"
                    style={{ display: "inline-flex", alignItems: "center", gap: 6, minWidth: 0 }}
                  >
                    {stateTag && (
                      <span className={stateClass} style={{ fontSize: 10, flexShrink: 0 }}>
                        {stateTag}
                      </span>
                    )}
                    <span className="truncate" style={{ flex: 1 }}>
                      {preview}
                    </span>
                    {canDeleteOne && (
                      <button
                        className="btn-icon"
                        title="Delete this job"
                        style={{ flexShrink: 0, color: "var(--red)" }}
                        onClick={async (e) => {
                          e.stopPropagation();
                          if (!msg.id) return;
                          try {
                            await api.deleteMessage(
                              session.connection_id,
                              effectiveResourceId,
                              msg.id
                            );
                            setMessages((prev) => prev.filter((m) => m.id !== msg.id));
                            if (selectedIdx === vRow.index) setSelectedIdx(null);
                            setStatus(`Deleted job '${msg.id}'`);
                          } catch (err) {
                            setError(extractErrorMessage(err));
                          }
                        }}
                      >
                        <Trash2 size={12} />
                      </button>
                    )}
                  </span>
                </div>
              );
            })}
          </div>
        </div>
        <PayloadInspector
          message={selectedIdx !== null ? visibleMessages[selectedIdx] ?? null : null}
        />
      </div>

      {confirmClearCompleted && (
        <ConfirmDialog
          title="Clear Completed Jobs"
          description={`This will remove all completed jobs in '${resources.find((r) => r.id === effectiveResourceId)?.name ?? effectiveResourceId}', keeping waiting, active, and delayed jobs untouched.`}
          confirmLabel="Clear Completed"
          onConfirm={async () => {
            setConfirmClearCompleted(false);
            try {
              await api.deleteMessage(
                session.connection_id,
                effectiveResourceId,
                "state:completed"
              );
              setMessages((prev) =>
                prev.filter((m) => {
                  const st = m.headers.find((h) => h.key === "state");
                  return !st || bytesToUtf8(st.value) !== "completed";
                })
              );
              setSelectedIdx(null);
              setStatus("Cleared completed jobs");
            } catch (err) {
              setError(extractErrorMessage(err));
            }
          }}
          onCancel={() => setConfirmClearCompleted(false)}
        />
      )}

      {confirmClearAll && (
        <ConfirmDialog
          title="Clear All Messages"
          description={`This will purge all messages in '${resources.find((r) => r.id === effectiveResourceId)?.name ?? effectiveResourceId}'.`}
          confirmLabel="Clear All"
          onConfirm={async () => {
            setConfirmClearAll(false);
            try {
              await api.purgeResource(session.connection_id, effectiveResourceId);
              setMessages([]);
              setNextCursor(null);
              setSelectedIdx(null);
              setStatus("Cleared all messages");
            } catch (err) {
              setError(extractErrorMessage(err));
            }
          }}
          onCancel={() => setConfirmClearAll(false)}
        />
      )}
    </div>
  );
}
