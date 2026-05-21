import { useEffect, useRef, useState } from "react";
import { useVirtualizer } from "@tanstack/react-virtual";
import { Play, Pause, Square, Trash2, AlertTriangle } from "lucide-react";
import { api } from "../../api/client";
import { formatPosition, PayloadInspector } from "../../components/PayloadInspector";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type { ConnectedSessionInfo, Message, StartPoint, StartPointKind } from "../../types/streamhive";
import { bytesToUtf8, formatTimestamp } from "../../utils/payload";

const RING_BUFFER_CAP = 5000;

export function TailTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, selectedResourceId, selectResource, setError } = useAppStore();
  const resources = resourcesByConn[session.connection_id] ?? [];
  const effectiveResourceId =
    (selectedResourceId && resources.some((r) => r.id === selectedResourceId)
      ? selectedResourceId
      : resources.find((r) => !r.metadata?.internal && !r.name.startsWith("__"))?.id ??
        resources[0]?.id) ?? null;
  const tailCap = session.capabilities.tail;
  const startPoints = tailCap?.start_points ?? ["latest"];

  const [startKind, setStartKind] = useState<StartPointKind>(startPoints[0] ?? "latest");
  const [partitionFilter, setPartitionFilter] = useState<string>("");
  const [startArg, setStartArg] = useState("");
  const [payloadFilter, setPayloadFilter] = useState("");
  const [keyFilter, setKeyFilter] = useState("");
  const [eventFilter, setEventFilter] = useState<string>("all");
  const [customNatsSubject, setCustomNatsSubject] = useState(">");
  const [tailId, setTailId] = useState<string | null>(null);
  const [paused, setPaused] = useState(false);
  const [droppedWhilePaused, setDroppedWhilePaused] = useState(0);
  const [messages, setMessages] = useState<Message[]>([]);
  const [selectedIdx, setSelectedIdx] = useState<number | null>(null);

  const pausedRef = useRef(paused);
  pausedRef.current = paused;
  const tailIdRef = useRef(tailId);
  tailIdRef.current = tailId;

  const getEventTag = (msg: Message): string | null => {
    const h = msg.headers.find((hdr) => hdr.key === "event");
    return h ? bytesToUtf8(h.value) : null;
  };

  const eventBadgeClass = (ev: string) => {
    if (ev === "completed") return "badge badge-green";
    if (ev === "failed" || ev === "error") return "badge badge-red";
    if (ev === "waiting" || ev === "delayed" || ev === "paused") return "badge badge-amber";
    return "badge";
  };

  const visibleMessages =
    eventFilter === "all"
      ? messages
      : messages.filter((m) => getEventTag(m) === eventFilter);

  const parentRef = useRef<HTMLDivElement>(null);
  const rowVirtualizer = useVirtualizer({
    count: visibleMessages.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => 32,
    overscan: 12,
  });

  useEffect(() => {
    setTailId(null);
    setMessages([]);
    setSelectedIdx(null);
    return () => {
      if (tailIdRef.current) {
        api.stopTail(tailIdRef.current).catch(() => {});
      }
    };
  }, [session.connection_id, effectiveResourceId]);

  const isNats = session.metadata.kind === "nats";
  const tailSource =
    effectiveResourceId ?? (isNats ? `subject:${customNatsSubject.trim() || ">"}` : null);

  if (!tailSource) {
    return (
      <div className="empty-state">
        No resources found on this connection. Refresh or create a resource first.
      </div>
    );
  }

  const buildStartPoint = (): StartPoint => {
    switch (startKind) {
      case "earliest":
        return { kind: "earliest" };
      case "offset":
        return { kind: "offset", value: startArg || "0" };
      case "sequence":
        return { kind: "sequence", value: Number(startArg) || 0 };
      case "stream_id":
        return { kind: "stream_id", value: startArg || "0-0" };
      case "timestamp":
        return {
          kind: "timestamp",
          timestamp_ms: Date.parse(startArg) || Number(startArg) || Date.now(),
        };
      default:
        return { kind: "latest" };
    }
  };

  const handleStart = async () => {
    try {
      setDroppedWhilePaused(0);
      const id = await api.startTail(
        session.connection_id,
        tailSource,
        {
          start: buildStartPoint(),
          partition: partitionFilter === "" ? null : Number(partitionFilter),
          filter: {
            key_contains: keyFilter || undefined,
            payload_contains: payloadFilter || undefined,
          },
        },
        (ev) => {
          if (ev.kind === "messages") {
            if (pausedRef.current) {
              setDroppedWhilePaused((d) => d + ev.messages.length);
              return;
            }
            setMessages((prev) => {
              const combined = [...prev, ...ev.messages];
              if (combined.length > RING_BUFFER_CAP) {
                return combined.slice(combined.length - RING_BUFFER_CAP);
              }
              return combined;
            });
          } else if (ev.kind === "ended") {
            setTailId(null);
          } else if (ev.kind === "warning") {
            setError(ev.message);
          }
        }
      );
      setTailId(id);
      setPaused(false);
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  const handleStop = async () => {
    if (!tailId) return;
    await api.stopTail(tailId);
    setTailId(null);
    setPaused(false);
  };

  return (
    <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
      {tailCap?.mode === "receive_affects_delivery" && (
        <div className="banner banner-warn">
          <span style={{ display: "flex", alignItems: "center", gap: 6 }}>
            <AlertTriangle size={14} />
            Live tail on this connector receives messages and may affect delivery state.
          </span>
        </div>
      )}

      <div className="toolbar">
        {resources.length > 0 ? (
          <select
            className="select mono"
            style={{ maxWidth: 220 }}
            disabled={!!tailId}
            value={effectiveResourceId ?? ""}
            onChange={(e) => selectResource(e.target.value)}
          >
            {resources.map((r) => (
              <option key={r.id} value={r.id}>
                {r.name}
              </option>
            ))}
          </select>
        ) : (
          <input
            className="input mono"
            style={{ width: 190 }}
            disabled={!!tailId}
            value={customNatsSubject}
            onChange={(e) => setCustomNatsSubject(e.target.value)}
            placeholder="Core subject (e.g. > or orders.*)"
          />
        )}
        <span className="badge badge-blue">Mode: {tailCap?.mode ?? "read_only"}</span>
        <select
          className="select"
          value={startKind}
          disabled={!!tailId}
          onChange={(e) => setStartKind(e.target.value as StartPointKind)}
        >
          {startPoints.map((sp) => (
            <option key={sp} value={sp}>
              Start: {sp}
            </option>
          ))}
        </select>
        {tailCap?.partitions &&
          (() => {
            const activeRes = resources.find((r) => r.id === effectiveResourceId);
            const partCount = Number(activeRes?.metadata?.partitions ?? 0);
            if (partCount <= 1) return null;
            return (
              <select
                className="select mono"
                disabled={!!tailId}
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
        {(startKind === "offset" ||
          startKind === "sequence" ||
          startKind === "stream_id" ||
          startKind === "timestamp") && (
          <input
            className="input mono"
            style={{ width: 150 }}
            disabled={!!tailId}
            value={startArg}
            onChange={(e) => setStartArg(e.target.value)}
            placeholder={startKind}
          />
        )}
        <input
          className="input"
          style={{ width: 130 }}
          disabled={!!tailId}
          value={keyFilter}
          onChange={(e) => setKeyFilter(e.target.value)}
          placeholder="Key contains..."
        />
        <input
          className="input"
          style={{ width: 170 }}
          disabled={!!tailId}
          value={payloadFilter}
          onChange={(e) => setPayloadFilter(e.target.value)}
          placeholder="Payload contains..."
        />

        {!tailId ? (
          <button className="btn btn-primary" onClick={handleStart}>
            <Play size={13} /> Start Tail
          </button>
        ) : (
          <>
            <button className="btn" onClick={() => setPaused((p) => !p)}>
              <Pause size={13} /> {paused ? "Resume" : "Pause"}
            </button>
            <button className="btn btn-danger" onClick={handleStop}>
              <Square size={13} /> Stop
            </button>
          </>
        )}
        <button className="btn" onClick={() => setMessages([])}>
          <Trash2 size={13} /> Clear
        </button>

        {session.metadata.kind === "bullmq" && (
          <div className="seg-control" style={{ width: "auto" }}>
            {["all", "added", "waiting", "active", "completed", "failed"].map((ev) => (
              <button
                key={ev}
                type="button"
                className={`seg-btn ${eventFilter === ev ? "active" : ""}`}
                onClick={() => {
                  setEventFilter(ev);
                  setSelectedIdx(null);
                }}
              >
                {ev === "all" ? "All" : ev}
              </button>
            ))}
          </div>
        )}

        <span style={{ marginLeft: "auto", fontSize: 12, color: "var(--text-muted)" }}>
          {visibleMessages.length} / {RING_BUFFER_CAP}
          {droppedWhilePaused > 0 ? ` (${droppedWhilePaused} dropped while paused)` : ""}
        </span>
      </div>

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
              const evTag = getEventTag(msg);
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
                    {evTag && (
                      <span className={eventBadgeClass(evTag)} style={{ fontSize: 10, flexShrink: 0 }}>
                        {evTag}
                      </span>
                    )}
                    <span className="truncate">{bytesToUtf8(msg.payload.slice(0, 160))}</span>
                  </span>
                </div>
              );
            })}
          </div>
        </div>
        <PayloadInspector message={selectedIdx !== null ? visibleMessages[selectedIdx] ?? null : null} />
      </div>
    </div>
  );
}
