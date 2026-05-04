import { useEffect, useState } from "react";
import { RotateCcw, RefreshCw } from "lucide-react";
import { api } from "../../api/client";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { PayloadInspector } from "../../components/PayloadInspector";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type {
  ConnectedSessionInfo,
  FailedItem,
  FailureStoreInfo,
  ItemResult,
} from "../../types/streamhive";
import { bytesToUtf8, formatTimestamp } from "../../utils/payload";

export function FailuresTab({ session }: { session: ConnectedSessionInfo }) {
  const { resourcesByConn, setError, setStatus } = useAppStore();
  const [stores, setStores] = useState<FailureStoreInfo[]>([]);
  const [activeStoreId, setActiveStoreId] = useState<string | null>(null);
  const [targetOverride, setTargetOverride] = useState<string>("");
  const [items, setItems] = useState<FailedItem[]>([]);
  const [selectedIds, setSelectedIds] = useState<Record<string, boolean>>({});
  const [inspected, setInspected] = useState<FailedItem | null>(null);
  const [ratePerSec, setRatePerSec] = useState(10);
  const [deleteSource, setDeleteSource] = useState(true);
  const [showConfirm, setShowConfirm] = useState(false);
  const [retrying, setRetrying] = useState(false);
  const [results, setResults] = useState<ItemResult[] | null>(null);

  const targetChoices = (resourcesByConn[session.connection_id] ?? []).filter(
    (r) =>
      !r.metadata?.internal &&
      !r.name.startsWith("__") &&
      r.name !== "_schemas" &&
      !r.name.startsWith("_confluent")
  );

  const loadStores = async () => {
    try {
      const list = await api.listFailureStores(session.connection_id);
      setStores(list);
      if (list.length > 0 && !activeStoreId) {
        setActiveStoreId(list[0].id);
      }
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  const loadItems = async (storeId: string) => {
    try {
      const page = await api.listFailedItems(session.connection_id, storeId, null, 100);
      setItems(page.items);
      setSelectedIds({});
      setInspected(page.items[0] ?? null);
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  useEffect(() => {
    loadStores();
  }, [session.connection_id]);

  useEffect(() => {
    if (activeStoreId) {
      const st = stores.find((s) => s.id === activeStoreId);
      setTargetOverride(st?.target_resource ?? "");
      loadItems(activeStoreId);
    }
  }, [activeStoreId]);

  const selectedRefs = items
    .filter((i) => selectedIds[i.reference.id])
    .map((i) => i.reference);

  const activeStore = stores.find((s) => s.id === activeStoreId);
  const resolvedTarget = targetOverride || activeStore?.target_resource || null;

  const handleRetry = async () => {
    if (!activeStoreId || selectedRefs.length === 0) return;
    setShowConfirm(false);
    setRetrying(true);
    try {
      const res = await api.retryFailedItems(
        session.connection_id,
        activeStoreId,
        selectedRefs,
        {
          target_override: resolvedTarget,
          delete_source: deleteSource,
          rate_per_sec: ratePerSec,
        }
      );
      setResults(res);
      setStatus(`Retried ${res.length} failed item(s)`);
      await loadItems(activeStoreId);
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setRetrying(false);
    }
  };

  return (
    <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
      <div className="toolbar">
        <select
          className="select"
          value={activeStoreId ?? ""}
          onChange={(e) => setActiveStoreId(e.target.value)}
        >
          {stores.length === 0 ? (
            <option value="">No DLQ stores found</option>
          ) : (
            stores.map((s) => (
              <option key={s.id} value={s.id}>
                {s.name} {s.target_resource ? `→ ${s.target_resource}` : ""}
              </option>
            ))
          )}
        </select>

        {stores.length > 0 && (
          <select
            className="select mono"
            style={{ maxWidth: 200 }}
            value={targetOverride}
            onChange={(e) => setTargetOverride(e.target.value)}
            title="Retry destination"
          >
            <option value="">Target: auto / default</option>
            {targetChoices.map((r) => (
              <option key={r.id} value={r.id}>
                → {r.name}
              </option>
            ))}
          </select>
        )}
        <button
          className="btn"
          onClick={() => activeStoreId && loadItems(activeStoreId)}
        >
          <RefreshCw size={13} /> Refresh
        </button>

        <label style={{ display: "flex", alignItems: "center", gap: 4, fontSize: 12 }}>
          Rate/s:
          <input
            type="number"
            className="input mono"
            style={{ width: 62 }}
            value={ratePerSec}
            min={1}
            max={100}
            onChange={(e) => setRatePerSec(Number(e.target.value) || 10)}
          />
        </label>

        <label style={{ display: "flex", alignItems: "center", gap: 4, fontSize: 12 }}>
          <input
            type="checkbox"
            checked={deleteSource}
            onChange={(e) => setDeleteSource(e.target.checked)}
          />
          Remove source after publish
        </label>

        <button
          className="btn btn-primary"
          disabled={session.read_only || selectedRefs.length === 0 || retrying}
          onClick={() => setShowConfirm(true)}
        >
          <RotateCcw size={13} />
          {retrying ? "Retrying..." : `Retry Selected (${selectedRefs.length})`}
        </button>
      </div>

      {results && (
        <div className="banner" style={{ background: "var(--bg-elevated)" }}>
          <span>
            Retry complete:{" "}
            {results.filter((r) => r.outcome.status === "ok").length} ok,{" "}
            {results.filter((r) => r.outcome.status === "failed").length} failed,{" "}
            {results.filter((r) => r.outcome.status === "unknown").length} unknown
            (at-least-once semantics)
          </span>
          <button className="btn-icon" onClick={() => setResults(null)}>
            ×
          </button>
        </div>
      )}

      <div className="split-pane">
        <div className="table-wrap">
          {stores.length === 0 ? (
            <div className="empty-state">
              No dead-letter stores found. Add a DLQ mapping in Connection settings (e.g. orders.dlq → orders) or create a *.dlq topic.
            </div>
          ) : items.length === 0 ? (
            <div className="empty-state">No failed items in this failure store.</div>
          ) : (
            <>
              <div
                className="msg-row msg-header"
                style={{ gridTemplateColumns: "28px 110px 150px 155px 1fr" }}
              >
                <input
                  type="checkbox"
                  checked={items.length > 0 && selectedRefs.length === items.length}
                  onChange={(e) => {
                    if (e.target.checked) {
                      const all: Record<string, boolean> = {};
                      for (const it of items) all[it.reference.id] = true;
                      setSelectedIds(all);
                    } else {
                      setSelectedIds({});
                    }
                  }}
                />
                <span>ID / Pos</span>
                <span>Reason</span>
                <span>Timestamp</span>
                <span>Payload Preview</span>
              </div>
              {items.map((item) => (
                <div
                  key={item.reference.id}
                  className={`msg-row ${
                    inspected?.reference.id === item.reference.id ? "selected" : ""
                  }`}
                  style={{ gridTemplateColumns: "28px 110px 150px 155px 1fr" }}
                  onClick={() => setInspected(item)}
                >
                  <input
                    type="checkbox"
                    checked={!!selectedIds[item.reference.id]}
                    onClick={(e) => e.stopPropagation()}
                    onChange={(e) =>
                      setSelectedIds((prev) => ({
                        ...prev,
                        [item.reference.id]: e.target.checked,
                      }))
                    }
                  />
                  <span className="mono truncate">{item.reference.id}</span>
                  <span className="truncate" style={{ color: "#fca5a5" }}>
                    {item.reason ?? "—"}
                  </span>
                  <span className="mono truncate" style={{ color: "var(--text-muted)" }}>
                    {formatTimestamp(item.message.timestamp)}
                  </span>
                  <span className="mono truncate">
                    {bytesToUtf8(item.message.payload.slice(0, 120))}
                  </span>
                </div>
              ))}
            </>
          )}
        </div>
        <PayloadInspector message={inspected?.message ?? null} />
      </div>

      {showConfirm && (
        <ConfirmDialog
          title="Confirm Bulk Retry (Dry Run)"
          description={`Source: ${activeStore?.name ?? "—"} → Destination: ${
            resolvedTarget ?? "configured target"
          }. Rate: ${ratePerSec}/s. Semantics: at-least-once (duplicates possible on crash).`}
          confirmLabel={`Retry ${selectedRefs.length} Item(s)`}
          requireText={String(selectedRefs.length)}
          onConfirm={handleRetry}
          onCancel={() => setShowConfirm(false)}
        />
      )}
    </div>
  );
}
