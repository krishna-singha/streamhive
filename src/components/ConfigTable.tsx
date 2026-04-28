import { useState } from "react";
import { Check, Edit2, X } from "lucide-react";
import type { ConfigEntry } from "../types/streamhive";
import { ConfirmDialog } from "./ConfirmDialog";

export function ConfigTable({
  configs,
  canEdit,
  placeholder = "Filter configs...",
  onSaveEntry,
}: {
  configs: ConfigEntry[];
  canEdit: boolean;
  placeholder?: string;
  onSaveEntry: (name: string, newValue: string) => Promise<void>;
}) {
  const [filter, setFilter] = useState("");
  const [editingName, setEditingName] = useState<string | null>(null);
  const [draftValue, setDraftValue] = useState("");
  const [pendingConfirm, setPendingConfirm] = useState<{
    name: string;
    oldValue: string;
    newValue: string;
  } | null>(null);
  const [saving, setSaving] = useState(false);

  const filtered = configs.filter(
    (c) =>
      !filter.trim() ||
      c.name.toLowerCase().includes(filter.trim().toLowerCase())
  );

  const startEdit = (c: ConfigEntry) => {
    setEditingName(c.name);
    setDraftValue(c.value ?? "");
  };

  const cancelEdit = () => {
    setEditingName(null);
    setDraftValue("");
  };

  const handleConfirmSave = async () => {
    if (!pendingConfirm) return;
    const { name, newValue } = pendingConfirm;
    setPendingConfirm(null);
    setSaving(true);
    try {
      await onSaveEntry(name, newValue);
      setEditingName(null);
      setDraftValue("");
    } finally {
      setSaving(false);
    }
  };

  return (
    <div>
      <div style={{ marginBottom: 8, display: "flex", alignItems: "center", gap: 8 }}>
        <input
          className="input"
          style={{ width: 250 }}
          placeholder={placeholder}
          value={filter}
          onChange={(e) => setFilter(e.target.value)}
        />
        <span style={{ fontSize: 11, color: "var(--text-muted)" }}>
          {filtered.length} of {configs.length} entries
        </span>
      </div>

      <div
        style={{
          maxHeight: 320,
          overflow: "auto",
          border: "1px solid var(--border)",
          borderRadius: 5,
        }}
      >
        <table style={{ width: "100%", borderCollapse: "collapse", fontSize: 12, tableLayout: "fixed" }}>
          <thead>
            <tr
              style={{
                borderBottom: "1px solid var(--border)",
                color: "var(--text-muted)",
                background: "var(--bg-elevated)",
              }}
            >
              <th style={{ textAlign: "left", padding: "6px 10px", width: "32%" }}>Config Name</th>
              <th style={{ textAlign: "left", padding: "6px 10px", width: "34%" }}>Value</th>
              <th style={{ textAlign: "left", padding: "6px 10px", width: "16%" }}>Source</th>
              <th style={{ textAlign: "right", padding: "6px 10px", width: "18%" }}>Action</th>
            </tr>
          </thead>
          <tbody>
            {filtered.map((c) => {
              const isEditing = editingName === c.name;
              const editable = canEdit && !c.is_read_only && !c.is_sensitive;
              return (
                <tr key={c.name} style={{ borderBottom: "1px solid var(--border)" }}>
                  <td className="mono" style={{ padding: "6px 10px", overflowWrap: "anywhere" }}>
                    {c.name}
                  </td>
                  <td style={{ padding: "5px 10px", overflowWrap: "anywhere" }}>
                    {isEditing ? (
                      <input
                        className="input mono"
                        style={{ width: "100%", padding: "3px 6px" }}
                        value={draftValue}
                        onChange={(e) => setDraftValue(e.target.value)}
                        autoFocus
                      />
                    ) : (
                      <span className="mono" style={{ color: "var(--text-muted)" }}>
                        {c.value ?? "—"}
                      </span>
                    )}
                  </td>
                  <td
                    className="mono"
                    style={{ padding: "6px 10px", color: "var(--text-muted)", fontSize: 11 }}
                  >
                    {c.source} {c.is_read_only ? "(read-only)" : ""}
                  </td>
                  <td style={{ padding: "5px 10px", textAlign: "right", whiteSpace: "nowrap" }}>
                    {isEditing ? (
                      <div style={{ display: "inline-flex", gap: 4 }}>
                        <button
                          className="btn btn-primary"
                          disabled={saving}
                          onClick={() =>
                            setPendingConfirm({
                              name: c.name,
                              oldValue: c.value ?? "—",
                              newValue: draftValue,
                            })
                          }
                        >
                          <Check size={12} /> Confirm
                        </button>
                        <button className="btn" disabled={saving} onClick={cancelEdit}>
                          <X size={12} /> Cancel
                        </button>
                      </div>
                    ) : editable ? (
                      <button className="btn" onClick={() => startEdit(c)}>
                        <Edit2 size={12} /> Edit
                      </button>
                    ) : (
                      <span style={{ fontSize: 11, color: "var(--text-dim)" }}>Locked</span>
                    )}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>

      {pendingConfirm && (
        <ConfirmDialog
          title={`Update '${pendingConfirm.name}'`}
          description={`Change value from '${pendingConfirm.oldValue}' to '${pendingConfirm.newValue}'?`}
          confirmLabel="Confirm Update"
          danger={false}
          onConfirm={handleConfirmSave}
          onCancel={() => setPendingConfirm(null)}
        />
      )}
    </div>
  );
}
