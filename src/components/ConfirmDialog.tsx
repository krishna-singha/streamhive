import { useState } from "react";

export function ConfirmDialog({
  title,
  description,
  confirmLabel = "Confirm",
  requireText,
  danger = true,
  onConfirm,
  onCancel,
}: {
  title: string;
  description: string;
  confirmLabel?: string;
  requireText?: string;
  danger?: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}) {
  const [typed, setTyped] = useState("");
  const canConfirm = !requireText || typed.trim() === requireText;

  return (
    <div className="modal-backdrop">
      <div className="modal-card" style={{ width: 430 }}>
        <h3 style={{ margin: "0 0 8px 0", fontSize: 15 }}>{title}</h3>
        <p style={{ margin: "0 0 12px 0", color: "var(--text-muted)" }}>
          {description}
        </p>
        {requireText && (
          <div style={{ marginBottom: 12 }}>
            <div style={{ fontSize: 12, marginBottom: 4 }}>
              Type <code className="mono">{requireText}</code> to confirm:
            </div>
            <input
              className="input mono"
              style={{ width: "100%" }}
              value={typed}
              onChange={(e) => setTyped(e.target.value)}
              autoFocus
            />
          </div>
        )}
        <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
          <button className="btn" onClick={onCancel}>
            Cancel
          </button>
          <button
            className={`btn ${danger ? "btn-danger" : "btn-primary"}`}
            disabled={!canConfirm}
            onClick={onConfirm}
          >
            {confirmLabel}
          </button>
        </div>
      </div>
    </div>
  );
}
