import { useEffect, useState } from "react";
import { api } from "../api/client";
import { extractErrorMessage, useAppStore } from "../stores/useAppStore";
import type {
  ConnectionFile,
  Environment,
  FailureMapping,
} from "../types/streamhive";

const ENVIRONMENTS: Environment[] = [
  "local",
  "development",
  "test",
  "staging",
  "production",
  "custom",
];

export function ConnectionModal() {
  const {
    descriptors,
    editingConnectionId,
    closeConnectionModal,
    refreshConnections,
    setError,
    setStatus,
  } = useAppStore();

  const [name, setName] = useState("Local Demo");
  const [folder, setFolder] = useState("");
  const [connectorType, setConnectorType] = useState(
    descriptors[0]?.kind ?? "fake"
  );
  const [environment, setEnvironment] = useState<Environment>("local");
  const [readOnly, setReadOnly] = useState(false);
  const [allowSideEffectReads, setAllowSideEffectReads] = useState(false);
  const [config, setConfig] = useState<Record<string, unknown>>({});
  const [stringListText, setStringListText] = useState<Record<string, string>>({});
  const [secrets, setSecrets] = useState<Record<string, string>>({});
  const [failureMappings, setFailureMappings] = useState<FailureMapping[]>([]);
  const [existingFile, setExistingFile] = useState<ConnectionFile | null>(null);
  const [expectedHash, setExpectedHash] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  const activeDesc = descriptors.find((d) => d.kind === connectorType);

  useEffect(() => {
    if (!editingConnectionId) {
      const defaults: Record<string, unknown> = {};
      for (const f of activeDesc?.config_schema.fields ?? []) {
        if (f.default_value !== undefined) {
          defaults[f.key] = f.default_value;
        }
      }
      setStringListText({});
      setConfig(defaults);
      return;
    }
    api
      .loadConnection(editingConnectionId)
      .then((res) => {
        setExistingFile(res.connection);
        setExpectedHash(res.file_hash);
        setName(res.connection.name);
        setFolder(res.connection.folder ?? "");
        setConnectorType(res.connection.type);
        setEnvironment(res.connection.environment);
        setReadOnly(res.connection.read_only);
        setAllowSideEffectReads(res.connection.allow_side_effect_reads);
        setConfig(res.connection.config);
        setFailureMappings(res.connection.failure_mappings ?? []);
      })
      .catch((e) => setError(extractErrorMessage(e)));
  }, [editingConnectionId, connectorType, descriptors]);

  const handleSave = async () => {
    setSaving(true);
    try {
      const conn: ConnectionFile = {
        version: 1,
        id: existingFile?.id ?? crypto.randomUUID(),
        name: name.trim() || "Untitled Connection",
        folder: folder.trim() ? folder.trim() : null,
        type: connectorType,
        environment,
        read_only: readOnly,
        allow_side_effect_reads: allowSideEffectReads,
        config,
        failure_mappings: failureMappings.filter(
          (m) => m.source.trim() && m.target.trim()
        ),
        secret_fields: existingFile?.secret_fields ?? [],
      };
      await api.saveConnection({
        connection: conn,
        secrets,
        expected_hash: expectedHash,
      });
      await refreshConnections();
      setStatus(`Saved connection '${conn.name}'`);
      closeConnectionModal();
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setSaving(false);
    }
  };

  return (
    <div className="modal-backdrop">
      <div className="modal-card">
        <div
          style={{
            display: "flex",
            justifyContent: "space-between",
            alignItems: "center",
            marginBottom: 12,
          }}
        >
          <h3 style={{ margin: 0, fontSize: 15 }}>
            {editingConnectionId ? "Edit Connection" : "New Connection"}
          </h3>
          <button className="btn-icon" onClick={closeConnectionModal}>
            ×
          </button>
        </div>

        <div style={{ display: "flex", flexDirection: "column", gap: 10 }}>
          <label>
            <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 3 }}>
              Connector Type
            </div>
            <select
              className="select"
              style={{ width: "100%" }}
              value={connectorType}
              disabled={!!editingConnectionId}
              onChange={(e) => setConnectorType(e.target.value)}
            >
              {descriptors.map((d) => (
                <option key={d.kind} value={d.kind}>
                  {d.display_name} ({d.kind})
                </option>
              ))}
            </select>
          </label>

          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 8 }}>
            <label>
              <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 3 }}>
                Name
              </div>
              <input
                className="input"
                style={{ width: "100%" }}
                value={name}
                onChange={(e) => setName(e.target.value)}
              />
            </label>
            <label>
              <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 3 }}>
                Folder (optional)
              </div>
              <input
                className="input"
                style={{ width: "100%" }}
                placeholder="e.g. local or prod"
                value={folder}
                onChange={(e) => setFolder(e.target.value)}
              />
            </label>
          </div>

          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 8 }}>
            <label>
              <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 3 }}>
                Environment
              </div>
              <select
                className="select"
                style={{ width: "100%" }}
                value={environment}
                onChange={(e) => setEnvironment(e.target.value as Environment)}
              >
                {ENVIRONMENTS.map((env) => (
                  <option key={env} value={env}>
                    {env}
                  </option>
                ))}
              </select>
            </label>
            <div style={{ display: "flex", flexDirection: "column", justifyContent: "flex-end", gap: 4 }}>
              <label style={{ display: "flex", alignItems: "center", gap: 6 }}>
                <input
                  type="checkbox"
                  checked={readOnly}
                  onChange={(e) => setReadOnly(e.target.checked)}
                />
                <span>Read-only mode (enforced in Rust)</span>
              </label>
              <label style={{ display: "flex", alignItems: "center", gap: 6 }}>
                <input
                  type="checkbox"
                  checked={allowSideEffectReads}
                  onChange={(e) => setAllowSideEffectReads(e.target.checked)}
                />
                <span>Allow side-effectful reads</span>
              </label>
            </div>
          </div>

          <hr style={{ border: "none", borderTop: "1px solid var(--border)", width: "100%" }} />

          {(activeDesc?.config_schema.fields ?? []).map((field) => {
            if (field.kind === "secret") {
              return (
                <label key={field.key}>
                  <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 3 }}>
                    {field.label} (stored in OS keyring)
                  </div>
                  <input
                    type="password"
                    className="input"
                    style={{ width: "100%" }}
                    placeholder="Leave blank to keep existing"
                    value={secrets[field.key] ?? ""}
                    onChange={(e) =>
                      setSecrets((s) => ({ ...s, [field.key]: e.target.value }))
                    }
                  />
                </label>
              );
            }
            if (field.kind === "boolean") {
              return (
                <label
                  key={field.key}
                  style={{ display: "flex", alignItems: "center", gap: 6 }}
                >
                  <input
                    type="checkbox"
                    checked={Boolean(config[field.key] ?? field.default_value)}
                    onChange={(e) =>
                      setConfig((c) => ({ ...c, [field.key]: e.target.checked }))
                    }
                  />
                  <span>{field.label}</span>
                </label>
              );
            }
            if (field.kind === "select") {
              return (
                <label key={field.key}>
                  <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 3 }}>
                    {field.label}
                  </div>
                  <select
                    className="select"
                    style={{ width: "100%" }}
                    value={String(config[field.key] ?? field.default_value ?? "")}
                    onChange={(e) =>
                      setConfig((c) => ({ ...c, [field.key]: e.target.value }))
                    }
                  >
                    {(field.options ?? []).map((opt) => (
                      <option key={opt} value={opt}>
                        {opt}
                      </option>
                    ))}
                  </select>
                </label>
              );
            }
            if (field.kind === "string_list") {
              const rawVal =
                stringListText[field.key] ??
                (Array.isArray(config[field.key])
                  ? (config[field.key] as string[]).join(", ")
                  : String(config[field.key] ?? ""));
              return (
                <label key={field.key}>
                  <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 3 }}>
                    {field.label} (comma-separated)
                  </div>
                  <input
                    className="input mono"
                    style={{ width: "100%" }}
                    placeholder={field.placeholder ?? ""}
                    value={rawVal}
                    onChange={(e) => {
                      const text = e.target.value;
                      setStringListText((prev) => ({ ...prev, [field.key]: text }));
                      setConfig((c) => ({
                        ...c,
                        [field.key]: text
                          .split(",")
                          .map((s) => s.trim())
                          .filter(Boolean),
                      }));
                    }}
                  />
                </label>
              );
            }
            return (
              <label key={field.key}>
                <div style={{ fontSize: 11, color: "var(--text-muted)", marginBottom: 3 }}>
                  {field.label}
                </div>
                <input
                  type={field.kind === "number" ? "number" : "text"}
                  className="input"
                  style={{ width: "100%" }}
                  placeholder={field.placeholder ?? ""}
                  value={String(config[field.key] ?? field.default_value ?? "")}
                  onChange={(e) =>
                    setConfig((c) => ({
                      ...c,
                      [field.key]:
                        field.kind === "number"
                          ? Number(e.target.value)
                          : e.target.value,
                    }))
                  }
                />
              </label>
            );
          })}

          <hr style={{ border: "none", borderTop: "1px solid var(--border)", width: "100%" }} />

          <div>
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 6 }}>
              <span style={{ fontSize: 11, color: "var(--text-muted)" }}>
                Dead-Letter Mappings (Source DLQ → Target)
              </span>
              <button
                type="button"
                className="btn"
                onClick={() =>
                  setFailureMappings((prev) => [...prev, { source: "", target: "" }])
                }
              >
                + Add Mapping
              </button>
            </div>
            {failureMappings.map((m, idx) => (
              <div
                key={idx}
                style={{ display: "grid", gridTemplateColumns: "1fr 1fr 28px", gap: 6, marginBottom: 6 }}
              >
                <input
                  className="input mono"
                  placeholder="orders.dlq"
                  value={m.source}
                  onChange={(e) =>
                    setFailureMappings((prev) =>
                      prev.map((item, i) =>
                        i === idx ? { ...item, source: e.target.value } : item
                      )
                    )
                  }
                />
                <input
                  className="input mono"
                  placeholder="orders"
                  value={m.target}
                  onChange={(e) =>
                    setFailureMappings((prev) =>
                      prev.map((item, i) =>
                        i === idx ? { ...item, target: e.target.value } : item
                      )
                    )
                  }
                />
                <button
                  type="button"
                  className="btn-icon"
                  onClick={() =>
                    setFailureMappings((prev) => prev.filter((_, i) => i !== idx))
                  }
                >
                  ×
                </button>
              </div>
            ))}
          </div>

          <div style={{ display: "flex", justifyContent: "flex-end", gap: 8, marginTop: 8 }}>
            <button className="btn" onClick={closeConnectionModal}>
              Cancel
            </button>
            <button
              className="btn btn-primary"
              disabled={saving}
              onClick={handleSave}
            >
              {saving ? "Saving..." : "Save Connection"}
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}
