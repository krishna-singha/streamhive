import { useEffect, useMemo, useState } from "react";
import { Copy, FileCode2, Plus, RefreshCw, Search, Trash2 } from "lucide-react";
import { api } from "../../api/client";
import { extractErrorMessage, useAppStore } from "../../stores/useAppStore";
import type {
  ConnectedSessionInfo,
  SchemaDetails,
  SchemaFormat,
  SchemaSummary,
} from "../../types/streamhive";

const SCHEMA_TEMPLATES: Record<SchemaFormat, string> = {
  AVRO: `{
  "type": "record",
  "name": "ExampleEvent",
  "namespace": "com.example",
  "fields": [
    { "name": "id", "type": "string" },
    { "name": "created_at", "type": "long" }
  ]
}`,
  JSON: `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "ExampleEvent",
  "type": "object",
  "properties": {
    "id": { "type": "string" },
    "created_at": { "type": "integer" }
  },
  "required": ["id"]
}`,
  PROTOBUF: `syntax = "proto3";

package example;

message ExampleEvent {
  string id = 1;
  int64 created_at = 2;
}`,
};

function formatSchemaText(raw: string, format: SchemaFormat): string {
  if (format === "PROTOBUF") return raw;
  try {
    return JSON.stringify(JSON.parse(raw), null, 2);
  } catch {
    return raw;
  }
}

export function SchemasTab({ session }: { session: ConnectedSessionInfo }) {
  const { setError, setStatus } = useAppStore();
  const [schemas, setSchemas] = useState<SchemaSummary[]>([]);
  const [selectedSubject, setSelectedSubject] = useState<string | null>(null);
  const [selectedVersion, setSelectedVersion] = useState<number | null>(null);
  const [details, setDetails] = useState<SchemaDetails | null>(null);
  const [filter, setFilter] = useState("");
  const [loading, setLoading] = useState(false);

  const [showRegister, setShowRegister] = useState(false);
  const [regSubject, setRegSubject] = useState("");
  const [regFormat, setRegFormat] = useState<SchemaFormat>("AVRO");
  const [regBody, setRegBody] = useState(SCHEMA_TEMPLATES.AVRO);
  const [regError, setRegError] = useState<string | null>(null);

  const refresh = async () => {
    setLoading(true);
    try {
      const list = await api.listSchemas(session.connection_id);
      setSchemas(list);
      if (list.length > 0 && (!selectedSubject || !list.some((s) => s.subject === selectedSubject))) {
        setSelectedSubject(list[0].subject);
        setSelectedVersion(null);
      } else if (list.length === 0) {
        setSelectedSubject(null);
        setDetails(null);
      }
    } catch (e) {
      setError(extractErrorMessage(e));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    setSelectedSubject(null);
    setDetails(null);
    refresh();
  }, [session.connection_id]);

  useEffect(() => {
    if (!selectedSubject) {
      setDetails(null);
      return;
    }
    api
      .describeSchema(session.connection_id, selectedSubject, selectedVersion)
      .then(setDetails)
      .catch((e) => setError(extractErrorMessage(e)));
  }, [session.connection_id, selectedSubject, selectedVersion]);

  const filtered = useMemo(() => {
    const q = filter.trim().toLowerCase();
    if (!q) return schemas;
    return schemas.filter((s) => s.subject.toLowerCase().includes(q));
  }, [schemas, filter]);

  const activeSummary = schemas.find((s) => s.subject === selectedSubject) ?? null;

  const handleRegister = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!regSubject.trim() || !regBody.trim()) return;
    setRegError(null);
    try {
      const subject = regSubject.trim();
      const res = await api.registerSchema(session.connection_id, {
        subject,
        format: regFormat,
        schema: regBody,
      });
      setStatus(`Registered '${subject}' (id: ${res.id})`);
      setShowRegister(false);
      setRegSubject("");
      setSelectedSubject(subject);
      setSelectedVersion(null);
      await refresh();
    } catch (err) {
      setRegError(extractErrorMessage(err));
    }
  };

  const handleDelete = async (subject: string) => {
    try {
      await api.deleteSchema(session.connection_id, subject);
      setStatus(`Deleted schema subject '${subject}'`);
      setSelectedSubject(null);
      setDetails(null);
      await refresh();
    } catch (err) {
      setError(extractErrorMessage(err));
    }
  };

  const handleCopy = () => {
    if (!details) return;
    navigator.clipboard.writeText(formatSchemaText(details.schema, details.format));
    setStatus(`Copied schema '${details.subject}' v${details.version}`);
  };

  return (
    <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
      <div className="toolbar">
        <div style={{ position: "relative", display: "flex", alignItems: "center" }}>
          <Search
            size={12}
            color="var(--text-dim)"
            style={{ position: "absolute", left: 8, pointerEvents: "none" }}
          />
          <input
            className="input mono"
            style={{ width: 230, paddingLeft: 26 }}
            placeholder="Filter subjects…"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
          />
        </div>
        {!session.read_only && (
          <button
            className="btn btn-primary"
            onClick={() => {
              setRegError(null);
              setShowRegister(true);
            }}
          >
            <Plus size={13} /> Register Schema
          </button>
        )}
        <button className="btn" onClick={refresh} disabled={loading} style={{ marginLeft: "auto" }}>
          <RefreshCw size={13} /> {loading ? "Loading…" : "Refresh"}
        </button>
      </div>

      <div className="split-pane" style={{ gridTemplateColumns: "320px 1fr" }}>
        <div className="table-wrap" style={{ padding: 8 }}>
          {filtered.length === 0 ? (
            <div className="empty-state">
              {loading ? "Loading Schema Registry…" : "No schema subjects found."}
            </div>
          ) : (
            filtered.map((s) => (
              <div
                key={s.subject}
                className={`tree-row ${selectedSubject === s.subject ? "active" : ""}`}
                onClick={() => {
                  setSelectedSubject(s.subject);
                  setSelectedVersion(null);
                }}
              >
                <div className="tree-row-left">
                  <FileCode2 size={13} color="var(--accent)" />
                  <span className="truncate mono" style={{ fontSize: 12 }}>
                    {s.subject}
                  </span>
                </div>
                <div style={{ display: "flex", alignItems: "center", gap: 4 }}>
                  <span className="badge badge-blue" style={{ fontSize: 10 }}>
                    {s.format}
                  </span>
                  <span className="badge" style={{ fontSize: 10 }}>
                    v{s.latest_version}
                  </span>
                </div>
              </div>
            ))
          )}
        </div>

        <div className="inspector-pane" style={{ padding: 14, overflowY: "auto", gap: 12 }}>
          {!details ? (
            <div className="empty-state">Select a subject to inspect its schema definition.</div>
          ) : (
            <>
              <div
                style={{
                  display: "flex",
                  alignItems: "center",
                  justifyContent: "space-between",
                  gap: 10,
                  flexWrap: "wrap",
                }}
              >
                <div>
                  <div className="mono" style={{ fontSize: 14, fontWeight: 600 }}>
                    {details.subject}
                  </div>
                  <div style={{ display: "flex", gap: 6, marginTop: 6, alignItems: "center" }}>
                    <span className="badge badge-blue">{details.format}</span>
                    <span className="badge mono">ID #{details.id}</span>
                    {details.compatibility && (
                      <span className="badge badge-green">{details.compatibility}</span>
                    )}
                  </div>
                </div>
                <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                  {activeSummary && activeSummary.versions.length > 0 && (
                    <select
                      className="select mono"
                      value={selectedVersion ?? details.version}
                      onChange={(e) => setSelectedVersion(Number(e.target.value))}
                    >
                      {activeSummary.versions.map((v) => (
                        <option key={v} value={v}>
                          v{v}
                        </option>
                      ))}
                    </select>
                  )}
                  <button className="btn" onClick={handleCopy}>
                    <Copy size={13} /> Copy
                  </button>
                  {!session.read_only && (
                    <button
                      className="btn btn-danger"
                      onClick={() => handleDelete(details.subject)}
                    >
                      <Trash2 size={13} /> Delete
                    </button>
                  )}
                </div>
              </div>

              <pre
                className="card mono"
                style={{
                  margin: 0,
                  padding: 14,
                  fontSize: 12,
                  lineHeight: 1.5,
                  overflowX: "auto",
                  background: "var(--bg-root)",
                  flex: 1,
                }}
              >
                {formatSchemaText(details.schema, details.format)}
              </pre>
            </>
          )}
        </div>
      </div>

      {showRegister && (
        <div className="modal-backdrop" onClick={() => setShowRegister(false)}>
          <form
            className="modal-card"
            onClick={(e) => e.stopPropagation()}
            onSubmit={handleRegister}
            style={{ display: "flex", flexDirection: "column", gap: 12 }}
          >
            <div style={{ fontSize: 14, fontWeight: 600 }}>Register Schema</div>
            {regError && (
              <div className="banner banner-error" style={{ borderRadius: 6 }}>
                <span>{regError}</span>
              </div>
            )}
            <div>
              <div className="field-label">Subject</div>
              <input
                className="input mono"
                style={{ width: "100%" }}
                placeholder="orders-value"
                value={regSubject}
                onChange={(e) => setRegSubject(e.target.value)}
                required
              />
            </div>
            <div>
              <div className="field-label">Format</div>
              <select
                className="select"
                style={{ width: "100%" }}
                value={regFormat}
                onChange={(e) => {
                  const next = e.target.value as SchemaFormat;
                  const isTemplate = Object.values(SCHEMA_TEMPLATES).includes(regBody.trim()) || !regBody.trim();
                  setRegFormat(next);
                  if (isTemplate) {
                    setRegBody(SCHEMA_TEMPLATES[next]);
                  }
                }}
              >
                <option value="AVRO">AVRO</option>
                <option value="JSON">JSON</option>
                <option value="PROTOBUF">PROTOBUF</option>
              </select>
            </div>
            <div>
              <div
                className="field-label"
                style={{ justifyContent: "space-between", width: "100%" }}
              >
                <span>Schema Definition</span>
                <button
                  type="button"
                  className="btn-icon"
                  style={{ fontSize: 11, padding: "1px 4px" }}
                  onClick={() => setRegBody(SCHEMA_TEMPLATES[regFormat])}
                >
                  Use {regFormat} template
                </button>
              </div>
              <textarea
                className="textarea mono"
                rows={10}
                style={{ width: "100%", fontSize: 12 }}
                value={regBody}
                onChange={(e) => setRegBody(e.target.value)}
                required
              />
            </div>
            <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
              <button type="button" className="btn" onClick={() => setShowRegister(false)}>
                Cancel
              </button>
              <button type="submit" className="btn btn-primary">
                Register
              </button>
            </div>
          </form>
        </div>
      )}
    </div>
  );
}
