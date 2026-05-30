import { useEffect, useState } from "react";
import {
  ChevronDown,
  ChevronRight,
  Eye,
  EyeOff,
  Lock,
  Shield,
  ShieldAlert,
  ShieldCheck,
  X,
} from "lucide-react";
import { api } from "../api/client";
import { extractErrorMessage, useAppStore } from "../stores/useAppStore";
import type {
  ConfigField,
  ConnectionFile,
  Environment,
  FailureMapping,
} from "../types/streamhive";

const ENVIRONMENTS: { value: Environment; label: string; color: string }[] = [
  { value: "local", label: "Local", color: "#3b82f6" },
  { value: "development", label: "Development", color: "#22c55e" },
  { value: "test", label: "Test", color: "#a855f7" },
  { value: "staging", label: "Staging", color: "#f59e0b" },
  { value: "production", label: "Production", color: "#ef4444" },
  { value: "custom", label: "Custom", color: "#64748b" },
];

const CONNECTOR_BADGES: Record<string, string> = {
  kafka: "Streaming",
  rabbitmq: "AMQP",
  redis_streams: "Redis",
  bullmq: "Queue",
  sidekiq: "Jobs",
  nats: "JetStream",
  sqs: "AWS",
  pubsub: "GCP",
};

const KAFKA_PROTOCOL_INFO: Record<string, { label: string; hint: string; encrypted: boolean; sasl: boolean }> = {
  PLAINTEXT: { label: "PLAINTEXT", hint: "Unencrypted connection without authentication", encrypted: false, sasl: false },
  SSL: { label: "SSL / TLS", hint: "Encrypted TLS transport without SASL", encrypted: true, sasl: false },
  SASL_PLAINTEXT: { label: "SASL_PLAINTEXT", hint: "SASL authentication over unencrypted TCP", encrypted: false, sasl: true },
  SASL_SSL: { label: "SASL_SSL", hint: "SASL authentication over encrypted TLS", encrypted: true, sasl: true },
};

const SECURITY_KEYS = new Set([
  "security_protocol",
  "sasl_mechanism",
  "tls",
  "username",
  "password",
  "token",
  "access_token",
]);

function capEnv(env: Environment): string {
  return env.charAt(0).toUpperCase() + env.slice(1);
}

function rewriteScheme(urls: string[], from: string, to: string, fromPort?: string, toPort?: string): string[] {
  return urls.map((raw) => {
    let u = raw.trim();
    if (u.startsWith(from)) {
      u = to + u.slice(from.length);
    } else if (!u.includes("://")) {
      u = to + u;
    }
    if (fromPort && toPort && u.endsWith(fromPort)) {
      u = u.slice(0, -fromPort.length) + toPort;
    }
    return u;
  });
}

export function ConnectionModal() {
  const {
    descriptors,
    editingConnectionId,
    closeConnectionModal,
    refreshConnections,
    setError,
    setStatus,
  } = useAppStore();

  const realDescriptors = descriptors;

  const [connectorType, setConnectorType] = useState(
    realDescriptors[0]?.kind ?? "kafka"
  );
  const [environment, setEnvironment] = useState<Environment>("local");
  const [name, setName] = useState("");
  const [nameTouched, setNameTouched] = useState(false);
  const [readOnly, setReadOnly] = useState(false);
  const [allowSideEffectReads, setAllowSideEffectReads] = useState(false);
  const [config, setConfig] = useState<Record<string, unknown>>({});
  const [stringListText, setStringListText] = useState<Record<string, string>>({});
  const [secrets, setSecrets] = useState<Record<string, string>>({});
  const [showSecrets, setShowSecrets] = useState<Record<string, boolean>>({});
  const [failureMappings, setFailureMappings] = useState<FailureMapping[]>([]);
  const [showMappings, setShowMappings] = useState(false);
  const [existingFile, setExistingFile] = useState<ConnectionFile | null>(null);
  const [expectedHash, setExpectedHash] = useState<string | null>(null);
  const [formError, setFormError] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  const activeDesc = realDescriptors.find((d) => d.kind === connectorType);

  useEffect(() => {
    if (!editingConnectionId && !realDescriptors.some((d) => d.kind === connectorType)) {
      if (realDescriptors[0]) {
        setConnectorType(realDescriptors[0].kind);
      }
    }
  }, [realDescriptors, connectorType, editingConnectionId]);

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
      setFormError(null);
      return;
    }
    api
      .loadConnection(editingConnectionId)
      .then((res) => {
        setExistingFile(res.connection);
        setExpectedHash(res.file_hash);
        setName(res.connection.name);
        setNameTouched(true);
        setConnectorType(res.connection.type);
        setEnvironment(res.connection.environment);
        setReadOnly(res.connection.read_only);
        setAllowSideEffectReads(res.connection.allow_side_effect_reads);
        setConfig(res.connection.config);
        const mappings = res.connection.failure_mappings ?? [];
        setFailureMappings(mappings);
        setShowMappings(mappings.length > 0);
      })
      .catch((e) => setError(extractErrorMessage(e)));
  }, [editingConnectionId, connectorType, realDescriptors]);

  useEffect(() => {
    if (!editingConnectionId && !nameTouched && activeDesc) {
      setName(`${capEnv(environment)} ${activeDesc.display_name}`);
    }
  }, [editingConnectionId, nameTouched, environment, activeDesc]);

  const getStringList = (key: string): string[] => {
    const val = config[key];
    if (Array.isArray(val)) return val.map(String);
    if (typeof val === "string") {
      return val.split(",").map((s) => s.trim()).filter(Boolean);
    }
    return [];
  };

  const setStringList = (key: string, list: string[]) => {
    setStringListText((prev) => ({ ...prev, [key]: list.join(", ") }));
    setConfig((c) => ({ ...c, [key]: list }));
  };

  const handleSave = async () => {
    setFormError(null);
    const fields = activeDesc?.config_schema.fields ?? [];
    for (const f of fields) {
      if (!f.required) continue;
      if (f.kind === "string_list" && getStringList(f.key).length === 0) {
        setFormError(`${f.label} requires at least one value.`);
        return;
      }
      if (f.kind === "text" && !String(config[f.key] ?? "").trim()) {
        setFormError(`${f.label} is required.`);
        return;
      }
    }

    setSaving(true);
    try {
      const conn: ConnectionFile = {
        version: 1,
        id: existingFile?.id ?? crypto.randomUUID(),
        name: name.trim() || `${capEnv(environment)} ${activeDesc?.display_name ?? "Connection"}`,
        folder: null,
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
      setFormError(extractErrorMessage(e));
    } finally {
      setSaving(false);
    }
  };

  const fields = activeDesc?.config_schema.fields ?? [];
  const fieldByKey = (key: string) => fields.find((f) => f.key === key);

  const renderField = (field: ConfigField) => {
    if (field.kind === "secret") {
      const visible = !!showSecrets[field.key];
      return (
        <label key={field.key}>
          <div className="field-label">
            <span>{field.label}</span>
            <span style={{ color: "var(--text-dim)" }}>(OS keyring)</span>
          </div>
          <div className="secret-input-wrap">
            <input
              type={visible ? "text" : "password"}
              className="input"
              placeholder={editingConnectionId ? "Leave blank to keep existing" : "Enter secret"}
              value={secrets[field.key] ?? ""}
              onChange={(e) =>
                setSecrets((s) => ({ ...s, [field.key]: e.target.value }))
              }
            />
            <button
              type="button"
              className="secret-toggle-btn"
              onClick={() =>
                setShowSecrets((prev) => ({ ...prev, [field.key]: !prev[field.key] }))
              }
              title={visible ? "Hide" : "Show"}
            >
              {visible ? <EyeOff size={13} /> : <Eye size={13} />}
            </button>
          </div>
          {field.help && <div className="field-help">{field.help}</div>}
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
          <div className="field-label">
            <span>{field.label}</span>
            {field.required && <span style={{ color: "var(--red)" }}>*</span>}
            <span style={{ color: "var(--text-dim)" }}>(comma-separated)</span>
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
          {field.help && <div className="field-help">{field.help}</div>}
        </label>
      );
    }

    if (field.kind === "select") {
      return (
        <label key={field.key}>
          <div className="field-label">
            <span>{field.label}</span>
            {field.required && <span style={{ color: "var(--red)" }}>*</span>}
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
          {field.help && <div className="field-help">{field.help}</div>}
        </label>
      );
    }

    if (field.kind === "boolean") {
      return (
        <label
          key={field.key}
          style={{ display: "flex", alignItems: "center", gap: 8, cursor: "pointer" }}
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

    return (
      <label key={field.key}>
        <div className="field-label">
          <span>{field.label}</span>
          {field.required && <span style={{ color: "var(--red)" }}>*</span>}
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
        {field.help && <div className="field-help">{field.help}</div>}
      </label>
    );
  };

  const isRedis =
    connectorType === "redis_streams" ||
    connectorType === "bullmq" ||
    connectorType === "sidekiq";

  const redisMode = String(config.mode ?? "standalone");
  const kafkaProtocol = String(config.security_protocol ?? "PLAINTEXT");
  const kafkaProtoMeta = KAFKA_PROTOCOL_INFO[kafkaProtocol] ?? KAFKA_PROTOCOL_INFO.PLAINTEXT;
  const kafkaSaslMech = String(config.sasl_mechanism ?? "PLAIN");

  const rabbitUrls = getStringList("amqp_urls");
  const rabbitTls = rabbitUrls.some((u) => u.startsWith("amqps://"));

  const natsUrls = getStringList("urls");
  const natsTls = natsUrls.some((u) => u.startsWith("tls://"));

  const redisTls = Boolean(config.tls);

  const toggleRabbitProtocol = (useTls: boolean) => {
    const nextUrls = useTls
      ? rewriteScheme(
          rabbitUrls.length ? rabbitUrls : ["amqp://127.0.0.1:5672"],
          "amqp://",
          "amqps://",
          ":5672",
          ":5671"
        )
      : rewriteScheme(
          rabbitUrls.length ? rabbitUrls : ["amqps://127.0.0.1:5671"],
          "amqps://",
          "amqp://",
          ":5671",
          ":5672"
        );
    setStringList("amqp_urls", nextUrls);

    const mgmt = String(config.management_url ?? "").trim();
    if (mgmt) {
      const [nextMgmt] = useTls
        ? rewriteScheme([mgmt], "http://", "https://", ":15672", ":15671")
        : rewriteScheme([mgmt], "https://", "http://", ":15671", ":15672");
      setConfig((c) => ({ ...c, management_url: nextMgmt }));
    }
  };

  const toggleNatsProtocol = (useTls: boolean) => {
    const nextUrls = useTls
      ? rewriteScheme(natsUrls.length ? natsUrls : ["nats://127.0.0.1:4222"], "nats://", "tls://")
      : rewriteScheme(natsUrls.length ? natsUrls : ["tls://127.0.0.1:4222"], "tls://", "nats://");
    setStringList("urls", nextUrls);
  };

  const connectionFields = fields.filter((f) => {
    if (SECURITY_KEYS.has(f.key)) return false;
    if (isRedis && f.key === "mode") return false;
    if (isRedis && f.key === "master_name" && redisMode !== "sentinel") return false;
    if (isRedis && f.key === "database" && redisMode === "cluster") return false;
    return true;
  });

  const activeEnv = ENVIRONMENTS.find((e) => e.value === environment) ?? ENVIRONMENTS[0];

  return (
    <div className="modal-backdrop">
      <div className="modal-card conn-modal">
        <div className="conn-modal-header">
          <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
            <h3 style={{ margin: 0, fontSize: 15 }}>
              {editingConnectionId ? "Edit Connection" : "New Connection"}
            </h3>
            {editingConnectionId && activeDesc && (
              <span className="badge" style={{ fontSize: 11 }}>
                {activeDesc.display_name}
              </span>
            )}
          </div>
          <button className="btn-icon" onClick={closeConnectionModal} title="Close">
            <X size={15} />
          </button>
        </div>

        <div className="conn-modal-body">
          {!editingConnectionId && (
            <div className="form-section">
              <div className="form-section-title">
                <span>Broker / Platform</span>
              </div>
              <div className="connector-grid">
                {realDescriptors.map((d) => {
                  const active = d.kind === connectorType;
                  return (
                    <button
                      key={d.kind}
                      type="button"
                      className={`connector-pill ${active ? "active" : ""}`}
                      onClick={() => setConnectorType(d.kind)}
                    >
                      <span style={{ fontSize: 12, fontWeight: 600 }}>
                        {d.display_name}
                      </span>
                      <span style={{ fontSize: 10, color: active ? "var(--text)" : "var(--text-dim)" }}>
                        {CONNECTOR_BADGES[d.kind] ?? d.kind}
                      </span>
                    </button>
                  );
                })}
              </div>
            </div>
          )}

          <div className="form-section">
            <div className="form-section-title">
              <span>General</span>
              <span
                className="badge"
                style={{
                  borderColor: activeEnv.color,
                  color: activeEnv.color,
                  fontSize: 10,
                  textTransform: "none",
                  letterSpacing: 0,
                }}
              >
                {activeEnv.label}
              </span>
            </div>
            <div style={{ display: "grid", gridTemplateColumns: "1.4fr 1fr", gap: 10 }}>
              <label>
                <div className="field-label">
                  <span>Connection Name</span>
                  <span style={{ color: "var(--red)" }}>*</span>
                </div>
                <input
                  className="input"
                  style={{ width: "100%" }}
                  placeholder="e.g. Production Kafka"
                  value={name}
                  onChange={(e) => {
                    setNameTouched(true);
                    setName(e.target.value);
                  }}
                />
              </label>
              <label>
                <div className="field-label">
                  <span>Environment</span>
                </div>
                <select
                  className="select"
                  style={{ width: "100%" }}
                  value={environment}
                  onChange={(e) => setEnvironment(e.target.value as Environment)}
                >
                  {ENVIRONMENTS.map((env) => (
                    <option key={env.value} value={env.value}>
                      {env.label}
                    </option>
                  ))}
                </select>
              </label>
            </div>
          </div>

          <div className="form-section">
            <div className="form-section-title">
              <span>Connection & Endpoints</span>
            </div>

            {isRedis && (
              <div>
                <div className="field-label">Deployment Mode</div>
                <div className="seg-control">
                  {["standalone", "sentinel", "cluster"].map((m) => (
                    <button
                      key={m}
                      type="button"
                      className={`seg-btn ${redisMode === m ? "active" : ""}`}
                      onClick={() => setConfig((c) => ({ ...c, mode: m }))}
                    >
                      {m.charAt(0).toUpperCase() + m.slice(1)}
                    </button>
                  ))}
                </div>
              </div>
            )}

            {connectionFields.map((field) => renderField(field))}
          </div>

          <div className="form-section">
            <div className="form-section-title">
              <span>Security & Authentication</span>
              {connectorType === "kafka" && (
                <span
                  style={{
                    display: "inline-flex",
                    alignItems: "center",
                    gap: 4,
                    color: kafkaProtoMeta.encrypted ? "var(--green)" : "var(--amber)",
                    textTransform: "none",
                    letterSpacing: 0,
                  }}
                >
                  {kafkaProtoMeta.encrypted ? <ShieldCheck size={12} /> : <ShieldAlert size={12} />}
                  {kafkaProtoMeta.encrypted ? "TLS Encrypted" : "Unencrypted"}
                </span>
              )}
              {(connectorType === "rabbitmq" || isRedis || connectorType === "nats") && (
                <span
                  style={{
                    display: "inline-flex",
                    alignItems: "center",
                    gap: 4,
                    color:
                      (connectorType === "rabbitmq" && rabbitTls) ||
                      (isRedis && redisTls) ||
                      (connectorType === "nats" && natsTls)
                        ? "var(--green)"
                        : "var(--text-dim)",
                    textTransform: "none",
                    letterSpacing: 0,
                  }}
                >
                  <Shield size={12} />
                  {(connectorType === "rabbitmq" && rabbitTls) ||
                  (isRedis && redisTls) ||
                  (connectorType === "nats" && natsTls)
                    ? "TLS Enabled"
                    : "Plain TCP"}
                </span>
              )}
            </div>

            {connectorType === "kafka" && (
              <>
                <div>
                  <div className="field-label">Security Protocol</div>
                  <div className="seg-control">
                    {["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"].map((proto) => (
                      <button
                        key={proto}
                        type="button"
                        className={`seg-btn ${kafkaProtocol === proto ? "active" : ""}`}
                        onClick={() =>
                          setConfig((c) => ({ ...c, security_protocol: proto }))
                        }
                      >
                        {proto}
                      </button>
                    ))}
                  </div>
                  <div className="field-help">{kafkaProtoMeta.hint}</div>
                </div>

                {kafkaProtoMeta.sasl && (
                  <>
                    <div>
                      <div className="field-label">SASL Mechanism</div>
                      <div className="seg-control">
                        {["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"].map((mech) => (
                          <button
                            key={mech}
                            type="button"
                            className={`seg-btn ${kafkaSaslMech === mech ? "active" : ""}`}
                            onClick={() =>
                              setConfig((c) => ({ ...c, sasl_mechanism: mech }))
                            }
                          >
                            {mech}
                          </button>
                        ))}
                      </div>
                    </div>
                    <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10 }}>
                      {fieldByKey("username") && renderField(fieldByKey("username")!)}
                      {fieldByKey("password") && renderField(fieldByKey("password")!)}
                    </div>
                  </>
                )}
                {fieldByKey("schema_registry_url") && renderField(fieldByKey("schema_registry_url")!)}
              </>
            )}

            {connectorType === "rabbitmq" && (
              <>
                <div>
                  <div className="field-label">Transport Protocol</div>
                  <div className="seg-control">
                    <button
                      type="button"
                      className={`seg-btn ${!rabbitTls ? "active" : ""}`}
                      onClick={() => toggleRabbitProtocol(false)}
                    >
                      AMQP (Plain · 5672)
                    </button>
                    <button
                      type="button"
                      className={`seg-btn ${rabbitTls ? "active" : ""}`}
                      onClick={() => toggleRabbitProtocol(true)}
                    >
                      AMQPS (TLS · 5671)
                    </button>
                  </div>
                </div>
                <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10 }}>
                  {fieldByKey("username") && renderField(fieldByKey("username")!)}
                  {fieldByKey("password") && renderField(fieldByKey("password")!)}
                </div>
              </>
            )}

            {isRedis && (
              <>
                <div>
                  <div className="field-label">Transport Security</div>
                  <div className="seg-control">
                    <button
                      type="button"
                      className={`seg-btn ${!redisTls ? "active" : ""}`}
                      onClick={() => setConfig((c) => ({ ...c, tls: false }))}
                    >
                      Plain TCP
                    </button>
                    <button
                      type="button"
                      className={`seg-btn ${redisTls ? "active" : ""}`}
                      onClick={() => setConfig((c) => ({ ...c, tls: true }))}
                    >
                      TLS / SSL
                    </button>
                  </div>
                </div>
                <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10 }}>
                  {fieldByKey("username") && renderField(fieldByKey("username")!)}
                  {fieldByKey("password") && renderField(fieldByKey("password")!)}
                </div>
              </>
            )}

            {connectorType === "nats" && (
              <>
                <div>
                  <div className="field-label">Transport Protocol</div>
                  <div className="seg-control">
                    <button
                      type="button"
                      className={`seg-btn ${!natsTls ? "active" : ""}`}
                      onClick={() => toggleNatsProtocol(false)}
                    >
                      NATS (Plain)
                    </button>
                    <button
                      type="button"
                      className={`seg-btn ${natsTls ? "active" : ""}`}
                      onClick={() => toggleNatsProtocol(true)}
                    >
                      NATS (TLS)
                    </button>
                  </div>
                </div>
                {fieldByKey("token") && renderField(fieldByKey("token")!)}
              </>
            )}

            {connectorType === "pubsub" && fieldByKey("access_token") && (
              renderField(fieldByKey("access_token")!)
            )}

            {connectorType === "sqs" && (
              <div className="field-help" style={{ marginTop: 0 }}>
                Uses the standard AWS credential chain (environment variables, shared credentials, or IAM role).
              </div>
            )}
          </div>

          <div className="form-section">
            <div className="form-section-title">
              <span>Safety & Guardrails</span>
              <Lock size={12} />
            </div>
            <label style={{ display: "flex", alignItems: "flex-start", gap: 8, cursor: "pointer" }}>
              <input
                type="checkbox"
                style={{ marginTop: 2 }}
                checked={readOnly}
                onChange={(e) => setReadOnly(e.target.checked)}
              />
              <div>
                <div style={{ fontSize: 12, fontWeight: 500 }}>Read-only mode</div>
                <div className="field-help" style={{ marginTop: 1 }}>
                  Enforced in Rust backend — blocks publish, delete, purge, and replay actions.
                </div>
              </div>
            </label>
            <label style={{ display: "flex", alignItems: "flex-start", gap: 8, cursor: "pointer" }}>
              <input
                type="checkbox"
                style={{ marginTop: 2 }}
                checked={allowSideEffectReads}
                onChange={(e) => setAllowSideEffectReads(e.target.checked)}
              />
              <div>
                <div style={{ fontSize: 12, fontWeight: 500 }}>Allow side-effectful reads</div>
                <div className="field-help" style={{ marginTop: 1 }}>
                  Permits peek/browse operations on queues where reading may increment delivery count.
                </div>
              </div>
            </label>
          </div>

          <div className="form-section">
            <div
              className="form-section-title"
              style={{ cursor: "pointer", userSelect: "none" }}
              onClick={() => setShowMappings((v) => !v)}
            >
              <span style={{ display: "inline-flex", alignItems: "center", gap: 4 }}>
                {showMappings ? <ChevronDown size={13} /> : <ChevronRight size={13} />}
                Dead-Letter Mappings ({failureMappings.length})
              </span>
              {showMappings && (
                <button
                  type="button"
                  className="btn"
                  style={{ padding: "2px 8px", fontSize: 11 }}
                  onClick={(e) => {
                    e.stopPropagation();
                    setFailureMappings((prev) => [...prev, { source: "", target: "" }]);
                  }}
                >
                  + Add Mapping
                </button>
              )}
            </div>

            {showMappings && (
              <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                {failureMappings.length === 0 ? (
                  <div className="field-help" style={{ marginTop: 0 }}>
                    Map a dead-letter source (e.g. <code>orders.dlq</code>) to its replay target (e.g. <code>orders</code>).
                  </div>
                ) : (
                  failureMappings.map((m, idx) => (
                    <div
                      key={idx}
                      style={{ display: "grid", gridTemplateColumns: "1fr 1fr 28px", gap: 6 }}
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
                  ))
                )}
              </div>
            )}
          </div>
        </div>

        <div className="conn-modal-footer">
          <div style={{ fontSize: 11, color: "var(--red)", flex: 1 }}>
            {formError}
          </div>
          <div style={{ display: "flex", gap: 8 }}>
            <button className="btn" onClick={closeConnectionModal}>
              Cancel
            </button>
            <button
              className="btn btn-primary"
              disabled={saving}
              onClick={handleSave}
            >
              {saving ? "Saving..." : editingConnectionId ? "Save Changes" : "Create Connection"}
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}
