import { useEffect, useMemo, useState } from "react";
import {
  Activity,
  Archive,
  Database,
  Edit2,
  FileCode2,
  Folder,
  ListTree,
  Lock,
  Network,
  Play,
  Plus,
  Radio,
  Search,
  ShieldAlert,
  Square,
  Trash2,
  Users,
} from "lucide-react";
import { api } from "./api/client";
import appLogo from "./assets/logo.png";
import { CommandPalette } from "./components/CommandPalette";
import { ConfirmDialog } from "./components/ConfirmDialog";
import { ConnectionModal } from "./components/ConnectionModal";
import { ConsumersTab } from "./features/consumers/ConsumersTab";
import { FailuresTab } from "./features/failures/FailuresTab";
import { FixturesTab } from "./features/fixtures/FixturesTab";
import { MessagesTab } from "./features/messages/MessagesTab";
import { OverviewTab } from "./features/overview/OverviewTab";
import { ResourcesTab } from "./features/resources/ResourcesTab";
import { SchemasTab } from "./features/schemas/SchemasTab";
import { TailTab } from "./features/tail/TailTab";
import { TopologyTab } from "./features/topology/TopologyTab";
import { extractErrorMessage, type MainTabId, useAppStore } from "./stores/useAppStore";

export function App() {
  const {
    connections,
    sessions,
    activeConnectionId,
    activeTab,
    errorBanner,
    statusMessage,
    showConnectionModal,
    init,
    refreshConnections,
    selectConnection,
    connect,
    disconnect,
    loadResources,
    setActiveTab,
    setError,
    setStatus,
    openNewConnection,
    openEditConnection,
  } = useAppStore();

  const [showPalette, setShowPalette] = useState(false);
  const [confirmAction, setConfirmAction] = useState<{
    type: "delete-conn" | "delete-res" | "purge-res";
    id: string;
    name: string;
  } | null>(null);

  useEffect(() => {
    init();
  }, []);

  const activeConn = connections.find((c) => c.id === activeConnectionId) ?? null;
  const activeSession = activeConnectionId ? sessions[activeConnectionId] ?? null : null;

  const resourceNavLabel = useMemo(() => {
    const kind = activeSession?.metadata.kind;
    if (kind === "kafka") return "Topics";
    if (kind === "redis_streams") return "Streams";
    if (kind === "nats") return "Streams / Subjects";
    if (kind === "pubsub") return "Topics & Subs";
    if (kind === "rabbitmq") return "Queues & Exchanges";
    return "Queues";
  }, [activeSession?.metadata.kind]);

  const availableTabs = useMemo(() => {
    if (!activeSession) return [];
    const caps = activeSession.capabilities;
    const tabs: { id: MainTabId; label: string; icon: React.ReactNode }[] = [
      { id: "overview", label: "Overview", icon: <Activity size={13} /> },
    ];
    if (caps.resource_discovery) {
      tabs.push({ id: "resources", label: resourceNavLabel, icon: <ListTree size={13} /> });
    }
    if (caps.consumer_groups) {
      tabs.push({ id: "consumers", label: "Consumer Groups", icon: <Users size={13} /> });
    }
    if (caps.browse) {
      tabs.push({ id: "messages", label: "Messages", icon: <Database size={13} /> });
    }
    if (caps.tail) {
      tabs.push({ id: "tail", label: "Live Tail", icon: <Radio size={13} /> });
    }
    if (caps.failure_store) {
      tabs.push({ id: "failures", label: "Dead Letters", icon: <ShieldAlert size={13} /> });
    }
    if (caps.topology) {
      tabs.push({ id: "topology", label: "Topology", icon: <Network size={13} /> });
    }
    if (caps.browse || caps.publish) {
      tabs.push({ id: "fixtures", label: "Fixtures", icon: <Archive size={13} /> });
    }
    if (caps.schemas) {
      tabs.push({ id: "schemas", label: "Schemas", icon: <FileCode2 size={13} /> });
    }
    return tabs;
  }, [activeSession, resourceNavLabel]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (!(e.metaKey || e.ctrlKey)) return;
      const key = e.key.toLowerCase();
      if (key === "k") {
        e.preventDefault();
        setShowPalette((v) => !v);
      } else if (key === "n") {
        e.preventDefault();
        openNewConnection();
      } else if (key === "r" && activeSession) {
        e.preventDefault();
        loadResources(activeSession.connection_id);
      } else if (key >= "1" && key <= "9" && availableTabs.length > 0) {
        const idx = Number(key) - 1;
        if (availableTabs[idx]) {
          e.preventDefault();
          setActiveTab(availableTabs[idx].id);
        }
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [activeSession, availableTabs, loadResources, openNewConnection, setActiveTab]);

  const handleConfirm = async () => {
    if (!confirmAction) return;
    const act = confirmAction;
    setConfirmAction(null);
    try {
      if (act.type === "delete-conn") {
        await api.deleteConnection(act.id);
        await refreshConnections();
        setStatus(`Deleted connection '${act.name}'`);
      } else if (act.type === "delete-res" && activeSession) {
        await api.deleteResource(activeSession.connection_id, act.id);
        await loadResources(activeSession.connection_id);
        setStatus(`Deleted resource '${act.name}'`);
      } else if (act.type === "purge-res" && activeSession) {
        await api.purgeResource(activeSession.connection_id, act.id);
        setStatus(`Purged resource '${act.name}'`);
      }
    } catch (e) {
      setError(extractErrorMessage(e));
    }
  };

  return (
    <div className="ide-shell">
      {/* Top Titlebar */}
      <header className="titlebar">
        <div className="titlebar-brand">
          <img src={appLogo} alt="StreamHive" width={18} height={18} style={{ borderRadius: 4 }} />
          <span>StreamHive</span>
        </div>
        <button
          className="titlebar-search-btn"
          onClick={() => setShowPalette(true)}
          title="Open Command Palette (⌘K)"
        >
          <span style={{ display: "inline-flex", alignItems: "center", gap: 6 }}>
            <Search size={12} />
            <span>Jump to view, queue, or connection…</span>
          </span>
          <span className="kbd">⌘K</span>
        </button>
        <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
          {activeConn && (
            <span className="badge badge-blue">
              {activeConn.name} · {activeConn.environment}
            </span>
          )}
          <button className="btn btn-primary" onClick={openNewConnection}>
            <Plus size={13} /> New Connection
          </button>
        </div>
      </header>

      {/* Left Activity Bar */}
      <aside className="activity-bar">
        <button className="activity-btn active" title="Workspace Explorer">
          <Database size={18} />
        </button>
      </aside>

      {/* Left Sidebar: Connections + Navigation Views + Resources */}
      <aside className="sidebar">
        <div className="sidebar-section" style={{ maxHeight: "32%" }}>
          <div className="sidebar-header">
            <span>Connections ({connections.length})</span>
            <button className="btn-icon" onClick={openNewConnection} title="New Connection">
              <Plus size={13} />
            </button>
          </div>
          <div className="sidebar-list">
            {connections.length === 0 && (
              <div style={{ padding: 10, fontSize: 12, color: "var(--text-dim)" }}>
                No connections yet. Click + to add one.
              </div>
            )}
            {connections.map((c) => {
              const isConnected = !!sessions[c.id];
              const isSelected = activeConnectionId === c.id;
              return (
                <div
                  key={c.id}
                  className={`tree-row ${isSelected ? "active" : ""}`}
                  onClick={() => selectConnection(c.id)}
                >
                  <div className="tree-row-left">
                    <span
                      style={{
                        width: 7,
                        height: 7,
                        borderRadius: "50%",
                        flexShrink: 0,
                        background: isConnected ? "var(--green)" : "var(--text-dim)",
                      }}
                    />
                    <span className="truncate">{c.name}</span>
                    {c.folder && (
                      <span className="badge" style={{ fontSize: 10 }}>
                        <Folder size={10} /> {c.folder}
                      </span>
                    )}
                    {c.read_only && <Lock size={11} color="#fcd34d" />}
                  </div>
                  <div style={{ display: "flex", gap: 2 }} onClick={(e) => e.stopPropagation()}>
                    {!isConnected ? (
                      <button className="btn-icon" title="Connect" onClick={() => connect(c.id)}>
                        <Play size={12} />
                      </button>
                    ) : (
                      <button
                        className="btn-icon"
                        title="Disconnect"
                        onClick={() => disconnect(c.id)}
                      >
                        <Square size={12} />
                      </button>
                    )}
                    <button
                      className="btn-icon"
                      title="Edit"
                      onClick={() => openEditConnection(c.id)}
                    >
                      <Edit2 size={12} />
                    </button>
                    <button
                      className="btn-icon"
                      title="Delete"
                      onClick={() =>
                        setConfirmAction({ type: "delete-conn", id: c.id, name: c.name })
                      }
                    >
                      <Trash2 size={12} />
                    </button>
                  </div>
                </div>
              );
            })}
          </div>
        </div>

        {/* Left Sidebar Views Navigation */}
        {activeSession && (
          <div className="sidebar-section grow">
            <div className="sidebar-header">
              <span>Views</span>
            </div>
            <div className="sidebar-list" style={{ flex: 1 }}>
              {availableTabs.map((t) => (
                <div
                  key={t.id}
                  className={`tree-row ${activeTab === t.id ? "active" : ""}`}
                  onClick={() => setActiveTab(t.id)}
                >
                  <div className="tree-row-left">
                    {t.icon}
                    <span className="truncate">{t.label}</span>
                  </div>
                </div>
              ))}
            </div>
          </div>
        )}
      </aside>

      {/* Main Editor / Inspector Area */}
      <main className="main-area">
        {errorBanner && (
          <div className="banner banner-error">
            <span>{errorBanner}</span>
            <button className="btn-icon" onClick={() => setError(null)}>
              ×
            </button>
          </div>
        )}

        {!activeSession ? (
          <div className="empty-state">
            <img src={appLogo} alt="StreamHive" width={48} height={48} style={{ borderRadius: 10 }} />
            <div style={{ fontSize: 16, fontWeight: 600, color: "var(--text)" }}>
              {activeConn ? `Connect to "${activeConn.name}"` : "Welcome to StreamHive"}
            </div>
            <div style={{ maxWidth: 420 }}>
              {activeConn
                ? "Click Connect to open a session, discover resources, inspect messages, and live-tail."
                : "Create a connection to inspect topics, queues, streams, dead letters, and live traffic across Kafka, RabbitMQ, SQS, Pub/Sub, NATS, Redis, BullMQ, and Sidekiq."}
            </div>
            {activeConn ? (
              <button className="btn btn-primary" onClick={() => connect(activeConn.id)}>
                <Play size={13} /> Connect
              </button>
            ) : (
              <button className="btn btn-primary" onClick={openNewConnection}>
                <Plus size={13} /> New Connection
              </button>
            )}
          </div>
        ) : (
          <div className="tab-content">
            {activeTab === "overview" && <OverviewTab session={activeSession} />}
            {activeTab === "resources" && <ResourcesTab session={activeSession} />}
            {activeTab === "consumers" && <ConsumersTab session={activeSession} />}
            {activeTab === "messages" && <MessagesTab session={activeSession} />}
            {activeTab === "tail" && <TailTab session={activeSession} />}
            {activeTab === "failures" && <FailuresTab session={activeSession} />}
            {activeTab === "topology" && <TopologyTab session={activeSession} />}
            {activeTab === "fixtures" && <FixturesTab session={activeSession} />}
            {activeTab === "schemas" && <SchemasTab session={activeSession} />}
          </div>
        )}
      </main>

      {/* Bottom Status Bar */}
      <footer className="statusbar">
        <div style={{ display: "flex", alignItems: "center", gap: 12 }}>
          {statusMessage ? <span>{statusMessage}</span> : <span>Ready</span>}
        </div>
        <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
          {activeSession?.read_only && <span style={{ color: "#fcd34d" }}>READ-ONLY</span>}
          <span>{Object.keys(sessions).length} active session(s)</span>
        </div>
      </footer>

      {showPalette && <CommandPalette onClose={() => setShowPalette(false)} />}

      {showConnectionModal && <ConnectionModal />}

      {confirmAction && (
        <ConfirmDialog
          title={
            confirmAction.type === "delete-conn"
              ? "Delete Connection"
              : confirmAction.type === "purge-res"
              ? "Purge Resource"
              : "Delete Resource"
          }
          description={`This action is destructive and cannot be undone for '${confirmAction.name}'.`}
          confirmLabel="Confirm"
          requireText={
            confirmAction.type === "delete-res" || confirmAction.type === "purge-res"
              ? confirmAction.name
              : undefined
          }
          onConfirm={handleConfirm}
          onCancel={() => setConfirmAction(null)}
        />
      )}
    </div>
  );
}
