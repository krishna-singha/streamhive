import { useEffect, useMemo, useRef, useState } from "react";
import {
  Activity,
  Archive,
  Database,
  FileCode2,
  ListTree,
  Network,
  Play,
  Plus,
  Radio,
  RefreshCw,
  Search,
  ShieldAlert,
  Square,
  Users,
} from "lucide-react";
import { type MainTabId, useAppStore } from "../stores/useAppStore";

interface PaletteItem {
  id: string;
  group: string;
  label: string;
  hint?: string;
  icon: React.ReactNode;
  run: () => void;
}

export function CommandPalette({ onClose }: { onClose: () => void }) {
  const {
    connections,
    sessions,
    activeConnectionId,
    resourcesByConn,
    selectConnection,
    connect,
    disconnect,
    loadResources,
    selectResource,
    setActiveTab,
    openNewConnection,
  } = useAppStore();

  const [query, setQuery] = useState("");
  const [selectedIdx, setSelectedIdx] = useState(0);
  const inputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    inputRef.current?.focus();
  }, []);

  const activeSession = activeConnectionId ? sessions[activeConnectionId] ?? null : null;

  const items = useMemo<PaletteItem[]>(() => {
    const list: PaletteItem[] = [];

    if (activeSession) {
      const caps = activeSession.capabilities;
      const tabDefs: { id: MainTabId; label: string; enabled: boolean; icon: React.ReactNode; kbd: string }[] = [
        { id: "overview", label: "Go to Overview", enabled: true, icon: <Activity size={14} />, kbd: "⌘1" },
        { id: "resources", label: "Go to Resources", enabled: caps.resource_discovery, icon: <ListTree size={14} />, kbd: "⌘2" },
        { id: "consumers", label: "Go to Consumer Groups", enabled: caps.consumer_groups, icon: <Users size={14} />, kbd: "⌘3" },
        { id: "messages", label: "Go to Messages", enabled: !!caps.browse, icon: <Database size={14} />, kbd: "⌘4" },
        { id: "tail", label: "Go to Live Tail", enabled: !!caps.tail, icon: <Radio size={14} />, kbd: "⌘5" },
        { id: "failures", label: "Go to Dead Letters", enabled: caps.failure_store, icon: <ShieldAlert size={14} />, kbd: "⌘6" },
        { id: "topology", label: "Go to Topology", enabled: caps.topology, icon: <Network size={14} />, kbd: "⌘7" },
        { id: "fixtures", label: "Go to Fixtures", enabled: !!caps.browse || caps.publish, icon: <Archive size={14} />, kbd: "⌘8" },
        { id: "schemas", label: "Go to Schemas", enabled: !!caps.schemas, icon: <FileCode2 size={14} />, kbd: "⌘9" },
      ];
      for (const t of tabDefs) {
        if (!t.enabled) continue;
        list.push({
          id: `tab:${t.id}`,
          group: "Views",
          label: t.label,
          hint: t.kbd,
          icon: t.icon,
          run: () => {
            setActiveTab(t.id);
            onClose();
          },
        });
      }

      list.push({
        id: "action:refresh",
        group: "Actions",
        label: "Refresh Resources",
        hint: "⌘R",
        icon: <RefreshCw size={14} />,
        run: () => {
          loadResources(activeSession.connection_id);
          onClose();
        },
      });

      const resources = resourcesByConn[activeSession.connection_id] ?? [];
      for (const r of resources.slice(0, 60)) {
        list.push({
          id: `res:${r.id}`,
          group: "Resources",
          label: r.name,
          hint: r.kind,
          icon: <Database size={14} />,
          run: () => {
            selectResource(r.id);
            setActiveTab(activeSession.capabilities.browse ? "messages" : "resources");
            onClose();
          },
        });
      }
    }

    list.push({
      id: "action:new-conn",
      group: "Actions",
      label: "New Connection",
      hint: "⌘N",
      icon: <Plus size={14} />,
      run: () => {
        onClose();
        openNewConnection();
      },
    });

    for (const c of connections) {
      const isConnected = !!sessions[c.id];
      list.push({
        id: `conn:${c.id}`,
        group: "Connections",
        label: isConnected ? `Switch to ${c.name}` : `Connect to ${c.name}`,
        hint: `${c.type} · ${c.environment}`,
        icon: isConnected ? <Square size={14} color="var(--green)" /> : <Play size={14} />,
        run: () => {
          selectConnection(c.id);
          if (!isConnected) {
            connect(c.id);
          }
          onClose();
        },
      });
      if (isConnected) {
        list.push({
          id: `disconn:${c.id}`,
          group: "Connections",
          label: `Disconnect ${c.name}`,
          hint: c.type,
          icon: <Square size={14} color="var(--text-dim)" />,
          run: () => {
            disconnect(c.id);
            onClose();
          },
        });
      }
    }

    return list;
  }, [
    activeSession,
    connections,
    sessions,
    resourcesByConn,
    connect,
    disconnect,
    loadResources,
    onClose,
    openNewConnection,
    selectConnection,
    selectResource,
    setActiveTab,
  ]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return items.slice(0, 30);
    return items
      .filter(
        (it) =>
          it.label.toLowerCase().includes(q) ||
          it.group.toLowerCase().includes(q) ||
          (it.hint?.toLowerCase().includes(q) ?? false)
      )
      .slice(0, 30);
  }, [items, query]);

  useEffect(() => {
    setSelectedIdx(0);
  }, [query]);

  const handleKeyDown = (e: React.KeyboardEvent) => {
    if (e.key === "Escape") {
      e.preventDefault();
      onClose();
    } else if (e.key === "ArrowDown") {
      e.preventDefault();
      setSelectedIdx((i) => (filtered.length ? (i + 1) % filtered.length : 0));
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setSelectedIdx((i) => (filtered.length ? (i - 1 + filtered.length) % filtered.length : 0));
    } else if (e.key === "Enter" && filtered[selectedIdx]) {
      e.preventDefault();
      filtered[selectedIdx].run();
    }
  };

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div
        className="cmd-palette-card"
        onClick={(e) => e.stopPropagation()}
        onKeyDown={handleKeyDown}
      >
        <div className="cmd-palette-input-row">
          <Search size={15} color="var(--text-dim)" />
          <input
            ref={inputRef}
            className="cmd-palette-input"
            placeholder="Jump to view, resource, connection, or action..."
            value={query}
            onChange={(e) => setQuery(e.target.value)}
          />
          <span className="kbd">ESC</span>
        </div>
        <div className="cmd-palette-list">
          {filtered.length === 0 ? (
            <div style={{ padding: 20, textAlign: "center", color: "var(--text-dim)", fontSize: 12 }}>
              No matching commands or resources.
            </div>
          ) : (
            filtered.map((item, idx) => (
              <div
                key={item.id}
                className={`cmd-palette-item ${idx === selectedIdx ? "active" : ""}`}
                onMouseEnter={() => setSelectedIdx(idx)}
                onClick={item.run}
              >
                <div style={{ display: "flex", alignItems: "center", gap: 9, minWidth: 0 }}>
                  {item.icon}
                  <span className="truncate">{item.label}</span>
                  <span className="badge" style={{ fontSize: 10, padding: "0 5px" }}>
                    {item.group}
                  </span>
                </div>
                {item.hint && <span className="kbd">{item.hint}</span>}
              </div>
            ))
          )}
        </div>
        <div className="cmd-palette-footer">
          <span>↑↓ navigate · ↵ select</span>
          <span>⌘K to toggle</span>
        </div>
      </div>
    </div>
  );
}
