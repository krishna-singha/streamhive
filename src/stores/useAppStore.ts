import { create } from "zustand";
import { api } from "../api/client";
import type {
  ConnectedSessionInfo,
  ConnectionSummary,
  ConnectorDescriptor,
  Resource,
} from "../types/streamhive";

export type MainTabId =
  | "overview"
  | "resources"
  | "consumers"
  | "messages"
  | "tail"
  | "failures"
  | "topology"
  | "fixtures"
  | "schemas";

interface AppState {
  workspacePath: string;
  descriptors: ConnectorDescriptor[];
  connections: ConnectionSummary[];
  sessions: Record<string, ConnectedSessionInfo>;
  activeConnectionId: string | null;
  resourcesByConn: Record<string, Resource[]>;
  selectedResourceId: string | null;
  activeTab: MainTabId;
  errorBanner: string | null;
  statusMessage: string | null;
  editingConnectionId: string | null;
  showConnectionModal: boolean;

  init: () => Promise<void>;
  refreshConnections: () => Promise<void>;
  selectConnection: (id: string) => void;
  connect: (id: string) => Promise<void>;
  disconnect: (id: string) => Promise<void>;
  loadResources: (connectionId: string) => Promise<void>;
  selectResource: (resourceId: string | null) => void;
  setActiveTab: (tab: MainTabId) => void;
  setError: (msg: string | null) => void;
  setStatus: (msg: string | null) => void;
  openNewConnection: () => void;
  openEditConnection: (id: string) => void;
  closeConnectionModal: () => void;
}

export function extractErrorMessage(err: unknown): string {
  if (typeof err === "string") return err;
  if (err && typeof err === "object" && "message" in err) {
    return String((err as { message: unknown }).message);
  }
  return String(err);
}

export const useAppStore = create<AppState>((set, get) => ({
  workspacePath: "",
  descriptors: [],
  connections: [],
  sessions: {},
  activeConnectionId: null,
  resourcesByConn: {},
  selectedResourceId: null,
  activeTab: "overview",
  errorBanner: null,
  statusMessage: null,
  editingConnectionId: null,
  showConnectionModal: false,

  init: async () => {
    try {
      const [workspacePath, descriptors, connections] = await Promise.all([
        api.getWorkspacePath(),
        api.listConnectorTypes(),
        api.listConnections(),
      ]);
      set({
        workspacePath,
        descriptors,
        connections,
        activeConnectionId: connections[0]?.id ?? null,
      });
    } catch (e) {
      set({ errorBanner: extractErrorMessage(e) });
    }
  },

  refreshConnections: async () => {
    try {
      const connections = await api.listConnections();
      set({ connections });
    } catch (e) {
      set({ errorBanner: extractErrorMessage(e) });
    }
  },

  selectConnection: (id) => {
    const existing = get().resourcesByConn[id] ?? [];
    const firstUser =
      existing.find(
        (r) =>
          !r.metadata?.internal &&
          !r.name.startsWith("__") &&
          r.name !== "_schemas" &&
          !r.name.startsWith("_confluent")
      ) ?? existing[0];
    set({
      activeConnectionId: id,
      selectedResourceId: firstUser?.id ?? null,
      activeTab: "overview",
    });
  },

  connect: async (id) => {
    set({ errorBanner: null, statusMessage: "Connecting..." });
    try {
      const session = await api.connectConnection(id);
      set((s) => ({
        sessions: { ...s.sessions, [id]: session },
        activeConnectionId: id,
        statusMessage: `Connected to ${session.metadata.display_name}`,
      }));
      if (session.capabilities.resource_discovery) {
        await get().loadResources(id);
      }
    } catch (e) {
      set({
        errorBanner: extractErrorMessage(e),
        statusMessage: "Connection failed",
      });
    }
  },

  disconnect: async (id) => {
    try {
      await api.disconnectConnection(id);
      set((s) => {
        const nextSessions = { ...s.sessions };
        delete nextSessions[id];
        const nextRes = { ...s.resourcesByConn };
        delete nextRes[id];
        return {
          sessions: nextSessions,
          resourcesByConn: nextRes,
          selectedResourceId:
            s.activeConnectionId === id ? null : s.selectedResourceId,
          statusMessage: "Disconnected",
        };
      });
    } catch (e) {
      set({ errorBanner: extractErrorMessage(e) });
    }
  },

  loadResources: async (connectionId) => {
    try {
      const all: Resource[] = [];
      let cursor: string | null = null;
      for (let i = 0; i < 10; i++) {
        const page = await api.listResources(connectionId, null, cursor, 200);
        all.push(...page.items);
        if (!page.next_cursor || all.length >= 2000) break;
        cursor = page.next_cursor;
      }
      const firstUserResource =
        all.find(
          (r) =>
            !r.metadata?.internal &&
            !r.name.startsWith("__") &&
            r.name !== "_schemas" &&
            !r.name.startsWith("_confluent")
        ) ?? all[0];
      set((s) => {
        const stillValid =
          s.selectedResourceId &&
          all.some((r) => r.id === s.selectedResourceId);
        return {
          resourcesByConn: { ...s.resourcesByConn, [connectionId]: all },
          selectedResourceId: stillValid
            ? s.selectedResourceId
            : firstUserResource?.id ?? null,
        };
      });
    } catch (e) {
      set({ errorBanner: extractErrorMessage(e) });
    }
  },

  selectResource: (resourceId) => set({ selectedResourceId: resourceId }),
  setActiveTab: (tab) => set({ activeTab: tab }),
  setError: (msg) => set({ errorBanner: msg }),
  setStatus: (msg) => set({ statusMessage: msg }),
  openNewConnection: () =>
    set({ editingConnectionId: null, showConnectionModal: true }),
  openEditConnection: (id) =>
    set({ editingConnectionId: id, showConnectionModal: true }),
  closeConnectionModal: () =>
    set({ editingConnectionId: null, showConnectionModal: false }),
}));
