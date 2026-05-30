import { Channel, invoke } from "@tauri-apps/api/core";
import type {
  BrowseStart,
  ConnectedSessionInfo,
  ConnectionFile,
  ConnectionInfo,
  ConnectionSummary,
  ConnectorDescriptor,
  FailedItem,
  FailureStoreInfo,
  ItemResult,
  Message,
  MessageRef,
  NewMessage,
  Page,
  PublishResult,
  Resource,
  ResourceDetails,
  ResourceKind,
  SaveConnectionResult,
  StartPoint,
  TailEvent,
  TailFilter,
  Topology,
} from "../types/streamhive";

export const api = {
  getWorkspacePath: () => invoke<string>("get_workspace_path"),

  listConnectorTypes: () =>
    invoke<ConnectorDescriptor[]>("list_connector_types"),

  listConnections: () => invoke<ConnectionSummary[]>("list_connections"),

  loadConnection: (id: string) =>
    invoke<SaveConnectionResult>("load_connection", { id }),

  saveConnection: (payload: {
    connection: ConnectionFile;
    secrets?: Record<string, string>;
    clear_secrets?: string[];
    expected_hash?: string | null;
  }) => invoke<SaveConnectionResult>("save_connection", { payload }),

  deleteConnection: (id: string) =>
    invoke<void>("delete_connection", { id }),

  duplicateConnection: (id: string) =>
    invoke<SaveConnectionResult>("duplicate_connection", { id }),

  testConnection: (id: string) =>
    invoke<ConnectionInfo>("test_connection", { id }),

  connectConnection: (id: string) =>
    invoke<ConnectedSessionInfo>("connect_connection", { id }),

  disconnectConnection: (id: string) =>
    invoke<void>("disconnect_connection", { id }),

  listResources: (
    connectionId: string,
    parent?: string | null,
    cursor?: string | null,
    limit = 100
  ) =>
    invoke<Page<Resource>>("list_resources", {
      connectionId,
      parent: parent ?? null,
      page: { limit, cursor: cursor ?? null },
    }),

  describeResource: (connectionId: string, id: string) =>
    invoke<ResourceDetails>("describe_resource", { connectionId, id }),

  createResource: (
    connectionId: string,
    request: {
      kind: ResourceKind;
      name: string;
      parent?: string | null;
      options?: Record<string, unknown>;
    }
  ) =>
    invoke<Resource>("create_resource", {
      connectionId,
      request: { options: {}, ...request },
    }),

  updateResource: (
    connectionId: string,
    id: string,
    options: Record<string, unknown>
  ) =>
    invoke<ResourceDetails>("update_resource", {
      connectionId,
      id,
      request: { options },
    }),

  deleteResource: (connectionId: string, id: string) =>
    invoke<void>("delete_resource", { connectionId, id }),

  purgeResource: (connectionId: string, id: string) =>
    invoke<void>("purge_resource", { connectionId, id }),

  deleteMessage: (connectionId: string, source: string, messageId: string) =>
    invoke<void>("delete_message", { connectionId, source, messageId }),

  browseMessages: (
    connectionId: string,
    source: string,
    options: {
      cursor?: string | null;
      limit?: number;
      start?: BrowseStart | null;
      partition?: number | null;
    } = {}
  ) =>
    invoke<Page<Message>>("browse_messages", {
      connectionId,
      source,
      query: {
        page: {
          limit: options.limit ?? 100,
          cursor: options.cursor ?? null,
        },
        start: options.start ?? null,
        partition: options.partition ?? null,
      },
    }),

  publishMessage: (
    connectionId: string,
    target: string,
    message: NewMessage
  ) =>
    invoke<PublishResult>("publish_message", {
      connectionId,
      target,
      message,
    }),

  startTail: (
    connectionId: string,
    source: string,
    options: {
      start: StartPoint;
      partition?: number | null;
      filter?: TailFilter;
    },
    onEvent: (ev: TailEvent) => void
  ) => {
    const channel = new Channel<TailEvent>();
    channel.onmessage = onEvent;
    return invoke<string>("start_tail", {
      connectionId,
      source,
      options: {
        start: options.start,
        partition: options.partition ?? null,
        filter: options.filter ?? {},
      },
      onEvent: channel,
    });
  },

  stopTail: (tailId: string) => invoke<void>("stop_tail", { tailId }),

  listFailureStores: (connectionId: string) =>
    invoke<FailureStoreInfo[]>("list_failure_stores", { connectionId }),

  listFailedItems: (
    connectionId: string,
    store: string,
    cursor?: string | null,
    limit = 100
  ) =>
    invoke<Page<FailedItem>>("list_failed_items", {
      connectionId,
      store,
      page: { limit, cursor: cursor ?? null },
    }),

  retryFailedItems: (
    connectionId: string,
    store: string,
    items: MessageRef[],
    options: {
      target_override?: string | null;
      delete_source?: boolean;
      rate_per_sec?: number;
    } = {}
  ) =>
    invoke<ItemResult[]>("retry_failed_items", {
      connectionId,
      store,
      items,
      options: {
        target_override: options.target_override ?? null,
        delete_source: options.delete_source ?? true,
        rate_per_sec: options.rate_per_sec ?? 10,
      },
    }),

  getOverview: (connectionId: string) =>
    invoke<import("../types/streamhive").OverviewData>("get_overview", { connectionId }),

  listConsumerGroups: (connectionId: string) =>
    invoke<import("../types/streamhive").ConsumerGroupSummary[]>("list_consumer_groups", {
      connectionId,
    }),

  describeConsumerGroup: (connectionId: string, groupId: string) =>
    invoke<import("../types/streamhive").ConsumerGroupDetails>("describe_consumer_group", {
      connectionId,
      groupId,
    }),

  deleteConsumerGroup: (connectionId: string, groupId: string) =>
    invoke<void>("delete_consumer_group", {
      connectionId,
      groupId,
    }),

  resetConsumerGroupOffsets: (
    connectionId: string,
    groupId: string,
    request: import("../types/streamhive").ResetOffsetsRequest
  ) =>
    invoke<void>("reset_consumer_group_offsets", {
      connectionId,
      groupId,
      request,
    }),

  describeBroker: (connectionId: string, brokerId: string) =>
    invoke<import("../types/streamhive").BrokerDetails>("describe_broker", {
      connectionId,
      brokerId,
    }),

  updateBrokerConfig: (
    connectionId: string,
    brokerId: string,
    configs: Record<string, string>
  ) =>
    invoke<void>("update_broker_config", {
      connectionId,
      brokerId,
      configs,
    }),

  getTopology: (connectionId: string) =>
    invoke<Topology>("get_topology", { connectionId }),

  listFixtures: () => invoke<import("../types/streamhive").FixtureSummary[]>("list_fixtures"),

  captureFixture: (
    connectionId: string,
    source: string,
    name: string,
    maxMessages?: number
  ) =>
    invoke<import("../types/streamhive").FixtureManifest>("capture_fixture", {
      connectionId,
      source,
      name,
      maxMessages: maxMessages ?? null,
    }),

  verifyFixture: (name: string) =>
    invoke<import("../types/streamhive").FixtureManifest>("verify_fixture", { name }),

  exportFixtureNdjson: (name: string) =>
    invoke<string>("export_fixture_ndjson", { name }),

  deleteFixture: (name: string) =>
    invoke<void>("delete_fixture", { name }),

  listSchemas: (connectionId: string) =>
    invoke<import("../types/streamhive").SchemaSummary[]>("list_schemas", { connectionId }),

  describeSchema: (connectionId: string, subject: string, version?: number | null) =>
    invoke<import("../types/streamhive").SchemaDetails>("describe_schema", {
      connectionId,
      subject,
      version: version ?? null,
    }),

  registerSchema: (
    connectionId: string,
    request: import("../types/streamhive").RegisterSchemaRequest
  ) =>
    invoke<import("../types/streamhive").RegisterSchemaResult>("register_schema", {
      connectionId,
      request,
    }),

  deleteSchema: (connectionId: string, subject: string) =>
    invoke<number[]>("delete_schema", { connectionId, subject }),

  getSchemaById: (connectionId: string, id: number) =>
    invoke<import("../types/streamhive").SchemaDetails>("get_schema_by_id", {
      connectionId,
      id,
    }),

  replayFixture: (
    connectionId: string,
    target: string,
    name: string,
    options: import("../types/streamhive").ReplayOptions
  ) =>
    invoke<import("../types/streamhive").ReplayReport>("replay_fixture", {
      connectionId,
      target,
      name,
      options,
    }),
};
