export type Environment =
  | "local"
  | "development"
  | "test"
  | "staging"
  | "production"
  | "custom";

export type ConnectorErrorKind =
  | "connection"
  | "authentication"
  | "authorization"
  | "not_found"
  | "conflict"
  | "invalid_request"
  | "unsupported"
  | "timeout"
  | "rate_limited"
  | "cancelled"
  | "read_only"
  | "broker"
  | "other";

export interface ConnectorError {
  kind: ConnectorErrorKind;
  message: string;
  code?: string;
  retryable: boolean;
}

export type FieldKind =
  | "text"
  | "number"
  | "boolean"
  | "select"
  | "string_list"
  | "secret";

export interface ConfigField {
  key: string;
  label: string;
  kind: FieldKind;
  required: boolean;
  default_value?: unknown;
  placeholder?: string;
  options?: string[];
  help?: string;
}

export interface ConfigSchema {
  fields: ConfigField[];
}

export interface ConnectorDescriptor {
  kind: string;
  display_name: string;
  config_schema: ConfigSchema;
}

export interface FailureMapping {
  source: string;
  target: string;
}

export interface ConnectionFile {
  version: number;
  id: string;
  name: string;
  folder?: string | null;
  type: string;
  environment: Environment;
  read_only: boolean;
  allow_side_effect_reads: boolean;
  config: Record<string, unknown>;
  failure_mappings: FailureMapping[];
  secret_fields: string[];
}

export interface ConnectionSummary {
  id: string;
  name: string;
  folder?: string | null;
  type: string;
  environment: Environment;
  read_only: boolean;
  allow_side_effect_reads: boolean;
  file_hash: string;
}

export interface SaveConnectionResult {
  connection: ConnectionFile;
  file_hash: string;
}

export type BrowseMode = "read_only" | "receive_affects_delivery";
export type TailMode =
  | "read_only"
  | "temporary_resource"
  | "receive_affects_delivery"
  | "polling_snapshot";

export type StartPointKind =
  | "latest"
  | "earliest"
  | "offset"
  | "sequence"
  | "stream_id"
  | "timestamp";

export interface FilterCapability {
  key: boolean;
  headers: boolean;
  payload_text: boolean;
  payload_regex: boolean;
  json_field: boolean;
}

export interface TailCapability {
  mode: TailMode;
  start_points: StartPointKind[];
  partitions: boolean;
  filters: FilterCapability;
}

export interface BrowseCapability {
  mode: BrowseMode;
  max_page_size: number;
  seek_offset: boolean;
  seek_timestamp: boolean;
}

export interface CapabilitySet {
  resource_discovery: boolean;
  resource_create: boolean;
  resource_update: boolean;
  resource_delete: boolean;
  resource_purge: boolean;
  publish: boolean;
  browse?: BrowseCapability | null;
  tail?: TailCapability | null;
  delivery_control: boolean;
  consumer_groups: boolean;
  failure_store: boolean;
  topology: boolean;
  jobs: boolean;
  schemas?: boolean;
}

export interface ConnectorMetadata {
  kind: string;
  display_name: string;
  version?: string;
}

export interface ConnectedSessionInfo {
  connection_id: string;
  metadata: ConnectorMetadata;
  capabilities: CapabilitySet;
  read_only: boolean;
  allow_side_effect_reads: boolean;
}

export interface ConnectionInfo {
  status: string;
  version?: string;
  details: Record<string, unknown>;
}

export interface OverviewStat {
  label: string;
  value: string;
  tone?: "ok" | "warn" | "error" | "info" | null;
}

export interface AttentionItem {
  resource_id?: string | null;
  title: string;
  detail: string;
  severity: "warn" | "error" | string;
  target_tab?: "messages" | "failures" | string | null;
}

export interface OverviewTable {
  title: string;
  columns: string[];
  rows: string[][];
  row_resource_ids?: (string | null)[];
  row_highlights?: (string | null)[];
}

export interface OverviewData {
  refreshed_at_ms: number;
  latency_ms: number;
  attention: AttentionItem[];
  stats: OverviewStat[];
  tables: OverviewTable[];
}

export interface ConsumerGroupSummary {
  id: string;
  state: string;
  protocol_type: string;
  members: number;
}

export interface ConsumerGroupMember {
  member_id: string;
  client_id: string;
  client_host: string;
  assignments: string[];
}

export interface ConsumerGroupPartitionOffset {
  topic: string;
  partition: number;
  committed_offset?: number | null;
  earliest_offset: number;
  latest_offset: number;
  lag?: number | null;
}

export interface ConsumerGroupDetails {
  id: string;
  state: string;
  protocol_type: string;
  protocol: string;
  members: ConsumerGroupMember[];
  offsets: ConsumerGroupPartitionOffset[];
}

export type OffsetResetTarget =
  | { kind: "earliest" }
  | { kind: "latest" }
  | { kind: "offset"; offset: number }
  | { kind: "timestamp"; timestamp_ms: number };

export interface ResetOffsetsRequest {
  topic: string;
  partition?: number | null;
  target: OffsetResetTarget;
}

export interface ConfigEntry {
  name: string;
  value?: string | null;
  source: string;
  is_read_only: boolean;
  is_sensitive: boolean;
}

export interface BrokerDetails {
  id: string;
  host?: string | null;
  port?: number | null;
  metrics: Record<string, unknown>;
  configs: ConfigEntry[];
}

export type ResourceKind =
  | "topic"
  | "partition"
  | "queue"
  | "exchange"
  | "binding"
  | "stream"
  | "subject"
  | "subscription"
  | "consumer"
  | "consumer_group"
  | "job_queue"
  | "failed_set"
  | "retry_set"
  | "dead_set"
  | "virtual_host";

export interface Resource {
  id: string;
  kind: ResourceKind;
  name: string;
  parent?: string | null;
  metadata: Record<string, unknown>;
}

export interface ResourceDetails {
  resource: Resource;
  attributes: Record<string, unknown>;
  children: Resource[];
  configs?: ConfigEntry[];
}

export interface Page<T> {
  items: T[];
  next_cursor?: string | null;
}

export interface Header {
  key: string;
  value: number[];
}

export type MessagePosition =
  | { kind: "kafka"; partition: number; offset: number }
  | { kind: "redis_stream"; id: string }
  | { kind: "jet_stream"; sequence: number }
  | { kind: "bull_mq_event"; id: string }
  | { kind: "opaque"; value: string };

export interface Message {
  id?: string | null;
  key?: number[] | null;
  headers: Header[];
  payload: number[];
  timestamp?: number | null;
  position?: MessagePosition | null;
  metadata: Record<string, unknown>;
}

export interface NewMessage {
  key?: number[] | null;
  headers: Header[];
  payload: number[];
  attributes: Record<string, unknown>;
}

export interface PublishResult {
  id?: string | null;
  position?: MessagePosition | null;
  metadata: Record<string, unknown>;
}

export type BrowseStart =
  | { kind: "earliest" }
  | { kind: "latest" }
  | { kind: "offset"; partition?: number | null; offset: number }
  | { kind: "timestamp"; timestamp_ms: number }
  | { kind: "stream_id"; id: string }
  | { kind: "sequence"; sequence: number };

export type StartPoint =
  | { kind: "latest" }
  | { kind: "earliest" }
  | { kind: "offset"; value: string }
  | { kind: "sequence"; value: number }
  | { kind: "stream_id"; value: string }
  | { kind: "timestamp"; timestamp_ms: number };

export interface TailFilter {
  key_equals?: string;
  key_contains?: string;
  header_key?: string;
  header_contains?: string;
  payload_contains?: string;
  payload_regex?: string;
}

export type TailEvent =
  | { kind: "messages"; messages: Message[]; dropped: number }
  | { kind: "warning"; message: string }
  | { kind: "ended"; reason: string };

export interface FailureStoreInfo {
  id: string;
  name: string;
  target_resource?: string | null;
  native: boolean;
  count?: number | null;
}

export interface MessageRef {
  id: string;
  position?: MessagePosition | null;
  receipt?: string | null;
}

export interface FailedItem {
  reference: MessageRef;
  message: Message;
  reason?: string | null;
  error_detail?: string | null;
  attempts?: number | null;
  original_resource?: string | null;
  metadata: Record<string, unknown>;
}

export interface ItemResult {
  reference: MessageRef;
  outcome:
    | { status: "ok" }
    | { status: "failed"; error: string }
    | { status: "unknown"; reason: string };
}

export interface TopologyNode {
  id: string;
  name?: string | null;
  endpoint?: string | null;
  role?: string | null;
  health: "healthy" | "degraded" | "unhealthy" | "unknown";
  version?: string | null;
  metadata: Record<string, unknown>;
}

export interface TopologyEdge {
  from: string;
  to: string;
  label?: string | null;
}

export interface Topology {
  kind: "standalone" | "cluster" | "sentinel" | "managed_service" | "backing_store";
  id?: string | null;
  name?: string | null;
  nodes: TopologyNode[];
  edges: TopologyEdge[];
  metadata: Record<string, unknown>;
}

export interface FixtureSummary {
  name: string;
  status: string;
  message_count?: number | null;
  byte_size?: number | null;
  created_at?: string | null;
  connector?: string | null;
  resource?: string | null;
}

export interface FixtureManifest {
  version: number;
  fixture: string;
  sha256: string;
  message_count: number;
  byte_size: number;
  created_at: string;
  connector?: string | null;
  resource?: string | null;
}

export interface ReplayOptions {
  messages_per_sec: number;
  preserve_timing: boolean;
  speed_multiplier: number;
  max_gap_ms: number;
  stop_on_error: boolean;
  start_index: number;
  dry_run: boolean;
}

export interface ReplayReport {
  total_records: number;
  sent: number;
  failed: number;
  dry_run: boolean;
}

export type SchemaFormat = "AVRO" | "JSON" | "PROTOBUF";

export interface SchemaReference {
  name: string;
  subject: string;
  version: number;
}

export interface SchemaSummary {
  subject: string;
  latest_version: number;
  id: number;
  format: SchemaFormat;
  versions: number[];
}

export interface SchemaDetails {
  subject: string;
  version: number;
  id: number;
  format: SchemaFormat;
  schema: string;
  compatibility?: string | null;
  references: SchemaReference[];
}

export interface RegisterSchemaRequest {
  subject: string;
  format: SchemaFormat;
  schema: string;
}

export interface RegisterSchemaResult {
  id: number;
  version?: number | null;
}
