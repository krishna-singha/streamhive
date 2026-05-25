# StreamHive

**StreamHive** is a local-first desktop IDE for inspecting, tailing, publishing, and troubleshooting messaging brokers and job queues — built with **Tauri v2**, **Rust**, and **React + TypeScript**.

---

## Supported Brokers & Queues

| Connector | Browse | Live Tail | Dead Letters / Failure Store | Consumer Groups | Jobs |
| :--- | :---: | :---: | :--- | :---: | :---: |
| **Apache Kafka** | ✅ | ✅ | ✅ DLQ/DLT topics & mappings | ✅ | — |
| **RabbitMQ** | ✅ | ✅ | ✅ `x-dead-letter-exchange` / DLQ (with Management API) | — | — |
| **Redis Streams** | ✅ | ✅ | ⚙️ Configured `failure_mappings` | ✅ | — |
| **NATS (Core & JetStream)** | ✅ | ✅ | ⚙️ Configured `failure_mappings` | ✅ | — |
| **AWS SQS** | ✅ | ✅ | ✅ `RedrivePolicy` & DLQ queues (Standard & FIFO) | — | — |
| **Google Cloud Pub/Sub** | ✅ | ✅ | ✅ `deadLetterPolicy` & DLQ subscriptions | — | — |
| **BullMQ** | ✅ | ✅ | ✅ Native `failed` set & job actions | — | ✅ |
| **Sidekiq** | ✅ | ✅ | ✅ Native `dead` / `retry` sets & job actions | — | ✅ |

---

## Key Features

- **Overview & Attention**: Live broker health, queue/topic/stream metrics, partition & lag summaries, and actionable alerts.
- **Resource Explorer**: Create, inspect, purge, and delete topics, queues, exchanges, streams, and subscriptions.
- **Non-Destructive Message Browsing & Live Tail**:
  - Virtualized message tables (`@tanstack/react-virtual`) with header, key, timestamp, and JSON/UTF-8 payload inspection.
  - Real-time streaming tail with payload/key/regex filtering and pause/resume ring buffer.
- **Dead Letters & Replay**: Inspect failed messages/jobs with error details and retry/redrive them back to source or override targets.
- **Topology View**: Visualize brokers, nodes, exchanges/bindings, topics/subscriptions, and DLQ redrive edges.
- **Production Safety Guardrails**:
  - **Read-Only Mode** enforced in the Rust backend (blocks publish, delete, purge, config edits, and replay).
  - **Side-Effectful Read Guard**: Separately gates `ReceiveMessage` / peek operations on queue brokers when read-only.
  - Destructive confirmations requiring exact resource name entry for deletes and purges.
- **Command Palette & Shortcuts**:
  - `⌘K` / `Ctrl+K` — Jump to any view, resource, connection, or action
  - `⌘1`–`⌘7` — Switch active view tabs
  - `⌘N` — New Connection
  - `⌘R` — Refresh resources

---

## Workspace Architecture

```text
streamhive/
├── src/                        # React 19 + TypeScript + Zustand frontend
├── src-tauri/                  # Tauri v2 desktop host & IPC commands
└── crates/
    ├── connector-sdk/          # Shared traits (Connector, Browser, Tailer, FailureStore, Topology)
    ├── store/                  # Workspace persistence & OS keychain secret storage
    ├── fixtures/               # Message capture & deterministic replay engine
    ├── redis-core/             # Shared Redis Standalone / Sentinel / Cluster client
    ├── connector-kafka/        # Apache Kafka (rdkafka)
    ├── connector-rabbitmq/     # RabbitMQ (AMQP / lapin + Management HTTP API)
    ├── connector-redis-streams/# Redis Streams
    ├── connector-nats/         # NATS Core & JetStream
    ├── connector-sqs/          # AWS SQS (Standard, FIFO, LocalStack/Moto)
    ├── connector-pubsub/       # Google Cloud Pub/Sub (Cloud & Emulator)
    ├── connector-bullmq/       # BullMQ (Redis)
    └── connector-sidekiq/      # Sidekiq (Redis)
```

---

## Prerequisites

- **Node.js** 18+ and `npm`
- **Rust** (stable toolchain) and **Cargo**
- **Tauri v2 system dependencies** (macOS Xcode Command Line Tools; on Linux: `webkit2gtk`, `libssl-dev`, etc.)
- *(Optional for Kafka)* `cmake` / `sasl` if building `rdkafka` from source

---

## Development & Build

```bash
# Install frontend dependencies
npm install

# Run desktop app in development mode
npm run tauri dev

# Type-check & build production frontend bundle
npm run build

# Build production desktop installer / .app bundle
npm run tauri build
```

---

## Testing

```bash
# Run Rust workspace unit tests
cargo test --workspace

# Run a connector's live integration suite against a local broker/emulator
SQS_ENDPOINT_URL=http://127.0.0.1:4566 cargo test -p connector-sqs --test integration -- --ignored --nocapture
PUBSUB_EMULATOR_URL=http://127.0.0.1:8085 cargo test -p connector-pubsub --test integration -- --ignored --nocapture
```

---

## License

MIT
