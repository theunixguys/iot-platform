# IoT Platform

**Own your sensors. Own your data. No proprietary cloud required.**

Self-hosted, hardware-independent IoT observability with fault-tolerant event delivery. The reference sensor uses an ESP32-S3 and LD2410C radar; other HTTP-capable sensors can use the same ingestion protocol.

```mermaid
flowchart LR
  Sensor -->|HTTP JSON| Collector[FastAPI collector]
  Collector --> SQLite[Durable SQLite queues]
  SQLite --> InfluxDB
  SQLite --> Discord
  InfluxDB --> Grafana
```

Collector 1.0.0, radar firmware 0.5.0, protocol schema 1. Includes per-device authentication, availability monitoring, configurable alerts, bounded durable queues, retry and quarantine, and three Grafana dashboards. Discord is an optional external notification service.

Start with [installation](docs/INSTALLATION.md), [configuration](docs/CONFIGURATION.md), [sensor integration](docs/SENSOR_INTEGRATION.md), [operations](docs/OPERATIONS.md), and [testing](docs/TESTING.md). See [architecture](docs/ARCHITECTURE.md) and [roadmap](docs/ROADMAP.md).

Intended license: PolyForm Noncommercial 1.0.0. See LICENSE-PENDING.md. Do not publish this staging bundle until the official license is installed and the release checks are complete.
