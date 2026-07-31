# Infrastructure

Version-controlled runtime infrastructure belongs here. Later phases will add:

- Kafka broker and automatic topic initialization
- PostgreSQL/TimescaleDB schema and initialization
- Grafana data-source and dashboard provisioning
- Prometheus and exporter configuration

The repository root will eventually contain a small `compose.yaml` that assembles
these components and the applications without hiding their configuration.
