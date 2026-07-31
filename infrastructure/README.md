# Infrastructure

The root [compose.yaml](../compose.yaml) currently launches four isolated edge nodes
from one reusable image. A fifth node is available through the `five-nodes` profile.

Later phases will add:

- Kafka broker and automatic topic initialization
- PostgreSQL/TimescaleDB schema and initialization
- Grafana data-source and dashboard provisioning
- Prometheus and exporter configuration

Shared service configuration uses YAML anchors to keep the file readable while each
node retains an explicit service name, node ID, and random seed.
