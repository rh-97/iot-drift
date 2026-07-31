# Applications

Active runtime code belongs here:

- `edge_node/` contains the single-node simulator and local detection service.
- `central_processor/` contains Spark ingestion and network drift classification.

These applications will communicate only through documented event contracts and
configured service addresses. They must not import from `legacy/`.
