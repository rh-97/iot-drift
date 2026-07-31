# Tests

Tests are organized by scope:

- unit tests for schemas, signals, detectors, and classifiers
- integration tests for Kafka and database boundaries
- end-to-end tests for complete drift scenarios and service recovery

Run the current suite from the repository root after activating `iot-drift`:

```bash
python -m unittest discover -s tests -p 'test_*.py' -v
```

The ordinary suite is fast and does not mutate the pipeline. Container-backed checks are
deliberately opt-in; follow [e2e/README.md](e2e/README.md) for a full live run.
