# Tests

Tests will be organized by scope:

- unit tests for schemas, signals, detectors, and classifiers
- integration tests for Kafka and database boundaries
- end-to-end tests for complete drift scenarios and service recovery

Run the current suite from the repository root after activating `iot-drift`:

```bash
python -m unittest discover -s tests -p 'test_*.py' -v
```
