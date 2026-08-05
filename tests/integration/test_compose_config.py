import json
import os
import shutil
import subprocess
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
DOCKER_AVAILABLE = shutil.which("docker") is not None


def compose_config(*extra_args: str, environment: dict[str, str] | None = None) -> dict:
    command = ["docker", "compose", *extra_args, "config", "--format", "json"]
    completed = subprocess.run(
        command,
        cwd=ROOT,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(completed.stdout)


@unittest.skipUnless(DOCKER_AVAILABLE, "Docker CLI is required for Compose checks")
class ComposeConfigurationTests(unittest.TestCase):
    def test_default_topology_has_four_independent_nodes(self) -> None:
        config = compose_config()
        services = config["services"]
        edge_services = {
            name: service for name, service in services.items() if name.startswith("edge-")
        }

        self.assertEqual(
            set(services),
            {
                "kafka",
                "kafka-init",
                "central-processor",
                "timescaledb",
                "database-migrations",
                "storage-writer",
                "grafana",
                "edge-1",
                "edge-2",
                "edge-3",
                "edge-4",
            },
        )
        self.assertEqual(
            {service["environment"]["NODE_ID"] for service in edge_services.values()},
            {"node_1", "node_2", "node_3", "node_4"},
        )
        self.assertEqual(
            {service["image"] for service in edge_services.values()},
            {"iot-drift-edge:local"},
        )
        self.assertEqual(
            {service["container_name"] for service in edge_services.values()},
            {"iot-edge-node-1", "iot-edge-node-2", "iot-edge-node-3", "iot-edge-node-4"},
        )

    def test_every_node_has_health_and_runtime_hardening(self) -> None:
        services = {
            name: service
            for name, service in compose_config()["services"].items()
            if name.startswith("edge-")
        }

        for name, service in services.items():
            with self.subTest(service=name):
                self.assertIn("healthcheck", service)
                self.assertTrue(service["read_only"])
                self.assertIn("no-new-privileges:true", service["security_opt"])
                self.assertTrue(
                    any(mount.startswith("/tmp:") for mount in service["tmpfs"])
                )
                self.assertEqual(service["environment"]["EDGE_PUBLISHER"], "kafka")
                self.assertEqual(
                    service["environment"]["SIGNAL_VARIABILITY"], "realistic"
                )
                self.assertEqual(service["environment"]["DRIFT_KIND"], "mean")
                self.assertEqual(service["environment"]["EDGE_SHARED_RANDOM_SEED"], "42")
                self.assertEqual(
                    service["depends_on"]["kafka-init"]["condition"],
                    "service_completed_successfully",
                )
                self.assertEqual(
                    service["depends_on"]["central-processor"]["condition"],
                    "service_healthy",
                )

    def test_kafka_is_persistent_named_and_topics_are_explicit(self) -> None:
        services = compose_config()["services"]
        kafka = services["kafka"]
        topic_init = services["kafka-init"]

        self.assertEqual(kafka["container_name"], "iot-kafka-broker")
        self.assertEqual(kafka["image"], "apache/kafka:4.3.1")
        self.assertIn("healthcheck", kafka)
        self.assertEqual(kafka["healthcheck"]["interval"], "30s")
        self.assertEqual(kafka["healthcheck"]["timeout"], "30s")
        self.assertEqual(topic_init["container_name"], "iot-kafka-topic-init")
        self.assertEqual(
            topic_init["environment"]["KAFKA_EDGE_DRIFT_TOPIC"],
            "drift.edge.v2",
        )
        self.assertEqual(
            topic_init["depends_on"]["kafka"]["condition"],
            "service_healthy",
        )
        topic_command = " ".join(topic_init["command"])
        for topic in (
            "KAFKA_TELEMETRY_TOPIC",
            "KAFKA_EDGE_DRIFT_TOPIC",
            "KAFKA_CENTRAL_DRIFT_TOPIC",
            "KAFKA_GROUND_TRUTH_TOPIC",
            "KAFKA_DLQ_TOPIC",
        ):
            self.assertIn(topic, topic_command)

    def test_central_processor_is_named_persistent_and_health_checked(self) -> None:
        config = compose_config()
        central = config["services"]["central-processor"]

        self.assertEqual(central["container_name"], "iot-central-processor")
        self.assertEqual(central["image"], "iot-drift-central:local")
        self.assertTrue(central["read_only"])
        self.assertIn("healthcheck", central)
        self.assertIn(
            "CENTRAL_HEALTH_FILE", " ".join(central["healthcheck"]["test"])
        )
        self.assertEqual(
            central["depends_on"]["kafka-init"]["condition"],
            "service_completed_successfully",
        )
        self.assertEqual(
            central["environment"]["KAFKA_BOOTSTRAP_SERVERS"], "kafka:19092"
        )
        self.assertTrue(
            any(
                volume["source"] == "central-checkpoints"
                for volume in central["volumes"]
            )
        )

    def test_storage_services_are_named_persistent_and_ordered(self) -> None:
        config = compose_config()
        database = config["services"]["timescaledb"]
        migrations = config["services"]["database-migrations"]
        writer = config["services"]["storage-writer"]

        self.assertEqual(database["container_name"], "iot-timescaledb")
        self.assertEqual(database["image"], "timescale/timescaledb:2.28.3-pg17")
        self.assertIn("healthcheck", database)
        self.assertTrue(
            any(volume["source"] == "timescaledb-data" for volume in database["volumes"])
        )
        self.assertEqual(migrations["container_name"], "iot-database-migrations")
        self.assertEqual(
            migrations["depends_on"]["timescaledb"]["condition"],
            "service_healthy",
        )
        self.assertIn("/migrations/*.sql", " ".join(migrations["command"]))
        self.assertEqual(writer["container_name"], "iot-storage-writer")
        self.assertTrue(writer["read_only"])
        self.assertEqual(
            writer["depends_on"]["database-migrations"]["condition"],
            "service_completed_successfully",
        )
        self.assertEqual(
            writer["depends_on"]["kafka-init"]["condition"],
            "service_completed_successfully",
        )

    def test_optional_profile_adds_a_consistent_fifth_node(self) -> None:
        environment = os.environ.copy()
        environment["EXPECTED_NODES"] = "5"
        config = compose_config(
            "--profile",
            "five-nodes",
            environment=environment,
        )
        services = config["services"]
        edge_services = {
            name: service for name, service in services.items() if name.startswith("edge-")
        }

        self.assertEqual(len(edge_services), 5)
        self.assertEqual(services["edge-5"]["environment"]["NODE_ID"], "node_5")
        self.assertTrue(
            all(
                service["environment"]["EXPECTED_NODES"] == "5"
                for service in edge_services.values()
            )
        )

    def test_grafana_is_named_provisioned_and_local_only(self) -> None:
        config = compose_config()
        grafana = config["services"]["grafana"]

        self.assertEqual(grafana["container_name"], "iot-grafana-dashboard")
        self.assertEqual(grafana["image"], "grafana/grafana:13.1.0")
        self.assertIn("healthcheck", grafana)
        self.assertEqual(
            grafana["depends_on"]["database-migrations"]["condition"],
            "service_completed_successfully",
        )
        self.assertTrue(
            any(volume["source"] == "grafana-data" for volume in grafana["volumes"])
        )
        self.assertEqual(grafana["ports"][0]["host_ip"], "127.0.0.1")
