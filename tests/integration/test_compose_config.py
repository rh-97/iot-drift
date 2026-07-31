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

        self.assertEqual(set(services), {"edge-1", "edge-2", "edge-3", "edge-4"})
        self.assertEqual(
            {service["environment"]["NODE_ID"] for service in services.values()},
            {"node_1", "node_2", "node_3", "node_4"},
        )
        self.assertEqual(
            {service["image"] for service in services.values()},
            {"iot-drift-edge:local"},
        )

    def test_every_node_has_health_and_runtime_hardening(self) -> None:
        services = compose_config()["services"]

        for name, service in services.items():
            with self.subTest(service=name):
                self.assertIn("healthcheck", service)
                self.assertTrue(service["read_only"])
                self.assertIn("no-new-privileges:true", service["security_opt"])
                self.assertTrue(
                    any(mount.startswith("/tmp:") for mount in service["tmpfs"])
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

        self.assertEqual(len(services), 5)
        self.assertEqual(services["edge-5"]["environment"]["NODE_ID"], "node_5")
        self.assertTrue(
            all(
                service["environment"]["EXPECTED_NODES"] == "5"
                for service in services.values()
            )
        )
