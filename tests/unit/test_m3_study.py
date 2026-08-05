import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.run_m3_study import manifest_counts


class M3StudyTests(unittest.TestCase):
    def test_manifest_counts_completed_and_failed_runs(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            matrix = root / "smoke"
            matrix.mkdir()
            (matrix / "manifest.json").write_text(
                json.dumps(
                    {
                        "runs": {
                            "one": {"status": "completed"},
                            "two": {"status": "completed"},
                            "three": {"status": "failed"},
                        }
                    }
                ),
                encoding="utf-8",
            )
            with patch("scripts.run_m3_study.RESULTS", root):
                completed, statuses = manifest_counts("smoke")

        self.assertEqual(completed, 2)
        self.assertEqual(statuses, {"completed": 2, "failed": 1})


if __name__ == "__main__":
    unittest.main()
