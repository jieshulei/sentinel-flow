"""Adapted from the original repository's fresh-interpreter import guard."""

import subprocess
import sys
import unittest
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parents[1]


class ModuleBoundaryTests(unittest.TestCase):
    def test_core_imports_do_not_load_demo_or_adapters(self) -> None:
        source = """
import importlib
import sys

module, *forbidden = sys.argv[1:]
importlib.import_module(module)
loaded = [
    name for name in sys.modules
    if any(name == prefix or name.startswith(prefix + '.') for prefix in forbidden)
]
assert not loaded, loaded
"""
        forbidden = ("sentinel_flow.adapters", "sentinel_flow.demo", "sentinel_flow.__main__")
        for part in ("ledger", "leases", "outbox", "delivery"):
            with self.subTest(module=part):
                result = subprocess.run(
                    (
                        sys.executable,
                        "-B",
                        "-S",
                        "-c",
                        source,
                        f"sentinel_flow.core.{part}",
                        *forbidden,
                    ),
                    cwd=REPOSITORY,
                    capture_output=True,
                    encoding="utf-8",
                    timeout=10,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
