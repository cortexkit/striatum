"""Fixtures for the check of names in the documents."""

import runpy
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CHECK = runpy.run_path(str(ROOT / "scripts/doc-names.py"))
SOURCE = "enum Reason { ColdBelowFloor }\nfn a_full_disk_is_said() {}\n"


class DocNamesTests(unittest.TestCase):
    def test_the_gate_runs_it(self):
        gate = (ROOT / "scripts/rust-test-gate.sh").read_text()
        self.assertIn("python3 -m unittest scripts/tests/test_doc_names.py", gate)
        self.assertIn("python3 scripts/doc-names.py", gate)

    def scan(self, text):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for path, content in (
                ("crates/probe/src/lib.rs", SOURCE),
                ("docs/specs/probe.md", text),
            ):
                (root / path).parent.mkdir(parents=True, exist_ok=True)
                (root / path).write_text(content)
            return CHECK["scan"](root)

    def test_names_that_the_source_has_pass(self):
        text = (
            "Test: `a_full_disk_is_said`, reason `cold_below_floor`, word `store_db`"
            " (`crates/probe/src/lib.rs`).\n"
        )
        self.assertEqual(self.scan(text), [])

    def test_a_gone_test_a_gone_file_and_a_line_number_are_named(self):
        text = (
            "Test: `a_full_disk_was_said`.\n"
            "(`crates/probe/src/gone.rs`)\n"
            "(`crates/probe/src/lib.rs:1-2`)\n"
        )
        self.assertEqual(
            self.scan(text),
            [
                "docs/specs/probe.md:1: `a_full_disk_was_said` is not in the source",
                "docs/specs/probe.md:2: `crates/probe/src/gone.rs` does not exist",
                "docs/specs/probe.md:3: `crates/probe/src/lib.rs:1-2` names a line",
            ],
        )


if __name__ == "__main__":
    unittest.main()
