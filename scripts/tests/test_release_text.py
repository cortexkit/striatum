"""Exercise the shared release text script on small module pages."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "release" / "release_text.py"
ROOT = SCRIPT.parents[2]
DOCS = "https://docs.example.com/sample/"


class ReleaseTextTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.page("# Sample Plain Name\n\nSample does one thing.\n")
        self.manifest({"requires_core": "0.25.12"})

    def page(self, text):
        (self.root / "module-sample.md").write_text(text, encoding="utf-8")

    def manifest(self, value):
        (self.root / "release-manifest.json").write_text(json.dumps(value), encoding="utf-8")

    def run_script(self, *extra, version="0.1.0"):
        return subprocess.run(
            [sys.executable, str(SCRIPT), str(self.root), "--module", "Sample", "--version", version,
             "--docs", DOCS, "--output", str(self.root / "out"), *extra],
            capture_output=True, text=True, check=False,
        )

    def text(self, *extra):
        result = self.run_script(*extra)
        self.assertEqual(result.returncode, 0, result.stderr)
        out = self.root / "out"
        return (out / "title.txt").read_text(encoding="utf-8"), (out / "text.md").read_text(encoding="utf-8")

    def test_title_and_text_come_from_the_page_and_the_manifest(self):
        self.page(
            "# Sample Plain Name\n\n## Intro\n\nSample helps with [many\nthings](../other.md), e.g. one or two."
            " It does more, too.\n\n- a list\n"
        )
        title, text = self.text()
        self.assertEqual(title, "Sample Plain Name (Sample) 0.1.0\n")
        self.assertEqual(text.splitlines()[0], "Sample helps with many things, e.g. one or two.")
        self.assertIn("It needs CortexKit 0.25.12 or newer.", text)
        self.assertTrue(text.endswith(f"]({DOCS})\n"), text)

    def test_changes_follow_the_fixed_text(self):
        changes = self.root / "changes.md"
        changes.write_text("- One fix.\n", encoding="utf-8")
        _, text = self.text("--changes", str(changes))
        self.assertTrue(text.endswith(f"]({DOCS})\n\n## What's new\n\n- One fix.\n"), text)

    def test_missing_facts_are_refused_instead_of_left_out(self):
        for page, manifest, version, reason in [
            ("# Name\n\n- only a list\n", {"requires_core": "0.25.12"}, "0.1.0", "before any list"),
            ("Text without a name.\n", {"requires_core": "0.25.12"}, "0.1.0", "first-level heading"),
            ("# Name\n\nNo end\n", {"requires_core": "0.25.12"}, "0.1.0", "no complete sentence"),
            ("# Name\n\nFine.\n", {}, "0.1.0", "names no requires_core"),
            ("# Name\n\nFine.\n", {"requires_core": "0.25.12"}, "v1", "not a version"),
        ]:
            with self.subTest(reason=reason):
                self.page(page)
                self.manifest(manifest)
                result = self.run_script(version=version)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(reason, result.stderr)

    def test_routings_own_page_gives_its_public_sentence(self):
        self.page((ROOT / "docs" / "module" / "striatum.md").read_text(encoding="utf-8"))
        title, text = self.text()
        self.assertEqual(title, "AI Model Routing (Sample) 0.1.0\n")
        self.assertTrue(text.startswith("AI Model Routing decides which AI model"), text)

    def test_the_release_uses_the_written_text(self):
        workflow = (ROOT / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
        self.assertIn("--notes-file release-text/text.md", workflow)
        self.assertNotIn("--generate-notes", workflow)


if __name__ == "__main__":
    unittest.main()
