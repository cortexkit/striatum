"""Exercise the Linux release commands with GNU readelf output fixtures."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ASSETS = Path(__file__).resolve().parents[1] / "release" / "assets.py"
VERSION = "1.2.3"
REVISION = "a" * 40
VERSION_INFO = """
Version definition section '.gnu.version_d' contains 1 entry:
  0x0000: Rev: 1  Flags: none  Index: 2  Cnt: 1  Name: GLIBC_2.38

Version needs section '.gnu.version_r' contains 1 entry:
  0x0000: Version: 1  File: libc.so.6  Cnt: 2
  0x0010:   Name: GLIBC_{required}  Flags: none  Version: 3
  0x0020:   Name: GLIBC_2.4  Flags: none  Version: 4
"""


class ReleaseGlibcTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.binary = self.root / "ck-striatum"
        self.archives = self.root / "assets"
        # Return the fixture bytes from the named file, so an archive check
        # has to read the extracted member and not the original source file.
        readelf = self.root / "readelf"
        readelf.write_text(
            "#!/bin/sh\n"
            "test \"$#\" = 4 && test \"$1 $2 $3\" = '--wide --version-info --' || exit 2\n"
            "cat \"$4\" || exit 2\n"
            "exit \"$READELF_STATUS\"\n",
            encoding="utf-8",
        )
        readelf.chmod(0o755)

    def invoke(self, *args, readelf_status=0):
        return subprocess.run(
            [sys.executable, ASSETS, *args], cwd=self.root, text=True, capture_output=True,
            env=dict(os.environ, PATH=f"{self.root}{os.pathsep}{os.defpath}", READELF_STATUS=str(readelf_status)),
            timeout=10,
        )

    def fixture(self, required):
        manifest = {"manifest": {"module_version": VERSION, "provenance": {"build_git_sha": REVISION}}}
        self.binary.write_text(
            f"#!/bin/sh\nprintf '%s\\n' '{json.dumps(manifest)}'\nexit 0\n"
            + VERSION_INFO.format(required=required),
            encoding="utf-8",
        )
        self.binary.chmod(0o755)

    def test_accepts_glibc_2_28_and_ignores_version_definitions(self):
        self.fixture("2.28")
        result = self.invoke("check-glibc", self.binary.name)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("requires GLIBC_2.28 (limit GLIBC_2.28)", result.stdout)

    def test_rejects_glibc_2_29(self):
        self.fixture("2.29")
        result = self.invoke("check-glibc", self.binary.name)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("requires GLIBC_2.29, above the GLIBC_2.28 limit", result.stderr)

    def test_rejects_failed_readelf_even_if_stdout_shows_a_supported_version(self):
        self.fixture("2.28")
        result = self.invoke("check-glibc", self.binary.name, readelf_status=3)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("returned non-zero exit status 3", result.stderr)

    def test_rejects_a_zip_containing_glibc_2_29_even_if_the_source_is_compatible(self):
        self.fixture("2.29")
        result = self.invoke("pack", self.root, self.archives, "linux-arm64")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.fixture("2.28")

        result = self.invoke("verify-target", self.archives, "linux-arm64", VERSION, REVISION)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("ck-striatum-linux-arm64.zip:ck-striatum: requires GLIBC_2.29", result.stderr)
        self.assertFalse((self.archives / "ck-striatum-linux-arm64.zip.sha256").exists())
