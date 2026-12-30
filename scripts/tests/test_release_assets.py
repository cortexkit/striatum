"""Exercise release packaging, Linux glibc checks and notice workflow wiring."""

import argparse
from contextlib import redirect_stdout
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from textwrap import dedent
import unittest
from unittest import mock
import warnings
from zipfile import ZipFile, ZipInfo


ASSETS = Path(__file__).resolve().parents[1] / "release" / "assets.py"
sys.path.insert(0, str(ASSETS.parent))
# The line above makes this import possible, so it can't move to the top (E402).
import assets  # noqa: E402

WORKFLOW = ASSETS.parents[2] / ".github" / "workflows" / "release.yml"
NOTICES = "THIRD-PARTY-NOTICES.md"
VERSION = "1.2.3"
REVISION = "a" * 40
CAUSES = "causes-striatum.json"
CAUSES_BYTES = b'{\n  "schema": "cortexkit.causes/v1",\n  "owner": "striatum",\n  "causes": []\n}\n'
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

    def invoke(self, *args, readelf_status=0, causes_status=0):
        return subprocess.run(
            [sys.executable, ASSETS, *args], cwd=self.root, text=True, capture_output=True,
            env=dict(os.environ, PATH=f"{self.root}{os.pathsep}{os.defpath}",
                     READELF_STATUS=str(readelf_status), CAUSES_STATUS=str(causes_status)),
            timeout=10,
        )

    def fixture(self, required):
        manifest = {"manifest": {"module_version": VERSION, "provenance": {"build_git_sha": REVISION}}}
        self.binary.write_text(
            f"#!/bin/sh\nif [ \"$1\" = --causes ]; then\n  printf '%s' '{CAUSES_BYTES.decode()}'\n"
            f"  exit \"$CAUSES_STATUS\"\nfi\nprintf '%s\\n' '{json.dumps(manifest)}'\nexit 0\n"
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
        (self.root / NOTICES).write_text("Fixture notices\n", encoding="utf-8")
        result = self.invoke("pack", self.root, self.archives, "linux-arm64")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.fixture("2.28")

        result = self.invoke("verify-target", self.archives, "linux-arm64", VERSION, REVISION)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("ck-striatum-linux-arm64.zip:ck-striatum: requires GLIBC_2.29", result.stderr)
        self.assertFalse((self.archives / "ck-striatum-linux-arm64.zip.sha256").exists())

    def test_pack_refuses_to_make_a_zip_without_notices(self):
        self.fixture("2.28")
        result = self.invoke("pack", self.root, self.archives, "linux-arm64")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(NOTICES, result.stderr)
        self.assertFalse((self.archives / "ck-striatum-linux-arm64.zip").exists())

    def test_verify_target_refuses_a_zip_without_notices(self):
        self.fixture("2.28")
        self.archives.mkdir()
        path = self.archives / "ck-striatum-linux-arm64.zip"
        with ZipFile(path, "x") as archive:
            archive.write(self.binary, arcname=self.binary.name)

        result = self.invoke("verify-target", self.archives, "linux-arm64", VERSION, REVISION)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(NOTICES, result.stderr)
        self.assertFalse(path.with_suffix(".zip.sha256").exists())

    def test_notice_mtime_and_mode_do_not_change_packaged_bytes(self):
        self.fixture("2.28")
        source = self.root / NOTICES
        content = b"Fixture notices\n"
        source.write_bytes(content)
        source.chmod(0o600)
        result = self.invoke("pack", self.root, self.archives, "linux-arm64")
        self.assertEqual(result.returncode, 0, result.stderr)

        source.chmod(0o755)
        os.utime(source, (946684800, 946684800))
        rebuilt = self.root / "rebuilt"
        result = self.invoke("pack", self.root, rebuilt, "linux-arm64")
        self.assertEqual(result.returncode, 0, result.stderr)

        path = self.archives / "ck-striatum-linux-arm64.zip"
        self.assertEqual(path.read_bytes(), (rebuilt / path.name).read_bytes())
        with ZipFile(path) as archive:
            self.assertEqual(archive.namelist(), [self.binary.name, NOTICES])
            self.assertEqual(archive.read(NOTICES), content)
            self.assertEqual(archive.getinfo(NOTICES).external_attr >> 16, 0o100644)

    def test_verify_target_records_the_packaged_programs_exact_causes_bytes(self):
        self.fixture("2.28")
        (self.root / NOTICES).write_text("Fixture notices\n", encoding="utf-8")
        result = self.invoke("pack", self.root, self.archives, "linux-arm64")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.binary.unlink()

        result = self.invoke("verify-target", self.archives, "linux-arm64", VERSION, REVISION)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.archives / CAUSES).read_bytes(), CAUSES_BYTES)
        self.assertTrue((self.archives / "ck-striatum-linux-arm64.zip.sha256").is_file())

    def test_verify_target_refuses_failed_causes_even_if_it_printed_a_list(self):
        self.fixture("2.28")
        (self.root / NOTICES).write_text("Fixture notices\n", encoding="utf-8")
        result = self.invoke("pack", self.root, self.archives, "linux-arm64")
        self.assertEqual(result.returncode, 0, result.stderr)

        result = self.invoke("verify-target", self.archives, "linux-arm64", VERSION, REVISION, causes_status=3)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("returned non-zero exit status 3", result.stderr)
        self.assertFalse((self.archives / CAUSES).exists())
        self.assertFalse((self.archives / "ck-striatum-linux-arm64.zip.sha256").exists())


def release_program():
    manifest = {"manifest": {"module_version": VERSION, "provenance": {"build_git_sha": REVISION}}}
    return (
        "#!/bin/sh\ncase \"$1\" in\n"
        f"  --causes) printf '%s' '{CAUSES_BYTES.decode()}' ;;\n"
        f"  --print-manifest) printf '%s\\n' '{json.dumps(manifest)}' ;;\n"
        "  *) exit 2 ;;\nesac\n"
    ).encode("utf-8")


def write_mac_app(path, *, left_out=None, beside=None, mode=0o100755):
    program = ZipInfo(assets.member_name(assets.MAC_TARGETS[0]))
    program.create_system = 3
    program.external_attr = mode << 16
    files = {
        program: release_program(),
        ZipInfo(f"{assets.MAC_APP}/Contents/Info.plist"): b"<plist/>",
        ZipInfo(f"{assets.MAC_APP}/Contents/Resources/{NOTICES}"): b"Fixture notices\n",
    }
    if beside:
        files[ZipInfo(beside)] = b"stray"
    with ZipFile(path, "w") as archive:
        for entry, content in files.items():
            if not (left_out and entry.filename.endswith(left_out)):
                archive.writestr(entry, content)


class MacAppTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.path = Path(scratch.name) / "ck-striatum-darwin-arm64.zip"

    def member(self, **changes):
        write_mac_app(self.path, **changes)
        with ZipFile(self.path) as archive:
            return assets.archive_member(archive, assets.MAC_TARGETS[0]).filename

    def test_finds_the_program_inside_the_app(self):
        self.assertEqual(self.member(), "AI Model Routing.app/Contents/MacOS/ck-striatum")

    def test_refuses_an_app_without_its_parts_or_with_a_file_beside_it(self):
        for changes in ({"left_out": "ck-striatum"}, {"left_out": NOTICES}, {"beside": "ck-striatum"}):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, "expected only AI Model Routing.app"):
                self.member(**changes)
        with self.assertRaisesRegex(ValueError, "must be a regular executable"):
            self.member(mode=0o100644)


class ReleaseManifestTests(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.built = self.root / "built-assets"
        self.output = self.root / "release-assets"
        self.tool = self.root / "scripts/release/assets.py"
        self.tool.parent.mkdir(parents=True)
        shutil.copyfile(ASSETS, self.tool)
        (self.root / "crates").mkdir()
        (self.root / "crates/striatum-store").symlink_to(ASSETS.parents[2] / "crates/striatum-store", target_is_directory=True)
        self.baseline = self.root / "crates/striatum-module/causes-baseline.json"
        self.baseline.parent.mkdir()
        self.baseline.write_bytes(b"null\n")
        self.page = self.root / "docs/module/striatum.md"
        self.page.parent.mkdir(parents=True)
        (self.root / NOTICES).write_text("Fixture notices\n", encoding="utf-8")
        self.page.write_text("# Fixture page\n", encoding="utf-8")
        for target in assets.TARGETS:
            directory = self.built / f"build-{target}"
            path = assets.archive_path(directory, target)
            if target in assets.MAC_TARGETS:
                directory.mkdir(parents=True)
                write_mac_app(path)
            else:
                program = self.root / assets.member_name(target)
                program.write_bytes(release_program())
                program.chmod(0o755)
                self.invoke("pack", self.root, directory, target)
            self.write_checksum(path)
            (directory / CAUSES).write_bytes(CAUSES_BYTES)

    @staticmethod
    def write_checksum(path):
        path.with_name(f"{path.name}.sha256").write_bytes(assets.checksum(path))

    def invoke(self, *args, check=True):
        return subprocess.run(
            [sys.executable, self.tool, *args], check=check, capture_output=True, text=True, timeout=30,
            env=dict(os.environ, STRIATUM_REQUIRES_CORE="0.25.19"),
        )

    def assemble(self, *, check=True):
        return self.invoke("assemble", self.built, self.output, REVISION, "--page", self.page, check=check)

    def test_names_both_databases_with_their_newest_migration(self):
        self.assemble()
        manifest = json.loads((self.output / "release-manifest.json").read_text(encoding="utf-8"))

        crate = ASSETS.parents[2] / "crates" / "striatum-store"
        newest = {
            name: max(int(path.name[:3]) for path in (crate / folder).glob("*.sql"))
            for name, folder in (("store.db", "migrations"), ("history.db", "history-migrations"))
        }
        self.assertEqual(newest, {"store.db": 121, "history.db": 1})
        self.assertEqual(manifest, {
            "binaries": {"ck-striatum": {"reports": REVISION}},
            "requires_core": "0.25.19",
            "stores": newest,
            "restore": {"how": "nothing"},
        })

    def check_release(self):
        return self.invoke("check-release", self.output, REVISION, "--page", self.page, check=False)

    def test_check_release_uses_the_native_archive_to_verify_causes(self):
        self.assemble()
        args = argparse.Namespace(directory=self.output, revision=REVISION, page=self.page)
        for system, machine, target in (("linux", "x86_64", "linux-x64"), ("darwin", "arm64", "darwin-arm64"),
                                        ("darwin", "x86_64", "darwin-x64")):
            with self.subTest(target=target), mock.patch.object(assets.sys, "platform", system), \
                    mock.patch.object(assets.platform, "machine", return_value=machine), \
                    mock.patch.object(assets, "CAUSES_BASELINE", self.baseline), \
                    mock.patch.dict(os.environ, STRIATUM_REQUIRES_CORE="0.25.19"), \
                    mock.patch.object(assets, "packaged_causes", return_value=CAUSES_BYTES) as probe, \
                    redirect_stdout(io.StringIO()):
                assets.check_release(args)
                probe.assert_called_once_with(self.output / f"ck-striatum-{target}.zip", target, REVISION)

    def test_a_tag_publishes_only_the_assembled_files_unchanged(self):
        self.assemble()
        whole = self.check_release()
        self.assertEqual(whole.returncode, 0, whole.stderr)
        self.assertIn("  release-manifest.json\n", whole.stdout)

        page = self.output / "module-striatum.md"
        manifest = self.output / "release-manifest.json"
        archive = self.output / "ck-striatum-linux-x64.zip"
        for path, content, reason in (
            (page, b"# Another page\n", "differs from"),
            (manifest, manifest.read_bytes().replace(b"0.25.19", b"0.25.18"), "isn't the manifest"),
            (archive, archive.read_bytes() + b"x", "checksum does not match the ZIP"),
            (self.output / "extra.txt", b"extra", "unexpected"),
        ):
            with self.subTest(path=path.name):
                before = path.read_bytes() if path.exists() else None
                path.write_bytes(content)
                refused = self.check_release()
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn(reason, refused.stderr)
                if before is None:
                    path.unlink()
                else:
                    path.write_bytes(before)
        self.assertEqual(self.check_release().returncode, 0)

    def test_refuses_a_checkout_without_migrations(self):
        empty_checkout = self.root / "empty-checkout"
        empty_checkout.mkdir()
        with self.assertRaisesRegex(ValueError, "no migration names the schema of store.db"):
            assets.store_formats(empty_checkout)

    def test_assembles_only_public_files_and_matching_causes_bytes_and_checksum(self):
        self.assemble()
        archive_names = {f"ck-striatum-{target}.zip" for target in assets.TARGETS}
        self.assertEqual({path.name for path in self.output.iterdir()}, archive_names | {
            f"{name}.sha256" for name in archive_names
        } | {CAUSES, f"{CAUSES}.sha256", "module-striatum.md", "module-striatum.md.sha256", "release-manifest.json"})
        for target in assets.TARGETS:
            archived = self.built / f"build-{target}" / f"ck-striatum-{target}.zip"
            self.assertEqual((self.output / archived.name).read_bytes(), archived.read_bytes())
        self.assertEqual((self.output / CAUSES).read_bytes(), CAUSES_BYTES)
        self.assertEqual((self.output / f"{CAUSES}.sha256").read_bytes(),
                         f"{sha256(CAUSES_BYTES).hexdigest()}  {CAUSES}\n".encode("ascii"))

    def test_assemble_compares_every_capture_byte_to_the_packaged_program(self):
        for target in assets.TARGETS:
            with self.subTest(target=target):
                capture = self.built / f"build-{target}" / CAUSES
                capture.write_bytes(CAUSES_BYTES.replace(b"\n", b"\r\n"))
                refused = self.assemble(check=False)
                self.assertEqual(refused.returncode, 1, refused.stdout)
                self.assertIn(f"{capture}: differs from ck-striatum-linux-x64.zip --causes", refused.stderr)
                self.assertFalse(self.output.exists())
                capture.write_bytes(CAUSES_BYTES)

    def test_assemble_refuses_missing_and_unlisted_files_in_each_artifact(self):
        directory = self.built / "build-linux-arm64"
        capture = directory / CAUSES
        capture.unlink()
        refused = self.assemble(check=False)
        self.assertEqual(refused.returncode, 1, refused.stdout)
        self.assertIn(f"missing ['{CAUSES}']", refused.stderr)
        capture.write_bytes(CAUSES_BYTES)

        # A merged artifact download could overwrite the copy in the right folder.
        duplicate = "ck-striatum-linux-x64.zip"
        shutil.copyfile(self.built / "build-linux-x64" / duplicate, directory / duplicate)
        refused = self.assemble(check=False)
        self.assertEqual(refused.returncode, 1, refused.stdout)
        self.assertIn(f"unexpected ['{duplicate}']", refused.stderr)
        self.assertFalse(self.output.exists())

    def test_finished_release_rejects_missing_extra_and_different_causes(self):
        self.assemble()
        causes = self.output / CAUSES
        sidecar = self.output / f"{CAUSES}.sha256"
        for path in (causes, sidecar):
            with self.subTest(path=path.name):
                content = path.read_bytes()
                path.unlink()
                result = self.check_release()
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn(f"missing ['{path.name}']", result.stderr)
                path.write_bytes(content)

        extra = self.output / "causes-linux-x64.json"
        extra.write_bytes(CAUSES_BYTES)
        result = self.check_release()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"unexpected ['{extra.name}']", result.stderr)
        extra.unlink()

        causes.write_bytes(CAUSES_BYTES + b"\n")
        result = self.check_release()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("checksum does not match the causes list", result.stderr)
        self.write_checksum(causes)
        result = self.check_release()
        self.assertEqual(result.returncode, 1, result.stdout)
        target = assets.native_target()
        self.assertIn(f"differs from ck-striatum-{target}.zip --causes", result.stderr)

    def test_assemble_and_check_release_refuse_duplicate_zip_members(self):
        self.assemble()
        name = "ck-striatum-linux-arm64.zip"
        for archive, verify in ((self.built / "build-linux-arm64" / name, lambda: self.assemble(check=False)),
                                (self.output / name, self.check_release)):
            with self.subTest(archive=archive):
                with warnings.catch_warnings(), ZipFile(archive, "a") as zipped:
                    warnings.filterwarnings("ignore", message="Duplicate name:", category=UserWarning)
                    zipped.writestr(NOTICES, b"Extra notices\n")
                self.write_checksum(archive)
                result = verify()
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn("duplicate ZIP member names", result.stderr)

    def test_build_and_reuse_require_a_present_well_formed_checkout_baseline(self):
        # A missing baseline file is not the same as declaring that no earlier causes list exists.
        self.assemble()
        self.assertEqual(self.check_release().returncode, 0)
        for content, reason in ((None, "required release baseline is missing"),
                                (b"", "invalid causes JSON"), (b"{}", "expected a striatum causes list or null")):
            with self.subTest(content=content):
                if content is None:
                    self.baseline.unlink()
                else:
                    self.baseline.write_bytes(content)
                for result in (self.assemble(check=False), self.check_release()):
                    self.assertEqual(result.returncode, 1, result.stdout)
                    self.assertIn("causes-baseline.json", result.stderr)
                    self.assertIn(reason, result.stderr)

    def rehearse(self):
        # Execute the workflow's shell commands without GitHub or credentials.
        publish = WORKFLOW.read_text(encoding="utf-8").split("\n  publish:\n", 1)[1]
        check_step = re.search(r"^        run: (.*assets\.py check-release .*)$", publish, re.M)
        if check_step is None:
            self.fail("The publish job has no check-release command")
        draft_step = next(step for step in publish.split("\n      - ") if "gh release create" in step)
        draft = dedent(draft_step.split("        run: |\n", 1)[1])
        log = self.root / "gh-calls"
        log.write_text("", encoding="utf-8")
        gh = self.root / "gh"
        gh.write_text(
            "#!/bin/sh\nprintf '%s %s\\n' \"$1\" \"$2\" >> \"$GH_CALLS\"\n"
            "case \"$1 $2\" in\n"
            "  'release create'|'release delete') exit 0 ;;\n"
            "  'release download') cp -R fixture-draft draft-assets ;;\n"
            "  *) exit 2 ;;\nesac\n", encoding="utf-8",
        )
        gh.chmod(0o755)
        text = self.root / "release-text"
        text.mkdir(exist_ok=True)
        (text / "title.txt").write_text("Fixture release\n", encoding="utf-8")
        (text / "text.md").write_text("Fixture notes\n", encoding="utf-8")
        result = subprocess.run(
            ["bash", "-eo", "pipefail", "-c", f"{check_step[1]}\n{draft}"], cwd=self.root,
            capture_output=True, text=True, timeout=30,
            env=dict(os.environ, PATH=f"{self.root}{os.pathsep}{os.environ['PATH']}",
                     STRIATUM_REQUIRES_CORE="0.25.19", RELEASE_REVISION=REVISION, REHEARSAL="true",
                     GH_CALLS=str(log), GITHUB_REF_NAME="fixture", GITHUB_RUN_ID="1",
                     GITHUB_STEP_SUMMARY=str(self.root / "summary")),
        )
        return result, log.read_text(encoding="utf-8").splitlines()

    def test_rehearsal_does_not_create_a_draft_if_preflight_fails(self):
        self.assemble()
        (self.output / CAUSES).unlink()
        result, calls = self.rehearse()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn(f"missing ['{CAUSES}']", result.stderr)
        self.assertEqual(calls, [])

    def test_rehearsal_rejects_bad_draft_bytes_and_never_publishes(self):
        self.assemble()
        for change in (None, "missing", "different", "duplicate", "unlisted"):
            with self.subTest(change=change):
                draft = self.root / "fixture-draft"
                shutil.copytree(self.output, draft)
                if change == "missing":
                    (draft / CAUSES).unlink()
                elif change == "different":
                    (draft / CAUSES).write_bytes(CAUSES_BYTES + b"\n")
                elif change == "duplicate":
                    with warnings.catch_warnings(), ZipFile(draft / "ck-striatum-linux-x64.zip", "a") as zipped:
                        warnings.filterwarnings("ignore", message="Duplicate name:", category=UserWarning)
                        zipped.writestr(NOTICES, b"Extra notices\n")
                elif change == "unlisted":
                    (draft / "extra.txt").write_bytes(b"stray")
                result, calls = self.rehearse()
                self.assertEqual(result.returncode, 0 if change is None else 1, result.stderr)
                self.assertEqual(calls, ["release create", "release download", "release delete"])
                shutil.rmtree(draft)
                shutil.rmtree(self.root / "draft-assets")


class TestedRunTests(unittest.TestCase):
    """A tag takes the packages of the one run that people tested."""

    def find(self, *runs, later=()):
        """Each page holds (id, commit, event, conclusion, workflow file)."""
        endpoint = "repos/o/r/actions/artifacts?name=release-assets&per_page=100"
        pages = [
            {"artifacts": [{"expired": False, "workflow_run": {"id": run[0], "head_sha": run[1]}} for run in page]}
            for page in ((runs, later) if later else (runs,))
        ]
        answers = {}
        for run_id, _, event, conclusion, path in (*runs, *later):
            answers[f"repos/o/r/actions/runs/{run_id}"] = {"event": event, "conclusion": conclusion, "path": path}

        def gh(command, *, check, stdout):
            self.assertEqual(command[:2], ["gh", "api"])
            path = command[2]
            if path == endpoint:
                answer = pages if command[3:] == ["--paginate", "--slurp"] else pages[0]
            else:
                answer = answers[path]
            return subprocess.CompletedProcess(command, 0, stdout=json.dumps(answer).encode())

        printed = io.StringIO()
        with mock.patch.dict(os.environ, GITHUB_REPOSITORY="o/r"), \
                mock.patch.object(subprocess, "run", gh), redirect_stdout(printed):
            assets.tested_run(argparse.Namespace(revision=REVISION))
        return printed.getvalue().strip()

    def test_takes_the_green_hand_started_run_of_this_commit(self):
        ours = ".github/workflows/release.yml"
        self.assertEqual("7", self.find(
            (4, "f" * 40, "workflow_dispatch", "success", ours),
            (5, REVISION, "workflow_dispatch", "failure", ours),
            (6, REVISION, "push", "success", ".github/workflows/ci.yml"),
            (7, REVISION, "workflow_dispatch", "success", ours),
        ))

    def test_refuses_when_no_run_or_more_than_one_made_packages(self):
        ours = ".github/workflows/release.yml"
        with self.assertRaisesRegex(ValueError, "no finished run made packages"):
            self.find((4, "f" * 40, "workflow_dispatch", "success", ours))
        with self.assertRaisesRegex(ValueError, r"runs \[7, 8\] all made packages"):
            self.find((8, REVISION, "workflow_dispatch", "success", ours), (7, REVISION, "workflow_dispatch", "success", ours))

    def test_finds_the_only_tested_run_on_the_second_page(self):
        ours = ".github/workflows/release.yml"
        self.assertEqual("7", self.find(
            (4, "f" * 40, "workflow_dispatch", "success", ours),
            later=((7, REVISION, "workflow_dispatch", "success", ours),),
        ))

    def test_refuses_tested_runs_on_different_pages(self):
        ours = ".github/workflows/release.yml"
        with self.assertRaisesRegex(ValueError, r"runs \[7, 8\] all made packages"):
            self.find(
                (7, REVISION, "workflow_dispatch", "success", ours),
                later=((8, REVISION, "workflow_dispatch", "success", ours),),
            )


class ReleaseWorkflowTests(unittest.TestCase):
    def test_a_tag_builds_nothing_and_publishes_only_checked_files(self):
        workflow = WORKFLOW.read_text(encoding="utf-8")
        jobs = dict(re.findall(r"^  ([a-z0-9-]+):\n((?: {4,}[^\n]*\n|\n)+)", workflow.split("\njobs:\n", 1)[1], re.M))
        self.assertIn("    if: github.event_name == 'workflow_dispatch' && !inputs.rehearse_publishing\n", jobs["build"])
        self.assertEqual([name for name, job in jobs.items() if "contents: write" in job], ["publish"])
        publish = jobs["publish"]
        self.assertLess(publish.index("assets.py tested-run"), publish.index("actions/download-artifact@"))
        self.assertLess(publish.index("assets.py check-release"), publish.index("gh release create"))
        # A rehearsal leaves before the one line that makes a release public.
        self.assertEqual(workflow.count("--draft=false"), 1)
        rehearsal_ends = publish.index("exit 0")
        self.assertLess(publish.index("diff -r release-assets draft-assets"), rehearsal_ends)
        self.assertLess(rehearsal_ends, publish.index("--draft=false"))

    def test_all_release_targets_generate_and_check_notices_before_upload(self):
        workflow = WORKFLOW.read_text(encoding="utf-8")
        build_job = re.search(r"^  build:\n((?: +[^\n]*\n|\n)+)", workflow, re.M)
        if build_job is None:
            self.fail("release workflow has no build job")
        build = build_job[1]
        matrix = dict(re.findall(r"^          - target: (\S+)\n"
                                 r"            runner: \S+\n"
                                 r"            rust_target: (\S+)$", build, re.M))
        self.assertEqual(matrix, {
            "darwin-arm64": "aarch64-apple-darwin",
            "darwin-x64": "x86_64-apple-darwin",
            "linux-x64": "x86_64-unknown-linux-gnu",
            "linux-arm64": "aarch64-unknown-linux-gnu",
            "windows-x64": "x86_64-pc-windows-msvc",
            "windows-arm64": "aarch64-pc-windows-msvc",
        })

        steps = re.split(r"^      - ", build.split("    steps:\n", 1)[1], flags=re.M)[1:]
        action = "uses: cortexkit/commons/.github/actions/third-party-notices@"
        notice_steps = [(index, step) for index, step in enumerate(steps) if action in step]
        self.assertEqual(len(notice_steps), 2)
        (generate_index, generate), (check_index, check) = notice_steps
        pins = []
        for step, mode in ((generate, "generate"), (check, "check")):
            with self.subTest(mode=mode):
                pin = re.findall(r"^        " + re.escape(action) + r"([0-9a-f]{40})$", step, re.M)
                self.assertEqual(len(pin), 1)
                pins.extend(pin)
                self.assertNotRegex(step, r"(?m)^        (if|continue-on-error):")
                self.assertIn(f"          mode: {mode}\n", step)
                self.assertIn("          manifest-paths: crates/striatum-module/Cargo.toml\n", step)
                # scripts/release-build.sh links Linux programs with Zig for glibc 2.28. The notices
                # must name what Zig adds, and that depends on both values.
                self.assertIn("          target: ${{ matrix.rust_target }}${{ runner.os == 'Linux' && '.2.28' || '' }}\n", step)
                self.assertIn("          linker: ${{ runner.os == 'Linux' && 'zig' || '' }}\n", step)
                self.assertIn("          program-name: ck-striatum\n", step)
                self.assertNotRegex(step, r"(?m)^          (features|no-default-features):")
        self.assertEqual(len(set(pins)), 1, "generate and check must pin the same commit")
        self.assertIn(f"          output: ${{{{ env.RELEASE_DIR }}}}/{NOTICES}\n", generate)
        self.assertIn("          archive: target/release-assets/ck-striatum-${{ matrix.target }}.zip\n", check)

        def step_index(marker):
            return next(index for index, step in enumerate(steps) if marker in step)

        self.assertLess(step_index('scripts/release-build.sh "$RUST_TARGET"'), generate_index)
        for pack in ("actions/macos-module-app@", "scripts/release/assets.py pack"):
            with self.subTest(pack=pack):
                self.assertLess(generate_index, step_index(pack))
                self.assertLess(step_index(pack), check_index)
        self.assertLess(check_index, step_index("uses: actions/upload-artifact@"))

    def test_native_causes_captures_are_assembled_from_separate_artifacts(self):
        workflow = WORKFLOW.read_text(encoding="utf-8")
        build = workflow.split("\n  build:\n", 1)[1].split("\n  start-on-macos-15:\n", 1)[0]
        capture = next(step for step in build.split("\n      - ") if "assets.py verify-target" in step)
        self.assertNotRegex(capture, r"(?m)^        (if|continue-on-error):")
        self.assertIn('verify-target target/release-assets "$RELEASE_TARGET" "$RELEASE_VERSION" "$RELEASE_REVISION"', capture)
        self.assertLess(build.index("assets.py verify-target"), build.index("uses: actions/upload-artifact@"))
        self.assertIn("          name: build-${{ matrix.target }}\n          path: target/release-assets/\n", build)

        assembly = workflow.split("\n  assemble:\n", 1)[1].split("\n  publish:\n", 1)[0]
        self.assertIn("          pattern: build-*\n          path: built-assets\n          merge-multiple: false\n", assembly)
        self.assertLess(assembly.index("actions/download-artifact@"), assembly.index("assets.py assemble built-assets release-assets"))
        self.assertLess(assembly.index("assets.py assemble built-assets release-assets"), assembly.index("actions/upload-artifact@"))

        publish = workflow.split("\n  publish:\n", 1)[1]
        self.assertNotIn("GH_TOKEN", publish.split("    steps:\n", 1)[0])
        preflight = next(step for step in publish.split("\n      - ") if "assets.py check-release" in step)
        self.assertNotRegex(preflight, r"(?m)^        (if|continue-on-error|env):")
