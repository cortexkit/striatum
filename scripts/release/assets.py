"""Package and verify Striatum's installer assets on the release runners."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile, ZipInfo


BINARY = "ck-striatum"
NOTICES = "THIRD-PARTY-NOTICES.md"
TARGETS = ("darwin-arm64", "darwin-x64", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
REFERENCE_TARGET = "linux-x64"
# The macOS program comes inside an app, which the workflow makes with CortexKit's
# shared step. Its signature covers the whole app, so the program never runs alone.
MAC_TARGETS = ("darwin-arm64", "darwin-x64")
MAC_APP = "AI Model Routing.app"
GLIBC_FLOOR = (2, 28)
TRIPLET = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
# The public documentation page ships with every release so the documentation
# site can publish the page that matches the installed version.
PAGE = "module-striatum.md"
CAUSES = "causes-striatum.json"
CAUSES_BASELINE = Path(__file__).resolve().parents[2] / "crates/striatum-module/causes-baseline.json"
MANIFEST = "release-manifest.json"
# What a release carries beside the archives.
PUBLISHED_BESIDE = {PAGE, f"{PAGE}.sha256", CAUSES, f"{CAUSES}.sha256", MANIFEST}
WORKFLOW = ".github/workflows/release.yml"
# The databases in routing's data folder, with the migrations of each. `ck
# upgrade` copies only databases that the release names, and undoing an upgrade
# needs that copy: an older program refuses a newer schema.
STORES = {
    "store.db": "crates/striatum-store/migrations",
    "history.db": "crates/striatum-store/history-migrations",
}


def native_target():
    """The archive whose program this computer can start."""
    if sys.platform != "darwin":
        return REFERENCE_TARGET
    return "darwin-arm64" if platform.machine() == "arm64" else "darwin-x64"


def archive_path(directory, target):
    return directory / f"{BINARY}-{target}.zip"


def member_name(target):
    if target in MAC_TARGETS:
        return f"{MAC_APP}/Contents/MacOS/{BINARY}"
    return f"{BINARY}.exe" if target.startswith("windows-") else BINARY


def pack(args):
    name = member_name(args.target)
    source = args.source / NOTICES
    notices = source.read_bytes()
    if not notices:
        raise ValueError(f"{source}: notices must not be empty")
    # Keep the ZIP independent of when the notices were written and their local file permissions.
    entry = ZipInfo(NOTICES)
    entry.create_system = 3  # Store Unix mode bits on every runner.
    entry.external_attr = (stat.S_IFREG | 0o644) << 16
    args.directory.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive_path(args.directory, args.target), "x", ZIP_DEFLATED) as archive:
        archive.write(args.source / name, arcname=name)
        archive.writestr(entry, notices, compress_type=ZIP_DEFLATED)


def checksum(archive):
    digest = hashlib.sha256()
    with archive.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return f"{digest.hexdigest()}  {archive.name}\n".encode("ascii")


def archive_member(archive, target):
    expected = member_name(target)
    members = archive.infolist()
    entries = {entry.filename: entry for entry in members}
    if len(entries) != len(members):
        raise ValueError(f"{archive.filename}: duplicate ZIP member names")
    if target in MAC_TARGETS:
        # The shared step has compared every file of the app, which takes a Mac.
        # The job that collects all targets runs on Linux, so it only checks
        # that the ZIP holds the app and nothing else.
        required = [expected, f"{MAC_APP}/Contents/Resources/{NOTICES}"]
        complete = all(name in entries for name in required) and all(name.startswith(f"{MAC_APP}/") for name in entries)
        inventory = f"only {MAC_APP} with nonempty {BINARY} and {NOTICES} inside"
    else:
        required = [expected, NOTICES]
        complete = list(entries) == required
        inventory = f"only nonempty {expected} and {NOTICES} at the ZIP root"
    if not complete or not all(entries[name].file_size for name in required):
        raise ValueError(f"{archive.filename}: expected {inventory}")
    if not target.startswith("windows-"):
        mode = entries[expected].external_attr >> 16
        if not stat.S_ISREG(mode) or not mode & stat.S_IXUSR:
            raise ValueError(f"{archive.filename}: {expected} must be a regular executable")
    return entries[expected]


def extract(path, target, scratch):
    """Unpack what a customer starts and return the program's path."""
    with ZipFile(path) as archive:
        member = archive_member(archive, target)
        if target not in MAC_TARGETS:
            executable = scratch / f"ckdev-{member.filename.removeprefix('ck-')}"
            with archive.open(member) as source, executable.open("xb") as destination:
                shutil.copyfileobj(source, destination)
            executable.chmod(0o755)
            return executable
    # macOS ends a program that was copied out of its app. ZipFile would also
    # drop the file modes.
    subprocess.run(["ditto", "-x", "-k", str(path), str(scratch)], check=True)
    # Another folder name keeps this run apart from an installed module.
    app = (scratch / MAC_APP).rename(scratch / "ckdev-striatum.app")
    return app / "Contents" / "MacOS" / BINARY


def probe(path, flag):
    return subprocess.check_output([str(path), flag], text=True, timeout=15).strip()


def causes_document(content, source, *, baseline=False):
    try:
        document = json.loads(content.decode("utf-8"))
    except ValueError as error:
        raise ValueError(f"{source}: invalid causes JSON: {error}") from error
    if baseline and document is None:
        return
    if (not isinstance(document, dict) or document.get("schema") != "cortexkit.causes/v1"
            or document.get("owner") != "striatum" or not isinstance(document.get("causes"), list)):
        raise ValueError(f"{source}: expected a striatum causes list" + (" or null" if baseline else ""))


def require_causes_baseline():
    # Even when reusing archives, require the checked-out baseline. The packaged
    # program checks compatibility with its embedded copy before printing anything.
    try:
        content = CAUSES_BASELINE.read_bytes()
    except FileNotFoundError as error:
        raise ValueError(f"{CAUSES_BASELINE}: required release baseline is missing") from error
    causes_document(content, CAUSES_BASELINE, baseline=True)


def probe_causes(executable, archive):
    # Text mode would translate line endings before the cross-target comparison.
    content = subprocess.check_output([str(executable), "--causes"], timeout=15)
    causes_document(content, f"{archive}: --causes")
    return content


def check_program_manifest(executable, path, revision, version=None):
    manifest = json.loads(probe(executable, "--print-manifest"))["manifest"]
    reported_version = manifest["module_version"]
    reported_revision = manifest["provenance"]["build_git_sha"]
    if (version is not None and reported_version != version) or reported_revision != revision:
        expected = f"version {version!r}, revision {revision!r}" if version is not None else f"revision {revision!r}"
        raise ValueError(
            f"{path}: --print-manifest reports version {reported_version!r}, revision {reported_revision!r}; "
            f"expected {expected}"
        )


def check_glibc(binary, *, label=None):
    label = label or binary
    version_info = subprocess.check_output(
        ["readelf", "--wide", "--version-info", "--", str(binary)],
        env=dict(os.environ, LC_ALL="C"), text=True,
    )
    # Version needs put Name before Flags. Version definitions put Flags
    # first and describe exports, not the glibc required at runtime.
    versions = re.findall(r"^\s*0x[0-9a-f]+:\s+Name: GLIBC_([0-9]+(?:\.[0-9]+)+)\s+Flags:", version_info, re.M)
    required = max((tuple(map(int, version.split("."))) for version in versions), default=None)
    if required is None:
        print(f"{label}: no GLIBC version requirements")
        return
    version = ".".join(map(str, required))
    floor = ".".join(map(str, GLIBC_FLOOR))
    if required > GLIBC_FLOOR:
        raise ValueError(f"{label}: requires GLIBC_{version}, above the GLIBC_{floor} limit")
    print(f"{label}: requires GLIBC_{version} (limit GLIBC_{floor})")


def verify_target(args):
    validate_revision(args.revision)
    path = archive_path(args.directory, args.target)
    # Test the extracted release bytes, including the effect of hardened
    # runtime on macOS, not just the pre-signing build in target/release.
    # macOS can take minutes to let a new program in $TMPDIR start, but not in /tmp.
    with tempfile.TemporaryDirectory(dir="/tmp" if args.target in MAC_TARGETS else None) as scratch:
        executable = extract(path, args.target, Path(scratch))
        if args.target.startswith("windows-"):
            checker = Path(__file__).with_name("check_windows_imports.py")
            subprocess.run([sys.executable, str(checker), str(executable)], check=True)
        if args.target.startswith("linux-"):
            check_glibc(executable, label=f"{path.name}:{BINARY}")
        check_program_manifest(executable, path, args.revision, args.version)
        causes = probe_causes(executable, path)
        print(f"{path.name}: {BINARY} {args.version} ({args.revision})")
    with (args.directory / CAUSES).open("xb") as capture:
        capture.write(causes)
    path.with_suffix(".zip.sha256").write_bytes(checksum(path))


def validate_revision(revision):
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("expected a full 40-character Git commit SHA")


def core_floor():
    floor = os.environ.get("STRIATUM_REQUIRES_CORE", "")
    if not re.fullmatch(TRIPLET, floor):
        raise ValueError("STRIATUM_REQUIRES_CORE must be set to the confirmed MAJOR.MINOR.PATCH floor before publishing")
    return floor


def store_formats(root=Path(__file__).resolve().parents[2]):
    """The schema number of each database: the number of its newest migration."""
    formats = {}
    for name, folder in STORES.items():
        numbers = [
            int(match[1])
            for path in (root / folder).glob("*.sql")
            if (match := re.match(r"([0-9]{3})_", path.name))
        ]
        if not numbers:
            raise ValueError(f"{folder}: no migration names the schema of {name}")
        formats[name] = max(numbers)
    return formats


def release_manifest(revision):
    """What CortexKit's installer, `ck`, reads before it installs this release."""
    manifest = {
        "binaries": {BINARY: {"reports": revision}},
        "stores": store_formats(),
        # Upgrades protect both databases. A replacement computer keeps its
        # own account choices and temporary blocks instead of importing stale ones.
        "restore": {"how": "nothing"},
        "requires_core": core_floor(),
    }
    return json.dumps(manifest, indent=2) + "\n"


def check_inventory(directory, expected, *, directories=False):
    paths = list(directory.iterdir())
    actual = {path.name for path in paths}
    if actual != expected:
        raise ValueError(
            f"wrong inventory in {directory}: missing {sorted(expected - actual)}; unexpected {sorted(actual - expected)}"
        )
    for path in paths:
        if path.is_symlink() or not (path.is_dir() if directories else path.is_file()):
            kind = "directory" if directories else "file"
            raise ValueError(f"{path}: expected a regular {kind}")


def archive_files():
    names = {archive_path(Path(), target).name for target in TARGETS}
    return names | {f"{name}.sha256" for name in names}


def check_archive(path, target):
    """Verify an archive and return its checksum file."""
    sidecar = path.with_suffix(".zip.sha256")
    if sidecar.read_bytes() != checksum(path):
        raise ValueError(f"{sidecar}: checksum does not match the ZIP")
    with ZipFile(path) as archive:
        archive_member(archive, target)
        if archive.testzip() is not None:
            raise ValueError(f"{path}: ZIP integrity check failed")
    return sidecar


def packaged_causes(path, target, revision):
    with tempfile.TemporaryDirectory(dir="/tmp" if target in MAC_TARGETS else None) as scratch:
        executable = extract(path, target, Path(scratch))
        check_program_manifest(executable, path, revision)
        return probe_causes(executable, path)


def assemble(args):
    validate_revision(args.revision)
    require_causes_baseline()
    manifest = release_manifest(args.revision)
    # Keep the artifact folders separate. A merged download could silently
    # overwrite a file put in the wrong target's artifact.
    check_inventory(args.directory, {f"build-{target}" for target in TARGETS}, directories=True)
    checked = []
    for target in TARGETS:
        directory = args.directory / f"build-{target}"
        path = archive_path(directory, target)
        check_inventory(directory, {path.name, f"{path.name}.sha256", CAUSES})
        checked.extend((path, check_archive(path, target)))
    reference = archive_path(args.directory / f"build-{REFERENCE_TARGET}", REFERENCE_TARGET)
    causes = packaged_causes(reference, REFERENCE_TARGET, args.revision)
    for target in TARGETS:
        capture = args.directory / f"build-{target}" / CAUSES
        if capture.read_bytes() != causes:
            raise ValueError(f"{capture}: differs from {reference.name} --causes")
    args.output.mkdir(parents=True)
    for path in checked:
        shutil.copyfile(path, args.output / path.name)
    attach_page(args.page, args.output)
    causes_path = args.output / CAUSES
    causes_path.write_bytes(causes)
    (args.output / f"{CAUSES}.sha256").write_bytes(checksum(causes_path))
    (args.output / MANIFEST).write_text(manifest, encoding="utf-8")
    check_inventory(args.output, archive_files() | PUBLISHED_BESIDE)
    print(f"Verified {len(TARGETS)} ZIPs, sidecars and causes captures; prepared the release in {args.output}")


def check_release(args):
    """Check that a finished folder holds this commit's release and nothing else."""
    validate_revision(args.revision)
    require_causes_baseline()
    check_inventory(args.directory, archive_files() | PUBLISHED_BESIDE)
    checked = []
    for target in TARGETS:
        path = archive_path(args.directory, target)
        check_archive(path, target)
        checked.append(path)
    page = args.directory / PAGE
    if page.read_bytes() != args.page.read_bytes():
        raise ValueError(f"{page}: differs from {args.page} at {args.revision}")
    if (args.directory / f"{PAGE}.sha256").read_bytes() != checksum(page):
        raise ValueError(f"{page}.sha256: checksum does not match the page")
    manifest = args.directory / MANIFEST
    if manifest.read_text(encoding="utf-8") != release_manifest(args.revision):
        raise ValueError(f"{manifest}: isn't the manifest of {args.revision}")
    causes = args.directory / CAUSES
    if (args.directory / f"{CAUSES}.sha256").read_bytes() != checksum(causes):
        raise ValueError(f"{causes}.sha256: checksum does not match the causes list")
    target = native_target()
    native = archive_path(args.directory, target)
    if causes.read_bytes() != packaged_causes(native, target, args.revision):
        raise ValueError(f"{causes}: differs from {native.name} --causes")
    for path in [manifest, causes, *checked]:
        print(checksum(path).decode("ascii"), end="")


def github(path, *flags):
    return json.loads(subprocess.run(["gh", "api", path, *flags], check=True, stdout=subprocess.PIPE).stdout)


def tested_run(args):
    """Print the id of the one run that made this commit's packages.

    People install and test the packages of a run that was started by hand, and a
    tag publishes exactly those. With two such runs nobody could tell which files
    were tested, so that stops the release.
    """
    validate_revision(args.revision)
    repository = f"repos/{os.environ['GITHUB_REPOSITORY']}/actions"
    pages = github(f"{repository}/artifacts?name=release-assets&per_page=100", "--paginate", "--slurp")
    ids = {
        artifact["workflow_run"]["id"]
        for page in pages
        for artifact in page["artifacts"]
        if not artifact["expired"] and artifact["workflow_run"]["head_sha"] == args.revision
    }
    runs = []
    for run_id in sorted(ids):
        run = github(f"{repository}/runs/{run_id}")
        if (run["event"], run["conclusion"], run["path"].partition("@")[0]) == (
            "workflow_dispatch",
            "success",
            WORKFLOW,
        ):
            runs.append(run_id)
    if not runs:
        raise ValueError(f"no finished run made packages from {args.revision}; start this workflow by hand and test its files first")
    if len(runs) > 1:
        raise ValueError(f"runs {runs} all made packages from {args.revision}; delete those whose files weren't tested")
    print(runs[0])


def attach_page(source, output):
    """Copy the module page under its release name with a checksum sidecar."""
    text = source.read_bytes()
    if not text.strip():
        raise ValueError(f"{source}: the module page is empty")
    text.decode("utf-8")
    page = output / PAGE
    page.write_bytes(text)
    (output / f"{PAGE}.sha256").write_bytes(checksum(page))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    packaging = commands.add_parser("pack")
    packaging.add_argument("source", type=Path)
    packaging.add_argument("directory", type=Path)
    packaging.add_argument("target", choices=[target for target in TARGETS if target not in MAC_TARGETS])
    verification = commands.add_parser("verify-target")
    verification.add_argument("directory", type=Path)
    verification.add_argument("target", choices=TARGETS)
    verification.add_argument("version")
    verification.add_argument("revision")
    glibc = commands.add_parser("check-glibc")
    glibc.add_argument("binary", type=Path)
    assembly = commands.add_parser("assemble")
    assembly.add_argument("directory", type=Path)
    assembly.add_argument("output", type=Path)
    assembly.add_argument("revision")
    assembly.add_argument("--page", type=Path, required=True, help="Markdown module page to attach as " + PAGE)
    commands.add_parser("check-floor")
    finished = commands.add_parser("check-release")
    finished.add_argument("directory", type=Path)
    finished.add_argument("revision")
    finished.add_argument("--page", type=Path, required=True)
    commands.add_parser("tested-run").add_argument("revision")
    args = parser.parse_args()
    try:
        if args.command == "pack":
            pack(args)
        elif args.command == "verify-target":
            verify_target(args)
        elif args.command == "check-glibc":
            check_glibc(args.binary)
        elif args.command == "assemble":
            assemble(args)
        elif args.command == "check-floor":
            print(f"requires_core: {core_floor()}")
        elif args.command == "check-release":
            check_release(args)
        elif args.command == "tested-run":
            tested_run(args)
    except (BadZipFile, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"release assets: {error}\n")


if __name__ == "__main__":
    main()
