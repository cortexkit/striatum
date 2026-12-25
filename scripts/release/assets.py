"""Package and verify Striatum's installer assets on the release runners."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile, ZipInfo


BINARY = "ck-striatum"
NOTICES = "THIRD-PARTY-NOTICES.md"
TARGETS = ("darwin-arm64", "linux-x64", "linux-arm64", "windows-x64", "windows-arm64")
# The macOS program comes inside an app, which the workflow makes with CortexKit's
# shared step. Its signature covers the whole app, so the program never runs alone.
MAC_TARGET = "darwin-arm64"
MAC_APP = "AI Model Routing.app"
GLIBC_FLOOR = (2, 28)
TRIPLET = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
# The public documentation page ships with every release so the documentation
# site can publish the page that matches the installed version.
PAGE = "module-striatum.md"
# The databases in routing's data folder, with the migrations of each. `ck
# upgrade` copies only databases that the release names, and undoing an upgrade
# needs that copy: an older program refuses a newer schema.
STORES = {
    "store.db": "crates/striatum-store/migrations",
    "history.db": "crates/striatum-store/history-migrations",
}


def archive_path(directory, target):
    return directory / f"{BINARY}-{target}.zip"


def member_name(target):
    if target == MAC_TARGET:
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
    entries = {entry.filename: entry for entry in archive.infolist()}
    if target == MAC_TARGET:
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
        if target != MAC_TARGET:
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
    with tempfile.TemporaryDirectory(dir="/tmp" if args.target == MAC_TARGET else None) as scratch:
        executable = extract(path, args.target, Path(scratch))
        if args.target.startswith("windows-"):
            checker = Path(__file__).with_name("check_windows_imports.py")
            subprocess.run([sys.executable, str(checker), str(executable)], check=True)
        if args.target.startswith("linux-"):
            check_glibc(executable, label=f"{path.name}:{BINARY}")
        manifest = json.loads(probe(executable, "--print-manifest"))["manifest"]
        version = manifest["module_version"]
        revision = manifest["provenance"]["build_git_sha"]
        if version != args.version or revision != args.revision:
            raise ValueError(
                f"{path}: --print-manifest reports version {version!r}, revision {revision!r}; "
                f"expected {args.version!r}, {args.revision!r}"
            )
        print(f"{path.name}: {BINARY} {version} ({revision})")
    path.with_suffix(".zip.sha256").write_bytes(checksum(path))


def validate_revision(revision):
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("expected a full 40-character Git commit SHA")


def core_floor(dry_run):
    floor = os.environ.get("STRIATUM_REQUIRES_CORE", "")
    if not floor and dry_run:
        return None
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


def assemble(args):
    validate_revision(args.revision)
    floor = core_floor(args.dry_run)
    archives = [archive_path(args.directory, target) for target in TARGETS]
    files = {path.name for path in archives} | {f"{path.name}.sha256" for path in archives}
    actual = {path.name for path in args.directory.iterdir()}
    if actual != files:
        raise ValueError(f"wrong asset inventory: missing {sorted(files - actual)}; unexpected {sorted(actual - files)}")
    args.output.mkdir(parents=True)
    for target, path in zip(TARGETS, archives):
        sidecar = path.with_suffix(".zip.sha256")
        if sidecar.read_bytes() != checksum(path):
            raise ValueError(f"{sidecar}: checksum does not match the ZIP")
        with ZipFile(path) as archive:
            archive_member(archive, target)
            if archive.testzip() is not None:
                raise ValueError(f"{path}: ZIP integrity check failed")
        shutil.copyfile(path, args.output / path.name)
        shutil.copyfile(sidecar, args.output / sidecar.name)
    attach_page(args.page, args.output)

    manifest: dict[str, object] = {
        "binaries": {BINARY: {"reports": args.revision}},
        "stores": store_formats(),
    }
    if floor is not None:
        manifest["requires_core"] = floor
    (args.output / "release-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    expected = files | {PAGE, f"{PAGE}.sha256", "release-manifest.json"}
    prepared = {path.name for path in args.output.iterdir()}
    if prepared != expected:
        raise ValueError(f"wrong release inventory: missing {sorted(expected - prepared)}; unexpected {sorted(prepared - expected)}")
    print(f"Verified {len(archives)} ZIPs and sidecars; prepared {len(prepared)} files in {args.output}")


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
    packaging.add_argument("target", choices=[target for target in TARGETS if target != MAC_TARGET])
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
    assembly.add_argument("--dry-run", action="store_true")
    commands.add_parser("check-floor")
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
            print(f"requires_core: {core_floor(dry_run=False)}")
    except (BadZipFile, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"release assets: {error}\n")


if __name__ == "__main__":
    main()
