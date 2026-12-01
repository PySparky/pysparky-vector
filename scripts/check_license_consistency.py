#!/usr/bin/env python3
"""Check source license declarations and wheel/sdist license contents."""

from __future__ import annotations

import argparse
import email.parser
import tarfile
import tomllib
import zipfile
from pathlib import Path
from typing import Iterable


ROOT = Path(__file__).resolve().parents[1]
EXPECTED_LICENSE = (ROOT / "LICENSE").read_bytes()


def fail(message: str) -> None:
    raise SystemExit(f"license check failed: {message}")


def check_source() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    if project.get("license") != "MIT":
        fail("pyproject.toml project.license must be the SPDX expression MIT")
    if "LICENSE" not in project.get("license-files", []):
        fail("pyproject.toml project.license-files must include LICENSE")

    readme = (ROOT / "README.md").read_text()
    if "MIT License" not in readme or "[LICENSE](LICENSE)" not in readme:
        fail("README must state MIT and link to LICENSE")

    for filename in ("PROVENANCE.md", "THIRD-PARTY-NOTICES.md"):
        if not (ROOT / filename).is_file():
            fail(f"missing {filename}")
    provenance = (ROOT / "PROVENANCE.md").read_text()
    if "22d1a478a8be075b54f8a84dd820c27b72e00007" not in provenance:
        fail("PROVENANCE.md must record the initial source commit")
    notices = (ROOT / "THIRD-PARTY-NOTICES.md").read_text()
    if ".gitignore" not in notices or "CC0-1.0" not in notices:
        fail("THIRD-PARTY-NOTICES.md must retain the ignore-template CC0 notice")

    if (
        b"MIT License" not in EXPECTED_LICENSE
        or b"THE SOFTWARE IS PROVIDED" not in EXPECTED_LICENSE
    ):
        fail("LICENSE does not contain the expected MIT text")
    print("source: MIT expression, LICENSE text, provenance, and notices verified")


def check_metadata(metadata_text: str, artifact: str) -> None:
    metadata = email.parser.Parser().parsestr(metadata_text)
    if metadata.get("License-Expression") != "MIT":
        fail(f"{artifact}: License-Expression must be MIT")
    if "LICENSE" not in metadata.get_all("License-File", []):
        fail(f"{artifact}: License-File must include LICENSE")
    description = metadata.get_payload()
    for expected in (
        "MIT License",
        "[LICENSE](LICENSE)",
        "[THIRD-PARTY-NOTICES.md]",
    ):
        if expected not in description:
            fail(f"{artifact}: embedded README is missing {expected!r}")


def check_license_member(members: Iterable[tuple[str, bytes]], artifact: str) -> None:
    licenses = [(name, data) for name, data in members if Path(name).name == "LICENSE"]
    if not licenses:
        fail(f"{artifact}: LICENSE file is missing")
    if any(data != EXPECTED_LICENSE for _, data in licenses):
        fail(f"{artifact}: LICENSE content differs from the repository LICENSE")


def check_wheel(path: Path) -> None:
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        metadata_names = [name for name in names if name.endswith(".dist-info/METADATA")]
        if len(metadata_names) != 1:
            fail(f"{path.name}: expected one wheel METADATA file")
        check_metadata(archive.read(metadata_names[0]).decode(), path.name)
        check_license_member(
            ((name, archive.read(name)) for name in names if Path(name).name == "LICENSE"),
            path.name,
        )


def check_sdist(path: Path) -> None:
    with tarfile.open(path, "r:gz") as archive:
        members = [member for member in archive.getmembers() if member.isfile()]
        pkg_info = [
            member
            for member in members
            if Path(member.name).name == "PKG-INFO"
            and ".egg-info" not in member.name
        ]
        if len(pkg_info) != 1:
            fail(f"{path.name}: expected one PKG-INFO file")
        stream = archive.extractfile(pkg_info[0])
        if stream is None:
            fail(f"{path.name}: cannot read PKG-INFO")
        check_metadata(stream.read().decode(), path.name)

        files: dict[str, bytes] = {}
        for member in members:
            stream = archive.extractfile(member)
            if stream is None:
                fail(f"{path.name}: cannot read {member.name}")
            files[member.name] = stream.read()
        check_license_member(files.items(), path.name)
        readmes = [
            data for name, data in files.items() if Path(name).name == "README.md"
        ]
        if readmes != [(ROOT / "README.md").read_bytes()]:
            fail(f"{path.name}: README.md differs from the repository README")

        project_files = [
            data for name, data in files.items() if Path(name).name == "pyproject.toml"
        ]
        if len(project_files) != 1:
            fail(f"{path.name}: expected one pyproject.toml")
        project = tomllib.loads(project_files[0].decode())["project"]
        if project.get("license") != "MIT" or "LICENSE" not in project.get(
            "license-files", []
        ):
            fail(f"{path.name}: pyproject.toml license metadata is inconsistent")
        for filename in ("PROVENANCE.md", "THIRD-PARTY-NOTICES.md"):
            included = [
                data for name, data in files.items() if Path(name).name == filename
            ]
            if included != [(ROOT / filename).read_bytes()]:
                fail(f"{path.name}: {filename} is missing or differs from source")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", type=Path, default=ROOT / "dist")
    args = parser.parse_args()

    check_source()
    wheels = sorted(args.dist.glob("*.whl"))
    sdists = sorted(args.dist.glob("*.tar.gz"))
    if len(wheels) != 1 or len(sdists) != 1:
        fail(f"expected one wheel and one sdist in {args.dist}")

    check_wheel(wheels[0])
    print(f"wheel: {wheels[0].name} license metadata and content verified")
    check_sdist(sdists[0])
    print(f"sdist: {sdists[0].name} license, provenance, and notices verified")


if __name__ == "__main__":
    main()
