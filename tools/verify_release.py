"""Check source, archive metadata, packaged resources, and release digests."""

import argparse
import ast
import hashlib
import json
import subprocess
import tarfile
import zipfile
from email import message_from_bytes
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib


def module_version(source):
    for statement in ast.parse(source).body:
        if isinstance(statement, ast.Assign) and any(
            isinstance(target, ast.Name) and target.id == "__version__"
            for target in statement.targets
        ):
            return ast.literal_eval(statement.value)
    raise ValueError("Package has no __version__")


def verify(directory, tag):
    (wheel,) = directory.glob("*.whl")
    (sdist,) = directory.glob("*.tar.gz")
    with zipfile.ZipFile(wheel) as artifact:
        (metadata,) = [
            name for name in artifact.namelist() if name.endswith(".dist-info/METADATA")
        ]
        version = message_from_bytes(artifact.read(metadata))["Version"]
        package = {
            name: artifact.read(name)
            for name in artifact.namelist()
            if name.startswith("laptopscheduler/")
        }
    resources = {
        "laptopscheduler/py.typed",
        "laptopscheduler/startup.ps1",
        "laptopscheduler/__init__.py",
    }
    if (
        version is None
        or not resources <= package.keys()
        or version != module_version(package["laptopscheduler/__init__.py"])
    ):
        raise ValueError("Wheel metadata and packaged version/resources differ")
    source_files = {
        path.relative_to("src").as_posix()
        for path in Path("src/laptopscheduler").rglob("*")
        if path.is_file() and path.suffix in (".py", ".ps1", ".typed")
    }
    if missing := source_files - package.keys():
        raise ValueError(f"Wheel is missing source files: {', '.join(sorted(missing))}")
    with tarfile.open(sdist) as artifact:
        root = "laptopscheduler-" + version
        sdist_version = message_from_bytes(
            artifact.extractfile(root + "/PKG-INFO").read()
        )["Version"]
        config = tomllib.loads(
            artifact.extractfile(root + "/pyproject.toml").read().decode()
        )
        if version != sdist_version or version != config["project"]["version"]:
            raise ValueError("Wheel, sdist and source versions differ")
        for name, value in package.items():
            if artifact.extractfile(root + "/src/" + name).read() != value:
                raise ValueError(f"Wheel and sdist differ at {name}")
            if Path("src", name).read_bytes().replace(b"\r\n", b"\n") != value.replace(
                b"\r\n", b"\n"
            ):
                raise ValueError(f"Artifact and checkout differ at {name}")
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    tracked_changes = bool(
        subprocess.check_output(
            ["git", "status", "--porcelain", "--untracked-files=no"]
        )
    )
    if tag:
        if (
            tracked_changes
            or tag != "v" + version
            or subprocess.check_output(
                ["git", "rev-parse", f"refs/tags/{tag}^{{commit}}"], text=True
            ).strip()
            != sha
        ):
            raise ValueError(
                "The requested release tag must identify this checkout and version"
            )
    return {
        "version": version,
        "base_commit": sha,
        "tracked_changes": tracked_changes,
        "tag": tag,
        "sha256": {
            file.name: hashlib.sha256(file.read_bytes()).hexdigest()
            for file in (wheel, sdist)
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--tag")
    arguments = parser.parse_args()
    print(json.dumps(verify(arguments.directory, arguments.tag), indent=2))
