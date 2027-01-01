#!/usr/bin/env python3
"""Builds the programs for this kind of computer and packs them for a release.

    python3 scripts/package.py x86_64-unknown-linux-gnu
    python3 scripts/package.py --version            # only prints the version

The result is dist/quorum-VERSION-NAME.tar.gz (.zip for Windows), with the programs, the licence,
and the licences of everything that is compiled into them.
"""
import argparse
import json
import pathlib
import shutil
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
# What people download each kind under.
TARGETS = {
    "x86_64-unknown-linux-gnu": "linux-x86_64",
    "aarch64-unknown-linux-gnu": "linux-arm64",
    "x86_64-pc-windows-msvc": "windows-x86_64",
    "aarch64-apple-darwin": "macos-arm64",
    "x86_64-apple-darwin": "macos-x86_64",
}
# The crate, and what its program is called in the package: `node` is also the name of Node.js.
PROGRAMS = {
    "node": "quorum-node",
    "certgen": "quorum-certgen",
    "chaos": "quorum-chaos",
    "bench": "quorum-bench",
}
README = """Quorum {version}

  quorum-node      runs a node, checks a backup, restores one
  quorum-certgen   makes certificates for HTTPS and for the traffic between the nodes
  quorum-chaos     shows the state of a cluster, and breaks parts of it on purpose
  quorum-bench     measures a cluster

Each of them explains itself with --help. Start here:
  {url}#quick-start
  {url}/blob/v{version}/docs/operations.md
"""


def metadata(target):
    command = ["cargo", "metadata", "--format-version", "1", "--locked", "--filter-platform", target]
    return json.loads(subprocess.run(command, cwd=ROOT, check=True, capture_output=True).stdout)


def version():
    command = ["cargo", "metadata", "--format-version", "1", "--locked", "--no-deps"]
    found = json.loads(subprocess.run(command, cwd=ROOT, check=True, capture_output=True).stdout)
    return next(p["version"] for p in found["packages"] if p["name"] == "node")


def compiled_in(found):
    """The packages of others that end up in the programs: not those that only tests or build
    scripts use."""
    packages = {p["id"]: p for p in found["packages"]}
    needs = {n["id"]: n["deps"] for n in found["resolve"]["nodes"]}
    waiting = [i for i, p in packages.items() if p["name"] in PROGRAMS and p["source"] is None]
    seen = set(waiting)
    while waiting:
        for needed in needs[waiting.pop()]:
            normal = any(kind["kind"] is None for kind in needed["dep_kinds"])
            if normal and needed["pkg"] not in seen:
                seen.add(needed["pkg"])
                waiting.append(needed["pkg"])
    others = [packages[i] for i in seen if packages[i]["source"] is not None]
    return sorted(others, key=lambda p: (p["name"], p["version"]))


def licences(packages):
    """Every licence text once, with the packages it came with."""
    texts = {}
    listed = []
    for package in packages:
        directory = pathlib.Path(package["manifest_path"]).parent
        name = f"{package['name']} {package['version']}"
        licence = package["license"] or package["license_file"]
        if not licence:
            sys.exit(f"{name} does not say what its licence is")
        listed.append(f"  {name}: {licence}  {package['repository'] or ''}".rstrip())
        for file in sorted(directory.iterdir()):
            if file.is_file() and file.name.upper().startswith(
                ("LICENSE", "LICENCE", "COPYING", "COPYRIGHT", "NOTICE", "UNLICENSE")
            ):
                text = file.read_text(encoding="utf-8", errors="replace").strip()
                texts.setdefault(text, []).append(name)
    parts = [
        "Quorum is under the MIT licence (see LICENSE). These packages are compiled into its "
        "programs,\nunder their own licences:",
        "\n".join(listed),
    ]
    for text, names in texts.items():
        parts.append("=" * 80 + "\n" + ", ".join(names) + "\n" + "=" * 80 + "\n\n" + text)
    return "\n\n".join(parts) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("target", nargs="?", choices=TARGETS)
    parser.add_argument("--version", action="store_true", help="print the version and stop")
    given = parser.parse_args()
    if given.version:
        print(version())
        return
    if not given.target:
        parser.error("which target?")

    build = ["cargo", "build", "--release", "--locked", "--target", given.target]
    for crate in PROGRAMS:
        build += ["-p", crate]
    subprocess.run(build, cwd=ROOT, check=True)

    found = metadata(given.target)
    number = version()
    windows = "windows" in given.target
    name = f"quorum-{number}-{TARGETS[given.target]}"
    dist = ROOT / "dist"
    directory = dist / name
    shutil.rmtree(directory, ignore_errors=True)
    directory.mkdir(parents=True)
    suffix = ".exe" if windows else ""
    built = pathlib.Path(found["target_directory"]) / given.target / "release"
    for crate, program in PROGRAMS.items():
        shutil.copy2(built / (crate + suffix), directory / (program + suffix))
    shutil.copy2(ROOT / "LICENSE", directory / "LICENSE")
    url = next(p["repository"] for p in found["packages"] if p["name"] == "node")
    texts = {
        "README.txt": README.format(version=number, url=url),
        "THIRD_PARTY_LICENSES.txt": licences(compiled_in(found)),
    }
    for file, text in texts.items():
        (directory / file).write_text(text, encoding="utf-8", newline="\r\n" if windows else "\n")
    kind = "zip" if windows else "gztar"
    print(shutil.make_archive(str(directory), kind, root_dir=dist, base_dir=name))


if __name__ == "__main__":
    main()
