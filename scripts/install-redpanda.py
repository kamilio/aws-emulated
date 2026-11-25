#!/usr/bin/env python3
"""Install the verified Linux x86_64 Redpanda runtime without a Docker daemon."""
import hashlib
import json
import platform
import shlex
import tarfile
import urllib.parse
import urllib.request
from pathlib import Path

REGISTRY = "https://registry-1.docker.io/v2/redpandadata/redpanda"
# Official redpandadata/redpanda:v26.2.2, Linux amd64 manifest.
MANIFEST = "sha256:a9dffb84f388a7a2d4ab1aaa541cd0b9a484f0f5c9b72cb54c551953352769ec"
root = Path(".tools/redpanda").resolve()
work = Path(".work")


def fetch(url, headers=None):
    request = urllib.request.Request(url)
    for key, value in (headers or {}).items():
        if key == "Authorization":
            request.add_unredirected_header(key, value)
        else:
            request.add_header(key, value)
    return urllib.request.urlopen(request, timeout=120)


def verify(data, expected):
    if "sha256:" + hashlib.sha256(data).hexdigest() != expected:
        raise RuntimeError("Registry content digest mismatch")


def main():
    if platform.system() != "Linux" or platform.machine() not in ("x86_64", "amd64"):
        raise SystemExit("This installer supports Linux x86_64; install Redpanda for your platform separately.")
    root.mkdir(parents=True, exist_ok=True)
    work.mkdir(exist_ok=True)
    query = urllib.parse.urlencode({"service": "registry.docker.io", "scope": "repository:redpandadata/redpanda:pull"})
    with fetch("https://auth.docker.io/token?" + query) as response:
        token = json.load(response)["token"]
    headers = {"Authorization": "Bearer " + token, "Accept": "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json"}
    with fetch(REGISTRY + "/manifests/" + MANIFEST, headers) as response:
        data = response.read()
    verify(data, MANIFEST)
    manifest = json.loads(data)
    archive_path = work / "redpanda-layer.tar.gz"
    try:
        for layer in manifest["layers"]:
            print(f"Downloading verified layer ({layer['size']} bytes)", flush=True)
            digest = hashlib.sha256()
            with fetch(REGISTRY + "/blobs/" + layer["digest"], headers) as response, archive_path.open("wb") as output:
                while chunk := response.read(1024 * 1024):
                    digest.update(chunk)
                    output.write(chunk)
            if "sha256:" + digest.hexdigest() != layer["digest"]:
                raise RuntimeError("Layer digest mismatch")
            with tarfile.open(archive_path) as archive:
                members = [member for member in archive.getmembers() if member.name.removeprefix("./").startswith("opt/redpanda/")]
                archive.extractall(root, members=members, filter="data")
            archive_path.unlink()
        runtime = root / "opt/redpanda"
        launcher = root / "run"
        command = [runtime / "lib/ld.so", "--library-path", runtime / "lib", runtime / "libexec/redpanda"]
        launcher.write_text("#!/bin/sh\nexec " + shlex.join(map(str, command)) + ' "$@"\n')
        launcher.chmod(0o755)
        print(f"Installed Redpanda v26.2.2: {launcher}")
    finally:
        archive_path.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
