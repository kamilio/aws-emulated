#!/usr/bin/env python3
"""Install QEMU locally on Ubuntu 24.04 amd64 and a pinned Debian cloud image."""
import hashlib
import platform
import re
import shlex
import shutil
import subprocess
import urllib.request
from pathlib import Path

IMAGE_URL = "https://cloud.debian.org/images/cloud/bookworm/20261117-2665/debian-12-genericcloud-amd64-20261117-2665.qcow2"
IMAGE_SHA512 = "946b917a37882f16e5b3b0b2cbe5744637d0cd36190b5b53cbb21d14a54557d5b45e9e523021b8f52c1707dbe470489f3515458e0680ded76ee2574b4a8daf1b"


def main():
    release = dict(line.split("=", 1) for line in Path("/etc/os-release").read_text().splitlines() if "=" in line)
    if platform.machine() not in ("x86_64", "amd64") or release.get("ID", "").strip('"') != "ubuntu" or release.get("VERSION_ID", "").strip('"') != "24.04":
        raise SystemExit("This installer supports Ubuntu 24.04 amd64. On other Linux systems, install QEMU using your package manager and supply a qcow2 cloud image.")
    root = Path(".tools/qemu").resolve()
    root.mkdir(parents=True, exist_ok=True)
    work = Path(".work/ec2-install").resolve()
    work.mkdir(parents=True, exist_ok=True)
    try:
        if not (root / ".installed").is_file():
            pending = ["qemu-system-x86", "qemu-utils"]
            seen = set()
            missing = []
            while pending:
                name = pending.pop()
                if name in seen:
                    continue
                seen.add(name)
                installed = subprocess.run(["dpkg-query", "-W", "-f=${Status}", name], capture_output=True, text=True)
                if installed.returncode == 0 and installed.stdout == "install ok installed" and name not in ("qemu-system-x86", "qemu-utils", "qemu-system-data", "seabios"):
                    continue
                missing.append(name)
                dependencies = subprocess.check_output(["apt-cache", "depends", name], text=True)
                pending.extend(dep for dep in re.findall(r"^\s*(?:Pre)?Depends:\s*(\S+)", dependencies, re.M) if not dep.startswith("<"))
            # APT verifies packages against the configured authenticated package index.
            subprocess.run(["apt-get", "download", *sorted(missing)], cwd=work, check=True)
            for package in work.glob("*.deb"):
                subprocess.run(["dpkg-deb", "-x", str(package), str(root)], check=True)
                package.unlink()
        preamble = '#!/bin/sh\nqemu_runtime="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"\nexport LD_LIBRARY_PATH="$qemu_runtime/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"\n'
        launcher = root / "run"
        launcher.write_text(preamble + 'export QEMU_MODULE_DIR="$qemu_runtime/usr/lib/x86_64-linux-gnu/qemu"\nexec "$qemu_runtime/usr/bin/qemu-system-x86_64" -L "$qemu_runtime/usr/share/qemu" -bios "$qemu_runtime/usr/share/seabios/bios-256k.bin" "$@"\n')
        image_tool = root / "img"
        image_tool.write_text(preamble + 'exec "$qemu_runtime/usr/bin/qemu-img" "$@"\n')
        for script in (launcher, image_tool):
            script.chmod(0o755)
        subprocess.run([str(launcher), "--version"], check=True)
        if not (root / "usr/share/seabios/bios-256k.bin").is_file():
            raise RuntimeError("QEMU BIOS installation is incomplete")
        (root / ".installed").touch()
        image = Path(".tools/images/debian-12-genericcloud-amd64.qcow2").resolve()
        image.parent.mkdir(parents=True, exist_ok=True)
        digest = None
        if image.is_file():
            with image.open("rb") as source:
                digest = hashlib.file_digest(source, "sha512").hexdigest()
        if digest != IMAGE_SHA512:
            if image.exists():
                raise SystemExit(f"Existing image has a different digest; preserving it: {image}")
            pending_image = work / "image.qcow2"
            digest = hashlib.sha512()
            with urllib.request.urlopen(IMAGE_URL, timeout=120) as response, pending_image.open("wb") as output:
                while chunk := response.read(1024 * 1024):
                    digest.update(chunk)
                    output.write(chunk)
            if digest.hexdigest() != IMAGE_SHA512:
                raise RuntimeError("Cloud image digest mismatch")
            pending_image.rename(image)
        print("Installed QEMU and verified Debian 12 cloud image. Start with:")
        print("cargo run -- --qemu " + shlex.quote(str(launcher)) + " --qemu-img " + shlex.quote(str(image_tool)) + " --ec2-image " + shlex.quote("ami-00000000000000001=" + str(image)))
    finally:
        shutil.rmtree(work)


if __name__ == "__main__":
    main()
