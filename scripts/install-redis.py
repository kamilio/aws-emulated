#!/usr/bin/env python3
"""Install Redis 7 locally on Ubuntu 24.04 amd64, without changing host services."""
import platform
import re
import shutil
import subprocess
from pathlib import Path


def main():
    release = dict(line.split('=', 1) for line in Path('/etc/os-release').read_text().splitlines() if '=' in line)
    if platform.machine() not in ('x86_64', 'amd64') or release.get('ID', '').strip('"') != 'ubuntu' or release.get('VERSION_ID', '').strip('"') != '24.04':
        raise SystemExit('This installer supports Ubuntu 24.04 amd64. Install Redis 7 using your package manager on other systems.')
    root = Path('.tools/redis').resolve()
    work = Path('.work/redis-install').resolve()
    root.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    try:
        pending = ['redis-server', 'redis-tools']
        seen, missing = set(), []
        while pending:
            package = pending.pop()
            if package in seen:
                continue
            seen.add(package)
            installed = subprocess.run(['dpkg-query', '-W', '-f=${Status}', package], capture_output=True, text=True)
            if installed.returncode == 0 and installed.stdout == 'install ok installed' and package not in ('redis-server', 'redis-tools'):
                continue
            missing.append(package)
            dependencies = subprocess.check_output(['apt-cache', 'depends', package], text=True)
            pending.extend(name for name in re.findall(r'^\s*(?:Pre)?Depends:\s*(\S+)', dependencies, re.M) if not name.startswith('<'))
        # APT verifies downloads against its authenticated package index. Extraction
        # does not run package installation scripts or create a host database service.
        subprocess.run(['apt-get', 'download', *sorted(missing)], cwd=work, check=True)
        for package in work.glob('*.deb'):
            subprocess.run(['dpkg-deb', '-x', str(package), str(root)], check=True)
            package.unlink()
        wrappers = root / 'bin'
        wrappers.mkdir(exist_ok=True)
        preamble = '#!/bin/sh\nredis_runtime="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"\nexport LD_LIBRARY_PATH="$redis_runtime/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"\n'
        for name in ['redis-server', 'redis-cli']:
            wrapper = wrappers / name
            wrapper.write_text(preamble + 'exec "$redis_runtime/usr/bin/' + name + '" "$@"\n')
            wrapper.chmod(0o755)
            subprocess.run([str(wrapper), '--version'], check=True)
        print('Installed Redis runtime:', wrappers / 'redis-server')
    finally:
        shutil.rmtree(work)


if __name__ == '__main__':
    main()
