#!/usr/bin/env python3
"""Extract the distro's gocryptfs package locally without changing host services."""
from pathlib import Path
import shutil
import subprocess


def main():
    if not shutil.which('fusermount') or not Path('/dev/fuse').exists():
        raise SystemExit('Install FUSE and provide access to /dev/fuse before using encrypted caches')
    root = Path('.tools/cache-encryption').resolve()
    work = Path('.work/cache-encryption-install').resolve()
    work.mkdir(parents=True, exist_ok=False)
    root.mkdir(parents=True, exist_ok=True)
    try:
        # APT verifies the package against the authenticated distro index.
        subprocess.run(['apt-get', 'download', 'gocryptfs'], cwd=work, check=True)
        for package in work.glob('*.deb'):
            subprocess.run(['dpkg-deb', '-x', str(package), str(root)], check=True)
        executable = root / 'usr/bin/gocryptfs'
        subprocess.run([str(executable), '-version'], check=True)
        print(f'Use --cache-cryptfs {executable}')
    finally:
        shutil.rmtree(work)


if __name__ == '__main__':
    main()
