#!/usr/bin/env python3
"""Install PostgreSQL 16 or 17 locally on Ubuntu 24.04 amd64, without changing host services."""
import argparse
import hashlib
import os
import platform
import re
import shutil
import subprocess
import tarfile
import urllib.request
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--major', choices=['16', '17'], default='16')
    args = parser.parse_args()
    release = dict(line.split('=', 1) for line in Path('/etc/os-release').read_text().splitlines() if '=' in line)
    if platform.machine() not in ('x86_64', 'amd64') or release.get('ID', '').strip('"') != 'ubuntu' or release.get('VERSION_ID', '').strip('"') != '24.04':
        raise SystemExit('This installer supports Ubuntu 24.04 amd64. Install PostgreSQL using your package manager on other systems.')
    root = Path('.tools/postgres' if args.major == '16' else '.tools/postgres17').resolve()
    work = Path(f'.work/postgres{args.major}-install').resolve()
    root.mkdir(parents=True, exist_ok=True)
    work.mkdir(parents=True, exist_ok=True)
    try:
        pending = ['postgresql-16', 'postgresql-client-16'] if args.major == '16' else ['bison', 'flex']
        seen, missing = set(), []
        while pending:
            package = pending.pop()
            if package in seen:
                continue
            seen.add(package)
            installed = subprocess.run(['dpkg-query', '-W', '-f=${Status}', package], capture_output=True, text=True)
            if installed.returncode == 0 and installed.stdout == 'install ok installed' and package not in ('postgresql-16', 'postgresql-client-16'):
                continue
            missing.append(package)
            dependencies = subprocess.check_output(['apt-cache', 'depends', package], text=True)
            pending.extend(name for name in re.findall(r'^\s*(?:Pre)?Depends:\s*(\S+)', dependencies, re.M) if not name.startswith('<'))
        # APT verifies downloads against its authenticated package index. Extraction
        # does not run package installation scripts or create a host database service.
        if missing:
            subprocess.run(['apt-get', 'download', *sorted(missing)], cwd=work, check=True)
        for package in work.glob('*.deb'):
            subprocess.run(['dpkg-deb', '-x', str(package), str(root)], check=True)
            package.unlink()
        if args.major == '17':
            # Ubuntu 24.04's standard archive has PostgreSQL 16. Build the official
            # PostgreSQL 17 release instead of modifying the host's APT sources.
            archive = work / 'postgresql.tar.bz2'
            urllib.request.urlretrieve('https://ftp.postgresql.org/pub/source/v17.7/postgresql-17.7.tar.bz2', archive)
            if hashlib.sha256(archive.read_bytes()).hexdigest() != 'ef9e343302eccd33112f1b2f0247be493cb5768313adeb558b02de8797a2e9b5':
                raise SystemExit('PostgreSQL source checksum mismatch')
            with tarfile.open(archive) as source:
                source.extractall(work, filter='data')
            directory = work / 'postgresql-17.7'
            env = {**os.environ, 'PATH': f'{root / "usr/bin"}:{os.environ["PATH"]}',
                   'LD_LIBRARY_PATH': str(root / 'usr/lib/x86_64-linux-gnu')}
            if (root / 'usr/share/bison').is_dir():
                env['BISON_PKGDATADIR'] = str(root / 'usr/share/bison')
            subprocess.run(['./configure', f'--prefix={root}', '--with-ssl=openssl',
                            '--without-readline', '--without-icu'], cwd=directory, env=env, check=True)
            subprocess.run(['make', f'-j{min(os.cpu_count() or 1, 4)}'], cwd=directory, env=env, check=True)
            subprocess.run(['make', 'install'], cwd=directory, env=env, check=True)
            subprocess.run([str(root / 'bin/postgres'), '--version'], check=True)
            # Extracted build tools are not needed by the installed server.
            shutil.rmtree(root / 'usr', ignore_errors=True)
            print('Installed PostgreSQL runtime:', root / 'bin/postgres')
            return
        wrappers = root / 'bin'
        wrappers.mkdir(exist_ok=True)
        preamble = '#!/bin/sh\npostgres_runtime="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"\nexport LD_LIBRARY_PATH="$postgres_runtime/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"\n'
        for name in ['postgres', 'initdb', 'psql', 'createdb', 'pg_isready', 'pg_ctl', 'pg_basebackup', 'pg_verifybackup', 'pg_dump', 'pg_restore']:
            wrapper = wrappers / name
            wrapper.write_text(preamble + 'exec "$postgres_runtime/usr/lib/postgresql/16/bin/' + name + '" "$@"\n')
            wrapper.chmod(0o755)
            subprocess.run([str(wrapper), '--version'], check=True)
        print('Installed PostgreSQL runtime:', wrappers / 'postgres')
    finally:
        shutil.rmtree(work)


if __name__ == '__main__':
    main()
