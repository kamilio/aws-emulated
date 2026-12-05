#!/usr/bin/env python3
"""Build a verified native Redis or Valkey release locally, with TLS support."""
import argparse
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import urllib.request


RELEASES = {
    'redis': ('redis/redis', '7.2.11', '95f9d5c0d44e1f21599a300f6a950fc9d128dfb12066e92886da9cd67c299d7b'),
    'valkey8': ('valkey-io/valkey', '8.1.12', '675bd143a4c42022f7ce10fb012a7a61e0a70b139ff166e3e63fca2bdf05027b'),
    'valkey': ('valkey-io/valkey', '9.2.1', 'fec5d34ac6f5c7f35cddcaae368734d8a789f1af2f7c29853e790f093d848d71'),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('engine', choices=RELEASES)
    args = parser.parse_args()
    repo, version, digest = RELEASES[args.engine]
    engine = repo.split('/')[-1]
    work = Path('.work') / f'{engine}-{version}-install'
    destination = (Path('.tools') / f'{engine}-{version}').resolve()
    work.mkdir(parents=True, exist_ok=False)
    try:
        archive = work / 'source.tar.gz'
        urllib.request.urlretrieve(f'https://github.com/{repo}/archive/refs/tags/{version}.tar.gz', archive)
        if hashlib.sha256(archive.read_bytes()).hexdigest() != digest:
            raise SystemExit('Native cache source checksum mismatch')
        with tarfile.open(archive) as source:
            source.extractall(work, filter='data')
        directory = work / f'{engine}-{version}'
        subprocess.run(['make', f'-j{min(os.cpu_count() or 1, 4)}', 'BUILD_TLS=yes',
                        'MALLOC=libc', 'OPTIMIZATION=-O2', f'PREFIX={destination}', 'install'],
                       cwd=directory, check=True)
        executable = destination / 'bin' / f'{engine}-server'
        subprocess.run([str(executable), '--version'], check=True)
        print(f'Use --cache-runtime {executable}')
    finally:
        shutil.rmtree(work)


if __name__ == '__main__':
    main()
