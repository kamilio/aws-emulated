"""Executed in the native VM before the workload starts, including read-only tasks."""
import json
from pathlib import Path
import re
import subprocess
import sys

config = json.load(sys.stdin)
name = config['container']
root = Path(subprocess.check_output(['podman', 'mount', name], text=True).strip()).resolve()
try:
    def path(value):
        if not value.startswith('/') or '..' in Path(value).parts:
            raise ValueError('CA paths must be absolute without parent traversal')
        target = (root / value.lstrip('/')).resolve()
        if not target.is_relative_to(root):
            raise ValueError('CA path escapes the container filesystem')
        return target

    def certificates(text):
        return re.findall(r'-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----', text, re.S)

    local = certificates(config['bundle'])
    system = ['/etc/ssl/certs/ca-certificates.crt', '/etc/pki/tls/certs/ca-bundle.crt']
    public = []
    for value in system:
        target = path(value)
        if target.is_file():
            public.extend(certificates(target.read_text()))
    targets = set(config['paths']) | {config['default']} | {v for v in system if path(v).is_file()}
    for value in sorted(targets):
        target = path(value)
        original = target.read_text() if target.is_file() else ''
        if original.strip() and not certificates(original):
            raise ValueError('Refusing to modify a file that is not a CA bundle')
        combined = certificates(original) + (public if value == config['default'] else []) + local
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text('\n'.join(dict.fromkeys(combined)) + '\n')
        target.chmod(0o644)
finally:
    subprocess.run(['podman', 'unmount', name], check=True, stdout=subprocess.DEVNULL)
