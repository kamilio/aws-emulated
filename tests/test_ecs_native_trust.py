"""Trust preparation preserves image roots and cannot write outside its rootfs."""
import io
import json
from pathlib import Path
import runpy
import subprocess
import sys

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / 'src/ecs/native/trust.py'


def pem(value):
    return f'-----BEGIN CERTIFICATE-----\n{value}\n-----END CERTIFICATE-----'


@pytest.fixture
def prepare(tmp_path, monkeypatch):
    root = tmp_path / 'rootfs'
    root.mkdir()
    mounted = []
    def mount(args, **kwargs):
        assert args == ['podman', 'mount', 'container']
        mounted.append(True)
        return str(root)
    def unmount(args, **kwargs):
        assert args == ['podman', 'unmount', 'container']
        mounted.pop()
    monkeypatch.setattr(subprocess, 'check_output', mount)
    monkeypatch.setattr(subprocess, 'run', unmount)
    def apply(paths):
        monkeypatch.setattr(sys, 'stdin', io.StringIO(json.dumps({
            'container': 'container', 'bundle': pem('LOCAL'), 'paths': paths,
            'default': '/etc/aws-emulated/ca.pem',
        })))
        try:
            runpy.run_path(str(SCRIPT))
        finally:
            assert not mounted
    return root, apply


def test_preserves_image_roots_and_is_idempotent(prepare):
    root, apply = prepare
    system = root / 'etc/ssl/certs/ca-certificates.crt'
    system.parent.mkdir(parents=True)
    system.write_text(pem('PUBLIC'))
    custom = root / 'application.pem'
    custom.write_text(pem('PRIVATE-ORGANIZATION'))
    apply(['/application.pem'])
    first = custom.read_text()
    assert pem('PRIVATE-ORGANIZATION') in first and pem('LOCAL') in first
    assert pem('PUBLIC') in system.read_text() and pem('LOCAL') in system.read_text()
    default = (root / 'etc/aws-emulated/ca.pem').read_text()
    assert pem('PUBLIC') in default and pem('LOCAL') in default
    assert custom.stat().st_mode & 0o777 == 0o644
    apply(['/application.pem'])
    assert custom.read_text() == first


@pytest.mark.parametrize('kind', ['symlink', 'parent', 'non-certificate'])
def test_rejects_unsafe_destinations_without_overwriting(prepare, tmp_path, kind):
    root, apply = prepare
    protected = tmp_path / 'protected'
    protected.write_text('do not change')
    if kind == 'symlink':
        (root / 'certificate.pem').symlink_to(protected)
        value = '/certificate.pem'
    elif kind == 'parent':
        value = '/../protected'
    else:
        protected = root / 'configuration'
        protected.write_text('do not change')
        value = '/configuration'
    with pytest.raises(ValueError):
        apply([value])
    assert protected.read_text() == 'do not change'
