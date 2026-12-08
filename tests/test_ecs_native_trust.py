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
    custom.write_text(pem('ORGANIZATION'))
    apply(['/application.pem'])
    first = custom.read_text()
    assert pem('ORGANIZATION') in first and pem('LOCAL') in first
    assert pem('PUBLIC') in system.read_text() and pem('LOCAL') in system.read_text()
    default = (root / 'etc/aws-emulated/ca.pem').read_text()
    assert pem('PUBLIC') in default and pem('LOCAL') in default
    assert custom.stat().st_mode & 0o777 == 0o644
    apply(['/application.pem'])
    assert custom.read_text() == first


@pytest.mark.parametrize('kind', ['absolute', 'relative', 'directory'])
def test_image_ca_symlinks_resolve_inside_container(prepare, kind):
    root, apply = prepare
    bundle = root / 'certificates/ca-bundle.crt'
    bundle.parent.mkdir(); bundle.write_text(pem('PUBLIC'))
    system = root / 'etc/pki/tls/certs/ca-bundle.crt'
    system.parent.parent.mkdir(parents=True)
    if kind == 'directory':
        system.parent.symlink_to('/certificates')
    else:
        system.parent.mkdir()
        system.symlink_to('/certificates/ca-bundle.crt' if kind == 'absolute' else '../../../../certificates/ca-bundle.crt')
    apply([])
    assert pem('PUBLIC') in bundle.read_text() and pem('LOCAL') in bundle.read_text()
    assert pem('PUBLIC') in (root / 'etc/aws-emulated/ca.pem').read_text()
    assert (system.parent if kind == 'directory' else system).is_symlink()
    first = bundle.read_text(); apply([]); assert bundle.read_text() == first


def test_absolute_symlink_never_modifies_host_file(prepare, tmp_path):
    root, apply = prepare
    protected = tmp_path / 'host-file'; protected.write_text('do not change')
    (root / 'certificate.pem').symlink_to(protected)
    apply(['/certificate.pem'])
    assert protected.read_text() == 'do not change'
    assert pem('LOCAL') in (root / str(protected).lstrip('/')).read_text()


def test_cyclic_symlinks_fail_and_unmount(prepare):
    root, apply = prepare
    (root / 'first.pem').symlink_to('/second.pem')
    (root / 'second.pem').symlink_to('first.pem')
    with pytest.raises(ValueError): apply(['/first.pem'])


@pytest.mark.parametrize('kind', ['symlink', 'parent', 'non-certificate'])
def test_rejects_unsafe_destinations_without_overwriting(prepare, tmp_path, kind):
    root, apply = prepare
    protected = tmp_path / 'protected'
    protected.write_text('do not change')
    if kind == 'symlink':
        (root / 'certificate.pem').symlink_to('../protected')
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


@pytest.mark.parametrize('extra', [
    '-----BEGIN PRIVATE KEY-----\nsecret\n-----END PRIVATE KEY-----',
    '-----BEGIN RSA PRIVATE KEY-----\nsecret\n-----END RSA PRIVATE KEY-----',
    '{"application": "configuration"}',
    '-----BEGIN CERTIFICATE-----\nincomplete',
])
def test_rejects_mixed_certificate_files_without_changing_contents_or_permissions(prepare, extra):
    root, apply = prepare
    custom = root / 'application.pem'
    original = pem('PUBLIC') + '\n' + extra + '\n'
    custom.write_text(original)
    custom.chmod(0o600)
    with pytest.raises(ValueError, match='not a CA bundle'):
        apply(['/application.pem'])
    assert custom.read_text() == original
    assert custom.stat().st_mode & 0o777 == 0o600


def test_preserves_certificate_bundle_comments(prepare):
    root, apply = prepare
    custom = root / 'application.pem'
    original = '# Organization root; retain this comment.\n' + pem('PUBLIC') + '\n'
    custom.write_text(original)
    apply(['/application.pem'])
    assert custom.read_text().startswith(original)
    assert pem('LOCAL') in custom.read_text()
    first = custom.read_text()
    apply(['/application.pem'])
    assert custom.read_text() == first
