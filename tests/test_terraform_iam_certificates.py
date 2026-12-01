import json
import shutil
import subprocess
from pathlib import Path

from test_acm import certificate, material
from test_elbv2 import free_port
from test_elbv2_tls import request
from test_sns import client


def test_terraform_iam_certificates_import_rename_tags_tls_restart_destroy(emulator, tmp_path):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'iam')
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/iam-certificates', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    root = certificate('Terraform IAM root', ca=True)
    serials = {}
    for name in ['app', 'secure']:
        leaf = certificate(name + '.local', issuer=root)
        serials[name] = leaf[0].serial_number
        values = material(leaf, [root])
        for field, filename in [('Certificate', name + '-cert.pem'), ('PrivateKey', name + '-key.pem'), ('CertificateChain', 'chain.pem')]:
            (work / filename).write_bytes(values[field])
    port = free_port()
    variables = ['-var=endpoint=' + endpoint, f'-var=listener_port={port}']
    def run(*args, use_variables=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if use_variables else [])],
                                cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, (result.stdout + result.stderr)[-12000:]
        return result.stdout + result.stderr
    def output():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def verify(values, revision, certificate_revision=None):
        certificate_revision = certificate_revision or revision
        assert values['selected'] == values['certificates']['app']
        for name, serial in serials.items():
            _, body, peer, _ = request(values['address'], port, root, name=name + '.local')
            assert body == f'Terraform TLS {revision}'.encode() and peer.serial_number == serial
            stored = api.get_server_certificate(ServerCertificateName=f'{name}-{certificate_revision}')['ServerCertificate']
            assert stored['ServerCertificateMetadata']['Path'] == f'/{certificate_revision}/'
            assert stored['Tags'] == [{'Key': 'Environment', 'Value': 'local'}, {'Key': 'Revision', 'Value': revision}]
    run('init', '-lockfile=readonly', use_variables=False)
    run('apply', '-auto-approve')
    first = output(); verify(first, 'one')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    resource = 'aws_iam_server_certificate.app["app"]'
    subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
    imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, 'app-one'], cwd=work, text=True, capture_output=True, timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    # The fixture ignores the absent private-key state after import, as required with AWS.
    assert 'No changes' in run('plan', '-detailed-exitcode')
    # The provider tags the planned new name before running UpdateServerCertificate.
    # Apply tags first, then rename with unchanged tags, matching the AWS API ordering.
    variables += ['-var=revision=two']
    run('apply', '-auto-approve'); verify(output(), 'two', 'one')
    variables += ['-var=certificate_revision=two']
    run('apply', '-auto-approve')
    # The provider leaves computed ARN outputs and dependent attachment IDs stale
    # after a rename. HTTPS stays live while the following apply reconciles them.
    for name, serial in serials.items():
        assert request(first['address'], port, root, name=name + '.local')[2].serial_number == serial
    run('apply', '-auto-approve')
    second = output(); verify(second, 'two')
    assert second['ids'] == first['ids'] and second['certificates'] != first['certificates']
    assert second['listener'] == first['listener']
    process.kill(); process.wait(timeout=10); emulator()
    verify(second, 'two')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.list_server_certificates()['ServerCertificateMetadataList'] == []
    assert client(endpoint, 'elbv2').describe_load_balancers()['LoadBalancers'] == []
