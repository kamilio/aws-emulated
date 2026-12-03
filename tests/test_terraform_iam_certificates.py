import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_acm import certificate, material
from test_elbv2 import free_port
from test_elbv2_tls import request
from test_sns import client
from test_discovered_logs import services, until


@pytest.mark.parametrize('independent,version',[(False,'6.74.0'),(True,'6.74.0'),(True,'5.100.0')],ids=['combined','independent-6','independent-5'])
def test_terraform_iam_certificates_import_rename_tags_tls_restart_destroy(emulator, services, tmp_path, independent, version):
    owners = {}
    if independent:
        binary = os.environ.get('AWS_MOCK_ELBV2_CERTIFICATE_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_ELBV2_CERTIFICATE_BINARY')
        for service in ['iam','ec2']:owners[service] = services(service)
        arguments = ('--service-endpoints',str(tmp_path/'endpoints.json'))
    else:
        binary = None
        arguments = ()
    process, endpoint, database = emulator(*arguments,executable=binary)
    api = client(owners['iam'][1] if independent else endpoint, 'iam')
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/iam-certificates', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    main = work / 'main.tf'; main.write_text(main.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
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
    if independent:variables += ['-var=service_endpoints='+json.dumps({service:value[1] for service,value in owners.items()} | {'elbv2':endpoint})]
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
    process.kill(); process.wait(timeout=10); emulator(*arguments,executable=binary)
    if independent:
        for service, (owner, _, _) in owners.items():
            owner.kill();owner.wait(timeout=10);services(service)
            verify(second, 'two')
    verify(second, 'two')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.list_server_certificates()['ServerCertificateMetadataList'] == []
    if independent:
        from test_scheduler import records
        until(lambda:records(database,'SELECT count(*) FROM elbv2_certificates')==[(0,)])
        assert records(owners['iam'][2],'SELECT count(*) FROM iam_listener_certificates WHERE released=0')==[(0,)]
    assert client(endpoint, 'elbv2').describe_load_balancers()['LoadBalancers'] == []
