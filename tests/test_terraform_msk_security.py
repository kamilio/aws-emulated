import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from confluent_kafka.admin import AdminClient, NewTopic

from test_msk_configuration_updates import complete
from test_msk_iam import oauth_config
from test_msk_lifecycle import client
from test_msk_security import publish, read, update
from test_msk_tls import active, settings


@pytest.mark.parametrize(('version', 'module_version'), [('5.100.0', '2.13.1'), ('6.74.0', '3.3.0')])
def test_published_module_security_updates_import_drift_restart_and_destroy(emulator, tmp_path, version, module_version):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client('kafka', endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-module', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    main = work / 'main.tf'
    main.write_text(main.read_text().replace('= 6.70.0', '= ' + version).replace('version = "3.3.0"', 'version = "' + module_version + '"'))
    lock = work / '.terraform.lock.hcl'
    old = lock.read_text()
    lock.write_text(Path(f'tests/terraform/provider-compatibility/{version}.lock.hcl').read_text() + '\n' + old[old.index('provider "registry.terraform.io/hashicorp/random"'):])
    variables = ['-var=endpoint=' + endpoint]

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:], *(variables if configured else [])],
                                cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def configure(auth, transport='TLS'):
        (work / 'security.auto.tfvars.json').write_text(json.dumps({'client_authentication': auth, 'client_broker': transport}))

    def stable():
        # The SDK provider can retain the old bootstrap value in a root output
        # after a security update even though refreshed resource state is correct.
        run('plan', '-out=security.tfplan')
        plan = json.loads(subprocess.check_output([terraform, 'show', '-json', 'security.tfplan'], cwd=work))
        assert all(change['change']['actions'] == ['no-op'] for change in plan.get('resource_changes', [])), plan
        expected = ','.join(sorted(api.get_bootstrap_brokers(ClusterArn=arn).get('BootstrapBrokerStringTls', '').split(',')))
        assert plan['planned_values']['outputs']['bootstrap_brokers_tls']['value'] == expected
        if any(change['actions'] != ['no-op'] for change in plan.get('output_changes', {}).values()):
            run('apply', '-auto-approve', 'security.tfplan', configured=False)
        assert 'No changes' in run('plan', '-detailed-exitcode')

    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    arn = json.loads(subprocess.check_output([terraform, 'output', '-json', 'cluster_arn'], cwd=work))
    endpoints, _ = active(api, arn)
    tls = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    admin = AdminClient(tls)
    admin.create_topics([NewTopic('security', num_partitions=1, replication_factor=2)])['security'].result(20)
    del admin
    publish(tls, b'before Terraform security update')
    stable()
    configure({'sasl': {'iam': True, 'scram': False}, 'unauthenticated': False})
    run('apply', '-auto-approve')
    assert json.loads(subprocess.check_output([terraform, 'output', '-json', 'cluster_arn'], cwd=work)) == arn
    endpoints, _ = active(api, arn)
    assert 'BootstrapBrokerStringTls' not in endpoints
    iam = oauth_config(endpoints, database)
    assert read(iam) == [b'before Terraform security update']
    publish(iam, b'after Terraform security update')
    stable()
    address = 'module.cluster.aws_msk_cluster.this[0]'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, address, arn], cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    stable()
    complete(api, update(api, arn, ClientAuthentication={'Unauthenticated': {'Enabled': True}}))
    assert 'BootstrapBrokerStringTls' in api.get_bootstrap_brokers(ClusterArn=arn)
    run('apply', '-auto-approve')
    assert 'BootstrapBrokerStringTls' not in api.get_bootstrap_brokers(ClusterArn=arn)
    stable()
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert active(api, arn)[0]['BootstrapBrokerStringSaslIam'] == endpoints['BootstrapBrokerStringSaslIam']
    assert read(iam) == [b'before Terraform security update', b'after Terraform security update']
    stable()
    configure({'unauthenticated': True}, 'TLS_PLAINTEXT')
    if version == '5.100.0':
        # This provider predates the upstream fix for removing a SASL block:
        # it omits SASL instead of sending enabled=false, so IAM stays enabled.
        before = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
        failed = subprocess.run([terraform, 'apply', '-input=false', '-no-color', '-auto-approve', *variables],
                                cwd=work, text=True, capture_output=True, timeout=240)
        assert failed.returncode != 0 and 'SASL authentication requires TLS' in failed.stderr
        assert api.describe_cluster(ClusterArn=arn)['ClusterInfo'] == before
        configure({'sasl': {'iam': False, 'scram': False}, 'unauthenticated': True}, 'TLS_PLAINTEXT')
    run('apply', '-auto-approve')
    endpoints, _ = active(api, arn)
    assert 'BootstrapBrokerStringSaslIam' not in endpoints
    plain = settings(endpoints['BootstrapBrokerString'])
    assert read(plain) == [b'before Terraform security update', b'after Terraform security update']
    publish(plain, b'after removing SASL')
    stable()
    operations = api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList']
    assert len(operations) == 4 and all(op['OperationType'] == 'UPDATE_SECURITY' and op['OperationState'] == 'UPDATE_COMPLETE' for op in operations)
    run('destroy', '-auto-approve')
    assert api.list_clusters()['ClusterInfoList'] == []
