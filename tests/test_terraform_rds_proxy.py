"""The AWS provider manages a native Aurora proxy, including TLS SQL and failover."""
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from test_rds import client
from test_rds_instances import postgres, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('version,major', [('6.70.0', '16'), ('6.74.0', '17')])
def test_terraform_proxy_native_aurora_lifecycle(emulator, postgres, tmp_path, version, major):
    if major == '17':
        if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'):
            pytest.skip('Set AWS_MOCK_POSTGRES17_BIN')
        postgres = Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    source = tmp_path / 'source'
    shutil.copytree('tests/terraform/rds-members', source)
    shutil.copyfile('tests/terraform/rds-proxy/proxy.tf', source / 'proxy.tf')
    path = source / 'main.tf'
    path.write_text(path.read_text().replace('= 6.74.0', '= ' + version).replace('engine_version          = "16"', 'engine_version          = "' + major + '"'))
    if version == '6.74.0':
        shutil.copyfile('tests/terraform/provider-compatibility/6.74.0.lock.hcl', source / '.terraform.lock.hcl')
    binary = str(Path(os.environ.get('AWS_MOCK_BINARY', 'target/debug/aws-mock')).resolve())
    terraform = str(Path(shutil.which('terraform') or '.tools/terraform').resolve())
    command = [binary, 'terraform', '--source', str(source), '--data-dir', str(tmp_path / 'terraform'),
               '--endpoint', endpoint, '--terraform', terraform, '--']
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([*command, *args, '-no-color', *variables], capture_output=True, text=True, timeout=300)
        assert result.returncode == 0, (result.stdout + result.stderr)[-16000:]
        return result.stdout
    def query(host, statement, success=True):
        return sql(postgres, {'Endpoint': {'Address': host, 'Port': 5432}}, state,
                   statement, password='terraform-cluster-password', success=success)

    run('apply', '-auto-approve')
    proxy = api.describe_db_proxies(DBProxyName='native-cluster-proxy')['DBProxies'][0]
    reader = api.describe_db_proxy_endpoints(DBProxyEndpointName='native-cluster-reader')['DBProxyEndpoints'][0]
    assert proxy['EngineFamily'] == 'POSTGRESQL' and proxy['RequireTLS']
    host = proxy['Endpoint']
    query(host, 'CREATE TABLE through_proxy(value int); INSERT INTO through_proxy VALUES(42)')
    assert query(reader['Endpoint'], 'SELECT value, pg_is_in_recovery() FROM through_proxy') == '42|t'
    assert 'read-only' in query(reader['Endpoint'], 'INSERT INTO through_proxy VALUES(0)', success=False)
    assert query(host, 'SHOW statement_timeout') == '7s'
    unchanged = run('apply', '-auto-approve')
    assert 'No changes' in unchanged, unchanged
    members = api.describe_db_clusters(DBClusterIdentifier='native-cluster')['DBClusters'][0]['DBClusterMembers']
    promoted = next(member['DBInstanceIdentifier'] for member in members if not member['IsClusterWriter'])
    api.failover_db_cluster(DBClusterIdentifier='native-cluster', TargetDBInstanceIdentifier=promoted)
    assert api.describe_db_proxy_targets(DBProxyName=proxy['DBProxyName'])['Targets'][0]['TargetHealth']['State'] == 'AVAILABLE'
    assert query(host, 'SELECT value, pg_is_in_recovery() FROM through_proxy') == '42|f'
    assert query(reader['Endpoint'], 'SELECT value, pg_is_in_recovery() FROM through_proxy') == '42|t'
    variables += ["-var=init_query=SET statement_timeout = '9s'"]
    run('apply', '-auto-approve')
    assert query(host, 'SHOW statement_timeout') == '9s'
    process.kill(); process.wait(timeout=15); emulator()
    assert query(host, 'SELECT value FROM through_proxy') == '42'
    unchanged = run('apply', '-auto-approve')
    assert 'No changes' in unchanged, unchanged
    run('destroy', '-auto-approve')
    assert api.describe_db_proxies()['DBProxies'] == []
    assert api.describe_db_proxy_endpoints()['DBProxyEndpoints'] == []
    assert api.describe_db_clusters()['DBClusters'] == []
    assert api.describe_db_instances()['DBInstances'] == []
