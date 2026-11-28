import json
import os
import shutil
import socket
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime, redis
from test_elasticache_replication import ready
from test_elasticache_tls import connect, command
from test_elasticache_transport import pids, assert_plaintext_closed, assert_encrypted_replication
from test_sns import client


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_plaintext_preferred_required_migration(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/elasticache-transport', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf'
        path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    variables = {}
    def run(*args, error=None):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(['-var=endpoint='+endpoint] if args[0]!='init' else []), *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=180)
        output = result.stdout+result.stderr
        if error:
            assert result.returncode != 0 and error in output, output
        else:
            assert result.returncode == 0, output
        return result.stdout
    def output(name): return json.loads(subprocess.check_output([terraform, 'output', '-json', name], cwd=work))
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    name = output('id')
    group = ready(api, name)
    original = pids(database)
    writer, reader = [group['NodeGroups'][0][key] for key in ['PrimaryEndpoint', 'ReaderEndpoint']]
    with socket.create_connection((writer['Address'], writer['Port']), timeout=5) as plain:
        assert command(plain, 'SET', 'durable', 'terraform-migration') == b'+OK'
        assert command(plain, 'WAIT', '1', '5000') == b':1'
        variables.update(encrypted=True, mode='preferred')
        run('apply', '-auto-approve')
        group = ready(api, name)
        assert pids(database) == original
        assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
        assert command(plain, 'GET', 'durable') == b'terraform-migration'
        assert redis(reader, 'GET', 'durable') == b'terraform-migration'
        ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
        trust = ca.read_bytes()
        subprocess.check_call([terraform, 'state', 'rm', 'aws_elasticache_replication_group.cache'], cwd=work, stdout=subprocess.DEVNULL)
        run('import', 'aws_elasticache_replication_group.cache', name)
        if version == '5.100.0':
            # Legacy provider defaults trigger the first invalid auth update;
            # the failed apply records ROTATE in state, so a plain retry works.
            run('apply', '-auto-approve', error='Missing AuthToken')
            assert ready(api, name)['AuthTokenEnabled'] is False
            assert command(plain, 'GET', 'durable') == b'terraform-migration'
        run('apply', '-auto-approve')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        with connect(writer, ca) as encrypted:
            assert command(encrypted, 'GET', 'durable') == b'terraform-migration'
            assert_encrypted_replication(encrypted, 1)
            variables.update(mode='required')
            run('apply', '-auto-approve')
            assert command(encrypted, 'PING') == b'+PONG'
            assert pids(database) == original
            try: assert command(plain, 'PING') != b'+PONG'
            except (ConnectionError, OSError): pass
        assert_plaintext_closed(writer)
    variables.update(nodes=3)
    run('apply', '-auto-approve')
    group = ready(api, name)
    assert len(group['MemberClusters']) == 3
    with connect(writer, ca) as connection:
        assert command(connection, 'SET', 'durable', 'terraform-replicated') == b'+OK'
        assert command(connection, 'WAIT', '2', '5000') == b':2'
        assert_encrypted_replication(connection, 2)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    group = ready(api, name)
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer and ca.read_bytes() == trust
    with connect(reader, ca) as connection:
        assert command(connection, 'GET', 'durable') == b'terraform-replicated'
    assert_plaintext_closed(reader)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not api.describe_replication_groups()['ReplicationGroups']
    assert not api.describe_cache_clusters()['CacheClusters']
    assert {path.name for path in database.with_suffix('.elasticache').iterdir()} == {'tls'}
