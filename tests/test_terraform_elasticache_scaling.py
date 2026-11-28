import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime, redis
from test_elasticache_replication import ready, primary, write_and_replicate
from test_sns import client


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_replica_increase_decrease_import_drift_and_restart(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/elasticache-scaling', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    def run(*args, error=None):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(['-var=endpoint='+endpoint] if args[0]!='init' else []), *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=180)
        text = result.stdout+result.stderr
        if error:
            assert result.returncode != 0 and error in text, text
        else:
            assert result.returncode == 0, text
        return text
    def output(name): return json.loads(subprocess.check_output([terraform, 'output', '-json', name], cwd=work))
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    name = output('id')
    group = ready(api, name)
    original_primary = primary(group)
    writer, reader = [group['NodeGroups'][0][key] for key in ['PrimaryEndpoint', 'ReaderEndpoint']]
    write_and_replicate(writer, 'initial', replicas=1)
    subprocess.check_call([terraform, 'state', 'rm', 'aws_elasticache_replication_group.cache'], cwd=work, stdout=subprocess.DEVNULL)
    run('import', 'aws_elasticache_replication_group.cache', name)
    if version == '5.100.0':
        # v5 defaults ROTATE after import even without an auth token, and sends
        # an empty AuthToken. v6 removes that default and validates the combination.
        run('apply', '-auto-approve', error='ModifyReplicationGroup AuthToken')
        assert ready(api, name)['AuthTokenEnabled'] is False
        assert redis(writer, 'GET', 'durable') == b'initial'
        path = work/'main.tf'
        path.write_text(path.read_text().replace('  replication_group_id',
            '  lifecycle { ignore_changes = [auth_token_update_strategy] }\n  replication_group_id'))
    run('apply', '-auto-approve')
    for count in [4, 2, 3]:
        (work/'count.auto.tfvars.json').write_text(json.dumps({'nodes': count}))
        run('apply', '-auto-approve')
        assert 'No changes' in run('plan', '-detailed-exitcode')
        group = ready(api, name)
        assert len(group['MemberClusters']) == count and primary(group) == original_primary
        assert output('primary') == writer['Address'] and output('reader') == reader['Address']
        assert set(output('members')) == set(group['MemberClusters'])
        write_and_replicate(writer, 'nodes-'+str(count), replicas=count-1)
        for member in group['NodeGroups'][0]['NodeGroupMembers']:
            assert redis(member['ReadEndpoint'], 'GET', 'durable') == ('nodes-'+str(count)).encode()
            assert redis(member['ReadEndpoint'], 'CONFIG', 'GET', 'timeout') == b'timeout\n45'
        assert len(list(database.with_suffix('.elasticache').iterdir())) == count
    api.increase_replica_count(ReplicationGroupId=name, NewReplicaCount=3, ApplyImmediately=True)
    ready(api, name)
    run('apply', '-auto-approve')
    assert len(ready(api, name)['MemberClusters']) == 3
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert primary(ready(api, name)) == original_primary
    assert redis(reader, 'GET', 'durable') == b'nodes-3'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert not api.describe_replication_groups()['ReplicationGroups']
    assert not api.describe_cache_clusters()['CacheClusters']
    assert not list(database.with_suffix('.elasticache').iterdir())
