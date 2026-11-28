import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime, redis
from test_elasticache_replication import ready, primary, write_and_replicate, kill_node
from test_sns import client


def test_terraform_replication_group_real_traffic_failover_update_restart_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, database = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/elasticache-replication', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint=' + endpoint]

    def run(*args, variable=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run('init', '-lockfile=readonly', variable=False)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    name = outputs['group']['value']
    group = ready(api, name)
    writer, reader = [group['NodeGroups'][0][field] for field in ('PrimaryEndpoint', 'ReaderEndpoint')]
    assert outputs['primary']['value'] == writer['Address']
    assert outputs['reader']['value'] == reader['Address']
    assert set(outputs['members']['value']) == set(group['MemberClusters'])
    write_and_replicate(writer, 'terraform-data')
    assert redis(reader, 'GET', 'durable') == b'terraform-data'
    subprocess.run([terraform, 'state', 'rm', 'aws_elasticache_replication_group.cache'], cwd=work, capture_output=True, check=True)
    imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_elasticache_replication_group.cache', name], cwd=work, text=True, capture_output=True, timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    previous = primary(group)
    kill_node(database, previous)
    group = ready(api, name, previous=previous)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert redis(writer, 'GET', 'durable') == b'terraform-data'
    write_and_replicate(writer, 'after-failover')
    current_primary = primary(group)
    process.kill(); process.wait(timeout=10); emulator()
    group = ready(api, name)
    assert primary(group) == current_primary
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert redis(reader, 'GET', 'durable') == b'after-failover'
    variables += ['-var=environment=staging', '-var=idle_timeout=45']
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert redis(writer, 'CONFIG', 'GET', 'timeout') == b'timeout\n45'
    assert redis(reader, 'CONFIG', 'GET', 'timeout') == b'timeout\n45'
    group = ready(api, name)
    assert group['Description'] == 'Application staging'
    assert {t['Key']: t['Value'] for t in api.list_tags_for_resource(ResourceName=group['ARN'])['TagList']} == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    # Out-of-band replica growth inherits the subnet/security/parameter settings.
    # Terraform then removes the extra member while keeping the promoted primary.
    baseline = api.describe_cache_clusters(CacheClusterId=primary(group))['CacheClusters'][0]
    api.increase_replica_count(ReplicationGroupId=name, NewReplicaCount=3, ApplyImmediately=True)
    expanded = ready(api, name)
    assert len(expanded['MemberClusters']) == 4
    for member in expanded['NodeGroups'][0]['NodeGroupMembers']:
        cache = api.describe_cache_clusters(CacheClusterId=member['CacheClusterId'])['CacheClusters'][0]
        assert cache['CacheSubnetGroupName'] == baseline['CacheSubnetGroupName']
        assert cache['SecurityGroups'] == baseline['SecurityGroups']
        assert cache['PreferredAvailabilityZone'] in ['us-east-1a', 'us-east-1b']
        assert redis(member['ReadEndpoint'], 'CONFIG', 'GET', 'timeout') == b'timeout\n45'
    write_and_replicate(writer, 'expanded-vpc', replicas=3)
    run('apply', '-auto-approve')
    group = ready(api, name)
    assert len(group['MemberClusters']) == 3 and primary(group) == current_primary
    assert 'No changes' in run('plan', '-detailed-exitcode')
    write_and_replicate(writer, 'restored-vpc', replicas=2)
    run('destroy', '-auto-approve')
    assert api.describe_replication_groups()['ReplicationGroups'] == []
    assert api.describe_cache_clusters()['CacheClusters'] == []
    assert api.describe_cache_subnet_groups()['CacheSubnetGroups'] == []
    assert client(endpoint, 'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
    assert list(database.with_suffix('.elasticache').iterdir()) == []
