import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_elasticache import runtime, redis, describe
from test_sns import client


def test_terraform_elasticache_real_cache_update_import_restart_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    logging_enabled = 'logs' in requests.get(endpoint + '/health', timeout=5).json()['services']
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/elasticache', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint=' + endpoint]

    def run(*arguments, variable=True):
        result = subprocess.run([terraform, *arguments, '-input=false', '-no-color', *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=150)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run('init', '-lockfile=readonly', variable=False)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    name = outputs['cluster']['value']
    cluster = describe(api, name)
    node = cluster['CacheNodes'][0]['Endpoint']
    if logging_enabled:
        from test_elasticache_logs import events, marker
        from test_logs import client as logs_client
        logs = logs_client(endpoint)
        marker(logs, 'Ready to accept connections', name)
        original_log_ids = {event['eventId'] for event in events(logs, name)}
    assert outputs['nodes']['value'][0]['address'] == node['Address']
    assert redis(node, 'SET', 'terraform', 'persistent value') == b'OK'
    assert redis(node, 'CONFIG', 'GET', 'maxmemory-policy') == b'maxmemory-policy\nallkeys-lru'
    for resource in ['aws_elasticache_cluster.cache', 'aws_elasticache_parameter_group.cache', 'aws_elasticache_subnet_group.cache']:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, capture_output=True, check=True)
        imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, 'terraform-cache'], cwd=work, text=True, capture_output=True, timeout=120)
        assert imported.returncode == 0, imported.stdout + imported.stderr
    # apply_immediately is a provider-local setting that import cannot read from AWS.
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert describe(api, name)['CacheNodes'][0]['Endpoint'] == node
    assert redis(node, 'GET', 'terraform') == b'persistent value'
    variables += ['-var=environment=staging', '-var=idle_timeout=60']
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert redis(node, 'CONFIG', 'GET', 'timeout') == b'timeout\n60'
    assert {t['Key']: t['Value'] for t in api.list_tags_for_resource(ResourceName=cluster['ARN'])['TagList']} == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    run('destroy', '-auto-approve')
    if logging_enabled:
        assert original_log_ids <= {event['eventId'] for event in events(logs, name)}
    assert api.describe_cache_clusters()['CacheClusters'] == []
    assert api.describe_cache_subnet_groups()['CacheSubnetGroups'] == []
    assert client(endpoint, 'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
