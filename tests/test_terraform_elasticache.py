import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_elasticache import runtime, redis, describe
from test_sns import client
from test_discovered_logs import services, until
from test_iam_service_linked import delete
from test_rds_discovered_network import count


@pytest.mark.parametrize('independent,provider_version',[(False,'6.70.0'),(True,'6.74.0'),(True,'5.100.0')])
def test_terraform_elasticache_real_cache_update_import_restart_destroy(emulator, services, tmp_path, independent, provider_version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    if independent:
        target,ec2_endpoint,_=services('ec2')
        services('sts')
        iam_process,iam_endpoint,_=services('iam')
        log_process,logs_endpoint,_=services('logs')
        process,endpoint,database=services('elasticache','--redis-server',str(runtime()))
        def restart():
            iam_process.kill();iam_process.wait(timeout=15);services('iam')
            target.kill();target.wait(timeout=15);services('ec2')
            process.kill();process.wait(timeout=15);services('elasticache','--redis-server',str(runtime()))
            log_process.kill();log_process.wait(timeout=15);services('logs')
    else:
        process,endpoint,database=emulator('--redis-server',str(runtime()))
        ec2_endpoint=logs_endpoint=endpoint
        def restart():process.kill();process.wait(timeout=15);emulator()
    api = client(endpoint, 'elasticache')
    logging_enabled = independent or 'logs' in requests.get(endpoint + '/health', timeout=5).json()['services']
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/elasticache', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if provider_version!='6.70.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.70.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables = ['-var=endpoint=' + endpoint]
    if independent:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]

    def run(*arguments, variable=True):
        result = subprocess.run([terraform, *arguments, '-input=false', '-no-color', *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=150)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run('init', *(['-lockfile=readonly'] if provider_version=='6.70.0' else []), variable=False)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    name = outputs['cluster']['value']
    cluster = describe(api, name)
    node = cluster['CacheNodes'][0]['Endpoint']
    if independent:
        iam=client(iam_endpoint,'iam')
        role=iam.get_role(RoleName='AWSServiceRoleForElastiCache')['Role']
        assert outputs['service_role_arn']['value']==role['Arn']
        result=delete(iam,'AWSServiceRoleForElastiCache')[1]
        assert result['Status']=='FAILED'
        assert result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':[cluster['ARN']]}]

    if logging_enabled:
        from test_elasticache_logs import events, marker
        from test_logs import client as logs_client
        logs = logs_client(logs_endpoint)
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
    restart()
    if independent:assert iam.get_role(RoleName='AWSServiceRoleForElastiCache')['Role']['RoleId']==role['RoleId']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert describe(api, name)['CacheNodes'][0]['Endpoint'] == node
    assert redis(node, 'GET', 'terraform') == b'persistent value'
    variables += ['-var=environment=staging', '-var=idle_timeout=60']
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert redis(node, 'CONFIG', 'GET', 'timeout') == b'timeout\n60'
    assert {t['Key']: t['Value'] for t in api.list_tags_for_resource(ResourceName=cluster['ARN'])['TagList']} == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    if independent:
        import sqlite3
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('ec2_resources','iam_resources')").fetchone()
            assert db.execute('SELECT count(*) FROM elasticache_networks').fetchone()[0]==1
    run('destroy', '-auto-approve')
    if logging_enabled:
        assert original_log_ids <= {event['eventId'] for event in events(logs, name)}
    assert api.describe_cache_clusters()['CacheClusters'] == []
    assert api.describe_cache_subnet_groups()['CacheSubnetGroups'] == []
    assert client(ec2_endpoint, 'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
    if independent:
        until(lambda:count(database,'elasticache_roles')==0)
        assert iam.get_role(RoleName='AWSServiceRoleForElastiCache')['Role']['RoleId']==role['RoleId']
        assert delete(iam,'AWSServiceRoleForElastiCache')[1]['Status']=='SUCCEEDED'
