import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime, redis
from test_elasticache_replication import ready, primary, write_and_replicate, kill_node
from test_sns import client
from test_discovered_logs import services, until
from test_iam_service_linked import delete
from test_rds_discovered_network import count


@pytest.mark.parametrize('independent,provider_version',[(False,'6.70.0'),(True,'6.74.0'),(True,'5.100.0')])
def test_terraform_replication_group_real_traffic_failover_update_restart_destroy(emulator, services, tmp_path, independent, provider_version):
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
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/elasticache-replication', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if provider_version!='6.70.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.70.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    variables = ['-var=endpoint=' + endpoint]
    if independent:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]

    def run(*args, variable=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run('init', *(['-lockfile=readonly'] if provider_version=='6.70.0' else []), variable=False)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    name = outputs['group']['value']
    group = ready(api, name)
    writer, reader = [group['NodeGroups'][0][field] for field in ('PrimaryEndpoint', 'ReaderEndpoint')]
    if independent:
        iam=client(iam_endpoint,'iam')
        role=iam.get_role(RoleName='AWSServiceRoleForElastiCache')['Role']
        assert outputs['service_role_arn']['value']==role['Arn']
        result=delete(iam,'AWSServiceRoleForElastiCache')[1]
        assert result['Status']=='FAILED'
        assert result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':[group['ARN']]}]

    assert outputs['primary']['value'] == writer['Address']
    assert outputs['reader']['value'] == reader['Address']
    assert set(outputs['members']['value']) == set(group['MemberClusters'])
    write_and_replicate(writer, 'terraform-data')
    if independent:
        from test_elasticache_logs import marker
        from test_logs import client as logs_client
        logs=logs_client(logs_endpoint)
        for member in group['MemberClusters']:marker(logs,'Ready to accept connections',member)

    assert redis(reader, 'GET', 'durable') == b'terraform-data'
    subprocess.run([terraform, 'state', 'rm', 'aws_elasticache_replication_group.cache'], cwd=work, capture_output=True, check=True)
    imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_elasticache_replication_group.cache', name], cwd=work, text=True, capture_output=True, timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    if provider_version == '5.100.0':
        # Provider v5 loses its local ROTATE default on import, then attempts AUTH
        # without a token even on AWS: hashicorp/terraform-provider-aws#38209.
        state = json.loads(subprocess.check_output([terraform, 'state', 'pull'], cwd=work))
        resource = next(r for r in state['resources'] if r['type'] == 'aws_elasticache_replication_group')
        before = resource['instances'][0]['attributes']
        assert before['auth_token_update_strategy'] is None
        assert before.get('auth_token') in (None, '')
        failed = subprocess.run([terraform, 'apply', '-auto-approve', '-input=false', '-no-color', *variables], cwd=work, text=True, capture_output=True, timeout=180)
        assert failed.returncode != 0 and 'Missing AuthToken' in failed.stderr
        assert ready(api, name)['NodeGroups'][0]['PrimaryEndpoint'] == writer
        assert redis(writer, 'GET', 'durable') == b'terraform-data'
        # Even the rejected apply records the provider-only defaults, so retrying
        # can converge without editing state or changing the cache's AUTH settings.
        state = json.loads(subprocess.check_output([terraform, 'state', 'pull'], cwd=work))
        resource = next(r for r in state['resources'] if r['type'] == 'aws_elasticache_replication_group')
        after = resource['instances'][0]['attributes']
        assert after['auth_token_update_strategy'] == 'ROTATE'
        assert {key for key in before if before[key] != after[key]} <= {'apply_immediately', 'auth_token_update_strategy'}
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    previous = primary(group)
    kill_node(database, previous)
    group = ready(api, name, previous=previous)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert redis(writer, 'GET', 'durable') == b'terraform-data'
    write_and_replicate(writer, 'after-failover')
    current_primary = primary(group)
    restart()
    if independent:assert iam.get_role(RoleName='AWSServiceRoleForElastiCache')['Role']['RoleId']==role['RoleId']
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
    if independent:
        import sqlite3
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('ec2_resources','iam_resources')").fetchone()
            assert db.execute('SELECT count(*) FROM elasticache_networks').fetchone()[0]==1
    run('destroy', '-auto-approve')
    assert api.describe_replication_groups()['ReplicationGroups'] == []
    assert api.describe_cache_clusters()['CacheClusters'] == []
    assert api.describe_cache_subnet_groups()['CacheSubnetGroups'] == []
    assert client(ec2_endpoint, 'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
    assert list(database.with_suffix('.elasticache').iterdir()) == []
    if independent:
        until(lambda:count(database,'elasticache_roles')==0)
        assert iam.get_role(RoleName='AWSServiceRoleForElastiCache')['Role']['RoleId']==role['RoleId']
        assert delete(iam,'AWSServiceRoleForElastiCache')[1]['Status']=='SUCCEEDED'
