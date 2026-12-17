"""AWS-supported proxy target types backed by native MySQL SQL sessions."""
import json
import os

import pytest

from test_rds import client as aws_client, error
from test_rds_mysql import client, mysql, create, sql, PASSWORD, proxy_subnets

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL tools')


def proxy(api, endpoint):
    secret = aws_client(endpoint, 'secretsmanager').create_secret(Name='proxy-password', SecretString=json.dumps({'username': 'developer', 'password': PASSWORD}))['ARN']
    return api.create_db_proxy(DBProxyName='target-proxy', EngineFamily='MYSQL', RoleArn='arn:aws:iam::000000000000:role/local-proxy', VpcSubnetIds=proxy_subnets(endpoint), RequireTLS=True, Auth=[{'AuthScheme': 'SECRETS', 'SecretArn': secret, 'IAMAuth': 'DISABLED', 'ClientPasswordAuthType': 'MYSQL_CACHING_SHA2_PASSWORD'}])['DBProxy']


def cluster(api, name, mode):
    settings = {'EngineMode': 'serverless', 'ScalingConfiguration': {'MinCapacity': 1, 'MaxCapacity': 4, 'AutoPause': False}} if mode == 'v1' else ({'ServerlessV2ScalingConfiguration': {'MinCapacity': .5, 'MaxCapacity': 4}} if mode == 'v2' else {})
    result = api.create_db_cluster(DBClusterIdentifier=name, Engine='aurora-mysql', MasterUsername='developer', MasterUserPassword=PASSWORD, DatabaseName='app', BackupRetentionPeriod=0, **settings)['DBCluster']
    if mode != 'v1':
        api.create_db_instance(DBInstanceIdentifier=name+'-writer', DBClusterIdentifier=name, Engine='aurora-mysql', DBInstanceClass='db.serverless' if mode == 'v2' else 'db.r6g.large')
    return result


def test_mysql_proxy_excludes_v1_preserves_v2_and_provisioned_sql(emulator, mysql):
    process, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1]); api = client(endpoint)
    endpoint_info = proxy(api, endpoint); address = {'Address': endpoint_info['Endpoint'], 'Port': 3306}
    one = cluster(api, 'legacy-v1', 'v1')
    direct = {'Address': one['Endpoint'], 'Port': one['Port']}
    assert sql(mysql, state, direct, 'SELECT 1') == '1'
    error('InvalidDBClusterStateFault', api.register_db_proxy_targets, DBProxyName='target-proxy', DBClusterIdentifiers=['legacy-v1'])
    assert api.describe_db_proxy_targets(DBProxyName='target-proxy')['Targets'] == []
    cluster(api, 'modern-v2', 'v2')
    selected = api.register_db_proxy_targets(DBProxyName='target-proxy', DBClusterIdentifiers=['modern-v2'])['DBProxyTargets']
    assert selected[0]['TargetHealth']['State'] == 'AVAILABLE'
    sql(mysql, state, address, 'CREATE TABLE durable(value INT); INSERT INTO durable VALUES(42)')
    error('InvalidDBClusterStateFault', api.register_db_proxy_targets, DBProxyName='target-proxy', DBClusterIdentifiers=['legacy-v1'])
    assert api.describe_db_proxy_targets(DBProxyName='target-proxy')['Targets'] == selected
    assert sql(mysql, state, address, 'SELECT value FROM durable') == '42'
    # Aurora members are registered through their cluster, including v2 members.
    error('InvalidParameterValue', api.register_db_proxy_targets, DBProxyName='target-proxy', DBInstanceIdentifiers=['modern-v2-writer'])
    process.terminate(); process.wait(timeout=30); emulator()
    assert sql(mysql, state, address, 'SELECT value FROM durable') == '42'
    api.deregister_db_proxy_targets(DBProxyName='target-proxy', DBClusterIdentifiers=['modern-v2'])
    cluster(api, 'provisioned', 'provisioned')
    api.register_db_proxy_targets(DBProxyName='target-proxy', DBClusterIdentifiers=['provisioned'])
    assert sql(mysql, state, address, 'SELECT 43') == '43'
    api.delete_db_proxy(DBProxyName='target-proxy')
    for name in ['modern-v2', 'provisioned']:
        api.delete_db_instance(DBInstanceIdentifier=name+'-writer', SkipFinalSnapshot=True)
    for name in ['legacy-v1', 'modern-v2', 'provisioned']:
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


def test_mysql_proxy_excludes_read_replica_until_promoted(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1]); api = client(endpoint)
    native = create(api, DBInstanceIdentifier='source', BackupRetentionPeriod=1)
    sql(mysql, state, native['Endpoint'], 'CREATE TABLE saved(value INT); INSERT INTO saved VALUES(7)')
    replica = api.create_db_instance_read_replica(DBInstanceIdentifier='replica', SourceDBInstanceIdentifier='source')['DBInstance']
    endpoint_info = proxy(api, endpoint); address = {'Address': endpoint_info['Endpoint'], 'Port': 3306}
    error('InvalidDBInstanceState', api.register_db_proxy_targets, DBProxyName='target-proxy', DBInstanceIdentifiers=['replica'])
    assert api.describe_db_proxy_targets(DBProxyName='target-proxy')['Targets'] == []
    api.register_db_proxy_targets(DBProxyName='target-proxy', DBInstanceIdentifiers=['source'])
    assert sql(mysql, state, address, 'SELECT value FROM saved') == '7'
    error('InvalidDBInstanceState', api.register_db_proxy_targets, DBProxyName='target-proxy', DBInstanceIdentifiers=['replica'])
    assert sql(mysql, state, address, 'SELECT value FROM saved') == '7'
    api.deregister_db_proxy_targets(DBProxyName='target-proxy', DBInstanceIdentifiers=['source'])
    api.promote_read_replica(DBInstanceIdentifier='replica', BackupRetentionPeriod=0)
    assert api.register_db_proxy_targets(DBProxyName='target-proxy', DBInstanceIdentifiers=['replica'])['DBProxyTargets'][0]['TargetHealth']['State'] == 'AVAILABLE'
    assert sql(mysql, state, address, 'SELECT value FROM saved') == '7'
    sql(mysql, state, address, 'INSERT INTO saved VALUES(8)')
    assert sql(mysql, state, native['Endpoint'], 'SELECT COUNT(*) FROM saved') == '1'
    api.delete_db_proxy(DBProxyName='target-proxy')
    for name in ['replica', 'source']:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
