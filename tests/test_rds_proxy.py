"""RDS Proxy configuration reaches native PostgreSQL through a stable TLS endpoint."""
import json
import os
import socket
import sqlite3

import pytest

from test_discovered_logs import services
from test_rds import client, error
from test_rds_clusters import create as cluster
from test_rds_instances import postgres, create as instance, sql
from test_rds_members import create as member

native = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('kind', ['cluster', 'instance'])
@native
def test_proxy_native_sql_tls_targets_and_restart(services, postgres, kind):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    services('kms')
    _, secret_endpoint, _ = services('secretsmanager')
    secrets = client(secret_endpoint, 'secretsmanager')
    secret = secrets.create_secret(Name='proxy-login', SecretString=json.dumps({
        'username': 'developer', 'password': "local'pass\\word1"}))['ARN']
    if kind == 'cluster':
        target = cluster(api)
        member(api)
    else:
        target = instance(api)
    field = 'DBClusterIdentifiers' if kind == 'cluster' else 'DBInstanceIdentifiers'
    proxy = api.create_db_proxy(DBProxyName='application-proxy', EngineFamily='POSTGRESQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy', VpcSubnetIds=['subnet-one', 'subnet-two'],
        RequireTLS=True, Auth=[dict(AuthScheme='SECRETS', SecretArn=secret, IAMAuth='DISABLED')],
        Tags=[dict(Key='Environment', Value='local')])['DBProxy']
    assert proxy['Status'] == 'available' and proxy['RequireTLS']
    assert 'Local' not in proxy and 'Password' not in proxy
    assert api.list_tags_for_resource(ResourceName=proxy['DBProxyArn'])['TagList'] == [dict(Key='Environment', Value='local')]
    assert api.describe_db_proxy_target_groups(DBProxyName='application-proxy')['TargetGroups'][0]['IsDefault']
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'] == []
    registered = api.register_db_proxy_targets(DBProxyName='application-proxy', **{field: ['application']})['DBProxyTargets']
    assert registered[0]['TargetHealth']['State'] == 'AVAILABLE'
    assert registered[0]['RdsResourceId'] == 'application'
    assert registered[0]['Port'] == (target['Port'] if kind == 'cluster' else target['Endpoint']['Port'])
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'] == registered
    discovery = api.describe_db_proxy_endpoints(DBProxyName='application-proxy')['DBProxyEndpoints']
    assert len(discovery) == 1 and discovery[0]['IsDefault'] and discovery[0]['Endpoint'] == proxy['Endpoint']
    address = {'Endpoint': {'Address': proxy['Endpoint'], 'Port': 5432}}
    assert sql(postgres, address, state, 'SELECT current_user, (SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid())') == 'developer|t'
    assert 'password authentication failed' in sql(postgres, address, state, 'SELECT 1', password='wrong-password', success=False)
    assert sql(postgres, address, state, 'SELECT 1', ssl='disable', success=False)
    sql(postgres, address, state, 'CREATE TABLE through_proxy(id int); INSERT INTO through_proxy VALUES(42)')
    for foreign in [client(endpoint, region='eu-west-1'), client(endpoint, account='111122223333')]:
        assert foreign.describe_db_proxies()['DBProxies'] == []
        error('DBProxyNotFoundFault', foreign.describe_db_proxies, DBProxyName='application-proxy')
    api.modify_db_proxy_target_group(DBProxyName='application-proxy', TargetGroupName='default',
        ConnectionPoolConfig=dict(MaxConnectionsPercent=75, MaxIdleConnectionsPercent=25, ConnectionBorrowTimeout=30))
    # Proxies persisted by older builds used a non-AWS engine value.
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.EngineFamily','POSTGRES') WHERE kind='db-proxy'")
    process.kill(); process.wait(timeout=15)
    services('rds', '--postgres-bin', str(postgres))
    restored = api.describe_db_proxies()['DBProxies'][0]
    assert restored['Endpoint'] == proxy['Endpoint'] and restored['EngineFamily'] == 'POSTGRESQL'
    assert sql(postgres, address, state, 'SELECT id FROM through_proxy') == '42'
    assert api.describe_db_proxy_target_groups(DBProxyName='application-proxy')['TargetGroups'][0]['ConnectionPoolConfig']['MaxConnectionsPercent'] == 75
    if kind == 'cluster':
        api.stop_db_cluster(DBClusterIdentifier='application')
    else:
        api.stop_db_instance(DBInstanceIdentifier='application')
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'][0]['TargetHealth']['State'] == 'UNAVAILABLE'
    assert sql(postgres, address, state, 'SELECT 1', success=False)
    if kind == 'cluster':
        api.start_db_cluster(DBClusterIdentifier='application')
    else:
        api.start_db_instance(DBInstanceIdentifier='application')
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'][0]['TargetHealth']['State'] == 'AVAILABLE'
    assert sql(postgres, address, state, 'SELECT id FROM through_proxy') == '42'
    api.deregister_db_proxy_targets(DBProxyName='application-proxy', **{field: ['application']})
    assert api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'] == []
    assert sql(postgres, address, state, 'SELECT 1', success=False)
    api.register_db_proxy_targets(DBProxyName='application-proxy', **{field: ['application']})
    assert sql(postgres, address, state, 'SELECT id FROM through_proxy') == '42'
    changed = api.modify_db_proxy(DBProxyName='application-proxy', IdleClientTimeout=300, DebugLogging=True)['DBProxy']
    assert changed['IdleClientTimeout'] == 300 and changed['Endpoint'] == proxy['Endpoint']
    if kind == 'cluster':
        api.delete_db_instance(DBInstanceIdentifier='writer')
        api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
        cluster(api, Port=target['Port'])
        member(api)
    else:
        api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
        instance(api, Port=target['Endpoint']['Port'])
    unavailable = api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets'][0]
    assert unavailable['TargetHealth']['State'] == 'UNAVAILABLE'
    # Reusing a database name and port must never reconnect an old proxy to it.
    assert sql(postgres, address, state, 'SELECT 1', ssl='require', success=False)
    error('InvalidDBProxyStateFault', api.register_db_proxy_targets, DBProxyName='application-proxy', **{field: ['application']})
    api.deregister_db_proxy_targets(DBProxyName='application-proxy', **{field: ['application']})
    api.register_db_proxy_targets(DBProxyName='application-proxy', **{field: ['application']})
    assert sql(postgres, address, state, 'SELECT 1') == '1'
    api.delete_db_proxy(DBProxyName='application-proxy')
    assert api.describe_db_proxies()['DBProxies'] == []
    with pytest.raises(OSError):
        socket.create_connection((proxy['Endpoint'], 5432), timeout=1)
    if kind == 'cluster':
        api.delete_db_instance(DBInstanceIdentifier='writer')
        api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    else:
        api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    secrets.delete_secret(SecretId=secret, ForceDeleteWithoutRecovery=True)


@native
def test_proxy_validation_does_not_advertise_unsupported_authentication(services, postgres):
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    request = dict(DBProxyName='validated', EngineFamily='POSTGRESQL', VpcSubnetIds=['subnet-one', 'subnet-two'],
                   RoleArn='arn:aws:iam::000000000000:role/local-proxy',
                   Auth=[dict(AuthScheme='SECRETS', SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local', IAMAuth='DISABLED')])
    for fields, code in [(dict(EngineFamily='POSTGRES'), 'NotImplemented'),
                         (dict(DefaultAuthScheme='IAM_AUTH'), 'NotImplemented'),
                         (dict(EndpointNetworkType='IPV6'), 'NotImplemented'),
                         (dict(VpcSubnetIds=['subnet-one']), 'InvalidParameterValue'),
                         (dict(Auth=[]), 'InvalidParameterValue')]:
        error(code, api.create_db_proxy, **dict(request, **fields))
    assert api.describe_db_proxies()['DBProxies'] == []
    first = api.create_db_proxy(**request)['DBProxy']
    assert first['EngineFamily'] == 'POSTGRESQL'
    second = api.create_db_proxy(**dict(request, DBProxyName='another'))['DBProxy']
    assert first['Endpoint'] != second['Endpoint']
    error('DBProxyAlreadyExistsFault', api.modify_db_proxy, DBProxyName='validated', NewDBProxyName='another')
    error('InvalidParameterValue', api.modify_db_proxy_target_group, DBProxyName='validated', TargetGroupName='default',
          ConnectionPoolConfig=dict(MaxConnectionsPercent=10, MaxIdleConnectionsPercent=50))
    error('NotImplemented', api.modify_db_proxy_target_group, DBProxyName='validated', TargetGroupName='default',
          ConnectionPoolConfig=dict(SessionPinningFilters=['EXCLUDE_VARIABLE_SETS']))
    assert api.describe_db_proxy_target_groups(DBProxyName='validated')['TargetGroups'][0]['ConnectionPoolConfig']['MaxConnectionsPercent'] == 100
    renamed = api.modify_db_proxy(DBProxyName='validated', NewDBProxyName='renamed')['DBProxy']
    assert renamed['DBProxyArn'] == first['DBProxyArn'] and renamed['Endpoint'] == first['Endpoint']
    changed = api.modify_db_proxy(DBProxyName='renamed', Auth=[dict(SecretArn=request['Auth'][0]['SecretArn'])])['DBProxy']
    assert changed['Auth'][0]['AuthScheme'] == 'SECRETS' and changed['Auth'][0]['IAMAuth'] == 'DISABLED'
    pool = api.modify_db_proxy_target_group(DBProxyName='renamed', TargetGroupName='default',
        ConnectionPoolConfig=dict(MaxConnectionsPercent=30))['DBProxyTargetGroup']['ConnectionPoolConfig']
    assert pool['MaxConnectionsPercent'] == 30 and pool['MaxIdleConnectionsPercent'] == 15
    for name in ['renamed', 'another']:
        api.delete_db_proxy(DBProxyName=name)


@native
def test_proxy_requires_tls_even_when_database_allows_plaintext(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    api.create_db_parameter_group(DBParameterGroupName='plaintext', DBParameterGroupFamily='postgres16', Description='TLS enforcement test')
    api.modify_db_parameter_group(DBParameterGroupName='plaintext', Parameters=[
        dict(ParameterName='rds.force_ssl', ParameterValue='0', ApplyMethod='immediate')])
    database = instance(api, DBParameterGroupName='plaintext')
    assert sql(postgres, database, state, 'SELECT 1', ssl='disable') == '1'
    proxy = api.create_db_proxy(DBProxyName='tls-proxy', EngineFamily='POSTGRESQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy', VpcSubnetIds=['subnet-one', 'subnet-two'],
        RequireTLS=True, Auth=[dict(AuthScheme='SECRETS', SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local', IAMAuth='DISABLED')])['DBProxy']
    api.register_db_proxy_targets(DBProxyName='tls-proxy', DBInstanceIdentifiers=['application'])
    address = {'Endpoint': {'Address': proxy['Endpoint'], 'Port': 5432}}
    assert sql(postgres, address, state, 'CREATE TABLE forbidden(id int)', ssl='disable', success=False)
    assert sql(postgres, address, state, "SELECT count(*) FROM pg_tables WHERE tablename='forbidden'") == '0'
    api.modify_db_proxy(DBProxyName='tls-proxy', RequireTLS=False)
    assert sql(postgres, address, state, 'SELECT 1', ssl='disable') == '1'
    api.modify_db_proxy(DBProxyName='tls-proxy', RequireTLS=True)
    assert sql(postgres, address, state, 'SELECT 1') == '1'
    api.delete_db_proxy(DBProxyName='tls-proxy')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='plaintext')


@pytest.mark.parametrize("separate", [False, True])
@native
def test_proxy_validates_vpc_and_target_placement(emulator, services, postgres, separate, tmp_path):
    from test_rds_discovered_network import network, subnet_group
    if separate:
        services('iam')
        ec2_process, ec2_endpoint, _ = services('ec2')
        process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    else:
        process, endpoint, state = emulator('--postgres-bin', str(postgres))
        ec2_endpoint = endpoint
    api, ec2 = client(endpoint), client(ec2_endpoint, 'ec2')
    vpc, subnets, security = network(ec2)
    _, foreign_subnets, foreign_security = network(ec2, '10.94')
    subnet_group(api, subnets[:2])
    subnet_group(api, foreign_subnets[:2], name='foreign')
    cluster(api, DBSubnetGroupName='database')
    cluster(api, name='foreign', DBSubnetGroupName='foreign')
    request = dict(DBProxyName='placed', EngineFamily='POSTGRESQL', VpcSubnetIds=subnets[:2],
                   VpcSecurityGroupIds=[security], RoleArn='arn:aws:iam::000000000000:role/local-proxy',
                   Auth=[dict(SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local')])
    for fields in [dict(VpcSubnetIds=[subnets[0],foreign_subnets[1]]),
                   dict(VpcSubnetIds=[subnets[0],subnets[2]]), dict(VpcSecurityGroupIds=[foreign_security])]:
        error('InvalidParameterValue', api.create_db_proxy, **dict(request, **fields))
    error('InvalidSubnet', api.create_db_proxy, **dict(request, VpcSubnetIds=[subnets[0], 'subnet-00000000000000000']))
    error('InvalidParameterValue', api.create_db_proxy, **dict(request, VpcSecurityGroupIds=['sg-00000000000000000']))
    for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, account='111111111111')]:
        error('InvalidSubnet', scoped.create_db_proxy, **request)
    assert api.describe_db_proxies()['DBProxies'] == []
    assert api.create_db_proxy(**request)['DBProxy']['VpcId'] == vpc
    error('InvalidParameterValue', api.modify_db_proxy, DBProxyName='placed', SecurityGroups=[foreign_security])
    assert api.describe_db_proxies()['DBProxies'][0]['VpcSecurityGroupIds'] == [security]
    error('InvalidParameterValue', api.register_db_proxy_targets, DBProxyName='placed', DBClusterIdentifiers=['foreign'])
    assert api.describe_db_proxy_targets(DBProxyName='placed')['Targets'] == []
    api.register_db_proxy_targets(DBProxyName='placed', DBClusterIdentifiers=['application'])
    assert api.describe_db_proxies()['DBProxies'][0]['VpcId'] == vpc
    if separate:
        from test_service_discovery import publish
        process.kill(); process.wait(timeout=15)
        services('rds', '--postgres-bin', str(postgres))
        original = api.describe_db_proxies()['DBProxies'][0]
        address = {'Endpoint': {'Address': original['Endpoint'], 'Port': 5432}}
        assert sql(postgres, address, state, 'SELECT 42') == '42'
        publish(tmp_path, {key: value for key, value in services.endpoints.items() if key != 'ec2'})
        error('ServiceDisabled', api.modify_db_proxy, DBProxyName='placed', SecurityGroups=[security])
        assert api.describe_db_proxies()['DBProxies'][0] == original
        publish(tmp_path, services.endpoints)
        ec2_process.kill(); ec2_process.wait(timeout=15)
        error('InternalError', api.modify_db_proxy, DBProxyName='placed', SecurityGroups=[security])
        error('InternalError', api.create_db_proxy, **dict(request, DBProxyName='unavailable'))
        assert api.describe_db_proxies()['DBProxies'] == [original]
        assert sql(postgres, address, state, 'SELECT 43') == '43'
        services('ec2')
        ec2.delete_security_group(GroupId=security)
        error('InvalidParameterValue', api.modify_db_proxy, DBProxyName='placed', SecurityGroups=[security])
        assert api.describe_db_proxies()['DBProxies'] == [original]
    api.delete_db_proxy(DBProxyName='placed')
    for name in ['application', 'foreign']:
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


def test_proxy_account_region_and_auth_limits(services):
    _, endpoint, _ = services('rds')
    api = client(endpoint)
    auth = [dict(SecretArn=f'arn:aws:secretsmanager:us-east-1:000000000000:secret:login-{i}')
            for i in range(201)]
    request = dict(EngineFamily='POSTGRESQL', VpcSubnetIds=['subnet-one', 'subnet-two'],
                   RoleArn='arn:aws:iam::000000000000:role/local-proxy', Auth=auth[:200])
    error('InvalidParameterValue', api.create_db_proxy, DBProxyName='too-many-auth', **dict(request, Auth=auth))
    assert api.describe_db_proxies()['DBProxies'] == []
    first = api.create_db_proxy(DBProxyName='proxy-zero', **request)['DBProxy']
    assert len(first['Auth']) == 200
    assert len(api.modify_db_proxy(DBProxyName='proxy-zero', Auth=auth[:200])['DBProxy']['Auth']) == 200
    error('InvalidParameterValue', api.modify_db_proxy, DBProxyName='proxy-zero', Auth=auth)
    assert api.describe_db_proxies(DBProxyName='proxy-zero')['DBProxies'][0]['Auth'] == first['Auth']
    for i in range(1, 20):
        api.create_db_proxy(DBProxyName=f'proxy-{i}', **dict(request, Auth=auth[:1]))
    error('DBProxyQuotaExceededFault', api.create_db_proxy, DBProxyName='overflow', **request)
    quota = next(q for q in api.describe_account_attributes()['AccountQuotas']
                 if q['AccountQuotaName'] == 'DBProxies')
    assert quota['Used'] == quota['Max'] == 20
    for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, account='111122223333')]:
        scoped.create_db_proxy(DBProxyName='overflow', **request)
        assert len(scoped.describe_db_proxies()['DBProxies']) == 1
    api.delete_db_proxy(DBProxyName='proxy-zero')
    api.create_db_proxy(DBProxyName='replacement', **request)
    assert len(api.describe_db_proxies()['DBProxies']) == 20
