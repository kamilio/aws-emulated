"""Serverless platform discovery describes executable local Aurora capabilities."""
import os

from test_rds import client, error
from test_rds_instances import postgres
from test_rds_mysql import mysql


def start(emulator, postgres, *extra):
    return emulator('--postgres-bin', str(postgres), *extra, executable=os.environ.get('AWS_MOCK_BINARY'))


def test_platform_matches_engine_and_cluster_scaling(emulator, postgres):
    _, endpoint, _ = start(emulator, postgres)
    api = client(endpoint)
    platforms = api.describe_serverless_v2_platform_versions(Engine='aurora-postgresql')['ServerlessV2PlatformVersions']
    assert len(platforms) == 1
    platform = platforms[0]
    assert platform['ServerlessV2PlatformVersion'] == '3'
    assert platform['Status'] == 'enabled' and platform['IsDefault']
    assert '256' in platform['ServerlessV2PlatformVersionDescription']
    version = api.describe_db_engine_versions(Engine='aurora-postgresql')['DBEngineVersions'][0]
    assert platform['ServerlessV2FeaturesSupport'] == version['ServerlessV2FeaturesSupport'] == {'MinCapacity': 0, 'MaxCapacity': 256}
    cluster = api.create_db_cluster(DBClusterIdentifier='platform', Engine='aurora-postgresql',
        EngineVersion=version['EngineVersion'], MasterUsername='developer', MasterUserPassword='local-password',
        BackupRetentionPeriod=0, ServerlessV2ScalingConfiguration={'MinCapacity': 0, 'MaxCapacity': 256})['DBCluster']
    assert cluster['ServerlessV2PlatformVersion'] == platform['ServerlessV2PlatformVersion']
    described = api.describe_db_clusters(DBClusterIdentifier='platform')['DBClusters'][0]
    assert described['ServerlessV2PlatformVersion'] == '3'
    error('InvalidParameterValue', api.modify_db_cluster, DBClusterIdentifier='platform',
          ServerlessV2ScalingConfiguration={'MinCapacity': 0, 'MaxCapacity': 256.5}, ApplyImmediately=True)
    api.delete_db_cluster(DBClusterIdentifier='platform', SkipFinalSnapshot=True)


def test_platform_selectors_booleans_and_request_validation(emulator, postgres):
    _, endpoint, _ = start(emulator, postgres)
    api = client(endpoint)
    base = {'Engine': 'aurora-postgresql'}
    expected = api.describe_serverless_v2_platform_versions(**base)['ServerlessV2PlatformVersions']
    for options in [{'DefaultOnly': True}, {'DefaultOnly': False}, {'IncludeAll': True}, {'IncludeAll': False},
                    {'ServerlessV2PlatformVersion': '3'}, {'MaxRecords': 1}, {'MaxRecords': 200}]:
        assert api.describe_serverless_v2_platform_versions(**base, **options)['ServerlessV2PlatformVersions'] == expected
    for version in ['1', '2', '4', 'unknown']:
        assert api.describe_serverless_v2_platform_versions(**base, ServerlessV2PlatformVersion=version)['ServerlessV2PlatformVersions'] == []
    for records in [0, 201]:
        error('InvalidParameterValue', api.describe_serverless_v2_platform_versions, **base, MaxRecords=records)
    error('InvalidParameterValue', api.describe_serverless_v2_platform_versions, **base, Marker='invalid')
    error('InvalidParameterValue', api.describe_serverless_v2_platform_versions, Engine='postgres')
    error('InvalidParameterValue', api.describe_serverless_v2_platform_versions, **base, Filters=[{'Name': 'engine', 'Values': ['aurora-postgresql']}])


def test_platform_pagination_matches_both_configured_engines_and_binds_marker(emulator, postgres, mysql):
    process, endpoint, _ = start(emulator, postgres, '--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    first = api.describe_serverless_v2_platform_versions(MaxRecords=1)
    assert first['ServerlessV2PlatformVersions'][0]['Engine'] == 'aurora-mysql'
    assert first['Marker']
    process.kill(); process.wait(timeout=15)
    start(emulator, postgres, '--mysql-server', mysql[0], '--mysql-client', mysql[1])
    second = api.describe_serverless_v2_platform_versions(MaxRecords=1, Marker=first['Marker'])
    assert second['ServerlessV2PlatformVersions'][0]['Engine'] == 'aurora-postgresql'
    assert 'Marker' not in second
    error('InvalidParameterValue', api.describe_serverless_v2_platform_versions, Engine='aurora-postgresql', Marker=first['Marker'])
    error('InvalidParameterValue', client(endpoint, region='eu-west-1').describe_serverless_v2_platform_versions, Marker=first['Marker'])
    mysql_platform = first['ServerlessV2PlatformVersions'][0]
    mysql_engine = api.describe_db_engine_versions(Engine='aurora-mysql')['DBEngineVersions'][0]
    assert mysql_platform['ServerlessV2FeaturesSupport'] == mysql_engine['ServerlessV2FeaturesSupport']
