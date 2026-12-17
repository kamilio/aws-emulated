"""Native capabilities describe executable changes; quota metadata is not enforcement."""
import os

import pytest
from test_rds import client, error
from test_rds_instances import postgres, sql as postgres_sql
from test_rds_mysql import mysql, PASSWORD, sql as mysql_sql
from test_discovered_logs import until


@pytest.fixture(params=['postgres', 'mysql'])
def native(request, emulator, postgres, mysql):
    engine = request.param
    flag = 'AWS_MOCK_TEST_RDS' if engine == 'postgres' else 'AWS_MOCK_TEST_MYSQL'
    if os.environ.get(flag) != '1':
        pytest.skip('Requires native database binaries')
    arguments = ['--postgres-bin', str(postgres)] if engine == 'postgres' else ['--mysql-server', mysql[0], '--mysql-client', mysql[1]]
    _, endpoint, state = emulator(*arguments)
    api = client(endpoint)
    def query(instance, statement):
        if engine == 'postgres':
            return postgres_sql(postgres, instance, state, statement)
        return mysql_sql(mysql, state, instance['Endpoint'], statement)
    return api, endpoint, engine, query


def create(api, engine, **kwargs):
    return api.create_db_instance(**(dict(DBInstanceIdentifier='application', Engine=engine,
        DBInstanceClass='db.t3.micro', MasterUsername='developer', MasterUserPassword=PASSWORD,
        DBName='app', AllocatedStorage=20, BackupRetentionPeriod=0) | kwargs))['DBInstance']


def quotas(api):
    return {q['AccountQuotaName']: q for q in api.describe_account_attributes()['AccountQuotas']}


@pytest.mark.parametrize('storage', ['gp2', 'gp3', 'standard'])
def test_modification_ranges_roundtrip_native_data(native, storage):
    api, endpoint, engine, query = native
    maximum = 3072 if storage == 'standard' else 65536
    error('InvalidParameterValue', create, api=api, engine=engine, StorageType=storage, AllocatedStorage=maximum+1)
    instance = create(api, engine, StorageType=storage)
    query(instance, 'CREATE TABLE retained(id integer); INSERT INTO retained VALUES (7)')
    assert quotas(api)['DBInstances']['Used'] == 1
    modifications = api.describe_valid_db_instance_modifications(DBInstanceIdentifier=instance['DBInstanceArn'])['ValidDBInstanceModificationsMessage']
    assert modifications['ValidProcessorFeatures'] == []
    assert modifications['SupportsDedicatedLogVolume'] is False
    option, = modifications['Storage']
    assert option['StorageType'] == storage
    assert option['StorageSize'] == [{'From':20, 'To':maximum, 'Step':1}]
    assert option['SupportsStorageAutoscaling'] == (storage != 'standard')
    assert option['ProvisionedIops'] == []
    offerings = api.describe_orderable_db_instance_options(Engine=engine, DBInstanceClass='db.t3.micro')['OrderableDBInstanceOptions']
    offering = next(o for o in offerings if o['StorageType'] == storage)
    assert offering['MaxStorageSize'] == maximum
    assert offering['SupportsStorageAutoscaling'] == option['SupportsStorageAutoscaling']
    changed = api.modify_db_instance(DBInstanceIdentifier='application', AllocatedStorage=21, StorageType=option['StorageType'], DBInstanceClass='db.t3.small', ApplyImmediately=True)['DBInstance']
    error('NotImplemented', api.modify_db_instance, DBInstanceIdentifier='application', StorageType='gp2' if storage != 'gp2' else 'gp3', ApplyImmediately=True)
    assert changed['AllocatedStorage'] == 22 and changed['DBInstanceClass'] == 'db.t3.small'
    assert query(changed, 'SELECT id FROM retained') == '7'
    assert api.describe_valid_db_instance_modifications(DBInstanceIdentifier='application')['ValidDBInstanceModificationsMessage']['Storage'][0]['StorageSize'][0]['From'] == 22
    assert api.modify_db_instance(DBInstanceIdentifier='application', AllocatedStorage=22, ApplyImmediately=True)['DBInstance']['AllocatedStorage'] == 22
    for kwargs in [dict(AllocatedStorage=maximum+1), dict(MaxAllocatedStorage=maximum+1), dict(AllocatedStorage=20)]:
        error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier='application', ApplyImmediately=True, **kwargs)
    assert api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['AllocatedStorage'] == 22
    assert api.modify_db_instance(DBInstanceIdentifier='application', AllocatedStorage=23, ApplyImmediately=True)['DBInstance']['AllocatedStorage'] == 25
    assert api.modify_db_instance(DBInstanceIdentifier='application', AllocatedStorage=maximum-1, ApplyImmediately=True)['DBInstance']['AllocatedStorage'] == maximum-1
    error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier='application', AllocatedStorage=maximum, ApplyImmediately=True)
    assert api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['AllocatedStorage'] == maximum-1
    error('DBInstanceNotFound', api.describe_valid_db_instance_modifications, DBInstanceIdentifier='missing')
    error('DBInstanceNotFound', client(endpoint, region='eu-west-1').describe_valid_db_instance_modifications, DBInstanceIdentifier='application')


def test_advertised_cross_region_snapshot_copy_restores_data(native):
    api, endpoint, engine, query = native
    instance = create(api, engine)
    query(instance, 'CREATE TABLE copied(id integer); INSERT INTO copied VALUES (42)')
    snapshot = api.create_db_snapshot(DBSnapshotIdentifier='checkpoint', DBInstanceIdentifier='application')['DBSnapshot']
    def available(api, name):
        def check():
            result = api.describe_db_snapshots(DBSnapshotIdentifier=name)['DBSnapshots'][0]
            assert result['Status'] != 'failed', result
            return result if result['Status'] == 'available' else None
        return until(check, timeout=60)
    available(api, 'checkpoint')
    destination = client(endpoint, region='eu-west-1')
    source, = destination.describe_source_regions(RegionName='us-east-1')['SourceRegions']
    assert source['Status'] == 'available' and source['SupportsDBInstanceAutomatedBackupsReplication'] is False
    destination.copy_db_snapshot(SourceDBSnapshotIdentifier=snapshot['DBSnapshotArn'], TargetDBSnapshotIdentifier='copied')
    available(destination, 'copied')
    restored = destination.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored', DBSnapshotIdentifier='copied', DBInstanceClass='db.t3.micro')['DBInstance']
    def ready():
        value = destination.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]
        return value if value['DBInstanceStatus'] == 'available' else None
    restored = until(ready, timeout=60)
    assert query(restored, 'SELECT id FROM copied') == '42'
    assert quotas(api)['ManualSnapshots']['Used'] == 1
    assert quotas(destination)['ManualSnapshots']['Used'] == 1


def test_source_regions_pagination_partition_and_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    first = api.describe_source_regions(MaxRecords=20)
    assert len(first['SourceRegions']) == 20 and first['Marker']
    second = api.describe_source_regions(MaxRecords=20, Marker=first['Marker'])
    all_regions = first['SourceRegions'] + second['SourceRegions']
    assert len({r['RegionName'] for r in all_regions}) == len(all_regions)
    assert all(r['RegionName'] != 'us-east-1' and r['Endpoint'].endswith('.amazonaws.com') for r in all_regions)
    assert api.describe_source_regions(RegionName='does-not-exist')['SourceRegions'] == []
    error('InvalidParameterValue', api.describe_source_regions, MaxRecords=19)
    error('InvalidParameterValue', api.describe_source_regions, Marker='invalid')
    error('InvalidParameterValue', api.describe_source_regions, Marker=first['Marker'], RegionName='eu-west-1')
    error('InvalidParameterValue', api.describe_source_regions, Filters=[{'Name':'region-name', 'Values':['eu-west-1']}])
    for region, other, suffix in [('cn-north-1','cn-northwest-1','.amazonaws.com.cn'),('us-gov-west-1','us-gov-east-1','.amazonaws.com')]:
        sources = client(endpoint, region=region).describe_source_regions()['SourceRegions']
        assert [s['RegionName'] for s in sources] == [other]
        assert sources[0]['Endpoint'].endswith(suffix)


def test_default_quota_usage_is_scoped_metadata_not_local_limits(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    assert quotas(api)['DBInstances'] == {'AccountQuotaName':'DBInstances', 'Used':0, 'Max':40}
    mumbai = quotas(client(endpoint, region='ap-south-1'))
    assert [mumbai[q]['Max'] for q in ['DBInstances','DBParameterGroups','DBSubnetGroups']] == [20,20,20]
    for i in range(51):
        api.create_db_parameter_group(DBParameterGroupName=f'custom-{i}', DBParameterGroupFamily='postgres16', Description='local development')
    assert quotas(api)['DBParameterGroups'] == {'AccountQuotaName':'DBParameterGroups', 'Used':51, 'Max':50}
    assert quotas(client(endpoint, region='eu-west-1'))['DBParameterGroups']['Used'] == 0
    assert quotas(client(endpoint, account='111111111111'))['DBParameterGroups']['Used'] == 0
    api.delete_db_parameter_group(DBParameterGroupName='custom-0')
    assert quotas(api)['DBParameterGroups']['Used'] == 50


def test_aurora_member_storage_is_managed_by_cluster(native):
    api, _, engine, query = native
    aurora = 'aurora-postgresql' if engine == 'postgres' else 'aurora-mysql'
    api.create_db_cluster(DBClusterIdentifier='shared', Engine=aurora, MasterUsername='developer',
        MasterUserPassword=PASSWORD, DatabaseName='app', BackupRetentionPeriod=0)
    member = api.create_db_instance(DBInstanceIdentifier='writer', DBClusterIdentifier='shared',
        Engine=aurora, DBInstanceClass='db.r6g.large')['DBInstance']
    assert query(member, 'SELECT 1') == '1'
    modifications = api.describe_valid_db_instance_modifications(DBInstanceIdentifier='writer')['ValidDBInstanceModificationsMessage']
    assert modifications['Storage'] == [] and modifications['ValidProcessorFeatures'] == []
    usage = quotas(api)
    assert usage['DBClusters']['Used'] == 1 and usage['DBInstances']['Used'] == 1
    assert usage['DBParameterGroups']['Used'] == 0 and usage['DBClusterParameterGroups']['Used'] == 0
