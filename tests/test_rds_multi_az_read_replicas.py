"""Independent PostgreSQL read replicas follow a Multi-AZ source through failover."""
import os

import pytest

from test_rds import client, error
from test_rds_instances import postgres, sql
from test_rds_read_replicas import admin, catalog, create, info, until_sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def test_multi_az_source_direct_and_cascading_replicas_survive_failover_restart_and_deletion(emulator, postgres):
    process,endpoint,state=emulator('--postgres-bin',str(postgres));api=client(endpoint)
    source=api.create_db_instance(DBInstanceIdentifier='source',DBInstanceClass='db.t3.micro',Engine='postgres',
        MasterUsername='developer',MasterUserPassword="local'pass\\word1",DBName='app',AllocatedStorage=20,
        BackupRetentionPeriod=1,MultiAZ=True)['DBInstance']
    sql(postgres,source,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(1)')
    first=api.create_db_instance_read_replica(DBInstanceIdentifier='first',SourceDBInstanceIdentifier=source['DBInstanceArn'])['DBInstance']
    second=api.create_db_instance_read_replica(DBInstanceIdentifier='second',SourceDBInstanceIdentifier='source')['DBInstance']
    api.modify_db_instance(DBInstanceIdentifier='first',BackupRetentionPeriod=1,ApplyImmediately=True)
    leaf=api.create_db_instance_read_replica(DBInstanceIdentifier='leaf',SourceDBInstanceIdentifier='first')['DBInstance']
    replicas=[first,second,leaf]
    assert source['MultiAZ']
    assert sorted(info(api,'source')['ReadReplicaDBInstanceIdentifiers'])==['first','second']
    assert info(api,'first')['ReadReplicaDBInstanceIdentifiers']==['leaf']
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='3'
    assert admin(postgres,state,first,'SELECT count(*) FROM pg_replication_slots')=='1'
    for replica in replicas:
        assert not replica['MultiAZ']
        assert replica['Endpoint']!=source['Endpoint']
        until_sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved','t|1')
        assert 'read-only' in sql(postgres,replica,state,'INSERT INTO saved VALUES(99)',success=False)

    promoted=api.reboot_db_instance(DBInstanceIdentifier='source',ForceFailover=True)['DBInstance']
    assert promoted['Endpoint']==source['Endpoint']
    assert promoted['AvailabilityZone']==source['SecondaryAvailabilityZone']
    assert sql(postgres,source,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='f|1'
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='3'
    sql(postgres,source,state,'INSERT INTO saved VALUES(2)')
    for replica in replicas:
        until_sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved','t|2')
        assert info(api,replica['DBInstanceIdentifier'])['Endpoint']==replica['Endpoint']

    process.kill();process.wait(timeout=30)
    emulator('--postgres-bin',str(postgres))
    assert info(api,'source')['Endpoint']==source['Endpoint']
    assert info(api,'source')['AvailabilityZone']==promoted['AvailabilityZone']
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='3'
    sql(postgres,source,state,'INSERT INTO saved VALUES(3)')
    for replica,parent in [(first,'source'),(second,'source'),(leaf,'first')]:
        current=info(api,replica['DBInstanceIdentifier'])
        assert current['Endpoint']==replica['Endpoint']
        assert current['ReadReplicaSourceDBInstanceIdentifier']==parent
        until_sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved','t|3')

    api.delete_db_instance(DBInstanceIdentifier='second',SkipFinalSnapshot=True)
    assert info(api,'source')['ReadReplicaDBInstanceIdentifiers']==['first']
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='2'
    source_dir=state.with_suffix('.rds')/catalog(state,'source')['Local']['Id']
    # Deleting the source must preserve its final write in the independent reader.
    sql(postgres,source,state,'INSERT INTO saved VALUES(4)')
    api.delete_db_instance(DBInstanceIdentifier='source',SkipFinalSnapshot=True)
    error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier='source')
    assert not source_dir.exists()
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in info(api,'first')
    assert info(api,'first')['Endpoint']==first['Endpoint']
    assert sql(postgres,first,state,'SELECT pg_is_in_recovery(),count(*) FROM saved')=='f|4'
    assert admin(postgres,state,first,'SELECT count(*) FROM pg_replication_slots')=='1'
    sql(postgres,first,state,'INSERT INTO saved VALUES(5)')
    until_sql(postgres,leaf,state,'SELECT pg_is_in_recovery(),count(*) FROM saved','t|5')
    api.delete_db_instance(DBInstanceIdentifier='leaf',SkipFinalSnapshot=True)
    assert admin(postgres,state,first,'SELECT count(*) FROM pg_replication_slots')=='0'
    api.delete_db_instance(DBInstanceIdentifier='first',SkipFinalSnapshot=True)


def test_enable_and_disable_multi_az_preserves_existing_independent_reader(emulator, postgres):
    _,endpoint,state=emulator('--postgres-bin',str(postgres));api=client(endpoint)
    source=create(api)
    sql(postgres,source,state,'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(1)')
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')['DBInstance']
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='1'
    enabled=api.modify_db_instance(DBInstanceIdentifier='source',MultiAZ=True,ApplyImmediately=True)['DBInstance']
    assert enabled['MultiAZ'] and enabled['Endpoint']==source['Endpoint']
    assert enabled['ReadReplicaDBInstanceIdentifiers']==['replica']
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='2'
    sql(postgres,source,state,'INSERT INTO saved VALUES(2)')
    until_sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved','t|2')
    promoted=api.reboot_db_instance(DBInstanceIdentifier='source',ForceFailover=True)['DBInstance']
    assert promoted['Endpoint']==source['Endpoint']
    assert promoted['AvailabilityZone']==enabled['SecondaryAvailabilityZone']
    sql(postgres,source,state,'INSERT INTO saved VALUES(3)')
    until_sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved','t|3')
    disabled=api.modify_db_instance(DBInstanceIdentifier='source',MultiAZ=False,ApplyImmediately=True)['DBInstance']
    assert not disabled['MultiAZ'] and 'SecondaryAvailabilityZone' not in disabled
    assert disabled['Endpoint']==source['Endpoint']
    assert disabled['ReadReplicaDBInstanceIdentifiers']==['replica']
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='1'
    assert sql(postgres,source,state,'SHOW synchronous_standby_names')==''
    sql(postgres,source,state,'INSERT INTO saved VALUES(4)')
    until_sql(postgres,replica,state,'SELECT pg_is_in_recovery(),count(*) FROM saved','t|4')
    assert info(api,'replica')['Endpoint']==replica['Endpoint']
    assert info(api,'replica')['ReadReplicaSourceDBInstanceIdentifier']=='source'
    api.delete_db_instance(DBInstanceIdentifier='replica',SkipFinalSnapshot=True)
    assert admin(postgres,state,source,'SELECT count(*) FROM pg_replication_slots')=='0'
    assert sql(postgres,source,state,'SELECT count(*) FROM saved')=='4'
    api.delete_db_instance(DBInstanceIdentifier='source',SkipFinalSnapshot=True)


def test_unplanned_failover_reconnects_cross_region_reader(emulator, postgres):
    import signal
    from test_rds_multi_az import available, directory, pid

    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    east = client(endpoint)
    west = client(endpoint, region='us-west-2')
    source = create(east, name='application')
    source = east.modify_db_instance(
        DBInstanceIdentifier='application', MultiAZ=True, ApplyImmediately=True)['DBInstance']
    sql(postgres, source, state, 'CREATE TABLE saved(value int); INSERT INTO saved VALUES(1)')
    reader = west.create_db_instance_read_replica(
        DBInstanceIdentifier='remote', SourceDBInstanceIdentifier=source['DBInstanceArn'])['DBInstance']
    sql(postgres, source, state, 'INSERT INTO saved VALUES(2)')
    os.kill(pid(directory(state) / 'pgdata'), signal.SIGKILL)
    recovered = available(east, source['SecondaryAvailabilityZone'])
    assert recovered['Endpoint'] == source['Endpoint']
    assert recovered['ReadReplicaDBInstanceIdentifiers'] == [reader['DBInstanceArn']]
    assert admin(postgres, state, recovered, 'SELECT count(*) FROM pg_replication_slots') == '2'
    sql(postgres, recovered, state, 'INSERT INTO saved VALUES(3)')
    until_sql(postgres, reader, state, 'SELECT array_agg(value ORDER BY value) FROM saved', '{1,2,3}')
    assert info(west, 'remote')['Endpoint'] == reader['Endpoint']
    west.delete_db_instance(DBInstanceIdentifier='remote', SkipFinalSnapshot=True)
    assert admin(postgres, state, recovered, 'SELECT count(*) FROM pg_replication_slots') == '1'
    east.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_interrupted_source_promotion_reuses_reserved_slot(emulator, postgres):
    import sqlite3
    from test_rds_multi_az import available

    args = ('--postgres-bin', str(postgres))
    process, endpoint, state = emulator(*args)
    api = client(endpoint)
    create(api, name='application')
    source = api.modify_db_instance(
        DBInstanceIdentifier='application', MultiAZ=True, ApplyImmediately=True)['DBInstance']
    sql(postgres, source, state, 'CREATE TABLE saved(value int); INSERT INTO saved VALUES(1)')
    reader = api.create_db_instance_read_replica(
        DBInstanceIdentifier='reader', SourceDBInstanceIdentifier='application')['DBInstance']
    with sqlite3.connect(state) as db:
        db.execute("""CREATE TRIGGER interrupt_swap BEFORE UPDATE ON rds_resources
            WHEN NEW.kind='db' AND NEW.name='application'
              AND json_extract(NEW.document,'$.Local.Failover.Stage')='swap'
            BEGIN SELECT RAISE(ABORT,'interrupted promotion'); END""")
    error('InternalError', api.reboot_db_instance, DBInstanceIdentifier='application', ForceFailover=True)
    process.kill()
    process.wait(timeout=30)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER interrupt_swap')
    emulator(*args)
    recovered = available(api, source['SecondaryAvailabilityZone'])
    assert admin(postgres, state, recovered, 'SELECT count(*) FROM pg_replication_slots') == '2'
    sql(postgres, recovered, state, 'INSERT INTO saved VALUES(2)')
    until_sql(postgres, reader, state, 'SELECT count(*) FROM saved', '2')
    assert info(api, 'reader')['Endpoint'] == reader['Endpoint']
    api.delete_db_instance(DBInstanceIdentifier='reader', SkipFinalSnapshot=True)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
