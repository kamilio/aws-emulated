"""Aurora MySQL regional replicas preserve SQL and detach independently."""
import os
import sqlite3

import pytest

from test_discovered_logs import until
from test_rds import error
from test_rds_global import api
from test_rds_mysql import mysql, sql, PASSWORD

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')


def test_regional_replication_promotion_restart_and_source_links(emulator, mysql):
    process, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    east, west = api(endpoint), api(endpoint, 'eu-west-1')
    primary = east.create_db_cluster(DBClusterIdentifier='primary', Engine='aurora-mysql', MasterUsername='developer', MasterUserPassword=PASSWORD, DatabaseName='app', BackupRetentionPeriod=0)['DBCluster']

    def query(doc, statement, **kwargs):
        return sql(mysql, state, dict(Address=doc['Endpoint'], Port=doc['Port']), statement, **kwargs)

    def replica(name):
        return west.create_db_cluster(DBClusterIdentifier=name, Engine='aurora-mysql', ReplicationSourceIdentifier=primary['DBClusterArn'], BackupRetentionPeriod=0)['DBCluster']

    query(primary, 'CREATE TABLE saved(value int); INSERT INTO saved VALUES(17)')
    first, second = replica('first'), replica('second')
    assert first['ReplicationSourceIdentifier'] == primary['DBClusterArn']
    assert set(east.describe_db_clusters()['DBClusters'][0]['ReadReplicaIdentifiers']) == {first['DBClusterArn'], second['DBClusterArn']}
    assert query(first, 'SELECT sum(value) FROM saved') == '17'
    assert 'read-only' in query(first, 'INSERT INTO saved VALUES(100)', success=False)
    query(primary, 'INSERT INTO saved VALUES(5)')
    until(lambda: query(first, 'SELECT sum(value) FROM saved') == '22')
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator()
    until(lambda: query(second, 'SELECT sum(value) FROM saved') == '22')
    promoted = west.promote_read_replica_db_cluster(DBClusterIdentifier='FIRST')['DBCluster']
    assert 'ReplicationSourceIdentifier' not in promoted
    assert promoted['Endpoint'] == first['Endpoint']
    assert east.describe_db_clusters()['DBClusters'][0]['ReadReplicaIdentifiers'] == [second['DBClusterArn']]
    query(promoted, 'INSERT INTO saved VALUES(100)')
    query(primary, 'INSERT INTO saved VALUES(3)')
    until(lambda: query(second, 'SELECT sum(value) FROM saved') == '25')
    assert query(promoted, 'SELECT sum(value) FROM saved') == '122'
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator()
    assert query(promoted, 'SELECT sum(value) FROM saved') == '122'
    query(promoted, 'INSERT INTO saved VALUES(1)')
    error('NotImplemented', east.delete_db_cluster, DBClusterIdentifier='primary', SkipFinalSnapshot=True)
    west.delete_db_cluster(DBClusterIdentifier='second', SkipFinalSnapshot=True)
    until(lambda: east.describe_db_clusters()['DBClusters'][0]['ReadReplicaIdentifiers'] == [])
    east.delete_db_cluster(DBClusterIdentifier='primary', SkipFinalSnapshot=True)
    assert query(promoted, 'SELECT sum(value) FROM saved') == '123'
    error('InvalidDBClusterStateFault', west.promote_read_replica_db_cluster, DBClusterIdentifier='first')


def test_regional_replica_rejects_incompatible_sources(emulator, mysql):
    _, endpoint, _ = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    east, west = api(endpoint), api(endpoint, 'eu-west-1')
    source = east.create_db_cluster(DBClusterIdentifier='primary', Engine='aurora-mysql', MasterUsername='developer', MasterUserPassword=PASSWORD, DatabaseName='app', BackupRetentionPeriod=0)['DBCluster']
    args = dict(DBClusterIdentifier='replica', Engine='aurora-mysql', ReplicationSourceIdentifier=source['DBClusterArn'], BackupRetentionPeriod=0)
    error('InvalidParameterValue', east.create_db_cluster, **args)
    error('InvalidParameterValue', west.create_db_cluster, **(args | dict(MasterUserPassword=PASSWORD)))
    error('NotImplemented', west.create_db_cluster, **(args | dict(Engine='aurora-postgresql')))
    error('InvalidParameterValue', west.create_db_cluster, **(args | dict(GlobalClusterIdentifier='world')))
    replica = west.create_db_cluster(**args)['DBCluster']
    error('NotImplemented', api(endpoint, 'ap-south-1').create_db_cluster, **(args | dict(ReplicationSourceIdentifier=replica['DBClusterArn'])))
    error('NotImplemented', west.modify_db_cluster, DBClusterIdentifier='replica', MasterUserPassword='DifferentPassword123')
    assert len(east.describe_db_clusters()['DBClusters'][0]['ReadReplicaIdentifiers']) == 1


def test_regional_promotion_recovers_after_detaching_before_availability(emulator, mysql):
    args = ('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    process, endpoint, state = emulator(*args)
    east, west = api(endpoint), api(endpoint, 'eu-west-1')
    source = east.create_db_cluster(DBClusterIdentifier='source', Engine='aurora-mysql',
        MasterUsername='developer', MasterUserPassword=PASSWORD, DatabaseName='app',
        BackupRetentionPeriod=0)['DBCluster']
    sql(mysql, state, dict(Address=source['Endpoint'], Port=source['Port']),
        'CREATE TABLE jobs(id INT PRIMARY KEY); INSERT INTO jobs VALUES(1)')
    replica = west.create_db_cluster(DBClusterIdentifier='replica', Engine='aurora-mysql',
        ReplicationSourceIdentifier=source['DBClusterArn'], BackupRetentionPeriod=0)['DBCluster']
    with sqlite3.connect(state) as db:
        db.execute("""CREATE TRIGGER interrupt_publication BEFORE UPDATE ON rds_resources
            WHEN NEW.kind='cluster' AND NEW.name='replica'
            AND json_extract(OLD.document,'$.Status')='promoting'
            AND json_extract(NEW.document,'$.Status')='available'
            BEGIN SELECT RAISE(ABORT,'interrupted publication'); END""")
    error('InternalError', west.promote_read_replica_db_cluster, DBClusterIdentifier='replica')
    assert west.describe_db_clusters()['DBClusters'][0]['Status'] == 'promoting'
    assert east.describe_db_clusters()['DBClusters'][0]['ReadReplicaIdentifiers'] == []
    process.kill()
    process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER interrupt_publication')
    emulator(*args)
    until(lambda: west.describe_db_clusters()['DBClusters'][0]['Status'] == 'available')
    address = dict(Address=replica['Endpoint'], Port=replica['Port'])
    assert sql(mysql, state, address, 'INSERT INTO jobs VALUES(2); SELECT sum(id) FROM jobs') == '3'
    assert sql(mysql, state, dict(Address=source['Endpoint'], Port=source['Port']),
               'SELECT sum(id) FROM jobs') == '1'
    west.delete_db_cluster(DBClusterIdentifier='replica', SkipFinalSnapshot=True)
    east.delete_db_cluster(DBClusterIdentifier='source', SkipFinalSnapshot=True)
