"""Native MySQL replicas apply a replacement parameter group on reboot."""
from test_rds_mysql import mysql, create, sql, client, pytestmark
from test_rds_mysql_read_replicas import wait_rows


def test_replica_parameter_group_and_class_changes_preserve_replication(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    api.create_db_parameter_group(DBParameterGroupName='replica-settings',
        DBParameterGroupFamily='mysql8.0', Description='Replica settings')
    api.modify_db_parameter_group(DBParameterGroupName='replica-settings', Parameters=[
        dict(ParameterName='max_connections', ParameterValue='81', ApplyMethod='immediate')])
    source = create(api, DBInstanceIdentifier='source', BackupRetentionPeriod=1)
    sql(mysql, state, source['Endpoint'], 'CREATE TABLE saved(value INT PRIMARY KEY); INSERT INTO saved VALUES(1)')
    replica = api.create_db_instance_read_replica(DBInstanceIdentifier='replica',
        SourceDBInstanceIdentifier='source')['DBInstance']
    wait_rows(mysql, state, replica, '1')
    original_connections = sql(mysql, state, replica['Endpoint'], 'SELECT @@max_connections')
    assert original_connections != '81'

    changed = api.modify_db_instance(DBInstanceIdentifier='replica',
        DBParameterGroupName='replica-settings', DBInstanceClass='db.t3.small',
        ApplyImmediately=True)['DBInstance']
    assert changed['DBInstanceClass'] == 'db.t3.small'
    assert changed['DBParameterGroups'] == [dict(DBParameterGroupName='replica-settings',
        ParameterApplyStatus='pending-reboot')]
    assert changed['Endpoint'] == replica['Endpoint']
    assert changed['ReadReplicaSourceDBInstanceIdentifier'] == 'source'
    assert sql(mysql, state, replica['Endpoint'], 'SELECT @@max_connections') == original_connections
    sql(mysql, state, source['Endpoint'], 'INSERT INTO saved VALUES(2)')
    wait_rows(mysql, state, replica, '1,2')

    api.reboot_db_instance(DBInstanceIdentifier='replica')
    current = api.describe_db_instances(DBInstanceIdentifier='replica')['DBInstances'][0]
    assert current['DBParameterGroups'] == [dict(DBParameterGroupName='replica-settings',
        ParameterApplyStatus='in-sync')]
    assert current['DBInstanceClass'] == 'db.t3.small'
    assert current['Endpoint'] == replica['Endpoint']
    assert current['ReadReplicaSourceDBInstanceIdentifier'] == 'source'
    assert sql(mysql, state, replica['Endpoint'], 'SELECT @@max_connections,@@super_read_only') == '81\t1'
    sql(mysql, state, source['Endpoint'], 'INSERT INTO saved VALUES(3)')
    wait_rows(mysql, state, replica, '1,2,3')
    assert 'read-only' in sql(mysql, state, replica['Endpoint'], 'INSERT INTO saved VALUES(99)', success=False)
    for name in ['replica', 'source']:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='replica-settings')
