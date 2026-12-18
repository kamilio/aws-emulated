"""Independent native MySQL replicas follow a Multi-AZ source through failover."""
from test_discovered_logs import until
from test_rds_mysql import mysql, create, sql, client, pytestmark
from test_rds_mysql_read_replicas import wait_rows


def test_multi_az_source_failover_restart_and_independent_replica_promotion(emulator,mysql):
    args=('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    process,endpoint,state=emulator(*args);api=client(endpoint)
    source=create(api,DBInstanceIdentifier='source',MultiAZ=True,BackupRetentionPeriod=1)
    assert source['MultiAZ']
    assert source['AvailabilityZone']!=source['SecondaryAvailabilityZone']
    sql(mysql,state,source['Endpoint'],'CREATE TABLE saved(value INT PRIMARY KEY); INSERT INTO saved VALUES(1)')
    source_uuid=sql(mysql,state,source['Endpoint'],'SELECT @@server_uuid')
    replica=api.create_db_instance_read_replica(DBInstanceIdentifier='replica',SourceDBInstanceIdentifier='source')['DBInstance']
    assert replica['Engine']=='mysql'
    assert replica['ReadReplicaSourceDBInstanceIdentifier']=='source'
    assert replica['Endpoint']!=source['Endpoint']
    assert not replica['MultiAZ']
    replica_uuid=sql(mysql,state,replica['Endpoint'],'SELECT @@server_uuid')
    assert replica_uuid!=source_uuid
    wait_rows(mysql,state,replica,'1')
    assert 'read-only' in sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(99)',success=False)
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(2)')
    wait_rows(mysql,state,replica,'1,2')

    api.reboot_db_instance(DBInstanceIdentifier='source',ForceFailover=True)
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='source')['DBInstances'][0]['DBInstanceStatus']=='available',timeout=90)
    failed_over=api.describe_db_instances(DBInstanceIdentifier='source')['DBInstances'][0]
    assert failed_over['Endpoint']==source['Endpoint']
    assert failed_over['AvailabilityZone']==source['SecondaryAvailabilityZone']
    assert failed_over['SecondaryAvailabilityZone']==source['AvailabilityZone']
    assert failed_over['ReadReplicaDBInstanceIdentifiers']==['replica']
    new_source_uuid=sql(mysql,state,source['Endpoint'],'SELECT @@server_uuid')
    assert new_source_uuid not in [source_uuid,replica_uuid]
    assert sql(mysql,state,replica['Endpoint'],'SELECT @@server_uuid')==replica_uuid
    wait_rows(mysql,state,source,'1,2')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(3)')
    wait_rows(mysql,state,replica,'1,2,3')
    assert 'read-only' in sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(99)',success=False)

    process.kill();process.wait(timeout=30);process,_,_=emulator(*args)
    for original in [source,replica]:
        current=api.describe_db_instances(DBInstanceIdentifier=original['DBInstanceIdentifier'])['DBInstances'][0]
        assert current['Endpoint']==original['Endpoint']
        wait_rows(mysql,state,original,'1,2,3')
    current=api.describe_db_instances(DBInstanceIdentifier='replica')['DBInstances'][0]
    assert current['ReadReplicaSourceDBInstanceIdentifier']=='source'
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(4)')
    wait_rows(mysql,state,replica,'1,2,3,4')
    assert 'read-only' in sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(99)',success=False)

    promoted=api.promote_read_replica(DBInstanceIdentifier='replica',BackupRetentionPeriod=0)['DBInstance']
    assert promoted['Endpoint']==replica['Endpoint']
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in promoted
    assert api.describe_db_instances(DBInstanceIdentifier='source')['DBInstances'][0]['ReadReplicaDBInstanceIdentifiers']==[]
    sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(10)')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(20)')
    wait_rows(mysql,state,replica,'1,2,3,4,10')
    wait_rows(mysql,state,source,'1,2,3,4,20')
    process.kill();process.wait(timeout=30);emulator(*args)
    for original,expected in [(source,'1,2,3,4,20'),(replica,'1,2,3,4,10')]:
        current=api.describe_db_instances(DBInstanceIdentifier=original['DBInstanceIdentifier'])['DBInstances'][0]
        assert current['Endpoint']==original['Endpoint']
        assert 'ReadReplicaSourceDBInstanceIdentifier' not in current
        wait_rows(mysql,state,original,expected)
    sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(11)')
    for name in ['replica','source']:api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
