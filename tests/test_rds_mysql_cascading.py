"""Native MySQL cascades retain downstream replication after promotion and restart."""

from test_rds import error
from test_rds_mysql import mysql, create, sql, client, pytestmark
from test_rds_mysql_read_replicas import wait_rows
from test_rds_read_replicas import info


def test_three_level_cascade_backup_requirements_restart_and_promotion(emulator,mysql):
    args=('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    process,endpoint,state=emulator(*args);api=client(endpoint)
    source=create(api,DBInstanceIdentifier='source',BackupRetentionPeriod=0)
    sql(mysql,state,source['Endpoint'],'CREATE TABLE saved(value INT PRIMARY KEY); INSERT INTO saved VALUES(1)')
    chain=[source]
    for name in ['first','second','third']:
        parent=chain[-1]['DBInstanceIdentifier']
        assert info(api,parent)['BackupRetentionPeriod']==0
        error('InvalidDBInstanceState',api.create_db_instance_read_replica,
            DBInstanceIdentifier=name,SourceDBInstanceIdentifier=parent)
        error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier=name)
        assert info(api,parent)['ReadReplicaDBInstanceIdentifiers']==[]
        api.modify_db_instance(DBInstanceIdentifier=parent,BackupRetentionPeriod=1,ApplyImmediately=True)
        replica=api.create_db_instance_read_replica(DBInstanceIdentifier=name,
            SourceDBInstanceIdentifier=parent)['DBInstance']
        assert replica['ReadReplicaSourceDBInstanceIdentifier']==parent
        assert info(api,parent)['ReadReplicaDBInstanceIdentifiers']==[name]
        wait_rows(mysql,state,replica,'1')
        assert 'read-only' in sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(99)',success=False)
        error('InvalidDBInstanceState',api.modify_db_instance,
            DBInstanceIdentifier=parent,BackupRetentionPeriod=0,ApplyImmediately=True)
        assert info(api,parent)['BackupRetentionPeriod']==1
        chain.append(replica)

    # Enable backups so the depth limit is the only reason this request fails.
    api.modify_db_instance(DBInstanceIdentifier='third',BackupRetentionPeriod=1,ApplyImmediately=True)
    error('InvalidDBInstanceState',api.create_db_instance_read_replica,
        DBInstanceIdentifier='fourth',SourceDBInstanceIdentifier='third')
    error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier='fourth')
    assert info(api,'third')['ReadReplicaDBInstanceIdentifiers']==[]
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(2)')
    for replica in chain[1:]:wait_rows(mysql,state,replica,'1,2')

    process.kill();process.wait(timeout=30);process,_,_=emulator(*args)
    for index,doc in enumerate(chain):
        current=info(api,doc['DBInstanceIdentifier'])
        assert current['Endpoint']==doc['Endpoint']
        if index:assert current['ReadReplicaSourceDBInstanceIdentifier']==chain[index-1]['DBInstanceIdentifier']
        assert current['ReadReplicaDBInstanceIdentifiers']==([chain[index+1]['DBInstanceIdentifier']] if index<3 else [])
        wait_rows(mysql,state,doc,'1,2')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(3)')
    for replica in chain[1:]:wait_rows(mysql,state,replica,'1,2,3')

    error('InvalidDBInstanceState',api.promote_read_replica,
        DBInstanceIdentifier='first',BackupRetentionPeriod=0)
    assert info(api,'first')['ReadReplicaSourceDBInstanceIdentifier']=='source'
    promoted=api.promote_read_replica(DBInstanceIdentifier='first',BackupRetentionPeriod=1)['DBInstance']
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in promoted
    assert promoted['ReadReplicaDBInstanceIdentifiers']==['second']
    assert info(api,'source')['ReadReplicaDBInstanceIdentifiers']==[]
    assert info(api,'second')['ReadReplicaSourceDBInstanceIdentifier']=='first'
    assert info(api,'third')['ReadReplicaSourceDBInstanceIdentifier']=='second'
    sql(mysql,state,promoted['Endpoint'],'INSERT INTO saved VALUES(10)')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(20)')
    for doc in chain[1:]:wait_rows(mysql,state,doc,'1,2,3,10')
    wait_rows(mysql,state,source,'1,2,3,20')
    for doc in chain[2:]:
        assert 'read-only' in sql(mysql,state,doc['Endpoint'],'INSERT INTO saved VALUES(99)',success=False)

    process.kill();process.wait(timeout=30);emulator(*args)
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in info(api,'first')
    assert info(api,'first')['ReadReplicaDBInstanceIdentifiers']==['second']
    assert info(api,'second')['ReadReplicaSourceDBInstanceIdentifier']=='first'
    assert info(api,'second')['ReadReplicaDBInstanceIdentifiers']==['third']
    assert info(api,'third')['ReadReplicaSourceDBInstanceIdentifier']=='second'
    sql(mysql,state,promoted['Endpoint'],'INSERT INTO saved VALUES(11)')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(21)')
    for doc in chain[1:]:wait_rows(mysql,state,doc,'1,2,3,10,11')
    wait_rows(mysql,state,source,'1,2,3,20,21')
    # Promotion freed one level. Grow the shortened chain again.
    fourth=api.create_db_instance_read_replica(DBInstanceIdentifier='fourth',
        SourceDBInstanceIdentifier='third')['DBInstance']
    wait_rows(mysql,state,fourth,'1,2,3,10,11')
    sql(mysql,state,promoted['Endpoint'],'INSERT INTO saved VALUES(12)')
    wait_rows(mysql,state,fourth,'1,2,3,10,11,12')
    # Deleting an intermediate promotes its direct child, preserving the next hop.
    api.delete_db_instance(DBInstanceIdentifier='second',SkipFinalSnapshot=True)
    assert info(api,'first')['ReadReplicaDBInstanceIdentifiers']==[]
    assert 'ReadReplicaSourceDBInstanceIdentifier' not in info(api,'third')
    assert info(api,'third')['ReadReplicaDBInstanceIdentifiers']==['fourth']
    assert info(api,'fourth')['ReadReplicaSourceDBInstanceIdentifier']=='third'
    sql(mysql,state,chain[3]['Endpoint'],'INSERT INTO saved VALUES(13)')
    wait_rows(mysql,state,fourth,'1,2,3,10,11,12,13')
    wait_rows(mysql,state,promoted,'1,2,3,10,11,12')
    for name in ['fourth','third','first','source']:
        api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
