"""Native MySQL replicas keep regional identity through restart and deletion."""
import boto3
from botocore.config import Config

from test_rds import error
from test_rds_mysql_read_replicas import mysql, create, sql, client, pytestmark, wait_rows


def test_cross_region_replication_restart_and_deletion(emulator,mysql):
    args=('--mysql-server',mysql[0],'--mysql-client',mysql[1])
    process,endpoint,state=emulator(*args)
    east=client(endpoint)
    west=boto3.client('rds',endpoint_url=endpoint,region_name='us-west-2',
        aws_access_key_id='test',aws_secret_access_key='test',
        config=Config(retries={'max_attempts':0},read_timeout=60))
    west.create_db_parameter_group(DBParameterGroupName='west-settings',
        DBParameterGroupFamily='mysql8.0',Description='Regional settings')
    west.modify_db_parameter_group(DBParameterGroupName='west-settings',Parameters=[
        dict(ParameterName='max_connections',ParameterValue='81',ApplyMethod='immediate')])
    source=create(east,DBInstanceIdentifier='source',BackupRetentionPeriod=1)
    sql(mysql,state,source['Endpoint'],'CREATE TABLE saved(value INT PRIMARY KEY); INSERT INTO saved VALUES(1)')
    local=east.create_db_instance_read_replica(DBInstanceIdentifier='replica',
        SourceDBInstanceIdentifier='source')['DBInstance']
    remote=west.create_db_instance_read_replica(DBInstanceIdentifier='replica',
        DBParameterGroupName='west-settings', SourceDBInstanceIdentifier=source['DBInstanceArn'])['DBInstance']
    assert remote['DBParameterGroups'][0]['DBParameterGroupName']=='west-settings'
    assert sql(mysql,state,remote['Endpoint'],'SELECT @@global.max_connections')=='81'
    assert remote['Engine']=='mysql'
    assert remote['ReadReplicaSourceDBInstanceIdentifier']==source['DBInstanceArn']
    assert local['ReadReplicaSourceDBInstanceIdentifier']=='source'
    assert ':us-west-2:' in remote['DBInstanceArn']
    assert remote['Endpoint']!=local['Endpoint']
    assert set(east.describe_db_instances(DBInstanceIdentifier='source')['DBInstances'][0]
        ['ReadReplicaDBInstanceIdentifiers'])=={'replica',remote['DBInstanceArn']}
    for replica in [local,remote]:
        wait_rows(mysql,state,replica,'1')
        assert 'read-only' in sql(mysql,state,replica['Endpoint'],'INSERT INTO saved VALUES(99)',success=False)
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(2)')
    for replica in [local,remote]:wait_rows(mysql,state,replica,'1,2')

    process.kill();process.wait(timeout=30);process,_,_=emulator(*args)
    for api,replica in [(east,local),(west,remote)]:
        current=api.describe_db_instances(DBInstanceIdentifier='replica')['DBInstances'][0]
        assert current['Endpoint']==replica['Endpoint']
        assert current['ReadReplicaSourceDBInstanceIdentifier']==replica['ReadReplicaSourceDBInstanceIdentifier']
        wait_rows(mysql,state,replica,'1,2')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(3)')
    for replica in [local,remote]:wait_rows(mysql,state,replica,'1,2,3')

    west.delete_db_instance(DBInstanceIdentifier='replica',SkipFinalSnapshot=True)
    error('DBInstanceNotFound',west.describe_db_instances,DBInstanceIdentifier='replica')
    assert east.describe_db_instances(DBInstanceIdentifier='source')['DBInstances'][0]['ReadReplicaDBInstanceIdentifiers']==['replica']
    assert east.describe_db_instances(DBInstanceIdentifier='replica')['DBInstances'][0]['ReadReplicaSourceDBInstanceIdentifier']=='source'
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(4)')
    wait_rows(mysql,state,local,'1,2,3,4')
    remote=west.create_db_instance_read_replica(DBInstanceIdentifier='replica',
        SourceDBInstanceIdentifier=source['DBInstanceArn'])['DBInstance']
    wait_rows(mysql,state,remote,'1,2,3,4')
    sql(mysql,state,source['Endpoint'],'INSERT INTO saved VALUES(5)')
    east.delete_db_instance(DBInstanceIdentifier='source',SkipFinalSnapshot=True,DeleteAutomatedBackups=True)
    for api,replica,value in [(east,local,10),(west,remote,20)]:
        current=api.describe_db_instances(DBInstanceIdentifier='replica')['DBInstances'][0]
        assert 'ReadReplicaSourceDBInstanceIdentifier' not in current
        wait_rows(mysql,state,replica,'1,2,3,4,5')
        sql(mysql,state,replica['Endpoint'],f'INSERT INTO saved VALUES({value})')
    wait_rows(mysql,state,local,'1,2,3,4,5,10')
    wait_rows(mysql,state,remote,'1,2,3,4,5,20')
    process.kill();process.wait(timeout=30);emulator(*args)
    for api,replica,expected in [(east,local,'1,2,3,4,5,10'),(west,remote,'1,2,3,4,5,20')]:
        assert 'ReadReplicaSourceDBInstanceIdentifier' not in api.describe_db_instances(DBInstanceIdentifier='replica')['DBInstances'][0]
        wait_rows(mysql,state,replica,expected)
        assert sql(mysql,state,replica['Endpoint'],'SELECT @@super_read_only')=='0'
        api.delete_db_instance(DBInstanceIdentifier='replica',SkipFinalSnapshot=True)
