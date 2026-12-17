"""Native MySQL blue/green copies, ongoing replication and recoverable cutover."""
import json
import os
import sqlite3
import time

import pytest
from test_discovered_logs import until
from test_rds_mysql import client, create as instance, error, mysql, sql, PASSWORD

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL')!='1',reason='Requires native MySQL')


def create(api,kind):
    if kind=='instance':return instance(api,BackupRetentionPeriod=1)
    doc=api.create_db_cluster(DBClusterIdentifier='application',Engine='aurora-mysql',MasterUsername='developer',MasterUserPassword=PASSWORD,DatabaseName='app',BackupRetentionPeriod=1)['DBCluster']
    api.create_db_instance(DBInstanceIdentifier='writer',DBClusterIdentifier='application',Engine='aurora-mysql',DBInstanceClass='db.r6g.large')
    return doc


def address(doc):
    return dict(Address=doc['Endpoint'],Port=doc['Port']) if isinstance(doc['Endpoint'],str) else doc['Endpoint']


def describe(api,arn):
    kind,name=arn.split(':')[-2:]
    return (api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0] if kind=='cluster' else api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0])


def source_arn(doc):return doc.get('DBClusterArn',doc.get('DBInstanceArn'))


def delete_database(api,doc):
    if 'DBClusterArn' in doc:
        for member in doc['DBClusterMembers']:api.delete_db_instance(DBInstanceIdentifier=member['DBInstanceIdentifier'],SkipFinalSnapshot=True)
        api.delete_db_cluster(DBClusterIdentifier=doc['DBClusterIdentifier'],SkipFinalSnapshot=True)
    else:api.delete_db_instance(DBInstanceIdentifier=doc['DBInstanceIdentifier'],SkipFinalSnapshot=True)


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_native_copy_replication_switchover_endpoints_and_restart(emulator,mysql,kind):
    process,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    blue=create(api,kind);original=address(blue)
    sql(mysql,state,original,'CREATE TABLE jobs(id INT PRIMARY KEY); INSERT INTO jobs VALUES(1)')
    bg=api.create_blue_green_deployment(BlueGreenDeploymentName='release',Source=source_arn(blue),Tags=[{'Key':'Owner','Value':'local'}])['BlueGreenDeployment']
    ident=bg['BlueGreenDeploymentIdentifier'];green=describe(api,bg['Target'])
    assert bg['Status']=='AVAILABLE' and bg['Tasks'][0]['Status']=='COMPLETED'
    assert bg['TagList']==[{'Key':'Owner','Value':'local'}]
    assert sql(mysql,state,address(green),'SELECT id FROM jobs')=='1'
    assert sql(mysql,state,address(green),'SELECT @@read_only')=='1'
    if kind=='cluster':
        assert sql(mysql,state,dict(Address=green['ReaderEndpoint'],Port=green['Port']),'SELECT id FROM jobs')=='1'
    sql(mysql,state,original,'INSERT INTO jobs VALUES(2)')
    until(lambda:sql(mysql,state,address(green),'SELECT COUNT(*) FROM jobs')=='2')
    error('InvalidBlueGreenDeploymentStateFault',api.create_blue_green_deployment,BlueGreenDeploymentName='nested',Source=bg['Target'])
    error('InvalidBlueGreenDeploymentStateFault',api.create_db_instance_read_replica,DBInstanceIdentifier='extra',SourceDBInstanceIdentifier=green.get('DBInstanceIdentifier','writer'))
    error('InvalidBlueGreenDeploymentStateFault',api.register_db_proxy_targets,DBProxyName='not-created',**({'DBClusterIdentifiers':[green['DBClusterIdentifier']]} if kind=='cluster' else {'DBInstanceIdentifiers':[green['DBInstanceIdentifier']]}))
    listed=api.describe_blue_green_deployments(Filters=[{'Name':'blue-green-deployment-name','Values':['release']}])['BlueGreenDeployments']
    assert [d['BlueGreenDeploymentIdentifier'] for d in listed]==[ident]
    process.kill();process.wait(timeout=15);process,_,_=emulator()
    sql(mysql,state,original,'INSERT INTO jobs VALUES(3)')
    until(lambda:sql(mysql,state,address(green),'SELECT COUNT(*) FROM jobs')=='3')
    switched=api.switchover_blue_green_deployment(BlueGreenDeploymentIdentifier=ident,SwitchoverTimeout=60)['BlueGreenDeployment']
    assert switched['Status']=='SWITCHOVER_COMPLETED'
    production=describe(api,switched['Target']);old=describe(api,switched['Source'])
    assert address(production)==original and 'old1' in source_arn(old)
    resource='DbClusterResourceId' if kind=='cluster' else 'DbiResourceId'
    assert production[resource]==green[resource] and old[resource]==blue[resource]
    assert sql(mysql,state,original,'SELECT COUNT(*) FROM jobs')=='3'
    sql(mysql,state,original,'INSERT INTO jobs VALUES(4)')
    assert sql(mysql,state,address(old),'SELECT COUNT(*) FROM jobs')=='3'
    assert 'read-only' in sql(mysql,state,address(old),'INSERT INTO jobs VALUES(5)',success=False).lower()
    if kind=='cluster':
        writer=api.describe_db_instances(DBInstanceIdentifier='writer')['DBInstances'][0]
        assert writer['DBClusterIdentifier']=='application'
        assert sql(mysql,state,writer['Endpoint'],'SELECT COUNT(*) FROM jobs')=='4'
        assert production['ReaderEndpoint']==blue['ReaderEndpoint']
        assert sql(mysql,state,dict(Address=production['ReaderEndpoint'],Port=production['Port']),'SELECT COUNT(*) FROM jobs')=='4'
    process.kill();process.wait(timeout=15);process,_,_=emulator()
    assert sql(mysql,state,original,'SELECT COUNT(*) FROM jobs')=='4'
    assert sql(mysql,state,address(old),'SELECT @@read_only')=='1'
    error('InvalidParameterValue',api.delete_blue_green_deployment,BlueGreenDeploymentIdentifier=ident,DeleteTarget=True)
    api.delete_blue_green_deployment(BlueGreenDeploymentIdentifier=ident)
    error('BlueGreenDeploymentNotFoundFault',api.describe_blue_green_deployments,BlueGreenDeploymentIdentifier=ident)
    delete_database(api,production);delete_database(api,old)


@pytest.mark.parametrize('delete_target',[False,True])
def test_delete_deployment_preserves_blue_and_detaches_or_removes_green(emulator,mysql,delete_target):
    _,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    blue=create(api,'instance');sql(mysql,state,address(blue),'CREATE TABLE saved(id INT); INSERT INTO saved VALUES(42)')
    bg=api.create_blue_green_deployment(BlueGreenDeploymentName='release',Source=source_arn(blue))['BlueGreenDeployment']
    green=describe(api,bg['Target'])
    api.delete_blue_green_deployment(BlueGreenDeploymentIdentifier=bg['BlueGreenDeploymentIdentifier'],DeleteTarget=delete_target)
    assert sql(mysql,state,address(blue),'SELECT id FROM saved')=='42'
    if delete_target:error('DBInstanceNotFound',api.describe_db_instances,DBInstanceIdentifier=green['DBInstanceIdentifier'])
    else:
        sql(mysql,state,address(green),'INSERT INTO saved VALUES(43)')
        assert sql(mysql,state,address(blue),'SELECT COUNT(*) FROM saved')=='1'
        delete_database(api,green)
    delete_database(api,blue)


def test_failed_cutover_rolls_back_native_reset_and_keeps_replication(emulator,mysql):
    process,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    blue=create(api,'instance');sql(mysql,state,address(blue),'CREATE TABLE saved(id INT); INSERT INTO saved VALUES(1)')
    bg=api.create_blue_green_deployment(BlueGreenDeploymentName='release',Source=source_arn(blue))['BlueGreenDeployment']
    green=describe(api,bg['Target']);ident=bg['BlueGreenDeploymentIdentifier']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_cutover BEFORE UPDATE ON rds_resources WHEN NEW.kind='blue-green-deployment' AND json_extract(NEW.document,'$.Local.Stage')='cutover' BEGIN SELECT RAISE(ABORT,'injected after native reset'); END")
    error('InternalError',api.switchover_blue_green_deployment,BlueGreenDeploymentIdentifier=ident)
    assert api.describe_blue_green_deployments(BlueGreenDeploymentIdentifier=ident)['BlueGreenDeployments'][0]['Status']=='SWITCHOVER_FAILED'
    sql(mysql,state,address(blue),'INSERT INTO saved VALUES(2)')
    until(lambda:sql(mysql,state,address(green),'SELECT COUNT(*) FROM saved')=='2')
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_cutover')
    process.kill();process.wait(timeout=15);process,_,_=emulator()
    assert sql(mysql,state,address(blue),'SELECT COUNT(*) FROM saved')=='2'
    switched=api.switchover_blue_green_deployment(BlueGreenDeploymentIdentifier=ident)['BlueGreenDeployment']
    assert switched['Status']=='SWITCHOVER_COMPLETED'
    api.delete_blue_green_deployment(BlueGreenDeploymentIdentifier=ident)
    delete_database(api,describe(api,switched['Source']));delete_database(api,describe(api,switched['Target']))


def test_validation_parameter_copy_tags_and_scope(emulator,mysql):
    _,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    blue=create(api,'instance')
    error('NotImplemented',api.create_blue_green_deployment,BlueGreenDeploymentName='unsupported',Source=source_arn(blue),TargetEngineVersion='9.9')
    error('NotImplemented',api.create_blue_green_deployment,BlueGreenDeploymentName='unsupported',Source=source_arn(blue),TargetDBClusterParameterGroupName='wrong-kind')
    assert not api.describe_blue_green_deployments()['BlueGreenDeployments']
    assert len(api.describe_db_instances()['DBInstances'])==1
    api.create_db_parameter_group(DBParameterGroupName='green-settings',DBParameterGroupFamily='mysql8.0',Description='target settings')
    api.modify_db_parameter_group(DBParameterGroupName='green-settings',Parameters=[{'ParameterName':'max_connections','ParameterValue':'73','ApplyMethod':'immediate'}])
    bg=api.create_blue_green_deployment(BlueGreenDeploymentName='release',Source=source_arn(blue),TargetDBParameterGroupName='green-settings',TargetDBInstanceClass='db.t3.small')['BlueGreenDeployment']
    green=describe(api,bg['Target'])
    assert green['DBInstanceClass']=='db.t3.small'
    assert sql(mysql,state,address(green),'SELECT @@max_connections')=='73'
    assert sql(mysql,state,address(blue),'SELECT @@max_connections')=='100'
    arn='arn:aws:rds:us-east-1:000000000000:blue-green-deployment:'+bg['BlueGreenDeploymentIdentifier']
    api.add_tags_to_resource(ResourceName=arn,Tags=[{'Key':'release','Value':'candidate'}])
    assert api.describe_blue_green_deployments()['BlueGreenDeployments'][0]['TagList']==[{'Key':'release','Value':'candidate'}]
    from botocore.config import Config
    import boto3
    raw=boto3.client('rds',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(parameter_validation=False,retries={'max_attempts':0}))
    error('InvalidParameterValue',raw.switchover_blue_green_deployment,BlueGreenDeploymentIdentifier=bg['BlueGreenDeploymentIdentifier'],SwitchoverTimeout=29)
    error('InvalidParameterValue',raw.switchover_blue_green_deployment,BlueGreenDeploymentIdentifier=bg['BlueGreenDeploymentIdentifier'],SwitchoverTimeout=3601)
    switched=api.switchover_blue_green_deployment(BlueGreenDeploymentIdentifier=bg['BlueGreenDeploymentIdentifier'],SwitchoverTimeout=3600)['BlueGreenDeployment']
    assert switched['Status']=='SWITCHOVER_COMPLETED'
    assert sql(mysql,state,address(blue),'SELECT @@max_connections')=='73'
    api.delete_blue_green_deployment(BlueGreenDeploymentIdentifier=bg['BlueGreenDeploymentIdentifier'])
    delete_database(api,describe(api,switched['Source']));delete_database(api,describe(api,switched['Target']))


@pytest.mark.parametrize('expired',[False,True])
def test_restart_after_native_reset_before_catalog_commit(emulator,mysql,expired):
    from datetime import datetime,timedelta,timezone
    process,endpoint,state=emulator('--mysql-server',mysql[0],'--mysql-client',mysql[1]);api=client(endpoint)
    blue=create(api,'instance');sql(mysql,state,address(blue),'CREATE TABLE saved(id INT); INSERT INTO saved VALUES(1)')
    bg=api.create_blue_green_deployment(BlueGreenDeploymentName='release',Source=source_arn(blue))['BlueGreenDeployment']
    ident=bg['BlueGreenDeploymentIdentifier'];sql(mysql,state,address(blue),'INSERT INTO saved VALUES(2)')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER interrupt_cutover BEFORE UPDATE ON rds_resources WHEN NEW.kind='blue-green-deployment' AND json_extract(NEW.document,'$.Local.Stage') IN ('cutover','rollback') BEGIN SELECT RAISE(ABORT,'interrupt after reset before durable cutover'); END")
    error('InternalError',api.switchover_blue_green_deployment,BlueGreenDeploymentIdentifier=ident)
    with sqlite3.connect(state) as db:
        saved=json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='blue-green-deployment' AND name=?",[ident]).fetchone()[0])
        assert saved['Local']['Stage']=='freezing' and saved['Status']=='SWITCHOVER_IN_PROGRESS'
        assert db.execute("SELECT count(*) FROM rds_resources WHERE kind='db' AND json_extract(document,'$.Local.BlueGreenFrozen')=1").fetchone()[0]==2
        db.execute('DROP TRIGGER interrupt_cutover')
        if expired:
            db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.Deadline',?) WHERE kind='blue-green-deployment' AND name=?",[(datetime.now(timezone.utc)-timedelta(seconds=1)).isoformat(),ident])
    process.kill();process.wait(timeout=15);process,_,_=emulator()
    recovered=api.describe_blue_green_deployments(BlueGreenDeploymentIdentifier=ident)['BlueGreenDeployments'][0]
    if expired:
        assert recovered['Status']=='SWITCHOVER_FAILED'
        assert address(describe(api,recovered['Source']))==address(blue)
        sql(mysql,state,address(blue),'INSERT INTO saved VALUES(3)')
        until(lambda:sql(mysql,state,address(describe(api,recovered['Target'])),'SELECT COUNT(*) FROM saved')=='3')
        recovered=api.switchover_blue_green_deployment(BlueGreenDeploymentIdentifier=ident)['BlueGreenDeployment']
    assert recovered['Status']=='SWITCHOVER_COMPLETED'
    assert address(describe(api,recovered['Target']))==address(blue)
    assert sql(mysql,state,address(blue),'SELECT COUNT(*) FROM saved')==('3' if expired else '2')
    old=describe(api,recovered['Source']);assert sql(mysql,state,address(old),'SELECT @@read_only')=='1'
    api.delete_blue_green_deployment(BlueGreenDeploymentIdentifier=ident)
    delete_database(api,old);delete_database(api,describe(api,recovered['Target']))
