"""Independent RDS network ownership, native SQL and crash-safe EC2 cleanup."""
import json
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, create, sql
from test_service_discovery import publish


def network(ec2, cidr='10.93'):
    vpc=ec2.create_vpc(CidrBlock=cidr+'.0.0/16')['Vpc']['VpcId']
    subnets=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'{cidr}.{i}.0/24',AvailabilityZone=ec2.meta.region_name+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b','a'])]
    group=ec2.create_security_group(VpcId=vpc,GroupName='database',Description='database')['GroupId']
    return vpc,subnets,group


def subnet_group(api, subnets, name='database'):
    return api.create_db_subnet_group(DBSubnetGroupName=name,DBSubnetGroupDescription='independent',SubnetIds=subnets)['DBSubnetGroup']


def count(database, table, where='1'):
    with sqlite3.connect(database) as db:return db.execute(f'SELECT count(*) FROM {table} WHERE {where}').fetchone()[0]


def test_subnet_groups_validation_scope_and_restart(services):
    target,endpoint,_=services('ec2');ec2=client(endpoint,'ec2')
    source,endpoint,database=services('rds');api=client(endpoint)
    vpc,ids,_=network(ec2)
    group=subnet_group(api,ids)
    assert group['VpcId']==vpc and 'Local' not in group
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='ec2_resources'").fetchone()
    error('DBSubnetGroupDoesNotCoverEnoughAZs',lambda:subnet_group(api,[ids[0],ids[2]],'same-zone'))
    _,other,_=network(ec2,'10.94')
    error('InvalidSubnet',lambda:subnet_group(api,[ids[0],other[1]],'mixed'))
    for scoped in [client(endpoint,region='eu-west-1'),client(endpoint,account='111111111111')]:
        error('InvalidSubnet',lambda:subnet_group(scoped,ids))
    error('InvalidSubnet',lambda:subnet_group(api,['subnet-00000000000000000',ids[1]],'missing'))
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=ids[:2],DBSubnetGroupDescription='updated')
    for name,process in [('ec2',target),('rds',source)]:
        process.kill();process.wait(timeout=15);services(name)
    assert api.describe_db_subnet_groups()['DBSubnetGroups'][0]['DBSubnetGroupDescription']=='updated'
    api.delete_db_subnet_group(DBSubnetGroupName='database')


@contextmanager
def intercepted(services,tmp_path,action,mode='delay'):
    accepted,release=threading.Event(),threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            matches=action.encode() in body or action in self.headers.get('x-amz-target','')
            with requests.Session() as session:
                session.trust_env=False
                response=session.post(services.endpoints['ec2'],data=body,headers={k:v for k,v in self.headers.items() if k.lower()!='host'},timeout=5)
            if matches:
                accepted.set()
                if mode=='delay':release.wait(12)
                elif mode=='lost':self.close_connection=True;return
                elif mode=='wrong':
                    self.send_response(200);self.end_headers();self.wfile.write(b'{}');return
            try:
                self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)));self.end_headers();self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints,ec2=f'http://127.0.0.1:{server.server_port}'))
    try:yield accepted,release
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5);publish(tmp_path,services.endpoints)


def test_subnet_validation_rechecks_changes_and_preserves_tags(services,tmp_path):
    _,endpoint,_=services('ec2');ec2=client(endpoint,'ec2')
    _,endpoint,database=services('rds');api=client(endpoint)
    _,ids,_=network(ec2);group=subnet_group(api,ids)
    with intercepted(services,tmp_path,'DescribeSubnets') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=ids[:2])
        assert accepted.wait(5)
        try:api.add_tags_to_resource(ResourceName=group['DBSubnetGroupArn'],Tags=[{'Key':'during','Value':'lookup'}])
        finally:release.set()
        future.result(timeout=10)
    assert api.list_tags_for_resource(ResourceName=group['DBSubnetGroupArn'])['TagList']==[{'Key':'during','Value':'lookup'}]
    with intercepted(services,tmp_path,'DescribeSubnets') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=ids)
        assert accepted.wait(5)
        api.delete_db_subnet_group(DBSubnetGroupName='database')
        publish(tmp_path,services.endpoints);subnet_group(api,ids[:2])
        release.set();error('InvalidDBSubnetGroupStateFault',lambda:future.result(timeout=10))
    assert len(api.describe_db_subnet_groups()['DBSubnetGroups'][0]['Subnets'])==2
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_group BEFORE UPDATE ON rds_resources BEGIN SELECT RAISE(FAIL,'injected'); END")
    error('InternalError',api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=ids)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_group')
    assert len(api.describe_db_subnet_groups()['DBSubnetGroups'][0]['Subnets'])==2


def test_native_database_owns_remote_network_across_restarts_and_outage(services,postgres,tmp_path):
    target,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    source,endpoint,database=services('rds','--postgres-bin',str(postgres));api=client(endpoint)
    _,ids,sg=network(ec2);subnet_group(api,ids[:2])
    instance=create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    sql(postgres,instance,database,"CREATE TABLE saved(value text); INSERT INTO saved VALUES ('durable');")
    for operation,args in [(ec2.delete_subnet,{'SubnetId':ids[0]}),(ec2.delete_security_group,{'GroupId':sg})]:error('DependencyViolation',operation,**args)
    target.kill();target.wait(timeout=15)
    assert sql(postgres,instance,database,'SELECT value FROM saved;')=='durable'
    error('InternalError',lambda:create(api,'outage',DBSubnetGroupName='database',VpcSecurityGroupIds=[sg]))
    source.kill();source.wait(timeout=15);source,_,_=services('rds','--postgres-bin',str(postgres))
    assert sql(postgres,instance,database,'SELECT value FROM saved;')=='durable'
    target,_,_=services('ec2')
    error('DependencyViolation',ec2.delete_subnet,SubnetId=ids[0])
    target.kill();target.wait(timeout=15)
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    assert api.describe_db_instances()['DBInstances']==[]
    source.kill();source.wait(timeout=15);services('rds','--postgres-bin',str(postgres));services('ec2')
    until(lambda:count(database,'rds_networks')==0)
    assert count(ec2db,'ec2_rds_networks','released=0')==0
    ec2.delete_security_group(GroupId=sg);ec2.delete_subnet(SubnetId=ids[0])
    api.delete_db_subnet_group(DBSubnetGroupName='database')


@pytest.mark.parametrize('fault',['lost','wrong','commit','crash'])
def test_failed_creation_releases_reservations(services,postgres,tmp_path,fault):
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    source,endpoint,database=services('rds','--postgres-bin',str(postgres));api=client(endpoint)
    _,ids,sg=network(ec2);subnet_group(api,ids[:2])
    if fault=='commit':
        with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_instance BEFORE INSERT ON rds_resources WHEN NEW.kind='db' BEGIN SELECT RAISE(FAIL,'injected'); END")
        error('InternalError',lambda:create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg]))
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_instance')
    else:
        with intercepted(services,tmp_path,'AcquireRdsNetwork','delay' if fault=='crash' else fault) as (accepted,release),ThreadPoolExecutor() as pool:
            future=pool.submit(create,api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
            assert accepted.wait(5)
            if fault=='crash':source.kill();source.wait(timeout=15);release.set()
            with pytest.raises(Exception):future.result(timeout=10)
        if fault=='crash':services('rds','--postgres-bin',str(postgres))
    until(lambda:count(database,'rds_networks')==0)
    assert count(ec2db,'ec2_rds_networks','released=0')==0
    assert api.describe_db_instances()['DBInstances']==[]
    ec2.delete_security_group(GroupId=sg);ec2.delete_subnet(SubnetId=ids[0])


def ipc(endpoint,action,document,account='123456789012'):
    response=requests.post(endpoint,json=document,headers={'x-amz-target':'AwsEmulatedEc2.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/20261203/us-east-1/ec2/aws4_request, SignedHeaders=host;x-amz-date, Signature=local'},timeout=10)
    return response


def test_network_receipts_are_immutable_scoped_and_released_requests_are_fenced(services):
    process,endpoint,database=services('ec2');ec2=client(endpoint,'ec2',account='123456789012')
    _,ids,sg=network(ec2)
    request={'token':str(uuid.uuid4()),'owner':'arn:aws:rds:us-east-1:123456789012:db:application','subnets':ids[:2],'groups':[sg]}
    first=ipc(endpoint,'AcquireRdsNetwork',request);assert first.status_code==200,first.text
    assert ipc(endpoint,'AcquireRdsNetwork',dict(request,groups=[])).status_code==400
    assert ipc(endpoint,'AcquireRdsNetwork',request,account='111111111111').status_code==400
    process.kill();process.wait(timeout=15);services('ec2')
    assert ipc(endpoint,'AcquireRdsNetwork',request).json()==first.json()
    assert ipc(endpoint,'ReleaseRdsNetwork',{'token':request['token']}).json()['released']
    assert ipc(endpoint,'AcquireRdsNetwork',request).status_code==400
    request['token']=str(uuid.uuid4());assert ipc(endpoint,'ReleaseRdsNetwork',{'token':request['token']}).status_code==200
    assert ipc(endpoint,'AcquireRdsNetwork',request).status_code==400
    assert count(database,'ec2_rds_networks','released=0')==0


def test_native_snapshot_restore_keeps_its_own_reservation(services,postgres):
    from test_rds_restore import restore
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    _,endpoint,database=services('rds','--postgres-bin',str(postgres));api=client(endpoint)
    _,ids,sg=network(ec2);subnet_group(api,ids[:2])
    source=create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    sql(postgres,source,database,"CREATE TABLE saved(value text); INSERT INTO saved VALUES ('snapshot');")
    api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application')
    restored=restore(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    assert sql(postgres,restored,database,'SELECT value FROM saved;')=='snapshot'
    assert count(ec2db,'ec2_rds_networks','released=0')==2
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    error('DependencyViolation',ec2.delete_subnet,SubnetId=ids[0])
    api.delete_db_instance(DBInstanceIdentifier='restored',SkipFinalSnapshot=True)
    until(lambda:count(database,'rds_networks')==0)
    ec2.delete_security_group(GroupId=sg)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')


def test_acquisition_rechecks_group_and_preserves_source_during_io(services,postgres,tmp_path):
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    _,endpoint,database=services('rds','--postgres-bin',str(postgres));api=client(endpoint)
    _,ids,sg=network(ec2);group=subnet_group(api,ids[:2])
    with intercepted(services,tmp_path,'AcquireRdsNetwork') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(create,api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
        assert accepted.wait(5)
        # Config writes remain possible while the native instance operation waits.
        publish(tmp_path,services.endpoints)
        api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=ids,DBSubnetGroupDescription='new configuration')
        release.set();error('InvalidDBSubnetGroupStateFault',lambda:future.result(timeout=10))
    until(lambda:count(database,'rds_networks')==0)
    assert not api.describe_db_instances()['DBInstances']
    assert count(ec2db,'ec2_rds_networks','released=0')==0


@pytest.mark.parametrize('fault',['destination','source','wrong-ack'])
def test_network_release_retries_failed_writes_and_acknowledgements(services,postgres,tmp_path,fault):
    target,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    source,endpoint,database=services('rds','--postgres-bin',str(postgres));api=client(endpoint)
    _,ids,sg=network(ec2);subnet_group(api,ids[:2]);create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    if fault=='wrong-ack':
        with intercepted(services,tmp_path,'ReleaseRdsNetwork','wrong'):
            api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
            assert count(database,'rds_networks')==1
    else:
        path=ec2db if fault=='destination' else database
        statement="BEFORE UPDATE OF released ON ec2_rds_networks" if fault=='destination' else "BEFORE DELETE ON rds_networks"
        with sqlite3.connect(path) as db:db.execute(f"CREATE TRIGGER fail_release {statement} BEGIN SELECT RAISE(FAIL,'injected release failure'); END")
        api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
        assert count(database,'rds_networks')==1
        if fault=='destination':error('DependencyViolation',ec2.delete_security_group,GroupId=sg)
        with sqlite3.connect(path) as db:db.execute('DROP TRIGGER fail_release')
    source.kill();source.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    until(lambda:count(database,'rds_networks')==0)
    ec2.delete_security_group(GroupId=sg)


def test_missing_discovery_and_deleted_network_leave_configuration_intact(services,tmp_path):
    _,endpoint,_=services('ec2');ec2=client(endpoint,'ec2')
    _,endpoint,_=services('rds');api=client(endpoint)
    _,ids,_=network(ec2);original=subnet_group(api,ids[:2])
    publish(tmp_path,{'rds':endpoint})
    error('ServiceDisabled',api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=ids)
    assert api.describe_db_subnet_groups()['DBSubnetGroups']==[original]
    publish(tmp_path,services.endpoints);ec2.delete_subnet(SubnetId=ids[0])
    error('InvalidSubnet',api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=ids)
    assert api.describe_db_subnet_groups()['DBSubnetGroups']==[original]
    api.delete_db_subnet_group(DBSubnetGroupName='database')


def test_adding_ec2_does_not_rebind_remote_subnet_groups(services,emulator,postgres,tmp_path):
    import os
    binary=os.environ.get('AWS_MOCK_RDS_EC2_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_RDS_EC2_BINARY')
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    process,endpoint,database=emulator('--postgres-bin',str(postgres),'--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_RDS_BINARY']);api=client(endpoint)
    _,ids,sg=network(ec2);subnet_group(api,ids[:2])
    process.terminate();process.wait(timeout=15)
    _,combined_endpoint,_=emulator(executable=binary)
    api=client(combined_endpoint)
    instance=create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    assert sql(postgres,instance,database,'SELECT 42;')=='42'
    # Equal IDs in independent catalogs must not transfer a database's ownership.
    with sqlite3.connect(ec2db) as db:
        columns=[r[1] for r in db.execute('PRAGMA table_info(ec2_resources)')]
        row=db.execute("SELECT * FROM ec2_resources WHERE id=?",[sg]).fetchone()
    with sqlite3.connect(database) as db:
        db.execute(f"INSERT INTO ec2_resources({','.join(columns)}) VALUES({','.join('?' for _ in columns)})",row)
    client(combined_endpoint,'ec2').delete_security_group(GroupId=sg)
    error('DependencyViolation',ec2.delete_security_group,GroupId=sg)
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)


def test_legacy_local_group_stays_local_after_ec2_module_removal(services,emulator,postgres):
    import os
    binary=os.environ.get('AWS_MOCK_RDS_EC2_BINARY')
    standalone=os.environ.get('AWS_MOCK_RDS_BINARY')
    if not binary or not standalone:pytest.skip('Set combined and standalone RDS binaries')
    process,endpoint,database=emulator('--postgres-bin',str(postgres),executable=binary)
    ec2=client(endpoint,'ec2');api=client(endpoint)
    _,ids,sg=network(ec2);subnet_group(api,ids[:2])
    # Earlier groups have no persisted owner field; their original EC2 catalog remains authoritative.
    with sqlite3.connect(database) as db:db.execute("UPDATE rds_resources SET document=json_remove(document,'$.Local') WHERE kind='subgrp'")
    services('ec2')
    process.terminate();process.wait(timeout=15)
    _,endpoint,_=emulator('--postgres-bin',str(postgres),'--service-endpoints',str(database.parent/'endpoints.json'),executable=standalone)
    api=client(endpoint)
    instance=create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    assert sql(postgres,instance,database,'SELECT 42;')=='42'
    assert count(database,'rds_networks')==0
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
