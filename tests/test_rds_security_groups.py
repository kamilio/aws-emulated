"""Native databases update AWS security-group references without replacing SQL data."""
import os
import sqlite3

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, create, sql
from test_rds_clusters import create as cluster
from test_rds_members import create as member
from test_rds_discovered_network import network, subnet_group, count
from test_rds_history import address, document

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


@pytest.fixture(params=[False,True],ids=['colocated','independent'])
def setup(emulator,services,postgres,request):
    if request.param:
        _,endpoint,ec2_state=services('ec2');ec2=client(endpoint,'ec2')
        process,endpoint,state=services('rds','--postgres-bin',str(postgres))
        restart=lambda:services('rds','--postgres-bin',str(postgres))
    else:
        process,endpoint,state=emulator('--postgres-bin',str(postgres))
        ec2=client(endpoint,'ec2');ec2_state=state
        restart=emulator
    return process,client(endpoint),ec2,state,ec2_state,restart,request.param


def groups(doc):
    return sorted(item['VpcSecurityGroupId'] for item in doc['VpcSecurityGroups'])


def current(api,kind):
    return (api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0] if kind=='instance'
            else api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0])


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_security_group_replacement_preserves_sql_members_and_restart(setup,postgres,kind):
    process,api,ec2,state,ec2_state,restart,independent=setup
    vpc,subnets,old=network(ec2);subnet_group(api,subnets[:2])
    first=ec2.create_security_group(VpcId=vpc,GroupName='first',Description='replacement')['GroupId']
    second=ec2.create_security_group(VpcId=vpc,GroupName='second',Description='replacement')['GroupId']
    source=(create if kind=='instance' else cluster)(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[old],
                                                    **({'MultiAZ':True} if kind=='instance' else {}))
    if kind=='cluster':member(api);member(api,'reader')
    sql(postgres,address(source),state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('before-network-change')")
    change=api.modify_db_instance if kind=='instance' else api.modify_db_cluster
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    # AWS applies security-group changes without waiting for a maintenance window.
    change(**{field:'application'},VpcSecurityGroupIds=[first,second],ApplyImmediately=False)
    assert groups(current(api,kind))==sorted([first,second])
    if kind=='cluster':
        assert all(groups(doc)==sorted([first,second]) for doc in api.describe_db_instances()['DBInstances'])
        assert all(document(state,'instance',name)['Local'].get('NetworkToken')==document(state,kind)['Local'].get('NetworkToken') for name in ['writer','reader'])
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==1)
    ec2.delete_security_group(GroupId=old)
    error('DependencyViolation',ec2.delete_subnet,SubnetId=subnets[0])
    for group in [first,second]:error('DependencyViolation',ec2.delete_security_group,GroupId=group)
    assert current(api,kind)['Endpoint']==source['Endpoint']
    assert sql(postgres,address(source),state,'SELECT value FROM saved')=='before-network-change'
    process.kill();process.wait(timeout=15);restart()
    assert groups(current(api,kind))==sorted([first,second])
    (api.stop_db_instance if kind=='instance' else api.stop_db_cluster)(**{field:'application'})
    change(**{field:'application'},VpcSecurityGroupIds=[second],ApplyImmediately=True)
    assert groups(current(api,kind))==[second]
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==1)
    ec2.delete_security_group(GroupId=first)
    (api.start_db_instance if kind=='instance' else api.start_db_cluster)(**{field:'application'})
    assert sql(postgres,address(source),state,'SELECT value FROM saved')=='before-network-change'
    if kind=='cluster':
        for name in ['writer','reader']:api.delete_db_instance(DBInstanceIdentifier=name)
    (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:'application'},SkipFinalSnapshot=True)
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==0)
    ec2.delete_security_group(GroupId=second)


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_invalid_or_failed_update_preserves_network_ownership(setup,postgres,kind):
    _,api,ec2,state,ec2_state,_,independent=setup
    vpc,subnets,old=network(ec2);subnet_group(api,subnets[:2])
    replacement=ec2.create_security_group(VpcId=vpc,GroupName='replacement',Description='replacement')['GroupId']
    _,_,foreign=network(ec2,'10.94')
    source=(create if kind=='instance' else cluster)(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[old])
    if kind=='cluster':member(api);member(api,'reader')
    change=api.modify_db_instance if kind=='instance' else api.modify_db_cluster
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    for invalid in ['sg-missing',foreign]:
        error('InvalidParameterValue',change,**{field:'application'},VpcSecurityGroupIds=[invalid],ApplyImmediately=True)
        assert groups(current(api,kind))==[old]
    # A member failure must roll back the cluster and every other member too.
    name='application' if kind=='instance' else 'reader'
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_network BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND NEW.name='"+name+"' AND json_extract(NEW.document,'$.VpcSecurityGroups')!=json_extract(OLD.document,'$.VpcSecurityGroups') BEGIN SELECT RAISE(ABORT,'injected network update failure'); END")
    error('InternalError',change,**{field:'application'},VpcSecurityGroupIds=[replacement],DeletionProtection=True,ApplyImmediately=True)
    assert groups(current(api,kind))==[old]
    assert not current(api,kind)['DeletionProtection']
    assert all(groups(doc)==[old] for doc in api.describe_db_instances()['DBInstances'])
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==1)
    error('DependencyViolation',ec2.delete_security_group,GroupId=old)
    ec2.delete_security_group(GroupId=replacement)
    assert sql(postgres,address(source),state,'SELECT 42')=='42'
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_network')
    if kind=='cluster':
        for name in ['writer','reader']:api.delete_db_instance(DBInstanceIdentifier=name)
    (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:'application'},SkipFinalSnapshot=True)
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==0)
    ec2.delete_security_group(GroupId=old)


@pytest.mark.parametrize('kind',['instance','cluster'])
@pytest.mark.parametrize('fault',['lost','wrong','before_commit','after_commit'])
def test_interrupted_remote_update_releases_only_unreferenced_reservations(services,postgres,tmp_path,kind,fault):
    from concurrent.futures import ThreadPoolExecutor
    from test_rds_discovered_network import intercepted
    _,endpoint,ec2_state=services('ec2');ec2=client(endpoint,'ec2')
    process,endpoint,state=services('rds','--postgres-bin',str(postgres));api=client(endpoint)
    vpc,subnets,old=network(ec2);subnet_group(api,subnets[:2])
    replacement=ec2.create_security_group(VpcId=vpc,GroupName='replacement',Description='replacement')['GroupId']
    source=(create if kind=='instance' else cluster)(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[old])
    if kind=='cluster':member(api);member(api,'reader')
    sql(postgres,address(source),state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('durable')")
    change=api.modify_db_instance if kind=='instance' else api.modify_db_cluster
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    committed=fault=='after_commit'
    action='ReleaseRdsNetwork' if committed else 'AcquireRdsNetwork'
    mode='delay' if fault.endswith('commit') else fault
    with intercepted(services,tmp_path,action,mode) as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(change,**{field:'application'},VpcSecurityGroupIds=[replacement],ApplyImmediately=True)
        assert accepted.wait(5)
        if fault.endswith('commit'):
            process.kill();process.wait(timeout=15);release.set()
        with pytest.raises(Exception):pending.result(timeout=10)
    if fault.endswith('commit'):services('rds','--postgres-bin',str(postgres))
    expected=[replacement if committed else old]
    assert groups(current(api,kind))==expected
    assert all(groups(doc)==expected for doc in api.describe_db_instances()['DBInstances'])
    until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==1 and count(state,'rds_networks')==1)
    error('DependencyViolation',ec2.delete_security_group,GroupId=expected[0])
    ec2.delete_security_group(GroupId=old if committed else replacement)
    assert sql(postgres,address(source),state,'SELECT value FROM saved')=='durable'
    if kind=='cluster':
        for name in ['writer','reader']:api.delete_db_instance(DBInstanceIdentifier=name)
    (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:'application'},SkipFinalSnapshot=True)
    until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==0)
    ec2.delete_security_group(GroupId=expected[0])


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_remote_security_groups_keep_their_owner_after_adding_local_ec2(emulator,services,postgres,tmp_path,kind):
    _,endpoint,ec2_state=services('ec2');ec2=client(endpoint,'ec2')
    process,endpoint,state=emulator('--postgres-bin',str(postgres),'--service-endpoints',str(tmp_path/'endpoints.json'),
                                   executable=os.environ['AWS_MOCK_RDS_BINARY'])
    api=client(endpoint)
    vpc,subnets,old=network(ec2);subnet_group(api,subnets[:2])
    replacement=ec2.create_security_group(VpcId=vpc,GroupName='replacement',Description='replacement')['GroupId']
    source=(create if kind=='instance' else cluster)(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[old])
    if kind=='cluster':member(api)
    process.terminate();process.wait(timeout=15)
    _,endpoint,_=emulator(executable=os.environ['AWS_MOCK_BINARY']);api=client(endpoint)
    # A coincidentally equal ID in a newly enabled local service is a different resource.
    with sqlite3.connect(ec2_state) as db:
        columns=[row[1] for row in db.execute('PRAGMA table_info(ec2_resources)')]
        row=db.execute('SELECT * FROM ec2_resources WHERE id=?',[replacement]).fetchone()
    with sqlite3.connect(state) as db:
        db.execute(f"INSERT INTO ec2_resources({','.join(columns)}) VALUES({','.join('?' for _ in columns)})",row)
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    (api.modify_db_instance if kind=='instance' else api.modify_db_cluster)(**{field:'application'},VpcSecurityGroupIds=[replacement],ApplyImmediately=True)
    assert groups(current(api,kind))==[replacement]
    until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==1)
    client(endpoint,'ec2').delete_security_group(GroupId=replacement)
    error('DependencyViolation',ec2.delete_security_group,GroupId=replacement)
    ec2.delete_security_group(GroupId=old)
    assert sql(postgres,address(source),state,'SELECT 42')=='42'
    if kind=='cluster':api.delete_db_instance(DBInstanceIdentifier='writer')
    (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:'application'},SkipFinalSnapshot=True)
    until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==0)
    ec2.delete_security_group(GroupId=replacement)
