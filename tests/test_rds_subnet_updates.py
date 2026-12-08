"""In-use subnet groups retain occupied subnets while allowing ordinary updates."""
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, create, sql
from test_rds_clusters import create as cluster
from test_rds_members import create as member
from test_rds_discovered_network import network, subnet_group, count, intercepted
from test_rds_history import address
from test_rds_security_groups import setup

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS')!='1',reason='Requires native PostgreSQL')


def ids(group):
    return sorted(subnet['SubnetIdentifier'] for subnet in group['Subnets'])


def current(api):
    return api.describe_db_subnet_groups(DBSubnetGroupName='database')['DBSubnetGroups'][0]


@pytest.mark.parametrize('kind',['instance','cluster'])
def test_in_use_group_updates_preserve_placement_sql_failover_and_restart(setup,postgres,kind):
    process,api,ec2,state,ec2_state,restart,independent=setup
    vpc,subnets,sg=network(ec2);subnet_group(api,subnets[:2])
    source=(create if kind=='instance' else cluster)(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg],
                                                    **({'MultiAZ':True} if kind=='instance' else {}))
    if kind=='cluster':
        api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=subnets[:2],DBSubnetGroupDescription='no members yet')
        member(api,AvailabilityZone='us-east-1a');member(api,'reader',AvailabilityZone='us-east-1b')
    sql(postgres,address(source),state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('kept')")
    started=sql(postgres,address(source),state,'SELECT pg_postmaster_start_time()')
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=subnets[:2],DBSubnetGroupDescription='in-use description')
    extra=ec2.create_subnet(VpcId=vpc,CidrBlock='10.93.3.0/24',AvailabilityZone='us-east-1c')['Subnet']['SubnetId']
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=[*subnets,extra])
    assert ids(current(api))==sorted([*subnets,extra])
    for instance in api.describe_db_instances()['DBInstances']:
        assert ids(instance['DBSubnetGroup'])==sorted([*subnets,extra])
        assert instance['DBSubnetGroup']['DBSubnetGroupDescription']=='in-use description'
    assert sql(postgres,address(source),state,'SELECT pg_postmaster_start_time()')==started
    error('SubnetAlreadyInUse',api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=[subnets[1],subnets[2]])
    assert ids(current(api))==sorted([*subnets,extra])
    error('InvalidDBSubnetGroupStateFault',api.delete_db_subnet_group,DBSubnetGroupName='database')
    process.kill();process.wait(timeout=15);restart()
    if kind=='instance':api.reboot_db_instance(DBInstanceIdentifier='application',ForceFailover=True)
    else:api.failover_db_cluster(DBClusterIdentifier='application',TargetDBInstanceIdentifier='reader')
    error('SubnetAlreadyInUse',api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=[subnets[1],subnets[2]])
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=subnets[:2])
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==1)
    ec2.delete_subnet(SubnetId=extra);ec2.delete_subnet(SubnetId=subnets[2])
    assert sql(postgres,address(source),state,'SELECT value FROM saved')=='kept'
    field='DBInstanceIdentifier' if kind=='instance' else 'DBClusterIdentifier'
    (api.stop_db_instance if kind=='instance' else api.stop_db_cluster)(**{field:'application'})
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=subnets[:2],DBSubnetGroupDescription='stopped description')
    assert all(doc['DBSubnetGroup']['DBSubnetGroupDescription']=='stopped description' for doc in api.describe_db_instances()['DBInstances'])
    (api.start_db_instance if kind=='instance' else api.start_db_cluster)(**{field:'application'})
    assert sql(postgres,address(source),state,'SELECT value FROM saved')=='kept'
    if kind=='cluster':
        for name in ['writer','reader']:api.delete_db_instance(DBInstanceIdentifier=name)
    (api.delete_db_instance if kind=='instance' else api.delete_db_cluster)(**{field:'application'},SkipFinalSnapshot=True)
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==0)
    api.delete_db_subnet_group(DBSubnetGroupName='database')


def test_shared_group_update_is_atomic_across_databases_and_members(setup,postgres):
    _,api,ec2,state,ec2_state,_,independent=setup
    _,subnets,sg=network(ec2);subnet_group(api,subnets[:2])
    instance=create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    database=cluster(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    member(api);member(api,'reader')
    _,foreign,_=network(ec2,'10.94')
    error('InvalidParameterValue',api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=foreign[:2])
    assert ids(current(api))==sorted(subnets[:2])
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_member BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND NEW.name='reader' AND json_extract(NEW.document,'$.DBSubnetGroup')!=json_extract(OLD.document,'$.DBSubnetGroup') BEGIN SELECT RAISE(ABORT,'injected subnet member failure'); END")
    error('InternalError',api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=subnets,DBSubnetGroupDescription='must roll back')
    assert ids(current(api))==sorted(subnets[:2]) and current(api)['DBSubnetGroupDescription']=='independent'
    assert all(ids(doc['DBSubnetGroup'])==sorted(subnets[:2]) for doc in api.describe_db_instances()['DBInstances'])
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==2)
    for target in [instance,address(database)]:assert sql(postgres,target,state,'SELECT 42')=='42'
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_member')
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=subnets)
    assert all(ids(doc['DBSubnetGroup'])==sorted(subnets) for doc in api.describe_db_instances()['DBInstances'])
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==2)
    for name in ['application','writer','reader']:api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==0)
    api.delete_db_subnet_group(DBSubnetGroupName='database')


def test_adding_an_earlier_subnet_does_not_move_an_existing_database(setup,postgres):
    process,api,ec2,state,_,restart,_=setup
    _,subnets,sg=network(ec2)
    earlier,occupied=sorted([subnets[0],subnets[2]])
    subnet_group(api,[occupied,subnets[1]])
    source=create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg],AvailabilityZone='us-east-1a')
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=subnets)
    process.kill();process.wait(timeout=15);restart()
    error('SubnetAlreadyInUse',api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=[earlier,subnets[1]])
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=[occupied,subnets[1]])
    assert sql(postgres,source,state,'SELECT 42')=='42'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    api.delete_db_subnet_group(DBSubnetGroupName='database')


def test_removed_zone_rejects_new_members_until_a_subnet_is_restored(setup,postgres):
    _,api,ec2,state,ec2_state,_,independent=setup
    vpc,subnets,sg=network(ec2)
    third=ec2.create_subnet(VpcId=vpc,CidrBlock='10.93.3.0/24',AvailabilityZone='us-east-1c')['Subnet']['SubnetId']
    subnet_group(api,[*subnets[:2],third])
    source=cluster(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    member(api,AvailabilityZone='us-east-1a');member(api,'reader',AvailabilityZone='us-east-1b')
    error('SubnetAlreadyInUse',api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=[subnets[0],third])
    api.delete_db_instance(DBInstanceIdentifier='reader')
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=[subnets[0],third])
    error('InvalidParameterValue',lambda:member(api,'reader',AvailabilityZone='us-east-1b'))
    assert [doc['DBInstanceIdentifier'] for doc in api.describe_db_instances()['DBInstances']]==['writer']
    reader=member(api,'reader',AvailabilityZone='us-east-1c')
    assert sql(postgres,reader,state,'SELECT 42')=='42'
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=[*subnets[:2],third])
    member(api,'restored',AvailabilityZone='us-east-1b')
    assert sql(postgres,address(source),state,'SELECT 42')=='42'
    for name in ['restored','writer']:api.delete_db_instance(DBInstanceIdentifier=name)
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=[subnets[1],third])
    api.delete_db_instance(DBInstanceIdentifier='reader')
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=[subnets[1],third],DBSubnetGroupDescription='no members left')
    assert sql(postgres,address(source),state,'SELECT 42')=='42'
    api.delete_db_cluster(DBClusterIdentifier='application',SkipFinalSnapshot=True)
    if independent:until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==0)
    api.delete_db_subnet_group(DBSubnetGroupName='database')


def test_interrupted_remote_update_recovers_uncommitted_reservations(services,postgres,tmp_path):
    _,endpoint,ec2_state=services('ec2');ec2=client(endpoint,'ec2')
    process,endpoint,state=services('rds','--postgres-bin',str(postgres));api=client(endpoint)
    _,subnets,sg=network(ec2);group=subnet_group(api,subnets[:2])
    source=create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    sql(postgres,source,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('kept')")
    for arn in [source['DBInstanceArn'],group['DBSubnetGroupArn']]:
        api.add_tags_to_resource(ResourceName=arn,Tags=[dict(Key='before',Value='update')])
    with intercepted(services,tmp_path,'AcquireRdsNetwork') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(api.modify_db_subnet_group,DBSubnetGroupName='database',SubnetIds=subnets)
        assert accepted.wait(5)
        assert sql(postgres,source,state,'SELECT value FROM saved')=='kept'
        process.kill();process.wait(timeout=15);release.set()
        with pytest.raises(Exception):pending.result(timeout=10)
    services('rds','--postgres-bin',str(postgres))
    until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==1)
    assert ids(current(api))==sorted(subnets[:2])
    for arn in [source['DBInstanceArn'],group['DBSubnetGroupArn']]:
        assert api.list_tags_for_resource(ResourceName=arn)['TagList']==[dict(Key='before',Value='update')]
    assert sql(postgres,source,state,'SELECT value FROM saved')=='kept'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    until(lambda:count(ec2_state,'ec2_rds_networks','released=0')==0)
    api.delete_db_subnet_group(DBSubnetGroupName='database')


def test_legacy_group_without_local_metadata_can_be_updated(emulator,postgres):
    _,endpoint,state=emulator('--postgres-bin',str(postgres))
    api,ec2=client(endpoint),client(endpoint,'ec2')
    _,subnets,sg=network(ec2);subnet_group(api,subnets[:2])
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_remove(document,'$.Local') WHERE kind='subgrp'")
    source=create(api,DBSubnetGroupName='database',VpcSecurityGroupIds=[sg])
    api.modify_db_subnet_group(DBSubnetGroupName='database',SubnetIds=subnets)
    assert ids(current(api))==sorted(subnets)
    assert sql(postgres,source,state,'SELECT 42')=='42'
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    api.delete_db_subnet_group(DBSubnetGroupName='database')
