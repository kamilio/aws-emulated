import concurrent.futures
import os
import sqlite3

import pytest
import requests

from test_ec2_defaults import open_emulator, cleanup
from test_ec2_acls import client
from test_launch_templates import error
from test_ec2_cpu_options import start, instance
from test_instances import ec2_client, vm_tools, AMI
from test_rds import client as service_client


def test_initialization_is_atomic_and_concurrent_reads_share_one_network(emulator):
    _,_,database,ec2=open_emulator(emulator)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_region BEFORE INSERT ON ec2_resources WHEN NEW.kind='region-state' BEGIN SELECT RAISE(FAIL,'region marker failed'); END")
    error('InternalError',ec2.describe_vpcs)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ec2_resources').fetchone()[0]==0
        db.execute('DROP TRIGGER reject_region')
    def describe(_):return ec2.describe_vpcs()['Vpcs'][0]['VpcId']
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:ids=list(pool.map(describe,range(6)))
    assert len(set(ids))==1 and len(ec2.describe_subnets()['Subnets'])==6
    error('DefaultVpcAlreadyExists',ec2.create_default_vpc)
    with sqlite3.connect(database) as db:assert db.execute("SELECT count(*) FROM ec2_resources WHERE kind='region-state' AND id='default-network'").fetchone()[0]==1
    cleanup(ec2,ids[0])
    assert not ec2.describe_vpcs()['Vpcs']


def test_ambient_network_deletion_customization_scope_and_restart(emulator):
    process,endpoint,_,ec2=open_emulator(emulator)
    default=ec2.describe_vpcs()['Vpcs'][0]['VpcId'];subnets=ec2.describe_subnets()['Subnets'];removed=subnets[0]['SubnetId'];retained=subnets[1]['SubnetId']
    ec2.modify_subnet_attribute(SubnetId=retained,MapPublicIpOnLaunch={'Value':False})
    ec2.create_tags(Resources=[default],Tags=[{'Key':'Name','Value':'customized-default'}])
    ec2.delete_subnet(SubnetId=removed)
    ec2.revoke_security_group_ingress(GroupName='default',IpPermissions=ec2.describe_security_groups(GroupNames=['default'])['SecurityGroups'][0]['IpPermissions'])
    process.kill();process.wait(timeout=15);process,_,_,_=open_emulator(emulator)
    assert len(ec2.describe_subnets()['Subnets'])==5
    assert not ec2.describe_subnets(SubnetIds=[retained])['Subnets'][0]['MapPublicIpOnLaunch']
    assert ec2.describe_vpcs()['Vpcs'][0]['Tags']==[{'Key':'Name','Value':'customized-default'}]
    assert not ec2.describe_security_groups(GroupNames=['default'])['SecurityGroups'][0]['IpPermissions']
    cleanup(ec2,default)
    process.kill();process.wait(timeout=15);open_emulator(emulator)
    assert not ec2.describe_vpcs()['Vpcs'] and not ec2.describe_subnets()['Subnets']
    error('DefaultVpcDoesNotExist',ec2.create_default_subnet,AvailabilityZone='us-east-1a')
    for other in [client(endpoint,account='999999999999'),client(endpoint,account='test',region='eu-west-1')]:
        own=other.describe_vpcs()['Vpcs'][0]['VpcId'];assert own!=default
        assert len(other.describe_subnets()['Subnets'])==6
        cleanup(other,own)
    assert not ec2.describe_vpcs()['Vpcs']
    replacement=ec2.create_default_vpc()['Vpc']['VpcId'];assert replacement!=default
    cleanup(ec2,replacement)


def test_upgrade_preserves_legacy_custom_and_partial_default_networks(emulator):
    process,endpoint,database,ec2=open_emulator(emulator)
    default=ec2.describe_vpcs()['Vpcs'][0]['VpcId'];cleanup(ec2,default)
    custom=ec2.create_vpc(CidrBlock='10.67.0.0/16')['Vpc']['VpcId']
    before=ec2.describe_vpcs()['Vpcs']
    process.terminate();process.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute("DELETE FROM ec2_resources WHERE kind='region-state' AND id='default-network'")
    process,_,_,_=open_emulator(emulator)
    assert ec2.describe_vpcs()['Vpcs']==before and not ec2.describe_subnets()['Subnets']
    ec2.delete_vpc(VpcId=custom)
    assert not ec2.describe_vpcs()['Vpcs']
    default=ec2.create_default_vpc()['Vpc']['VpcId']
    removed=ec2.describe_subnets()['Subnets'][0]['SubnetId'];ec2.delete_subnet(SubnetId=removed)
    ec2.create_tags(Resources=[default],Tags=[{'Key':'Name','Value':'legacy-default'}])
    before=ec2.describe_vpcs()['Vpcs']
    process.terminate();process.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute("DELETE FROM ec2_resources WHERE kind='region-state' AND id='default-network'")
    process,_,_,_=open_emulator(emulator)
    assert ec2.describe_vpcs()['Vpcs']==before and len(ec2.describe_subnets()['Subnets'])==5
    cleanup(ec2,default)
    process.kill();process.wait(timeout=15);open_emulator(emulator)
    assert not ec2.describe_vpcs()['Vpcs']


@pytest.mark.parametrize("placement", [{}, {"AvailabilityZone":""}, {"AvailabilityZoneId":""}])
def test_first_ec2_request_can_launch_into_the_ambient_network(emulator,vm_tools,placement):
    process,endpoint,_=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    args=dict(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,ClientToken='ambient-first',Placement=placement)
    first=ec2.run_instances(**args)['Instances'][0];iid=first['InstanceId'];vid=first['VpcId']
    try:
        default=ec2.describe_vpcs()['Vpcs'][0]
        assert default['IsDefault'] and default['VpcId']==vid
        assert first['Placement']['AvailabilityZone']=='us-east-1a' and first['PublicIpAddress'].startswith('127.')
        assert first['SecurityGroups'][0]['GroupName']=='default'
        assert ec2.run_instances(**args)['Instances'][0]['InstanceId']==iid
        process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        assert ec2.run_instances(**args)['Instances'][0]['InstanceId']==iid
        assert instance(ec2,iid)['SubnetId']==first['SubnetId']
    finally:ec2.terminate_instances(InstanceIds=[iid],Force=True)
    cleanup(ec2,vid)
    error('DefaultVpcDoesNotExist',ec2.run_instances,**dict(args,ClientToken='after-deletion'))


def test_s3_only_use_does_not_initialize_ec2_and_preserves_deleted_defaults(emulator, name):
    s3_binary=os.environ.get('AWS_MOCK_S3_BINARY')
    ec2_binary=os.environ.get('AWS_MOCK_EC2_BINARY')
    if not s3_binary or not ec2_binary:pytest.skip('Set S3-only and EC2 binaries for module isolation')
    full_binary=os.environ.get('AWS_MOCK_FULL_BINARY')
    process,endpoint,database=emulator(executable=s3_binary)
    s3=service_client(endpoint,'s3');ec2=ec2_client(endpoint)
    assert set(requests.get(endpoint+'/health',timeout=5).json()['services'])=={'s3'}
    s3.create_bucket(Bucket=name);s3.put_object(Bucket=name,Key='preserved',Body=b'module switching')
    error('NotImplemented',ec2.describe_vpcs)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'ec2_%'").fetchall()
    process.terminate();process.wait(timeout=15)
    process,_,_=emulator(executable=full_binary)
    assert s3.get_object(Bucket=name,Key='preserved')['Body'].read()==b'module switching'
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM ec2_resources').fetchone()[0]==0
    default=ec2.describe_vpcs()['Vpcs'][0]['VpcId'];cleanup(ec2,default)
    with sqlite3.connect(database) as db:before=db.execute('SELECT kind,id,document FROM ec2_resources ORDER BY kind,id').fetchall()
    process.terminate();process.wait(timeout=15)
    process,_,_=emulator(executable=s3_binary)
    assert s3.get_object(Bucket=name,Key='preserved')['Body'].read()==b'module switching'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT kind,id,document FROM ec2_resources ORDER BY kind,id').fetchall()==before
    process.terminate();process.wait(timeout=15)
    process,_,_=emulator(executable=ec2_binary)
    assert not ec2.describe_vpcs()['Vpcs'] and not ec2.describe_subnets()['Subnets']
    process.terminate();process.wait(timeout=15)
    emulator(executable=full_binary)
    assert not ec2.describe_vpcs()['Vpcs']
    assert s3.get_object(Bucket=name,Key='preserved')['Body'].read()==b'module switching'
    s3.delete_object(Bucket=name,Key='preserved');s3.delete_bucket(Bucket=name)
