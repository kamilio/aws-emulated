"""EC2 owns independent ECS interfaces and durable reservation/release receipts."""
from concurrent.futures import ThreadPoolExecutor
import json
import sqlite3
import uuid

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_sns import client
from test_scheduler import records, execute


def network(api):
    vpc=api.create_vpc(CidrBlock='10.243.0.0/16')['Vpc']['VpcId']
    subnet=api.create_subnet(VpcId=vpc,CidrBlock='10.243.1.0/24',AvailabilityZone=api.meta.region_name+'a')['Subnet']['SubnetId']
    group=api.create_security_group(VpcId=vpc,GroupName='tasks',Description='task network')['GroupId']
    return vpc,subnet,group


def rpc(endpoint,operation,body,account='000000000000',region='us-east-1'):
    return requests.post(endpoint,json=body,headers={'x-amz-target':'AwsEmulatedEc2.'+operation,
        'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/ec2/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)


def task(account='000000000000',region='us-east-1'):
    partition='aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    return f'arn:{partition}:ecs:{region}:{account}:task/app/{uuid.uuid4().hex}'


def owned(api):
    return [v for v in api.describe_network_interfaces()['NetworkInterfaces'] if v.get('RequesterId')=='amazon-ecs']


@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('111122223333','us-gov-west-1')])
def test_atomic_scoped_allocation_replay_default_groups_and_release(services,account,region):
    process,endpoint,database=services('ec2');api=client(endpoint,'ec2',account=account,region=region)
    vpc,subnet,group=network(api)
    second=api.create_subnet(VpcId=vpc,CidrBlock='10.243.2.0/24')['Subnet']['SubnetId']
    config={'subnets':[subnet,second],'securityGroups':[group],'assignPublicIp':'ENABLED'}
    def call(operation,body):return rpc(endpoint,operation,body,account,region)
    checked=call('ValidateEcsNetwork',{'Configuration':config});assert checked.status_code==200,checked.text
    assert len(checked.json()['Subnets'])==2 and checked.json()['Vpc']['vpcId']==vpc
    assert not owned(api)
    request={'Configuration':config,'TaskArns':[task(account,region) for _ in range(4)]}
    result=call('AcquireEcsNetwork',request);assert result.status_code==200,result.text
    assert len(result.json()['Bindings'])==4
    before=owned(api);assert len(before)==4
    assert sorted(v['SubnetId'] for v in before)==sorted([subnet,second]*2)
    for interface in before:
        assert interface['RequesterManaged'] and interface['Status']=='in-use'
        assert interface['Association']['PublicIp'].startswith('127.')
        with pytest.raises(ClientError):api.delete_network_interface(NetworkInterfaceId=interface['NetworkInterfaceId'])
        with pytest.raises(ClientError):api.modify_network_interface_attribute(NetworkInterfaceId=interface['NetworkInterfaceId'],Description={'Value':'steal'})
    with pytest.raises(ClientError):api.delete_subnet(SubnetId=subnet)
    with pytest.raises(ClientError):api.delete_security_group(GroupId=group)
    process.kill();process.wait(timeout=10);services('ec2')
    assert call('AcquireEcsNetwork',request).json()==result.json()
    assert owned(api)==before
    assert call('AcquireEcsNetwork',dict(request,Configuration=dict(config,assignPublicIp='DISABLED'))).json()['__type']=='IdempotentParameterMismatch'
    assert call('ReleaseEcsNetwork',{'TaskArns':request['TaskArns'][:1]}).status_code==200
    assert len(owned(api))==3
    assert call('AcquireEcsNetwork',request).status_code==400
    assert len(owned(api))==3
    assert call('ReleaseEcsNetwork',{'TaskArns':request['TaskArns']}).status_code==200
    assert call('ReleaseEcsNetwork',{'TaskArns':request['TaskArns']}).status_code==200
    assert not owned(api)
    default={'Configuration':{'subnets':[subnet]},'TaskArns':[task(account,region)]}
    assert call('AcquireEcsNetwork',default).status_code==200
    assert owned(api)[0]['Groups'][0]['GroupName']=='default'
    assert call('ReleaseEcsNetwork',{'TaskArns':default['TaskArns']}).status_code==200
    api.delete_security_group(GroupId=group);api.delete_subnet(SubnetId=subnet);api.delete_subnet(SubnetId=second);api.delete_vpc(VpcId=vpc)
    assert not records(database,"SELECT name FROM sqlite_master WHERE name='ecs_tasks'")


def test_failed_batch_receipt_rolls_back_all_interfaces_and_capacity(services):
    _,endpoint,database=services('ec2');api=client(endpoint,'ec2');vpc,subnet,group=network(api)
    before=api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount']
    request={'Configuration':{'subnets':[subnet],'securityGroups':[group]},'TaskArns':[task(),task()]}
    execute(database,"CREATE TRIGGER fail_second BEFORE INSERT ON ec2_ecs_networks WHEN (SELECT count(*) FROM ec2_ecs_networks)>0 BEGIN SELECT RAISE(FAIL,'failed second receipt'); END")
    result=rpc(endpoint,'AcquireEcsNetwork',request);assert result.status_code>=400
    assert not owned(api) and not records(database,'SELECT task FROM ec2_ecs_networks')
    assert api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount']==before
    execute(database,'DROP TRIGGER fail_second')
    assert rpc(endpoint,'AcquireEcsNetwork',request).status_code==200
    execute(database,"CREATE TRIGGER fail_release BEFORE UPDATE ON ec2_ecs_networks BEGIN SELECT RAISE(FAIL,'failed release receipt'); END")
    assert rpc(endpoint,'ReleaseEcsNetwork',{'TaskArns':request['TaskArns']}).status_code>=400
    assert len(owned(api))==2
    execute(database,'DROP TRIGGER fail_release')
    assert rpc(endpoint,'ReleaseEcsNetwork',{'TaskArns':request['TaskArns']}).status_code==200
    assert not owned(api)
    assert api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount']==before


def test_release_before_acquire_and_concurrent_duplicate_calls_never_revive_tasks(services):
    _,endpoint,database=services('ec2');api=client(endpoint,'ec2');_,subnet,group=network(api)
    request={'Configuration':{'subnets':[subnet],'securityGroups':[group]},'TaskArns':[task(),task()]}
    with ThreadPoolExecutor(8) as pool:
        values=list(pool.map(lambda _:rpc(endpoint,'AcquireEcsNetwork',request),range(8)))
    assert all(r.status_code==200 and r.json()==values[0].json() for r in values)
    assert len(owned(api))==2
    with ThreadPoolExecutor(2) as pool:
        release=pool.submit(rpc,endpoint,'ReleaseEcsNetwork',{'TaskArns':request['TaskArns']})
        acquire=pool.submit(rpc,endpoint,'AcquireEcsNetwork',request)
        assert release.result().status_code==200;assert acquire.result().status_code in [200,400]
    assert not owned(api)
    assert rpc(endpoint,'AcquireEcsNetwork',request).status_code==400
    late={'Configuration':request['Configuration'],'TaskArns':[task()]}
    assert rpc(endpoint,'ReleaseEcsNetwork',{'TaskArns':late['TaskArns']}).status_code==200
    assert rpc(endpoint,'AcquireEcsNetwork',late).status_code==400
    assert not owned(api)


def test_invalid_configuration_and_foreign_task_scope_do_not_allocate(services):
    _,endpoint,database=services('ec2');api=client(endpoint,'ec2');_,subnet,group=network(api)
    config={'subnets':[subnet],'securityGroups':[group]}
    for invalid in [dict(config,subnets=[]),dict(config,subnets=[subnet,subnet]),dict(config,securityGroups=[group,group]),dict(config,securityGroups=['sg-missing']),dict(config,assignPublicIp='wrong')]:
        assert rpc(endpoint,'AcquireEcsNetwork',{'Configuration':invalid,'TaskArns':[task()]}).status_code==400
    for arn in [task('111111111111'),task(region='eu-west-1'),task().replace('arn:aws:','arn:aws-cn:'),task().replace('/app/','/bad/name/')]:
        assert rpc(endpoint,'AcquireEcsNetwork',{'Configuration':config,'TaskArns':[arn]}).status_code==400
    assert not owned(api) and not records(database,'SELECT task FROM ec2_ecs_networks')
