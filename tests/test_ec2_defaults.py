import concurrent.futures
import os
import sqlite3

import requests

from test_ec2_acls import client
from test_instances import ec2_client, vm_tools, AMI
from test_ec2_cpu_options import start, instance
from test_launch_templates import error


def open_emulator(emulator):
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    return process,endpoint,database,ec2_client(endpoint)


def cleanup(ec2, vpc):
    for row in ec2.describe_subnets(Filters=[{'Name':'vpc-id','Values':[vpc]}])['Subnets']:
        ec2.delete_subnet(SubnetId=row['SubnetId'])
    for row in ec2.describe_internet_gateways(Filters=[{'Name':'attachment.vpc-id','Values':[vpc]}])['InternetGateways']:
        ec2.detach_internet_gateway(InternetGatewayId=row['InternetGatewayId'],VpcId=vpc)
        ec2.delete_internet_gateway(InternetGatewayId=row['InternetGatewayId'])
    ec2.delete_vpc(VpcId=vpc)


def test_account_attributes_follow_default_vpc_scope_deletion_and_restart(emulator):
    process, endpoint, _, ec2 = open_emulator(emulator)

    def attributes(api, **kwargs):
        return {item['AttributeName']: [value['AttributeValue'] for value in item['AttributeValues']]
                for item in api.describe_account_attributes(**kwargs)['AccountAttributes']}

    reported = attributes(ec2)
    vid = ec2.describe_vpcs(Filters=[{'Name': 'is-default', 'Values': ['true']}])['Vpcs'][0]['VpcId']
    assert reported == {'supported-platforms': ['VPC'], 'default-vpc': [vid]}
    assert attributes(ec2, AttributeNames=['supported-platforms']) == {'supported-platforms': ['VPC']}
    assert attributes(ec2, AttributeNames=['default-vpc', 'default-vpc']) == {'default-vpc': [vid]}
    error('InvalidParameterValue', ec2.describe_account_attributes, AttributeNames=['unknown-attribute'])
    for other in [client(endpoint, region='eu-west-1', account='test'), client(endpoint, account='999999999999')]:
        own = attributes(other)['default-vpc'][0]
        assert own != vid and other.describe_vpcs(VpcIds=[own])['Vpcs'][0]['IsDefault']
    cleanup(ec2, vid)
    assert attributes(ec2) == {'supported-platforms': ['VPC'], 'default-vpc': ['none']}
    assert not ec2.describe_vpcs()['Vpcs']
    process.kill(); process.wait(timeout=15)
    open_emulator(emulator)
    assert attributes(ec2)['default-vpc'] == ['none']
    replacement = ec2.create_default_vpc()['Vpc']['VpcId']
    assert replacement != vid and attributes(ec2)['default-vpc'] == [replacement]
    cleanup(ec2, replacement)


def test_default_network_components_scope_restart_and_deletion(emulator):
    process,endpoint,_,ec2=open_emulator(emulator)
    vpc=ec2.describe_vpcs()['Vpcs'][0];vid=vpc['VpcId']
    assert vpc['IsDefault'] and vpc['CidrBlock']=='172.31.0.0/16' and vpc['InstanceTenancy']=='default'
    assert ec2.describe_vpcs(Filters=[{'Name':'is-default','Values':['true']}])['Vpcs']==[vpc]
    for name,key in [('enableDnsSupport','EnableDnsSupport'),('enableDnsHostnames','EnableDnsHostnames')]:
        assert ec2.describe_vpc_attribute(VpcId=vid,Attribute=name)[key]['Value']
    subnets=ec2.describe_subnets(Filters=[{'Name':'default-for-az','Values':['true']}])['Subnets']
    assert len(ec2.describe_subnets(Filters=[{'Name':'defaultForAz','Values':['true']},{'Name':'availabilityZone','Values':['us-east-1c']}])['Subnets'])==1
    assert ec2.describe_vpcs(Filters=[{'Name':'isDefault','Values':['true']}])['Vpcs']==[vpc]
    assert len(subnets)==6 and {s['AvailabilityZone'] for s in subnets}=={f'us-east-1{x}' for x in 'abcdef'}
    assert {s['CidrBlock'] for s in subnets}=={f'172.31.{i*16}.0/20' for i in range(6)}
    assert all(s['VpcId']==vid and s['MapPublicIpOnLaunch'] and s['AvailableIpAddressCount']==4091 for s in subnets)
    table=ec2.describe_route_tables()['RouteTables'][0]
    gateway=ec2.describe_internet_gateways()['InternetGateways'][0]
    assert table['Associations'][0]['Main'] and table['VpcId']==vid
    assert any(r['DestinationCidrBlock']=='0.0.0.0/0' and r['GatewayId']==gateway['InternetGatewayId'] for r in table['Routes'])
    assert gateway['Attachments']==[{'State':'available','VpcId':vid}]
    acl=ec2.describe_network_acls()['NetworkAcls'][0]
    assert acl['IsDefault'] and {a['SubnetId'] for a in acl['Associations']}=={s['SubnetId'] for s in subnets}
    group=ec2.describe_security_groups(GroupNames=['default'])['SecurityGroups'][0]
    assert group['VpcId']==vid and group['IpPermissions'][0]['UserIdGroupPairs'][0]['GroupId']==group['GroupId']
    error('DefaultVpcAlreadyExists',ec2.create_default_vpc)
    error('DependencyViolation',ec2.delete_vpc,VpcId=vid)
    for other in [client(endpoint,region='eu-west-1',account='test'),client(endpoint,account='999999999999')]:
        own=other.describe_vpcs()['Vpcs'][0];assert own['VpcId']!=vid
        error('DefaultVpcAlreadyExists',other.create_default_vpc)
        error('InvalidVpcID.NotFound',other.describe_vpcs,VpcIds=[vid])
        cleanup(other,own['VpcId'])
    target=subnets[0]['SubnetId'];ec2.modify_subnet_attribute(SubnetId=target,MapPublicIpOnLaunch={'Value':False})
    ec2.create_tags(Resources=[vid,target],Tags=[{'Key':'Name','Value':'persisted-default'}])
    process.kill();process.wait(timeout=15);open_emulator(emulator)
    assert ec2.describe_vpcs(VpcIds=[vid])['Vpcs'][0]['Tags']==[{'Key':'Name','Value':'persisted-default'}]
    assert ec2.describe_subnets(Filters=[{'Name':'map-public-ip-on-launch','Values':['false']}])['Subnets'][0]['SubnetId']==target
    cleanup(ec2,vid)
    for method,key in [(ec2.describe_vpcs,'Vpcs'),(ec2.describe_subnets,'Subnets'),(ec2.describe_route_tables,'RouteTables'),(ec2.describe_network_acls,'NetworkAcls'),(ec2.describe_security_groups,'SecurityGroups'),(ec2.describe_internet_gateways,'InternetGateways')]:assert not method()[key]
    replacement=ec2.create_default_vpc()['Vpc']['VpcId'];assert replacement!=vid
    cleanup(ec2,replacement)


def test_default_creation_is_atomic_and_concurrent_calls_cannot_duplicate(emulator):
    _,_,database,ec2=open_emulator(emulator)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_default_subnet BEFORE INSERT ON ec2_resources WHEN NEW.kind='subnet' AND json_extract(NEW.document,'$.availabilityZone')='us-east-1c' BEGIN SELECT RAISE(FAIL,'subnet write failed'); END")
    error('InternalError',ec2.describe_vpcs)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM ec2_resources').fetchone()[0]==0
        db.execute('DROP TRIGGER reject_default_subnet')
    cleanup(ec2,ec2.describe_vpcs()['Vpcs'][0]['VpcId'])
    def create(_):
        from botocore.exceptions import ClientError
        try:return ec2.create_default_vpc()['Vpc']['VpcId']
        except ClientError as failure:return failure.response['Error']['Code']
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:results=list(pool.map(create,range(4)))
    assert results.count('DefaultVpcAlreadyExists')==3
    vid=next(v for v in results if v.startswith('vpc-'))
    assert len(ec2.describe_vpcs()['Vpcs'])==1 and len(ec2.describe_subnets()['Subnets'])==6
    cleanup(ec2,vid)


def test_default_subnet_recreation_validation_exhaustion_and_atomicity(emulator):
    _,_,database,ec2=open_emulator(emulator)
    cleanup(ec2,ec2.describe_vpcs()['Vpcs'][0]['VpcId'])
    error('DefaultVpcDoesNotExist',ec2.create_default_subnet,AvailabilityZone='us-east-1a')
    vid=ec2.create_default_vpc()['Vpc']['VpcId']
    subnets=ec2.describe_subnets()['Subnets'];target=next(s for s in subnets if s['AvailabilityZone']=='us-east-1a')
    for options,code in [({},'MissingParameter'),({'AvailabilityZone':'invalid'},'InvalidParameterValue'),({'AvailabilityZone':'us-east-1a','AvailabilityZoneId':target['AvailabilityZoneId']},'InvalidParameterCombination'),({'AvailabilityZone':'us-east-1a','Ipv6Native':True},'NotImplemented'),({'AvailabilityZone':'us-east-1a'},'DefaultSubnetAlreadyExistsInAvailabilityZone')]:
        error(code,ec2.create_default_subnet,**options)
    assert len(ec2.describe_subnets()['Subnets'])==6
    ec2.delete_subnet(SubnetId=target['SubnetId'])
    # Occupy the deleted zone's old range; recreation must choose another free /20.
    ec2.create_subnet(VpcId=vid,CidrBlock=target['CidrBlock'],AvailabilityZone='us-east-1b')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_default_acl BEFORE UPDATE OF document ON ec2_resources WHEN NEW.kind='network-acl' BEGIN SELECT RAISE(FAIL,'association write failed'); END")
    error('InternalError',ec2.create_default_subnet,AvailabilityZoneId=target['AvailabilityZoneId'])
    assert len(ec2.describe_subnets()['Subnets'])==6
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_default_acl')
    new=ec2.create_default_subnet(AvailabilityZoneId=target['AvailabilityZoneId'])['Subnet']
    assert new['DefaultForAz'] and new['MapPublicIpOnLaunch'] and new['SubnetId']!=target['SubnetId'] and new['CidrBlock']=='172.31.96.0/20'
    ec2.delete_subnet(SubnetId=new['SubnetId'])
    for i in range(6,16):ec2.create_subnet(VpcId=vid,CidrBlock=f'172.31.{i*16}.0/20')
    error('InsufficientAddressCapacity',ec2.create_default_subnet,AvailabilityZone='us-east-1a')
    assert len(ec2.describe_subnets()['Subnets'])==16
    cleanup(ec2,vid)


def test_default_security_group_names_are_scoped_and_support_rule_updates(emulator):
    _,endpoint,_,ec2=open_emulator(emulator)
    cleanup(ec2,ec2.describe_vpcs()['Vpcs'][0]['VpcId'])
    error('VPCIdNotSpecified',ec2.create_security_group,GroupName='app',Description='app')
    vid=ec2.create_default_vpc()['Vpc']['VpcId']
    other=ec2.create_vpc(CidrBlock='10.91.0.0/16')['Vpc']['VpcId']
    gid=ec2.create_security_group(GroupName='app',Description='app')['GroupId']
    unrelated=ec2.create_security_group(GroupName='app',Description='app',VpcId=other)['GroupId']
    assert [r['GroupId'] for r in ec2.describe_security_groups(GroupNames=['app'])['SecurityGroups']]==[gid]
    assert ec2.describe_security_groups(GroupNames=['app'],Filters=[{'Name':'vpc-id','Values':[other]}])['SecurityGroups']==[]
    error('InvalidGroup.NotFound',ec2.describe_security_groups,GroupNames=['missing'])
    permission={'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}
    ec2.authorize_security_group_ingress(GroupName='app',IpPermissions=[permission])
    assert ec2.describe_security_groups(GroupNames=['app'])['SecurityGroups'][0]['IpPermissions'][0]['FromPort']==8080
    ec2.revoke_security_group_ingress(GroupName='app',IpPermissions=[permission])
    assert not ec2.describe_security_groups(GroupNames=['app'])['SecurityGroups'][0]['IpPermissions']
    error('InvalidParameterCombination',ec2.delete_security_group,GroupId=gid,GroupName='app')
    error('CannotDelete',ec2.delete_security_group,GroupName='default')
    for action in ['AuthorizeSecurityGroupEgress','RevokeSecurityGroupEgress']:
        response=requests.post(endpoint,headers={'Authorization':'AWS4-HMAC-SHA256 Credential=test/20261127/us-east-1/ec2/aws4_request'},data={'Action':action,'Version':'2016-11-15','GroupName':'app'},timeout=10)
        assert response.status_code==400 and '<Code>MissingParameter</Code>' in response.text
    ec2.delete_security_group(GroupName='app');ec2.delete_security_group(GroupId=unrelated)
    ec2.delete_vpc(VpcId=other);cleanup(ec2,vid)


def test_instance_default_subnet_selection_names_templates_and_failures(emulator,vm_tools):
    _,endpoint,_=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    request=dict(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1)
    cleanup(ec2,ec2.describe_vpcs()['Vpcs'][0]['VpcId'])
    error('DefaultVpcDoesNotExist',ec2.run_instances,**request)
    assert not ec2.describe_network_interfaces()['NetworkInterfaces']
    vid=ec2.create_default_vpc()['Vpc']['VpcId'];gid=ec2.create_security_group(GroupName='app',Description='app')['GroupId']
    ids=[]
    try:
        for placement in [{},{'AvailabilityZone':'us-east-1c'}]:
            info=ec2.run_instances(**request,Placement=placement,SecurityGroups=['app'])['Instances'][0];ids.append(info['InstanceId'])
            assert info['Placement']['AvailabilityZone']==placement.get('AvailabilityZone','us-east-1a')
            assert info['VpcId']==vid and info['PublicIpAddress'].startswith('127.') and info['SecurityGroups']==[{'GroupId':gid,'GroupName':'app'}]
        tid=ec2.create_launch_template(LaunchTemplateName='default-network',LaunchTemplateData={'ImageId':AMI,'InstanceType':'t3.micro','SecurityGroups':['app'],'Placement':{'AvailabilityZone':'us-east-1b'}})['LaunchTemplate']['LaunchTemplateId']
        info=ec2.run_instances(LaunchTemplate={'LaunchTemplateId':tid},MinCount=1,MaxCount=1,ClientToken='default-template')['Instances'][0];ids.append(info['InstanceId'])
        assert info['Placement']['AvailabilityZone']=='us-east-1b' and info['SecurityGroups']==[{'GroupId':gid,'GroupName':'app'}]
        assert ec2.describe_launch_template_versions(LaunchTemplateId=tid)['LaunchTemplateVersions'][0]['LaunchTemplateData']['SecurityGroups']==['app']
        ec2.delete_launch_template(LaunchTemplateId=tid)
        assert ec2.run_instances(LaunchTemplate={'LaunchTemplateId':tid},MinCount=1,MaxCount=1,ClientToken='default-template')['Instances'][0]['InstanceId']==info['InstanceId']
        error('DependencyViolation',ec2.delete_subnet,SubnetId=info['SubnetId'])
        error('InvalidGroup.NotFound',ec2.run_instances,**request,SecurityGroups=['missing'])
        error('InvalidParameterCombination',ec2.run_instances,**request,SecurityGroups=['app'],SecurityGroupIds=[gid])
        assert len(ec2.describe_network_interfaces()['NetworkInterfaces'])==3
        sub=ec2.describe_subnets(Filters=[{'Name':'availability-zone','Values':['us-east-1f']}])['Subnets'][0]
        ec2.delete_subnet(SubnetId=sub['SubnetId'])
        error('DefaultSubnetNotFound',ec2.run_instances,**request,Placement={'AvailabilityZone':'us-east-1f'})
        ec2.create_default_subnet(AvailabilityZone='us-east-1f')
    finally:
        if ids:ec2.terminate_instances(InstanceIds=ids,Force=True)
        ec2.delete_security_group(GroupId=gid);cleanup(ec2,vid)
