import json
import os
import sqlite3

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from test_instances import ec2_client


@pytest.mark.parametrize('explicit_empty', [False, True])
def test_delete_all_user_tags_keeps_system_tags_scope_and_restart(emulator, explicit_empty):
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = ec2_client(endpoint)
    vpc = api.create_vpc(CidrBlock='10.119.0.0/16')['Vpc']['VpcId']
    subnet = api.create_subnet(VpcId=vpc,CidrBlock='10.119.0.0/24')['Subnet']['SubnetId']
    group = api.create_security_group(VpcId=vpc,GroupName='delete-tags',Description='User tag deletion')['GroupId']
    resources = [vpc,subnet,group]
    api.create_tags(Resources=resources,Tags=[{'Key':'Name','Value':'remove'},{'Key':'empty','Value':''}])
    # Internal service ownership tags are present in real managed-resource catalogs.
    system = [{'key':'aws:owned-by','value':'service'},{'key':'AWS:retained','value':'system'}]
    with sqlite3.connect(database) as db:
        document = json.loads(db.execute('SELECT document FROM ec2_resources WHERE id=?',(group,)).fetchone()[0])
        document['tagSet'] += system
        db.execute('UPDATE ec2_resources SET document=? WHERE id=?',(json.dumps(document),group))
    before = api.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]
    for account,region in [('test','us-west-2'),('999999999999','us-east-1')]:
        other = boto3.client('ec2',endpoint_url=endpoint,aws_access_key_id=account,aws_secret_access_key='local',region_name=region,config=Config(retries={'max_attempts':0}))
        with pytest.raises(ClientError) as error: other.delete_tags(Resources=resources)
        assert error.value.response['Error']['Code'] == 'InvalidVpcID.NotFound'
    assert api.describe_security_groups(GroupIds=[group])['SecurityGroups'][0] == before
    for request in [dict(Resources=[vpc,subnet,'sg-fffffffffffffffff']),dict(Resources=resources,Tags=[{'Key':'Name'},{'Key':'aws:owned-by'}])]:
        with pytest.raises(ClientError): api.delete_tags(**request)
        assert api.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['Tags'] == [{'Key':'Name','Value':'remove'},{'Key':'empty','Value':''}]
        assert api.describe_security_groups(GroupIds=[group])['SecurityGroups'][0] == before
    args = {'Tags':[]} if explicit_empty else {}
    assert api.delete_tags(Resources=resources,**args)['ResponseMetadata']['HTTPStatusCode'] == 200
    expected = [{k.capitalize():v for k,v in tag.items()} for tag in system]
    def check():
        assert api.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['Tags'] == []
        assert api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['Tags'] == []
        assert api.describe_security_groups(GroupIds=[group])['SecurityGroups'][0] == dict(before,Tags=expected)
        assert api.describe_tags(Filters=[{'Name':'resource-id','Values':resources},{'Name':'key','Values':['Name','empty']}])['Tags'] == []
    check(); assert api.delete_tags(Resources=resources)['ResponseMetadata']['HTTPStatusCode'] == 200; check()
    process.terminate(); process.wait(timeout=10); emulator(executable=binary); check()
    api.delete_security_group(GroupId=group);api.delete_subnet(SubnetId=subnet);api.delete_vpc(VpcId=vpc)


def test_delete_tag_values_distinguish_omitted_empty_and_exact(emulator):
    _,endpoint,_ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api = ec2_client(endpoint)
    vpc = api.create_vpc(CidrBlock='10.118.0.0/16')['Vpc']['VpcId']
    api.create_tags(Resources=[vpc],Tags=[{'Key':'empty','Value':''},{'Key':'nonempty','Value':'value'},{'Key':'keep','Value':'original'}])
    api.delete_tags(Resources=[vpc],Tags=[{'Key':'empty','Value':''},{'Key':'nonempty','Value':''},{'Key':'keep','Value':'different'}])
    def tags(): return {t['Key']:t['Value'] for t in api.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['Tags']}
    assert tags() == {'nonempty':'value','keep':'original'}
    api.delete_tags(Resources=[vpc],Tags=[{'Key':'nonempty'},{'Key':'absent'}])
    assert tags() == {'keep':'original'}
    api.delete_tags(Resources=[vpc],Tags=[{'Key':'keep','Value':'original'}])
    assert tags() == {}
    api.delete_vpc(VpcId=vpc)
