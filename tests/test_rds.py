import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, service='rds', region='us-east-1', account='test'):
    return boto3.client(service, endpoint_url=endpoint, region_name=region,
        aws_access_key_id=account, aws_secret_access_key='test',
        config=Config(retries={'max_attempts': 0}, read_timeout=10))


def error(code, operation, **kwargs):
    with pytest.raises(ClientError) as caught:
        operation(**kwargs)
    assert caught.value.response['Error']['Code'] == code, caught.value.response
    return caught.value.response


def create_parameters(api, name='application', **kwargs):
    return api.create_db_parameter_group(DBParameterGroupName=name,
        DBParameterGroupFamily='postgres16', Description='Application database', **kwargs)['DBParameterGroup']


def parameters(api, name='application', **kwargs):
    return {p['ParameterName']: p for p in api.describe_db_parameters(DBParameterGroupName=name, **kwargs)['Parameters']}


def test_parameter_groups_atomic_updates_tags_copy_restart_and_reset(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    group = create_parameters(api, 'Application', Tags=[{'Key': 'Environment', 'Value': 'dev / test'}])
    assert group['DBParameterGroupName'] == 'application'
    assert group['DBParameterGroupFamily'] == 'postgres16'
    arn = group['DBParameterGroupArn']
    assert arn == 'arn:aws:rds:us-east-1:000000000000:pg:application'
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'Environment', 'Value': 'dev / test'}]
    api.add_tags_to_resource(ResourceName=arn, Tags=[{'Key': 'Environment', 'Value': 'development'}, {'Key': 'Owner', 'Value': 'me'}])
    api.remove_tags_from_resource(ResourceName=arn, TagKeys=['Owner'])
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'Environment', 'Value': 'development'}]
    changes = [{'ParameterName': 'log_statement', 'ParameterValue': 'all', 'ApplyMethod': 'immediate'},
        {'ParameterName': 'max_connections', 'ParameterValue': '120', 'ApplyMethod': 'pending-reboot'}]
    api.modify_db_parameter_group(DBParameterGroupName='APPLICATION', Parameters=changes)
    values = parameters(api, Source='user')
    assert set(values) == {'log_statement', 'max_connections'}
    assert values['max_connections']['ParameterValue'] == '120'
    assert values['max_connections']['ApplyType'] == 'static'
    assert values['log_statement']['ApplyMethod'] == 'immediate'
    error('InvalidParameterValue', api.modify_db_parameter_group, DBParameterGroupName='application', Parameters=[
        {'ParameterName': 'log_statement', 'ParameterValue': 'none', 'ApplyMethod': 'immediate'},
        {'ParameterName': 'max_connections', 'ParameterValue': '0', 'ApplyMethod': 'pending-reboot'}])
    assert parameters(api, Source='user') == values
    error('InvalidParameterValue', api.modify_db_parameter_group, DBParameterGroupName='application', Parameters=[dict(changes[1], ApplyMethod='immediate')])
    copied = api.copy_db_parameter_group(SourceDBParameterGroupIdentifier=arn, TargetDBParameterGroupIdentifier='copy', TargetDBParameterGroupDescription='Copied')['DBParameterGroup']
    assert parameters(api, 'copy', Source='user') == values
    assert api.list_tags_for_resource(ResourceName=copied['DBParameterGroupArn'])['TagList'] == []
    process.kill(); process.wait(timeout=10); emulator()
    assert parameters(api, Source='user') == values
    api.reset_db_parameter_group(DBParameterGroupName='application', Parameters=[{'ParameterName': 'log_statement', 'ApplyMethod': 'immediate'}])
    assert set(parameters(api, Source='user')) == {'max_connections'}
    api.reset_db_parameter_group(DBParameterGroupName='application', ResetAllParameters=True)
    assert parameters(api, Source='user') == {}
    assert parameters(api)['log_statement']['ParameterValue'] == 'none'
    for name in ['application', 'copy']:
        api.delete_db_parameter_group(DBParameterGroupName=name)
    response = error('DBParameterGroupNotFound', api.describe_db_parameter_groups, DBParameterGroupName='application')
    assert response['ResponseMetadata']['HTTPStatusCode'] == 404


def test_parameter_validation_defaults_pagination_and_isolation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    default = api.describe_db_parameter_groups()['DBParameterGroups']
    assert [p['DBParameterGroupName'] for p in default] == ['default.mysql8.0', 'default.mysql8.4', 'default.postgres16', 'default.postgres17', 'default.postgres18', 'default.postgres19']
    engine = api.describe_engine_default_parameters(DBParameterGroupFamily='postgres16')['EngineDefaults']
    assert engine['DBParameterGroupFamily'] == 'postgres16'
    assert engine['Parameters'] == list(parameters(api, 'default.postgres16').values())
    error('InvalidParameterValue', api.delete_db_parameter_group, DBParameterGroupName='default.postgres16')
    error('InvalidParameterValue', api.modify_db_parameter_group, DBParameterGroupName='default.postgres16', Parameters=[{'ParameterName': 'log_statement', 'ParameterValue': 'all', 'ApplyMethod': 'immediate'}])
    for name in ['a--b', 'a-', '1abc', 'default', 'a_b']:
        error('InvalidParameterValue', api.create_db_parameter_group, DBParameterGroupName=name, DBParameterGroupFamily='postgres16', Description='test')
    error('InvalidParameterValue', api.create_db_parameter_group, DBParameterGroupName='app', DBParameterGroupFamily='mariadb10.11', Description='test')
    for i in range(23):
        create_parameters(api, f'group-{i:02}')
    error('DBParameterGroupAlreadyExists', api.create_db_parameter_group, DBParameterGroupName='GROUP-00', DBParameterGroupFamily='postgres16', Description='duplicate')
    page = api.describe_db_parameter_groups(MaxRecords=20)
    assert len(page['DBParameterGroups']) == 20
    rest = api.describe_db_parameter_groups(Marker=page['Marker'])
    assert len(rest['DBParameterGroups']) == 9 and 'Marker' not in rest
    assert len({p['DBParameterGroupName'] for p in page['DBParameterGroups'] + rest['DBParameterGroups']}) == 29
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='123456789012')]:
        assert len(other.describe_db_parameter_groups()['DBParameterGroups']) == 6
        error('DBParameterGroupNotFound', other.describe_db_parameter_groups, DBParameterGroupName='group-00')
        error('InvalidParameterValue', other.describe_db_parameter_groups, Marker=page['Marker'])
    error('InvalidParameterValue', api.describe_db_parameters, DBParameterGroupName='group-00', Marker=page['Marker'])
    error('InvalidParameterValue', api.describe_db_parameter_groups, MaxRecords=19)
    error('InvalidParameterValue', api.describe_db_parameter_groups, Marker='invalid')
    error('InvalidParameterValue', api.describe_db_parameter_groups, Filters=[{'Name': 'unknown', 'Values': ['x']}])
    error('InvalidParameterValue', api.modify_db_parameter_group, DBParameterGroupName='group-00', Parameters=[{'ParameterName': 'unknown', 'ParameterValue': '1', 'ApplyMethod': 'immediate'}])


def test_subnet_group_network_validation_update_and_restart(emulator):
    process, endpoint, _ = emulator()
    ec2, api = client(endpoint, 'ec2'), client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.93.{i}.0/24', AvailabilityZone=zone)['Subnet']['SubnetId']
        for i, zone in enumerate(['us-east-1a', 'us-east-1b', 'us-east-1a'])]
    other_vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    other = ec2.create_subnet(VpcId=other_vpc, CidrBlock='10.94.0.0/24', AvailabilityZone='us-east-1b')['Subnet']['SubnetId']
    base = dict(DBSubnetGroupName='database', DBSubnetGroupDescription='Private & development')
    error('InvalidSubnet', api.create_db_subnet_group, **base, SubnetIds=['subnet-unknown', subnets[1]])
    error('InvalidSubnet', api.create_db_subnet_group, **base, SubnetIds=[subnets[0], other])
    error('DBSubnetGroupDoesNotCoverEnoughAZs', api.create_db_subnet_group, **base, SubnetIds=[subnets[0], subnets[2]])
    group = api.create_db_subnet_group(**base, SubnetIds=subnets[:2], Tags=[{'Key': 'Name', 'Value': 'database'}])['DBSubnetGroup']
    assert group['VpcId'] == vpc
    assert group['SubnetGroupStatus'] == 'Complete'
    assert group['SupportedNetworkTypes'] == ['IPV4']
    assert {s['SubnetIdentifier'] for s in group['Subnets']} == set(subnets[:2])
    assert {s['SubnetAvailabilityZone']['Name'] for s in group['Subnets']} == {'us-east-1a', 'us-east-1b'}
    error('DBSubnetGroupAlreadyExists', api.create_db_subnet_group, **base, SubnetIds=subnets[:2])
    error('InvalidSubnet', api.modify_db_subnet_group, **dict(base, DBSubnetGroupDescription='Must roll back'), SubnetIds=[subnets[0], other])
    assert api.describe_db_subnet_groups(DBSubnetGroupName='database')['DBSubnetGroups'] == [group]
    group = api.modify_db_subnet_group(**dict(base, DBSubnetGroupDescription='Changed'), SubnetIds=subnets[1:])['DBSubnetGroup']
    assert {s['SubnetIdentifier'] for s in group['Subnets']} == set(subnets[1:])
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_db_subnet_groups(DBSubnetGroupName='DATABASE')['DBSubnetGroups'] == [group]
    assert api.list_tags_for_resource(ResourceName=group['DBSubnetGroupArn'])['TagList'] == [{'Key': 'Name', 'Value': 'database'}]
    error('DBSubnetGroupNotFoundFault', client(endpoint, account='123456789012').describe_db_subnet_groups, DBSubnetGroupName='database')
    named = api.create_db_subnet_group(DBSubnetGroupName='Default.custom name_--', DBSubnetGroupDescription='Name syntax', SubnetIds=subnets[:2])['DBSubnetGroup']
    api.add_tags_to_resource(ResourceName=named['DBSubnetGroupArn'], Tags=[{'Key': 'valid', 'Value': 'yes'}])
    api.delete_db_subnet_group(DBSubnetGroupName='default.custom name_--')
    api.delete_db_subnet_group(DBSubnetGroupName='database')
    assert api.describe_db_subnet_groups()['DBSubnetGroups'] == []
    for subnet in subnets + [other]: ec2.delete_subnet(SubnetId=subnet)
    for network in [vpc, other_vpc]: ec2.delete_vpc(VpcId=network)


def test_missing_subnet_returns_modeled_error(emulator):
    _, endpoint, _ = emulator()
    error('InvalidSubnet', client(endpoint).create_db_subnet_group,
        DBSubnetGroupName='database', DBSubnetGroupDescription='Missing', SubnetIds=['subnet-missing'])


@pytest.mark.parametrize('method', ['GET', 'POST'])
def test_query_operation_alias_does_not_reach_instance_field_validation(emulator, method):
    import requests
    import xml.etree.ElementTree as ET

    _, endpoint, _ = emulator()
    headers = {'Authorization': 'AWS4-HMAC-SHA256 Credential=test/20261201/us-east-1/rds/aws4_request',
               'Content-Type': 'application/x-www-form-urlencoded'}
    parameters = {'Operation': 'StartDBInstance', 'Version': '2014-10-31', 'DBInstanceIdentifier': 'missing'}
    response = requests.request(method, endpoint, headers=headers,
                                **({'params': parameters} if method == 'GET' else {'data': parameters}), timeout=5)
    assert [node.text for node in ET.fromstring(response.content).iter() if node.tag.endswith('}Code')] == ['DBInstanceNotFound']
