import os
from concurrent.futures import ThreadPoolExecutor

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def api(emulator):
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator(executable=binary)

    def client(account='123456789012', region='us-east-1'):
        return boto3.client('ec2', endpoint_url=endpoint, aws_access_key_id=account,
                            aws_secret_access_key='local', region_name=region,
                            config=Config(retries={'max_attempts': 0}))

    return client, process, binary


@pytest.mark.parametrize('strategy,options', [
    ('cluster', {}), ('spread', {'SpreadLevel': 'rack'}),
    ('spread', {'SpreadLevel': 'host'}), ('partition', {'PartitionCount': 7}),
    ('precision-time', {}),
])
def test_lifecycle_tags_filters_and_restart(api, emulator, name, strategy, options):
    client, process, binary = api
    ec2 = client()
    group = ec2.create_placement_group(GroupName=name, Strategy=strategy, **options,
        TagSpecifications=[{'ResourceType': 'placement-group', 'Tags': [{'Key': 'Owner', 'Value': 'team'}]}])['PlacementGroup']
    gid = group['GroupId']
    assert gid.startswith('pg-')
    assert group['GroupArn'] == f'arn:aws:ec2:us-east-1:123456789012:placement-group/{gid}'
    assert group['State'] == 'available' and group['Strategy'] == strategy
    for key, value in options.items():
        assert group[key] == value
    assert ec2.describe_placement_groups(GroupNames=[name])['PlacementGroups'] == [group]
    assert ec2.describe_placement_groups(GroupIds=[gid, gid])['PlacementGroups'] == [group]
    filters = [('group-name', name[:-1] + '?'), ('group-arn', group['GroupArn']),
               ('state', 'available'), ('strategy', strategy), ('tag-key', 'Owner'), ('tag:Owner', 'team')]
    if strategy == 'spread':
        filters.append(('spread-level', options['SpreadLevel']))
    for key, value in filters:
        assert ec2.describe_placement_groups(Filters=[{'Name': key, 'Values': [value]}])['PlacementGroups'] == [group]
    assert ec2.describe_placement_groups(Filters=[{'Name': 'group-name', 'Values': [name]},
        {'Name': 'tag:Owner', 'Values': ['other']}])['PlacementGroups'] == []
    ec2.create_tags(Resources=[gid], Tags=[{'Key': 'Owner', 'Value': 'new'}])
    assert ec2.describe_tags(Filters=[{'Name': 'resource-id', 'Values': [gid]}])['Tags'] == [
        {'Key': 'Owner', 'Value': 'new', 'ResourceId': gid, 'ResourceType': 'placement-group'}]
    process.terminate()
    process.wait(timeout=10)
    emulator(executable=binary)
    assert ec2.describe_placement_groups(GroupIds=[gid])['PlacementGroups'][0]['Tags'] == [{'Key': 'Owner', 'Value': 'new'}]
    ec2.delete_tags(Resources=[gid], Tags=[{'Key': 'Owner'}])
    assert ec2.describe_placement_groups(GroupIds=[gid])['PlacementGroups'][0]['Tags'] == []
    ec2.delete_placement_group(GroupName=name)
    assert ec2.describe_placement_groups()['PlacementGroups'] == []
    with pytest.raises(ClientError) as error:
        ec2.describe_placement_groups(GroupIds=[gid])
    assert error.value.response['Error']['Code'] == 'InvalidPlacementGroup.Unknown'
    with pytest.raises(ClientError) as error:
        ec2.delete_placement_group(GroupName=name)
    assert error.value.response['Error']['Code'] == 'InvalidPlacementGroup.Unknown'


def test_duplicate_names_and_scope(api, name):
    client, _, _ = api
    ec2 = client()

    def create(_):
        try:
            return ec2.create_placement_group(GroupName=name, Strategy='cluster')['PlacementGroup']
        except ClientError as error:
            assert error.response['Error']['Code'] == 'InvalidPlacementGroup.Duplicate'

    with ThreadPoolExecutor(max_workers=6) as pool:
        groups = [group for group in pool.map(create, range(6)) if group]
    assert len(groups) == 1
    for other in [client(account='999999999999'), client(region='us-west-2')]:
        assert other.describe_placement_groups()['PlacementGroups'] == []
        with pytest.raises(ClientError):
            other.describe_placement_groups(GroupIds=[groups[0]['GroupId']])
        other.create_placement_group(GroupName=name, Strategy='partition')
        assert other.describe_placement_groups(GroupNames=[name])['PlacementGroups'][0]['PartitionCount'] == 2
        other.delete_placement_group(GroupName=name)
    assert ec2.describe_placement_groups(GroupNames=[name])['PlacementGroups'] == groups


def test_invalid_creates_are_atomic_and_parent_cannot_be_deleted(api, name):
    client, _, _ = api
    ec2 = client()
    for options in [dict(Strategy='invalid'), dict(Strategy='cluster', PartitionCount=2),
                    dict(Strategy='partition', PartitionCount=0), dict(Strategy='partition', PartitionCount=8),
                    dict(Strategy='spread', SpreadLevel='invalid'), dict(Strategy='cluster', SpreadLevel='rack'),
                    dict(Strategy='partition', ParentGroupId='pg-00000000000000000'),
                    dict(Strategy='cluster', TagSpecifications=[{'ResourceType': 'vpc', 'Tags': [{'Key': 'k', 'Value': 'v'}]}])]:
        with pytest.raises(ClientError) as error:
            ec2.create_placement_group(GroupName=name, **options)
        assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    for invalid in ['λ', 'x' * 256]:
        with pytest.raises(ClientError):
            ec2.create_placement_group(GroupName=invalid, Strategy='cluster')
    assert ec2.describe_placement_groups()['PlacementGroups'] == []
    parent = ec2.create_placement_group(GroupName=name, Strategy='precision-time')['PlacementGroup']
    child = ec2.create_placement_group(GroupName=name + '-child', Strategy='cluster', ParentGroupId=parent['GroupId'])['PlacementGroup']
    assert child['ParentGroupId'] == parent['GroupId']
    with pytest.raises(ClientError) as error:
        ec2.delete_placement_group(GroupName=name)
    assert error.value.response['Error']['Code'] == 'InvalidPlacementGroup.InUse'
    assert ec2.describe_placement_groups(GroupNames=[name], GroupIds=[child['GroupId']])['PlacementGroups'] == []
    with pytest.raises(ClientError):
        ec2.describe_placement_groups(GroupNames=['absent'], GroupIds=[parent['GroupId']])
    with pytest.raises(ClientError):
        ec2.describe_placement_groups(Filters=[{'Name': 'unsupported', 'Values': ['x']}])
    ec2.delete_placement_group(GroupName=name + '-child')
    ec2.delete_placement_group(GroupName=name)
