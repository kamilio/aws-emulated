"""Dynamic resource groups query the same tags as native service APIs."""
import json

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import pytest


def client(service, endpoint, account='123456789012', region='us-east-1'):
    return boto3.client(service, endpoint_url=endpoint, aws_access_key_id=account,
                        aws_secret_access_key='test', region_name=region,
                        config=Config(retries={'max_attempts': 0}))


def query(value='dev', types=None):
    return {'Type': 'TAG_FILTERS_1_0', 'Query': json.dumps({'ResourceTypeFilters': types or ['AWS::SQS::Queue'], 'TagFilters': [{'Key': 'env', 'Values': [value]}]})}


def test_query_groups_follow_tags_update_restart_and_scope(emulator):
    process, endpoint, _ = emulator()
    groups = client('resource-groups', endpoint)
    sqs = client('sqs', endpoint)
    first = sqs.create_queue(QueueName='first', tags={'env': 'dev'})['QueueUrl']
    second = sqs.create_queue(QueueName='second', tags={'env': 'prod'})['QueueUrl']
    arn = groups.create_group(Name='dynamic', ResourceQuery=query(), Tags={'team': 'local'})['Group']['GroupArn']
    def members():
        result = groups.list_group_resources(Group=arn)
        assert result['Resources'] == [{'Identifier': r} for r in result['ResourceIdentifiers']]
        return [r['ResourceArn'].split(':')[-1] for r in result['ResourceIdentifiers']]
    assert members() == ['first']
    assert groups.search_resources(ResourceQuery=query())['ResourceIdentifiers'] == groups.list_group_resources(Group=arn)['ResourceIdentifiers']
    sqs.tag_queue(QueueUrl=second, Tags={'env': 'dev'})
    assert members() == ['first', 'second']
    sqs.untag_queue(QueueUrl=first, TagKeys=['env'])
    assert members() == ['second']
    groups.update_group_query(Group=arn, ResourceQuery=query('prod'))
    assert members() == []
    assert groups.get_group_query(Group=arn)['GroupQuery']['ResourceQuery'] == query('prod')
    sqs.tag_queue(QueueUrl=second, Tags={'env': 'prod'})
    process.kill(); process.wait(timeout=10); emulator()
    assert members() == ['second']
    assert groups.get_tags(Arn=arn)['Tags'] == {'team': 'local'}
    for other in [client('resource-groups', endpoint, region='us-west-2'), client('resource-groups', endpoint, account='999999999999')]:
        assert other.list_groups()['Groups'] == []
        assert other.search_resources(ResourceQuery=query('prod'))['ResourceIdentifiers'] == []
    sqs.delete_queue(QueueUrl=second)
    assert members() == []


def test_pagination_filters_and_query_token_scope(emulator):
    _, endpoint, _ = emulator()
    groups = client('resource-groups', endpoint); sqs = client('sqs', endpoint)
    for i in range(4):
        groups.create_group(Name=f'group-{i}', ResourceQuery=query(), Description=f'group {i}')
        sqs.create_queue(QueueName=f'queue-{i}', tags={'env': 'dev'})
    page = groups.list_groups(MaxResults=2)
    assert [g['Name'] for g in page['Groups']] == ['group-0', 'group-1']
    assert page['GroupIdentifiers'][0]['GroupName'] == 'group-0'
    groups.update_group(Group='group-2', Description='updated')
    remaining = groups.list_groups(NextToken=page['NextToken'])['Groups']
    assert [g['Name'] for g in remaining] == ['group-2', 'group-3']
    assert remaining[0]['Description'] == 'updated'
    with pytest.raises(ClientError, match='BadRequestException'):
        groups.list_groups(NextToken=page['NextToken'], Filters=[{'Name': 'resource-type', 'Values': ['AWS::SQS::Queue']}])
    assert len(groups.list_groups(Filters=[{'Name': 'resource-type', 'Values': ['AWS::SQS::Queue']}])['Groups']) == 4
    assert groups.list_groups(Filters=[{'Name': 'resource-type', 'Values': ['AWS::S3::Bucket']}])['Groups'] == []
    page = groups.search_resources(ResourceQuery=query(), MaxResults=2)
    assert len(page['ResourceIdentifiers']) == 2
    assert len(groups.search_resources(ResourceQuery=query(), NextToken=page['NextToken'])['ResourceIdentifiers']) == 2
    with pytest.raises(ClientError, match='BadRequestException'):
        groups.search_resources(ResourceQuery=query('prod'), NextToken=page['NextToken'])
    page = groups.list_group_resources(Group='group-0', MaxResults=1)
    with pytest.raises(ClientError, match='BadRequestException'):
        groups.list_group_resources(Group='group-1', NextToken=page['NextToken'])
    groups.update_group_query(Group='group-0', ResourceQuery=query('prod'))
    with pytest.raises(ClientError, match='BadRequestException'):
        groups.list_group_resources(Group='group-0', NextToken=page['NextToken'])


def test_pool_compatibility_and_invalid_queries(emulator):
    _, endpoint, _ = emulator(); groups = client('resource-groups', endpoint)
    configuration = [{'Type': 'AWS::EC2::CapacityReservationPool'}, {'Type': 'AWS::ResourceGroups::Generic', 'Parameters': [{'Name': 'allowed-resource-types', 'Values': ['AWS::EC2::CapacityReservation']}]}]
    groups.create_group(Name='pool', Configuration=configuration)
    assert groups.list_group_resources(Group='pool')['ResourceIdentifiers'] == []
    assert len(groups.list_groups(Filters=[{'Name': 'configuration-type', 'Values': ['AWS::EC2::CapacityReservationPool']}])['Groups']) == 1
    with pytest.raises(ClientError, match='BadRequestException'):
        groups.update_group_query(Group='pool', ResourceQuery=query())
    for invalid in [{'Type': 'TAG_FILTERS_1_0', 'Query': '['}, {'Type': 'CLOUDFORMATION_STACK_1_0', 'Query': '{}'}, query(types=['AWS::Unknown::Thing'])]:
        with pytest.raises(ClientError, match='BadRequestException'):
            groups.search_resources(ResourceQuery=invalid)
    groups.create_group(Name='query', ResourceQuery=query())
    with pytest.raises(ClientError, match='BadRequestException'):
        groups.put_group_configuration(Group='query', Configuration=configuration)
    with pytest.raises(ClientError, match='BadRequestException'):
        groups.group_resources(Group='query', ResourceArns=['arn:aws:ec2:us-east-1:123456789012:capacity-reservation/cr-0123456789abcdef0'])


from test_discovered_logs import services


def test_independent_query_owner_and_unavailable_catalog(services):
    import sqlite3
    owner, sqs_endpoint, _ = services('sqs')
    _, endpoint, database = services('resource-groups')
    groups = client('resource-groups', endpoint)
    sqs = client('sqs', sqs_endpoint)
    queue = sqs.create_queue(QueueName='independent', tags={'env': 'dev'})['QueueUrl']
    groups.create_group(Name='remote', ResourceQuery=query())
    assert len(groups.list_group_resources(Group='remote')['ResourceIdentifiers']) == 1
    sqs.tag_queue(QueueUrl=queue, Tags={'env': 'prod'})
    assert groups.list_group_resources(Group='remote')['ResourceIdentifiers'] == []
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT name FROM sqlite_master WHERE name='queues'").fetchone() is None
    owner.kill(); owner.wait(timeout=10)
    with pytest.raises(ClientError):
        groups.search_resources(ResourceQuery=query())
