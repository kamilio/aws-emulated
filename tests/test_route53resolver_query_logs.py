"""Resolver query log configuration and VPC association SDK lifecycles."""
import pytest

from test_discovered_logs import services, until, events
from test_rds import client, error
from test_route53resolver_dns import authority, rule, rpc
from test_route53_dns import values


GROUP = '/aws/route53resolver/queries'
ARN = 'arn:aws:logs:us-east-1:000000000000:log-group:' + GROUP
ROLE = 'arn:aws:iam::000000000000:role/firehose'


@pytest.mark.parametrize('destination_type', ['logs', 's3', 'firehose'])
def test_standalone_query_delivery_restart_disassociation_and_outage(services, authority, destination_type):
    import gzip
    import json
    import time
    import sqlite3

    _, ec2_endpoint, _ = services('ec2')
    destination_process, destination_endpoint, _ = services(destination_type)
    bucket = 'standalone-resolver-queries'
    if destination_type == 'logs':
        logs = client(destination_endpoint, 'logs')
        logs.create_log_group(logGroupName=GROUP)
        destination = ARN
    else:
        s3_endpoint = destination_endpoint
        if destination_type == 'firehose':
            _, s3_endpoint, _ = services('s3')
        s3 = client(s3_endpoint, 's3')
        s3.create_bucket(Bucket=bucket)
        destination = 'arn:aws:s3:::' + bucket
        if destination_type == 'firehose':
            destination = client(destination_endpoint, 'firehose').create_delivery_stream(
                DeliveryStreamName='resolver-queries', DeliveryStreamType='DirectPut',
                ExtendedS3DestinationConfiguration={
                    'RoleARN': ROLE, 'BucketARN': destination,
                    'BufferingHints': {'IntervalInSeconds': 1, 'SizeInMBs': 1},
                    'CompressionFormat': 'UNCOMPRESSED'})['DeliveryStreamARN']

    source, endpoint, database = services('route53resolver')
    api = client(endpoint, 'route53resolver')
    vpc = client(ec2_endpoint, 'ec2').create_vpc(CidrBlock='10.97.0.0/16')['Vpc']['VpcId']
    target = authority()
    rule(api, vpc, 'logged.internal', [target['target']])
    config = create(api, DestinationArn=destination)
    api.associate_resolver_query_log_config(ResolverQueryLogConfigId=config['Id'], ResourceId=vpc)

    def query(name):
        response, reply = rpc(endpoint, vpc, name + '.logged.internal')
        assert response.status_code == 200
        assert values(reply) == {'192.0.2.42'}
        assert (name + '.logged.internal.', False) in target['queries']

    def received():
        if destination_type == 'logs':
            return [json.loads(event['message']) for event in events(logs, GROUP)]
        records = []
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket):
            for obj in page.get('Contents', []):
                data = s3.get_object(Bucket=bucket, Key=obj['Key'])['Body'].read()
                if destination_type == 's3':
                    assert obj['Key'].startswith('AWSLogs/000000000000/vpcdnsquerylogs/' + vpc + '/')
                    assert data.startswith(b'\x1f\x8b')
                    data = gzip.decompress(data)
                records.extend(json.loads(line) for line in data.splitlines() if line)
        return records

    def delivered(name):
        records = until(lambda: [record for record in received()
                                if record['query_name'] == name + '.logged.internal.'])
        for record in records:
            assert record['account_id'] == '000000000000'
            assert record['region'] == 'us-east-1' and record['vpc_id'] == vpc
            assert record['query_type'] == 'A' and record['query_class'] == 'IN'
            assert record['rcode'] == 'NOERROR' and record['transport'] == 'UDP'
            assert record['query_timestamp']
            assert record['answers'] == [{'Rdata': '192.0.2.42', 'Type': 'A', 'Class': 'IN'}]

    query('before-restart')
    delivered('before-restart')
    source.kill()
    source.wait(timeout=10)
    source, endpoint, database = services('route53resolver')
    api = client(endpoint, 'route53resolver')
    query('after-restart')
    delivered('after-restart')

    api.disassociate_resolver_query_log_config(ResolverQueryLogConfigId=config['Id'], ResourceId=vpc)
    query('disassociated')
    api.associate_resolver_query_log_config(ResolverQueryLogConfigId=config['Id'], ResourceId=vpc)
    query('reassociated')
    delivered('reassociated')
    time.sleep(1.3)
    assert not any(record['query_name'] == 'disassociated.logged.internal.' for record in received())

    destination_process.kill()
    destination_process.wait(timeout=10)
    query('during-outage')
    if destination_type == 's3':
        # Wait for a failed upload attempt, then append another event before restart.
        def pending_key():
            with sqlite3.connect(database) as db:
                return db.execute('SELECT object_key FROM resolver_query_uploads').fetchone()
        key, = until(pending_key)
        query('later')
    # Accepted query records must survive a Resolver crash while the target is down.
    source.kill()
    source.wait(timeout=10)
    _, endpoint, _ = services('route53resolver')
    _, destination_endpoint, _ = services(destination_type)
    if destination_type == 'logs':
        logs = client(destination_endpoint, 'logs')
    elif destination_type == 's3':
        s3 = client(destination_endpoint, 's3')
    delivered('during-outage')
    if destination_type == 's3':
        delivered('later')
        original = s3.get_object(Bucket=bucket, Key=key)['Body'].read()
        assert json.loads(gzip.decompress(original))['query_name'] == 'during-outage.logged.internal.'
    query('after-outage')
    delivered('after-outage')


def create(api, name='queries', **values):
    request = dict(Name=name, CreatorRequestId=name, DestinationArn=ARN)
    request.update(values)
    return api.create_resolver_query_log_config(**request)['ResolverQueryLogConfig']


@pytest.mark.parametrize('destination_type', ['s3', 'firehose'])
def test_query_log_s3_firehose_lifecycle_restart_and_delete(emulator, destination_type):
    process, endpoint, _ = emulator()
    api, s3 = client(endpoint, 'route53resolver'), client(endpoint, 's3')
    bucket = 'resolver-query-logs'
    s3.create_bucket(Bucket=bucket)
    destination = 'arn:aws:s3:::' + bucket
    if destination_type == 'firehose':
        destination = client(endpoint, 'firehose').create_delivery_stream(
            DeliveryStreamName='resolver-queries', DeliveryStreamType='DirectPut',
            ExtendedS3DestinationConfiguration={'RoleARN': ROLE, 'BucketARN': destination})['DeliveryStreamARN']
    config = create(api, DestinationArn=destination, Tags=[{'Key': 'Destination', 'Value': destination_type}])
    identifier = config['Id']
    assert config['DestinationArn'] == destination and config['Status'] == 'CREATED'
    assert create(api, DestinationArn=destination, Tags=[{'Key': 'Destination', 'Value': destination_type}]) == config
    assert api.list_resolver_query_log_configs()['ResolverQueryLogConfigs'] == [config]
    vpc = client(endpoint, 'ec2').create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    association = api.associate_resolver_query_log_config(
        ResolverQueryLogConfigId=identifier, ResourceId=vpc)['ResolverQueryLogConfigAssociation']
    assert association['Status'] == 'ACTIVE' and association['Error'] == 'NONE'
    api.tag_resource(ResourceArn=config['Arn'], Tags=[{'Key': 'Destination', 'Value': 'retained'}])
    error('InvalidRequestException', api.delete_resolver_query_log_config, ResolverQueryLogConfigId=identifier)

    process.kill()
    process.wait(timeout=10)
    process, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    assert api.get_resolver_query_log_config(ResolverQueryLogConfigId=identifier)['ResolverQueryLogConfig'] == dict(config, AssociationCount=1)
    assert api.list_resolver_query_log_config_associations()['ResolverQueryLogConfigAssociations'] == [association]
    assert api.list_tags_for_resource(ResourceArn=config['Arn'])['Tags'] == [{'Key': 'Destination', 'Value': 'retained'}]
    api.disassociate_resolver_query_log_config(ResolverQueryLogConfigId=identifier, ResourceId=vpc)
    assert api.delete_resolver_query_log_config(ResolverQueryLogConfigId=identifier)['ResolverQueryLogConfig']['Status'] == 'DELETING'
    error('ResourceNotFoundException', api.get_resolver_query_log_config, ResolverQueryLogConfigId=identifier)
    client(endpoint, 's3').head_bucket(Bucket=bucket)
    if destination_type == 'firehose':
        stream = client(endpoint, 'firehose').describe_delivery_stream(DeliveryStreamName='resolver-queries')['DeliveryStreamDescription']
        assert stream['DeliveryStreamARN'] == destination and stream['DeliveryStreamType'] == 'DirectPut'
    process.kill()
    process.wait(timeout=10)
    _, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    assert api.list_resolver_query_log_configs()['ResolverQueryLogConfigs'] == []
    assert api.list_resolver_query_log_config_associations()['ResolverQueryLogConfigAssociations'] == []


def test_query_log_s3_firehose_destination_validation(emulator):
    _, endpoint, _ = emulator()
    api, s3, firehose = [client(endpoint, service) for service in ('route53resolver', 's3', 'firehose')]
    bucket_arn = 'arn:aws:s3:::resolver-query-logs'
    stream_arn = 'arn:aws:firehose:us-east-1:000000000000:deliverystream/resolver-queries'
    for destination, code in [(bucket_arn, 'ResourceNotFoundException'), (stream_arn, 'ResourceNotFoundException')]:
        error(code, api.create_resolver_query_log_config,
            Name='queries', CreatorRequestId='queries', DestinationArn=destination)
    s3.create_bucket(Bucket='resolver-query-logs')
    firehose.create_delivery_stream(DeliveryStreamName='resolver-queries', DeliveryStreamType='DirectPut',
        ExtendedS3DestinationConfiguration={'RoleARN': ROLE, 'BucketARN': bucket_arn})
    for destination in [bucket_arn + '/prefix', bucket_arn.replace('s3:::', 's3:us-east-1::'),
                        bucket_arn.replace('s3:::', 's3::000000000000:'), stream_arn + '/extra',
                        stream_arn.replace('deliverystream/', 'stream/')]:
        error('InvalidParameterException', api.create_resolver_query_log_config,
            Name='queries', CreatorRequestId='queries', DestinationArn=destination)
    for scope, values in [('account', {'account': '111122223333'}), ('region', {'region': 'eu-west-1'})]:
        foreign_bucket = 'resolver-query-logs-' + scope
        foreign_s3 = client(endpoint, 's3', **values)
        bucket_config = {'CreateBucketConfiguration': {'LocationConstraint': 'eu-west-1'}} if scope == 'region' else {}
        foreign_s3.create_bucket(Bucket=foreign_bucket, **bucket_config)
        foreign_bucket_arn = 'arn:aws:s3:::' + foreign_bucket
        foreign_role = ROLE.replace('000000000000', values.get('account', '000000000000'))
        foreign_stream = client(endpoint, 'firehose', **values).create_delivery_stream(
            DeliveryStreamName='resolver-queries', DeliveryStreamType='DirectPut',
            ExtendedS3DestinationConfiguration={'RoleARN': foreign_role, 'BucketARN': foreign_bucket_arn})['DeliveryStreamARN']
        for destination, code in [(foreign_bucket_arn, 'AccessDeniedException'), (foreign_stream, 'InvalidParameterException')]:
            error(code, api.create_resolver_query_log_config,
                Name='queries', CreatorRequestId='queries', DestinationArn=destination)

    kinesis = client(endpoint, 'kinesis')
    kinesis.create_stream(StreamName='resolver-source', ShardCount=1)
    source = kinesis.describe_stream_summary(StreamName='resolver-source')['StreamDescriptionSummary']['StreamARN']
    sourced = firehose.create_delivery_stream(
        DeliveryStreamName='resolver-sourced', DeliveryStreamType='KinesisStreamAsSource',
        KinesisStreamSourceConfiguration={'KinesisStreamARN': source, 'RoleARN': ROLE},
        ExtendedS3DestinationConfiguration={'RoleARN': ROLE, 'BucketARN': bucket_arn})['DeliveryStreamARN']
    error('InvalidParameterException', api.create_resolver_query_log_config,
        Name='queries', CreatorRequestId='queries', DestinationArn=sourced)
    assert api.list_resolver_query_log_configs()['ResolverQueryLogConfigs'] == []
    assert create(api, DestinationArn=bucket_arn)['DestinationArn'] == bucket_arn
    assert create(api, name='firehose', DestinationArn=stream_arn)['DestinationArn'] == stream_arn


def test_query_log_lifecycle_tags_restart_and_delete(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    logs, ec2 = client(endpoint, 'logs'), client(endpoint, 'ec2')
    logs.create_log_group(logGroupName=GROUP)
    vpc = ec2.create_vpc(CidrBlock='10.89.0.0/16')['Vpc']['VpcId']
    config = create(api, Tags=[{'Key': 'Environment', 'Value': 'dev'}])
    identifier, arn = config['Id'], config['Arn']
    assert identifier.startswith('rqlc-')
    assert arn == 'arn:aws:route53resolver:us-east-1:000000000000:resolver-query-log-config/' + identifier
    assert config['Name'] == 'queries' and config['CreatorRequestId'] == 'queries'
    assert config['DestinationArn'] == ARN and config['OwnerId'] == '000000000000'
    assert config['Status'] == 'CREATED' and config['ShareStatus'] == 'NOT_SHARED'
    assert config['AssociationCount'] == 0 and config['CreationTime']
    assert 'Tags' not in config
    assert api.get_resolver_query_log_config(ResolverQueryLogConfigId=identifier)['ResolverQueryLogConfig'] == config
    assert create(api, Tags=[{'Key': 'Environment', 'Value': 'dev'}]) == config
    error('ResourceExistsException', api.create_resolver_query_log_config,
        Name='changed', CreatorRequestId='queries', DestinationArn=ARN)
    api.tag_resource(ResourceArn=arn, Tags=[{'Key': 'Owner', 'Value': 'local'}])
    api.untag_resource(ResourceArn=arn, TagKeys=['Environment'])
    assert api.list_tags_for_resource(ResourceArn=arn)['Tags'] == [{'Key': 'Owner', 'Value': 'local'}]

    association = api.associate_resolver_query_log_config(
        ResolverQueryLogConfigId=identifier, ResourceId=vpc)['ResolverQueryLogConfigAssociation']
    assert association['Id'].startswith('rqlca-')
    assert association['ResolverQueryLogConfigId'] == identifier
    assert association['ResourceId'] == vpc and association['Status'] == 'ACTIVE'
    assert association['Error'] == 'NONE'
    assert association['CreationTime']
    assert api.get_resolver_query_log_config_association(
        ResolverQueryLogConfigAssociationId=association['Id'])['ResolverQueryLogConfigAssociation'] == association
    assert api.list_resolver_query_log_config_associations()['ResolverQueryLogConfigAssociations'] == [association]
    associated = api.get_resolver_query_log_config(ResolverQueryLogConfigId=identifier)['ResolverQueryLogConfig']
    assert associated == dict(config, AssociationCount=1)
    error('InvalidRequestException', api.delete_resolver_query_log_config, ResolverQueryLogConfigId=identifier)

    process.kill()
    process.wait(timeout=10)
    process, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    ec2, logs = client(endpoint, 'ec2'), client(endpoint, 'logs')
    assert api.get_resolver_query_log_config(ResolverQueryLogConfigId=identifier)['ResolverQueryLogConfig'] == associated
    assert api.get_resolver_query_log_config_association(
        ResolverQueryLogConfigAssociationId=association['Id'])['ResolverQueryLogConfigAssociation'] == association
    assert api.list_tags_for_resource(ResourceArn=arn)['Tags'] == [{'Key': 'Owner', 'Value': 'local'}]
    removed = api.disassociate_resolver_query_log_config(
        ResolverQueryLogConfigId=identifier, ResourceId=vpc)['ResolverQueryLogConfigAssociation']
    assert removed['Id'] == association['Id'] and removed['Status'] == 'DELETING'
    assert api.list_resolver_query_log_config_associations()['ResolverQueryLogConfigAssociations'] == []
    error('ResourceNotFoundException', api.get_resolver_query_log_config_association,
        ResolverQueryLogConfigAssociationId=association['Id'])
    error('ResourceNotFoundException', api.disassociate_resolver_query_log_config,
        ResolverQueryLogConfigId=identifier, ResourceId=vpc)
    assert api.get_resolver_query_log_config(ResolverQueryLogConfigId=identifier)['ResolverQueryLogConfig']['AssociationCount'] == 0
    deleted = api.delete_resolver_query_log_config(ResolverQueryLogConfigId=identifier)['ResolverQueryLogConfig']
    assert deleted['Id'] == identifier and deleted['Status'] == 'DELETING'
    error('ResourceNotFoundException', api.get_resolver_query_log_config, ResolverQueryLogConfigId=identifier)
    error('ResourceNotFoundException', api.delete_resolver_query_log_config, ResolverQueryLogConfigId=identifier)
    error('ResourceNotFoundException', api.list_tags_for_resource, ResourceArn=arn)
    assert logs.describe_log_groups(logGroupNamePrefix=GROUP)['logGroups'][0]['logGroupName'] == GROUP
    assert ec2.describe_vpcs(VpcIds=[vpc])['Vpcs'][0]['VpcId'] == vpc
    process.kill()
    process.wait(timeout=10)
    _, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    assert api.list_resolver_query_log_configs()['ResolverQueryLogConfigs'] == []
    assert api.list_resolver_query_log_config_associations()['ResolverQueryLogConfigAssociations'] == []


def test_query_log_pagination_filters_and_scope(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    logs, ec2 = client(endpoint, 'logs'), client(endpoint, 'ec2')
    logs.create_log_group(logGroupName=GROUP)
    configs = [create(api, name) for name in ('first', 'second', 'third')]
    vpcs = [ec2.create_vpc(CidrBlock=f'10.{90 + i}.0.0/16')['Vpc']['VpcId'] for i in range(3)]
    associations = [api.associate_resolver_query_log_config(
        ResolverQueryLogConfigId=configs[0]['Id'], ResourceId=vpc)['ResolverQueryLogConfigAssociation'] for vpc in vpcs]
    # Two configurations have the same count. The cursor must retain both.
    by_count = api.list_resolver_query_log_configs(SortBy='AssociationCount', MaxResults=1)
    remaining = api.list_resolver_query_log_configs(SortBy='AssociationCount', NextToken=by_count['NextToken'])
    ordered = by_count['ResolverQueryLogConfigs'] + remaining['ResolverQueryLogConfigs']
    assert [c['AssociationCount'] for c in ordered] == [0, 0, 3]
    assert len({c['Id'] for c in ordered}) == 3
    first = api.list_resolver_query_log_configs(MaxResults=1)
    descending = api.list_resolver_query_log_configs(MaxResults=1, SortBy='Name', SortOrder='DESCENDING')
    assert descending['ResolverQueryLogConfigs'][0]['Name'] == 'third'
    first_associations = api.list_resolver_query_log_config_associations(MaxResults=1)
    for other in [client(endpoint, 'route53resolver', account='111122223333'),
                  client(endpoint, 'route53resolver', region='eu-west-1')]:
        assert other.list_resolver_query_log_configs()['ResolverQueryLogConfigs'] == []
        assert other.list_resolver_query_log_config_associations()['ResolverQueryLogConfigAssociations'] == []
        error('ResourceNotFoundException', other.get_resolver_query_log_config, ResolverQueryLogConfigId=configs[0]['Id'])
        error('ResourceNotFoundException', other.delete_resolver_query_log_config, ResolverQueryLogConfigId=configs[0]['Id'])
        error('InvalidParameterException', other.associate_resolver_query_log_config,
            ResolverQueryLogConfigId=configs[0]['Id'], ResourceId=vpcs[0])
        error('ResourceNotFoundException', other.get_resolver_query_log_config_association,
            ResolverQueryLogConfigAssociationId=associations[0]['Id'])
        error('ResourceNotFoundException', other.disassociate_resolver_query_log_config,
            ResolverQueryLogConfigId=configs[0]['Id'], ResourceId=vpcs[0])
        error('ResourceNotFoundException', other.list_tags_for_resource, ResourceArn=configs[0]['Arn'])
        error('InvalidNextTokenException', other.list_resolver_query_log_configs, NextToken=first['NextToken'])
        error('InvalidNextTokenException', other.list_resolver_query_log_config_associations,
            NextToken=first_associations['NextToken'])
    assert api.list_resolver_query_log_configs(Filters=[{'Name': 'Name', 'Values': ['second']}])['ResolverQueryLogConfigs'] == configs[1:2]
    assert api.list_resolver_query_log_config_associations(
        Filters=[{'Name': 'ResourceId', 'Values': [vpcs[1]]}])['ResolverQueryLogConfigAssociations'] == associations[1:2]
    assert api.list_resolver_query_log_config_associations(
        Filters=[{'Name': 'ResolverQueryLogConfigId', 'Values': [configs[1]['Id']]}])['ResolverQueryLogConfigAssociations'] == []
    error('InvalidNextTokenException', api.list_resolver_query_log_configs,
        NextToken=first['NextToken'], Filters=[{'Name': 'Name', 'Values': ['second']}])
    error('InvalidNextTokenException', api.list_resolver_query_log_config_associations, NextToken=first['NextToken'])
    process.kill()
    process.wait(timeout=10)
    _, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    last = api.list_resolver_query_log_configs(NextToken=first['NextToken'])
    descending_last = api.list_resolver_query_log_configs(
        NextToken=descending['NextToken'], SortBy='Name', SortOrder='DESCENDING')
    assert [row['Name'] for row in descending_last['ResolverQueryLogConfigs']] == ['second', 'first']
    assert 'NextToken' not in descending_last
    last_associations = api.list_resolver_query_log_config_associations(NextToken=first_associations['NextToken'])
    assert 'NextToken' not in last and 'NextToken' not in last_associations
    configs[0]['AssociationCount'] = 3
    assert first['ResolverQueryLogConfigs'] + last['ResolverQueryLogConfigs'] == sorted(configs, key=lambda row: row['Id'])
    assert first_associations['ResolverQueryLogConfigAssociations'] + last_associations['ResolverQueryLogConfigAssociations'] == sorted(associations, key=lambda row: row['Id'])


def test_query_log_destination_and_vpc_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    logs, ec2 = client(endpoint, 'logs'), client(endpoint, 'ec2')
    error('ResourceNotFoundException', api.create_resolver_query_log_config,
        Name='missing', CreatorRequestId='missing', DestinationArn=ARN)
    assert api.list_resolver_query_log_configs()['ResolverQueryLogConfigs'] == []
    logs.create_log_group(logGroupName=GROUP)
    for destination in [ARN.replace('us-east-1', 'eu-west-1'),
                        ARN.replace('000000000000', '111122223333')]:
        error('InvalidParameterException', api.create_resolver_query_log_config,
            Name='invalid', CreatorRequestId='invalid', DestinationArn=destination)
    config = create(api)
    for values in [dict(region='eu-west-1'), dict(account='111122223333')]:
        foreign = client(endpoint, 'ec2', **values).create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
        error('InvalidParameterException', api.associate_resolver_query_log_config,
            ResolverQueryLogConfigId=config['Id'], ResourceId=foreign)
    error('InvalidParameterException', api.associate_resolver_query_log_config,
        ResolverQueryLogConfigId=config['Id'], ResourceId='vpc-missing')
    assert api.list_resolver_query_log_config_associations()['ResolverQueryLogConfigAssociations'] == []
    assert api.get_resolver_query_log_config(ResolverQueryLogConfigId=config['Id'])['ResolverQueryLogConfig']['AssociationCount'] == 0
    vpc = ec2.create_vpc(CidrBlock='10.95.0.0/16')['Vpc']['VpcId']
    api.associate_resolver_query_log_config(ResolverQueryLogConfigId=config['Id'], ResourceId=vpc)
    error('ResourceExistsException', api.associate_resolver_query_log_config,
        ResolverQueryLogConfigId=config['Id'], ResourceId=vpc)
    second = create(api, 'second')
    error('ResourceExistsException', api.associate_resolver_query_log_config,
        ResolverQueryLogConfigId=second['Id'], ResourceId=vpc)
    assert api.get_resolver_query_log_config(ResolverQueryLogConfigId=second['Id'])['ResolverQueryLogConfig']['AssociationCount'] == 0


def test_query_log_s3_restart_drains_bounded_batches_and_isolates_missing_bucket(emulator):
    import gzip
    import json
    import sqlite3
    from test_firehose import objects

    process, endpoint, database = emulator()
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='healthy-resolver-output')
    process.kill()
    process.wait(timeout=10)
    # Seed a crash boundary after DNS acceptance and before the delivery tick.
    prefix = 'AWSLogs/000000000000/vpcdnsquerylogs/vpc-one/2026/01/02/'
    with sqlite3.connect(database) as db:
        db.executemany("""INSERT INTO resolver_query_batches(account,region,bucket,prefix,message)
                       VALUES ('000000000000','us-east-1',?,?,?)""",
                       [('absent-resolver-output', prefix, '{"query_name":"retry.test."}')] +
                       [('healthy-resolver-output', prefix, json.dumps({'query_name': f'{i}.test.'}))
                        for i in range(257)])
    emulator()
    keys = objects(s3, 'healthy-resolver-output', count=2)
    batches = []
    for item in keys:
        assert item['Key'].startswith(prefix)
        response = s3.get_object(Bucket='healthy-resolver-output', Key=item['Key'])
        batches.append([json.loads(line)['query_name']
                        for line in gzip.decompress(response['Body'].read()).splitlines()])
    assert sorted(map(len, batches)) == [1, 256]
    assert {name for batch in batches for name in batch} == {f'{i}.test.' for i in range(257)}
    s3.create_bucket(Bucket='absent-resolver-output')
    retry, = objects(s3, 'absent-resolver-output')
    data = s3.get_object(Bucket='absent-resolver-output', Key=retry['Key'])['Body'].read()
    assert json.loads(gzip.decompress(data)) == {'query_name': 'retry.test.'}
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM resolver_query_batches').fetchone() == (0,)


def test_resolver_remote_s3_lost_ack_preserves_key_and_batch(services, authority, tmp_path):
    import gzip
    import json
    from test_firehose_discovered_s3 import delayed_s3

    _, ec2_endpoint, _ = services('ec2')
    _, target, _ = services('s3')
    process, endpoint, _ = services('route53resolver')
    api = client(endpoint, 'route53resolver')
    s3 = client(target, 's3')
    bucket = 'resolver-ack'
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})
    vpc = client(ec2_endpoint, 'ec2').create_vpc(CidrBlock='10.98.0.0/16')['Vpc']['VpcId']
    rule(api, vpc, 'ack.internal', [authority()['target']])
    config = create(api, DestinationArn='arn:aws:s3:::' + bucket)
    api.associate_resolver_query_log_config(ResolverQueryLogConfigId=config['Id'], ResourceId=vpc)

    with delayed_s3(services, tmp_path, target, 'PUT') as (accepted, release):
        try:
            assert values(rpc(endpoint, vpc, 'first.ack.internal')[1]) == {'192.0.2.42'}
            assert accepted.wait(10)
            original, = s3.list_object_versions(Bucket=bucket)['Versions']
            assert values(rpc(endpoint, vpc, 'next.ack.internal')[1]) == {'192.0.2.42'}
            process.kill()
            process.wait(timeout=10)
        finally:
            release.set()
    services('route53resolver')
    until(lambda: len(s3.list_object_versions(Bucket=bucket)['Versions']) >= 3)
    versions = s3.list_object_versions(Bucket=bucket)['Versions']
    assert len(versions) == 3
    assert sum(item['Key'] == original['Key'] for item in versions) == 2
    for item in versions:
        body = s3.get_object(Bucket=bucket, Key=item['Key'], VersionId=item['VersionId'])['Body'].read()
        expected = 'first' if item['Key'] == original['Key'] else 'next'
        assert json.loads(gzip.decompress(body))['query_name'] == expected + '.ack.internal.'


def test_deferred_answer_cannot_follow_replaced_association(emulator):
    import dns.message
    import requests

    _, endpoint, _ = emulator()
    api = client(endpoint, 'route53resolver')
    logs = client(endpoint, 'logs')
    logs.create_log_group(logGroupName=GROUP)
    vpc = client(endpoint, 'ec2').create_vpc(CidrBlock='10.91.0.0/16')['Vpc']['VpcId']
    binding = dict(ResolverQueryLogConfigId=create(api)['Id'], ResourceId=vpc)
    api.associate_resolver_query_log_config(**binding)
    query = dns.message.make_query('private.internal.', 'A')
    answer = dns.message.make_response(query)

    with requests.Session() as http:
        http.trust_env = False

        def send(action, packet, **fields):
            response = http.post(endpoint, json=dict(VpcId=vpc, Packet=list(packet.to_wire()), **fields),
                                 headers={'x-amz-target': 'AwsEmulatedResolver.' + action,
                                          'authorization': 'AWS4-HMAC-SHA256 Credential=test/19700101/us-east-1/route53resolver/aws4_request, SignedHeaders=host, Signature=local'},
                                 timeout=5)
            response.raise_for_status()
            return response.json()

        first = send('ResolveVpcQuery', query, DeferLog=True)
        assert first['Packet'] is None
        api.disassociate_resolver_query_log_config(**binding)
        api.associate_resolver_query_log_config(**binding)
        current = send('ResolveVpcQuery', query, DeferLog=True)
        assert current['LogAssociationId'] != first['LogAssociationId']
        send('RecordVpcAnswer', answer, AssociationId=first['LogAssociationId'])
        assert not events(logs, GROUP)
        send('RecordVpcAnswer', answer, AssociationId=current['LogAssociationId'])
        assert len(events(logs, GROUP)) == 1
