"""Resolver query log configuration and VPC association SDK lifecycles."""
from test_rds import client, error


GROUP = '/aws/route53resolver/queries'
ARN = 'arn:aws:logs:us-east-1:000000000000:log-group:' + GROUP


def create(api, name='queries', **values):
    request = dict(Name=name, CreatorRequestId=name, DestinationArn=ARN)
    request.update(values)
    return api.create_resolver_query_log_config(**request)['ResolverQueryLogConfig']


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
