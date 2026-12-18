"""Instance properties expose uploaded metadata and scope filters and cursors."""
from test_launch_templates import error
from test_ssm import client
from test_ssm_instances import upload
from test_ssm_inventory import STAMP


def ids(api, **kwargs):
    return [row['InstanceId'] for row in
            api.describe_instance_properties(**kwargs)['InstanceProperties']]


def test_instance_properties_metadata_tags_and_scope(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    node = 'i-0123456789abcdef0'
    managed = 'mi-0123456789abcdef0'
    upload(api, node, tags=[('Name', 'worker'), ('Team', 'blue')])
    upload(api, managed, platform='Windows', tags=[('Team', 'red')])
    api.put_inventory(InstanceId=node, Items=[dict(
        TypeName='AWS:InstanceInformation', SchemaVersion='1.0', CaptureTime=STAMP,
        Content=[dict(InstanceId='i-00000000000000000', AgentVersion='3.3.1',
                      PlatformType='Linux', PlatformName='Example OS',
                      PlatformVersion='1', IpAddress='192.0.2.1',
                      ComputerName='worker.example', Architecture='arm64',
                      SourceId=node, SourceType='AWS::EC2::Instance',
                      SourceLocation='us-east-1', AvailabilityZone='us-east-1a',
                      PingStatus='Online')])])
    rows = api.describe_instance_properties()['InstanceProperties']
    assert rows[0] == dict(
        InstanceId=node, Name='worker', AgentVersion='3.3.1', PlatformType='Linux',
        PlatformName='Example OS', PlatformVersion='1', IPAddress='192.0.2.1',
        ComputerName='worker.example', ResourceType='EC2Instance', Architecture='arm64',
        SourceId=node, SourceType='AWS::EC2::Instance', SourceLocation='us-east-1',
        AvailabilityZone='us-east-1a')
    assert rows[1]['ResourceType'] == 'ManagedInstance'
    assert 'Name' not in rows[1]
    assert len(rows) == 2
    for other in [client(endpoint, account='111111111111'),
                  client(endpoint, region='eu-west-1')]:
        assert ids(other) == []
    process.terminate()
    process.wait(timeout=12)
    emulator()
    assert api.describe_instance_properties()['InstanceProperties'] == rows


def test_instance_properties_legacy_and_operator_filters(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    expected = [f'i-{i:017x}' for i in range(3)]
    for index, node in enumerate(expected):
        upload(api, node, platform='Windows' if index == 2 else 'Linux',
               tags=[('Team', 'red' if index == 2 else 'blue')])
    assert ids(api, InstancePropertyFilterList=[
        dict(key='PlatformTypes', valueSet=['Linux'])]) == expected[:2]
    assert ids(api, InstancePropertyFilterList=[
        dict(key='InstanceIds', valueSet=[expected[0], expected[2]])]) == [expected[0], expected[2]]
    assert ids(api, FiltersWithOperator=[
        dict(Key='PlatformTypes', Values=['Windows'], Operator='NotEqual')]) == expected[:2]
    assert ids(api, FiltersWithOperator=[
        dict(Key='InstanceIds', Values=[expected[1]], Operator='Equal')]) == expected[1:2]
    assert ids(api, FiltersWithOperator=[
        dict(Key='tag:Team', Values=['blue'], Operator='Equal')]) == expected[:2]
    assert ids(api, FiltersWithOperator=[
        dict(Key='tag:Team', Values=['blue'], Operator='NotEqual')]) == expected[2:]
    assert ids(api, FiltersWithOperator=[
        dict(Key='AgentVersion', Values=['3.3'], Operator='BeginWith')]) == expected
    for node, version in zip(expected, ['3.9.0', '3.10.0', '3.11.0']):
        api.put_inventory(InstanceId=node, Items=[dict(
            TypeName='AWS:InstanceInformation', SchemaVersion='1.0', CaptureTime=STAMP,
            Content=[dict(AgentVersion=version, PlatformType='Linux')])])
    assert ids(api, FiltersWithOperator=[
        dict(Key='AgentVersion', Values=['3.9.0'], Operator='GreaterThan')]) == expected[1:]
    assert ids(api, FiltersWithOperator=[
        dict(Key='AgentVersion', Values=['3.10.0'], Operator='LessThan')]) == expected[:1]


def test_instance_properties_pagination_scope(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    expected = [f'i-{i:017x}' for i in range(12)]
    for node in expected:
        upload(api, node)
    filters = [dict(Key='PlatformTypes', Values=['Linux'], Operator='Equal')]
    first = api.describe_instance_properties(MaxResults=5, FiltersWithOperator=filters)
    assert [row['InstanceId'] for row in first['InstanceProperties']] == expected[:5]
    second = api.describe_instance_properties(MaxResults=5, FiltersWithOperator=filters,
                                             NextToken=first['NextToken'])
    assert [row['InstanceId'] for row in second['InstanceProperties']] == expected[5:10]
    last = api.describe_instance_properties(MaxResults=5, FiltersWithOperator=filters,
                                           NextToken=second['NextToken'])
    assert [row['InstanceId'] for row in last['InstanceProperties']] == expected[10:]
    assert 'NextToken' not in last
    error('InvalidNextToken', api.describe_instance_properties, NextToken=first['NextToken'])
    for other in [client(endpoint, account='111111111111'),
                  client(endpoint, region='eu-west-1')]:
        error('InvalidNextToken', other.describe_instance_properties,
              FiltersWithOperator=filters, NextToken=first['NextToken'])
    error('InvalidNextToken', api.describe_instance_information, NextToken=first['NextToken'])


def test_instance_properties_filter_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    error('ValidationException', api.describe_instance_properties,
          InstancePropertyFilterList=[dict(key='PlatformTypes', valueSet=['Linux'])],
          FiltersWithOperator=[dict(Key='PlatformTypes', Values=['Linux'])])
    for filters in [dict(InstancePropertyFilterList=[dict(key='Unknown', valueSet=['x'])]),
                    dict(FiltersWithOperator=[dict(Key='Unknown', Values=['x'])])]:
        error('InvalidFilterKey', api.describe_instance_properties, **filters)
    error('InvalidInstancePropertyFilterValue', api.describe_instance_properties,
          FiltersWithOperator=[dict(Key='PlatformTypes', Values=['Other'])])
    error('InvalidInstancePropertyFilterValue', api.describe_instance_properties,
          FiltersWithOperator=[dict(Key='AgentVersion', Values=['3.3.1'], Operator='Contains')])
    for filters in [dict(InstancePropertyFilterList=[dict(key='InstanceIds', valueSet=['bad-id'])]),
                    dict(FiltersWithOperator=[dict(Key='InstanceIds', Values=['bad-id'])])]:
        error('InvalidInstanceId', api.describe_instance_properties, **filters)
