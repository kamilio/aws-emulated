"""Managed-node descriptions use uploaded metadata, without claiming agent health."""
from test_launch_templates import error
from test_ssm import client
from test_ssm_inventory import STAMP


def upload(api, node, platform='Linux', tags=()):
    api.put_inventory(InstanceId=node, Items=[
        dict(TypeName='AWS:InstanceInformation', SchemaVersion='1.0',
             CaptureTime=STAMP, Content=[dict(
                 InstanceId='i-00000000000000000', AgentVersion='3.3.1',
                 PlatformType=platform, PlatformName='Example OS',
                 PlatformVersion='1', IpAddress='192.0.2.1',
                 ComputerName='worker.example', PingStatus='Online')]),
        dict(TypeName='AWS:Tag', SchemaVersion='1.0', CaptureTime=STAMP,
             Content=[dict(Key=key, Value=value) for key, value in tags]),
    ])


def ids(api, **kwargs):
    return [node['InstanceId'] for node in
            api.describe_instance_information(**kwargs)['InstanceInformationList']]


def test_inventory_description_metadata_tags_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    node = 'i-0123456789abcdef0'
    managed = 'mi-0123456789abcdef0'
    upload(api, node, tags=[('Team', 'blue'), ('Env', 'test')])
    upload(api, managed, platform='Windows', tags=[('Team', 'red')])
    api.put_inventory(InstanceId='i-11111111111111111', Items=[dict(
        TypeName='AWS:Tag', SchemaVersion='1.0', CaptureTime=STAMP,
        Content=[dict(Key='Team', Value='blue')])])
    rows = api.describe_instance_information()['InstanceInformationList']
    assert rows[0] == dict(
        InstanceId=node, AgentVersion='3.3.1', PlatformType='Linux',
        PlatformName='Example OS', PlatformVersion='1',
        IPAddress='192.0.2.1', ComputerName='worker.example', ResourceType='EC2Instance')
    assert rows[1]['ResourceType'] == 'ManagedInstance'
    assert len(rows) == 2
    assert ids(api, Filters=[dict(Key='tag:Team', Values=['blue'])]) == [node]
    assert ids(api, Filters=[dict(Key='tag-key', Values=['Env'])]) == [node]
    assert ids(api, Filters=[dict(Key='tag:Team', Values=['blue', 'red'])]) == [node, managed]
    assert ids(api, Filters=[dict(Key='tag:Team', Values=['red']),
                             dict(Key='tag:Env', Values=['test'])]) == []
    assert ids(api, Filters=[dict(Key='PlatformTypes', Values=['Windows']),
                             dict(Key='AgentVersion', Values=['3.3.1'])]) == [managed]
    assert ids(api, InstanceInformationFilterList=[dict(key='InstanceIds', valueSet=[node])]) == [node]
    upload(api, node, tags=[('Team', 'green')])
    assert ids(api, Filters=[dict(Key='tag:Team', Values=['blue'])]) == []
    process.terminate()
    process.wait(timeout=12)
    emulator()
    assert ids(api, Filters=[dict(Key='tag:Team', Values=['green'])]) == [node]
    for other in [client(endpoint, account='111111111111'),
                  client(endpoint, region='eu-west-1')]:
        assert ids(other) == []


def test_instance_description_pagination_scope_and_filters(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    expected = [f'i-{i:017x}' for i in range(12)]
    for node in expected:
        upload(api, node)
    first = api.describe_instance_information()
    assert [row['InstanceId'] for row in first['InstanceInformationList']] == expected[:10]
    assert ids(api, NextToken=first['NextToken']) == expected[10:]
    first = api.describe_instance_information(MaxResults=5)
    second = api.describe_instance_information(MaxResults=5, NextToken=first['NextToken'])
    assert [row['InstanceId'] for row in second['InstanceInformationList']] == expected[5:10]
    assert ids(api, NextToken=second['NextToken']) == expected[10:]
    error('InvalidNextToken', api.describe_instance_information,
          NextToken=first['NextToken'], Filters=[dict(Key='PlatformTypes', Values=['Linux'])])
    error('InvalidNextToken', client(endpoint, account='111111111111').describe_instance_information,
          NextToken=first['NextToken'])
    assert ids(api, Filters=[dict(Key='InstanceIds', Values=[expected[1], expected[8]])]) == [expected[1], expected[8]]


def test_instance_description_filter_validation_and_metadata_limits(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    error('ValidationException', api.describe_instance_information,
          Filters=[], InstanceInformationFilterList=[])
    error('ValidationException', api.describe_instance_information, Filters=[
        dict(Key='tag:Team', Values=['blue']), dict(Key='PlatformTypes', Values=['Linux'])])
    error('InvalidFilterKey', api.describe_instance_information,
          Filters=[dict(Key='Unknown', Values=['value'])])
    error('InvalidInstanceInformationFilterValue', api.describe_instance_information,
          Filters=[dict(Key='PlatformTypes', Values=['Other'])])
    error('InvalidInstanceInformationFilterValue', api.describe_instance_information,
          Filters=[dict(Key='InstanceIds', Values=['i-0123456789abcdef0'])] * 2)
    for key, value in [('PingStatus', 'Online'), ('AssociationStatus', 'Success'),
                       ('IamRole', 'role'), ('ActivationIds', 'activation')]:
        error('NotImplemented', api.describe_instance_information,
              Filters=[dict(Key=key, Values=[value])])
