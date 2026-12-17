"""Node discovery and counts derive only from uploaded inventory metadata."""
from datetime import datetime

from test_launch_templates import error
from test_ssm import client
from test_ssm_instances import upload
from test_ssm_inventory import STAMP


def aggregator(attribute, **kwargs):
    return dict(AggregatorType='Count', TypeName='Instance',
                AttributeName=attribute, **kwargs)


def test_nodes_metadata_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    node = 'i-0123456789abcdef0'
    upload(api, node, tags=[('Name', 'worker')])
    row = api.list_nodes()['Nodes'][0]
    assert row['Id'] == node
    assert row['Owner'] == {'AccountId': '000000000000'}
    assert row['Region'] == 'us-east-1'
    assert row['CaptureTime'] == datetime.fromisoformat(STAMP.replace('Z', '+00:00'))
    assert row['NodeType']['Instance'] == dict(
        AgentVersion='3.3.1', ComputerName='worker.example',
        IpAddress='192.0.2.1', Name='worker', PlatformType='Linux',
        PlatformName='Example OS', PlatformVersion='1', ResourceType='EC2Instance')
    for other in [client(endpoint, account='111111111111'),
                  client(endpoint, region='eu-west-1')]:
        assert other.list_nodes()['Nodes'] == []
    process.terminate()
    process.wait(timeout=12)
    emulator()
    assert api.list_nodes()['Nodes'] == [row]


def test_nodes_filters_pagination_and_summary(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    expected = [f'i-{i:017x}' for i in range(3)]
    for i, node in enumerate(expected):
        upload(api, node, platform='Linux' if i < 2 else 'Windows')
    first = api.list_nodes(MaxResults=1)
    assert [n['Id'] for n in first['Nodes']] == expected[:1]
    assert [n['Id'] for n in api.list_nodes(NextToken=first['NextToken'])['Nodes']] == expected[1:]
    filters = [dict(Key='PlatformType', Values=['Windows'], Type='NotEqual'),
               dict(Key='ComputerName', Values=['worker'], Type='BeginWith')]
    assert [n['Id'] for n in api.list_nodes(Filters=filters)['Nodes']] == expected[:2]
    assert api.list_nodes(Filters=[dict(Key='IpAddress', Values=['192.0.2.1'])])['Nodes']
    assert api.list_nodes(Filters=[dict(Key='AccountId', Values=['111111111111'])])['Nodes'] == []
    summary = api.list_nodes_summary(Aggregators=[aggregator('PlatformType')])['Summary']
    assert summary == [dict(PlatformType='Linux', Count='2'),
                       dict(PlatformType='Windows', Count='1')]
    assert api.list_nodes_summary(Filters=filters, Aggregators=[
        aggregator('PlatformType', Aggregators=[aggregator('ResourceType')])
    ])['Summary'] == [dict(PlatformType='Linux', ResourceType='EC2Instance', Count='2')]
    first_summary = api.list_nodes_summary(MaxResults=1, Aggregators=[aggregator('PlatformType')])
    assert api.list_nodes_summary(NextToken=first_summary['NextToken'],
                                 Aggregators=[aggregator('PlatformType')])['Summary'] == summary[1:]
    error('InvalidNextToken', api.list_nodes, NextToken=first['NextToken'], Filters=filters)
    error('InvalidNextToken', api.list_nodes_summary, NextToken=first['NextToken'],
          Aggregators=[aggregator('PlatformType')])
    error('InvalidNextToken', client(endpoint, account='111111111111').list_nodes,
          NextToken=first['NextToken'])
    upload(api, expected[2], platform='Linux')
    assert api.list_nodes_summary(Aggregators=[aggregator('PlatformType')])['Summary'] == [
        dict(PlatformType='Linux', Count='3')]


def test_nodes_explicit_unsupported_state_and_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for key in ['AgentType', 'InstanceStatus', 'ManagedStatus',
                'OrganizationalUnitId', 'OrganizationalUnitPath']:
        error('NotImplemented', api.list_nodes, Filters=[dict(Key=key, Values=['anything'])])
    error('NotImplemented', api.list_nodes, SyncName='AWS-QuickSetup-ManagedNode')
    error('ValidationException', api.list_nodes, Filters=[dict(Key='Unknown', Values=['x'])])
    error('ValidationException', api.list_nodes,
          Filters=[dict(Key='PlatformType', Values=['Linux'], Type='Contains')])
    error('ValidationException', api.list_nodes, Filters=[dict(Key='ComputerName', Values=['bad*'])])
    error('ValidationException', api.list_nodes_summary,
          Aggregators=[aggregator('InstanceStatus')])
    error('ValidationException', api.list_nodes_summary, Aggregators=[
        aggregator('PlatformType', Aggregators=[aggregator('PlatformType')])])
    assert api.list_nodes_summary(Aggregators=[aggregator('PlatformType')])['Summary'] == []
