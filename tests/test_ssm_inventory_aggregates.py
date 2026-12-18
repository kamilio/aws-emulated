"""Inventory expression aggregation through the installed SSM SDK."""
import pytest

from test_launch_templates import error
from test_ssm import client
from test_ssm_instances import upload
from test_ssm_inventory import STAMP


@pytest.fixture
def inventory_api(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for node, platform, applications in [
        ('i-00000000000000001', 'Linux', [('editor', '1'), ('browser', '9')]),
        ('i-00000000000000002', 'Linux', [('editor', '1'), ('browser', '10')]),
        ('i-00000000000000003', 'Windows', [('editor', '2'), ('browser', '9')]),
    ]:
        upload(api, node, platform)
        api.put_inventory(InstanceId=node, Items=[dict(
            TypeName='AWS:Application', SchemaVersion='1.0', CaptureTime=STAMP,
            Content=[dict(Name=name, Version=version) for name, version in applications])])
    return api


def test_nested_application_version_and_platform(inventory_api):
    aggregators = [dict(Expression='AWS:Application.Name', Aggregators=[
        dict(Expression='AWS:Application.Version', Aggregators=[
            dict(Expression='AWS:InstanceInformation.PlatformType')])])]
    result = inventory_api.get_inventory(Aggregators=aggregators)
    assert len(result['Entities']) == 1
    entity = result['Entities'][0]
    content = entity['Data']['AWS:Application']['Content']
    assert sorted(content, key=lambda row: (row['Name'], row['Version'], row['PlatformType'])) == [
        dict(Name='browser', Version='10', PlatformType='Linux', Count='1'),
        dict(Name='browser', Version='9', PlatformType='Linux', Count='1'),
        dict(Name='browser', Version='9', PlatformType='Windows', Count='1'),
        dict(Name='editor', Version='1', PlatformType='Linux', Count='2'),
        dict(Name='editor', Version='2', PlatformType='Windows', Count='1'),
    ]
    result = inventory_api.get_inventory(Aggregators=aggregators, Filters=[dict(
        Key='AWS:InstanceInformation.PlatformType', Type='Equal', Values=['Windows'])])
    assert sorted(result['Entities'][0]['Data']['AWS:Application']['Content'],
                  key=lambda row: row['Name']) == [
        dict(Name='browser', Version='9', PlatformType='Windows', Count='1'),
        dict(Name='editor', Version='2', PlatformType='Windows', Count='1'),
    ]


@pytest.mark.parametrize('expression', [
    'AWS:Application', 'AWS:Application.', '.Name', 'AWS:Application.Name.extra',
])
def test_invalid_aggregate_expression(inventory_api, expression):
    error('InvalidAggregatorException', inventory_api.get_inventory,
          Aggregators=[dict(Expression=expression)])


def test_inventory_aggregate_schema(inventory_api):
    schemas = {schema['TypeName']: schema for schema in
               inventory_api.get_inventory_schema(Aggregator=True)['Schemas']}
    for kind, attributes in [
        ('AWS:Application', {'Name', 'Version'}),
        ('AWS:InstanceInformation', {'PlatformType', 'PlatformName', 'PlatformVersion'}),
    ]:
        assert attributes <= {attribute['Name'] for attribute in schemas[kind]['Attributes']}
        assert all(attribute['DataType'] == 'string' for attribute in schemas[kind]['Attributes'])
        assert inventory_api.get_inventory_schema(TypeName=kind, Aggregator=True)['Schemas'] == [schemas[kind]]


def test_aggregate_pages_and_same_row_filters(inventory_api):
    query = dict(Aggregators=[dict(Expression='AWS:Application.Name')], MaxResults=1)
    first = inventory_api.get_inventory(**query)
    second = inventory_api.get_inventory(**query, NextToken=first['NextToken'])
    assert 'NextToken' not in second
    rows = [page['Entities'][0]['Data']['AWS:Application']['Content'][0]
            for page in (first, second)]
    assert sorted(rows, key=lambda row: row['Name']) == [
        dict(Name='browser', Count='3'), dict(Name='editor', Count='3')]
    filters = [dict(Key='AWS:Application.Name', Values=['editor']),
               dict(Key='AWS:Application.Version', Values=['9'])]
    assert inventory_api.get_inventory(Filters=filters)['Entities'] == []
