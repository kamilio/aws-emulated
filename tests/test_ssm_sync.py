"""Resource data sync control plane through the native SSM boto3 client."""

from test_launch_templates import error
from test_ssm import client


def test_source_sync_lifecycle_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    source = {'SourceType': 'SingleAccountMultiRegions',
              'SourceRegions': ['us-east-1'], 'IncludeFutureRegions': False}
    args = {'SyncName': 'regional-source', 'SyncType': 'SyncFromSource'}
    api.create_resource_data_sync(**args, SyncSource=source)
    error('ResourceDataSyncAlreadyExistsException', api.create_resource_data_sync,
          **args, SyncSource=source)
    before = api.list_resource_data_sync(SyncType='SyncFromSource')['ResourceDataSyncItems'][0]
    assert before['SyncName'] == args['SyncName']
    assert before['SyncType'] == args['SyncType']
    assert before['SyncCreatedTime']
    assert all(before['SyncSource'][key] == value for key, value in source.items())
    assert 'LastSyncTime' not in before and 'LastSuccessfulSyncTime' not in before
    assert api.list_resource_data_sync()['ResourceDataSyncItems'] == []
    for other in (client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')):
        assert other.list_resource_data_sync(SyncType='SyncFromSource')['ResourceDataSyncItems'] == []
        error('ResourceDataSyncNotFoundException', other.update_resource_data_sync,
              **args, SyncSource=source)
        error('ResourceDataSyncNotFoundException', other.delete_resource_data_sync, **args)
        other.create_resource_data_sync(**args, SyncSource=source)
    updated = dict(source, SourceRegions=['us-east-1', 'us-west-2'], IncludeFutureRegions=True)
    api.update_resource_data_sync(**args, SyncSource=updated)
    process.terminate()
    process.wait(timeout=15)
    emulator()
    after = api.list_resource_data_sync(SyncType='SyncFromSource')['ResourceDataSyncItems'][0]
    assert after['SyncCreatedTime'] == before['SyncCreatedTime']
    assert all(after['SyncSource'][key] == value for key, value in updated.items())
    assert after['LastStatus'] == 'InProgress'
    assert 'LastSyncStatusMessage' not in after
    assert 'LastSyncTime' not in after and 'LastSuccessfulSyncTime' not in after
    error('ResourceDataSyncNotFoundException', api.delete_resource_data_sync, SyncName=args['SyncName'])
    api.delete_resource_data_sync(**args)
    assert api.list_resource_data_sync(SyncType='SyncFromSource')['ResourceDataSyncItems'] == []
    error('ResourceDataSyncNotFoundException', api.delete_resource_data_sync, **args)
    error('ResourceDataSyncNotFoundException', api.update_resource_data_sync, **args, SyncSource=source)
    api.create_resource_data_sync(**args, SyncSource=source)


def test_source_sync_pagination_and_tokens(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    source = {'SourceType': 'SingleAccountMultiRegions', 'SourceRegions': ['us-east-1']}
    names = {'source-a', 'source-b', 'source-c'}
    for name in names:
        api.create_resource_data_sync(SyncName=name, SyncType='SyncFromSource', SyncSource=source)
    first = api.list_resource_data_sync(SyncType='SyncFromSource', MaxResults=1)
    assert len(first['ResourceDataSyncItems']) == 1
    token = first['NextToken']
    second = api.list_resource_data_sync(SyncType='SyncFromSource', MaxResults=2, NextToken=token)
    assert len(second['ResourceDataSyncItems']) == 2 and 'NextToken' not in second
    assert {item['SyncName'] for item in first['ResourceDataSyncItems'] + second['ResourceDataSyncItems']} == names
    error('InvalidNextToken', api.list_resource_data_sync,
          SyncType='SyncFromSource', NextToken='invalid')
    error('InvalidNextToken', api.list_resource_data_sync, NextToken=token)
    for other in (client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')):
        error('InvalidNextToken', other.list_resource_data_sync,
              SyncType='SyncFromSource', NextToken=token)


def test_sync_configuration_validation_is_atomic(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    source = {'SourceType': 'SingleAccountMultiRegions', 'SourceRegions': ['us-east-1']}
    destination = {'BucketName': 'sync-validation', 'SyncFormat': 'JsonSerDe',
                   'Region': 'us-east-1'}
    invalid = 'ResourceDataSyncInvalidConfigurationException'
    for configuration in (
        {},
        {'SyncType': 'Unknown', 'SyncSource': source},
        {'SyncType': 'SyncFromSource'},
        {'SyncType': 'SyncFromSource', 'S3Destination': destination},
        {'SyncType': 'SyncToDestination', 'SyncSource': source},
        {'SyncType': 'SyncFromSource', 'SyncSource': source, 'S3Destination': destination},
        {'SyncType': 'SyncFromSource', 'SyncSource': dict(source, SourceType='Unknown')},
        {'S3Destination': dict(destination, SyncFormat='Unknown')},
    ):
        error(invalid, api.create_resource_data_sync, SyncName='invalid', **configuration)
    assert api.list_resource_data_sync()['ResourceDataSyncItems'] == []
    assert api.list_resource_data_sync(SyncType='SyncFromSource')['ResourceDataSyncItems'] == []
    args = {'SyncName': 'valid-source', 'SyncType': 'SyncFromSource'}
    api.create_resource_data_sync(**args, SyncSource=source)
    before = api.list_resource_data_sync(SyncType='SyncFromSource')['ResourceDataSyncItems']
    error(invalid, api.update_resource_data_sync, **args, SyncSource=dict(source, SourceType='Unknown'))
    assert api.list_resource_data_sync(SyncType='SyncFromSource')['ResourceDataSyncItems'] == before
    error(invalid, api.list_resource_data_sync, SyncType='Unknown')


def test_destination_sync_duplicate_delete_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    destination = {'BucketName': 'sync-control-plane', 'Prefix': 'inventory',
                   'SyncFormat': 'JsonSerDe', 'Region': 'us-east-1'}
    api.create_resource_data_sync(SyncName='inventory-export', S3Destination=destination)
    error('ResourceDataSyncAlreadyExistsException', api.create_resource_data_sync,
          SyncName='inventory-export', SyncType='SyncToDestination', S3Destination=destination)
    before = api.list_resource_data_sync()['ResourceDataSyncItems']
    assert len(before) == 1
    assert before[0]['SyncName'] == 'inventory-export'
    assert before[0]['SyncType'] == 'SyncToDestination'
    assert before[0]['S3Destination'] == destination
    assert before[0]['LastStatus'] == 'Failed' and before[0]['LastSyncStatusMessage']
    assert api.list_resource_data_sync(SyncType='SyncToDestination')['ResourceDataSyncItems'] == before
    error('ResourceDataSyncNotFoundException', api.delete_resource_data_sync,
          SyncName='missing', SyncType='SyncToDestination')
    error('ResourceDataSyncNotFoundException', api.delete_resource_data_sync,
          SyncName='inventory-export', SyncType='SyncFromSource')
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert api.list_resource_data_sync()['ResourceDataSyncItems'] == before
    api.delete_resource_data_sync(SyncName='inventory-export')
    assert api.list_resource_data_sync()['ResourceDataSyncItems'] == []
    error('ResourceDataSyncNotFoundException', api.delete_resource_data_sync, SyncName='inventory-export')
    api.create_resource_data_sync(SyncName='inventory-export', S3Destination=destination)


def test_independent_inventory_and_explorer_quotas(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for config in [
        dict(SyncType='SyncToDestination', S3Destination=dict(
            BucketName='inventory', Region='us-east-1', SyncFormat='JsonSerDe')),
        dict(SyncType='SyncFromSource', SyncSource=dict(
            SourceType='SingleAccountMultiRegions', SourceRegions=['us-east-1'])),
    ]:
        for n in range(5):
            api.create_resource_data_sync(SyncName=f'sync-{n}', **config)
        error('ResourceDataSyncCountExceededException', api.create_resource_data_sync,
              SyncName='sixth', **config)
        api.delete_resource_data_sync(SyncName='sync-0', SyncType=config['SyncType'])
        api.create_resource_data_sync(SyncName='sixth', **config)


def test_explorer_collects_selected_regions_on_demand(emulator):
    from test_ssm_ops_items import create

    process, endpoint, _ = emulator()
    api = client(endpoint)
    west = client(endpoint, region='us-west-2')
    other = client(endpoint, account='111111111111')
    east_id = create(api)['OpsItemId']
    west_id = create(west)['OpsItemId']
    create(other)
    create(client(endpoint, region='eu-west-1'))
    source = dict(SourceType='SingleAccountMultiRegions', SourceRegions=['us-east-1', 'us-west-2'])
    sync = dict(SyncName='regional', SyncType='SyncFromSource')
    query = dict(SyncName='regional')

    def status():
        return api.list_resource_data_sync(SyncType='SyncFromSource')['ResourceDataSyncItems'][0]

    api.create_resource_data_sync(**sync, SyncSource=source)
    for scoped in [other, west]:
        error('ResourceDataSyncNotFoundException', scoped.get_ops_summary, **query)
    error('InvalidNextToken', api.get_ops_summary, **query, NextToken='invalid')
    assert 'LastSuccessfulSyncTime' not in status()
    page = api.get_ops_summary(**query, MaxResults=1)
    token = page['NextToken']
    error('InvalidNextToken', api.get_ops_summary, NextToken=token)
    rows = page['Entities'] + api.get_ops_summary(**query, NextToken=token)['Entities']
    assert len(rows) == 2
    assert {row['Id']: row['Data']['AWS:OpsItem']['Content'][0]['Region'] for row in rows} == {
        east_id: 'us-east-1', west_id: 'us-west-2'}
    grouped, = api.get_ops_summary(**query, Aggregators=[
        dict(TypeName='AWS:OpsItem', AggregatorType='count', AttributeName='Region')])['Entities']
    assert grouped['Data']['AWS:OpsItem']['Content'] == [
        dict(Region='us-east-1', Count='1'), dict(Region='us-west-2', Count='1')]
    before = status()
    assert before['LastStatus'] == 'Successful'
    assert before['LastSyncTime'] == before['LastSuccessfulSyncTime']
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert status() == before
    api.update_resource_data_sync(**sync, SyncSource=dict(source, SourceRegions=['us-west-2']))
    assert [row['Id'] for row in api.get_ops_summary(**query)['Entities']] == [west_id]
    west.delete_ops_item(OpsItemId=west_id)
    assert api.get_ops_summary(**query)['Entities'] == []
    api.delete_resource_data_sync(**sync)
    error('ResourceDataSyncNotFoundException', api.get_ops_summary, **query)


def test_explorer_organization_collection_is_explicitly_unsupported(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.create_resource_data_sync(SyncName='organization', SyncType='SyncFromSource',
        SyncSource=dict(SourceType='AwsOrganizations', SourceRegions=['us-east-1'],
                        AwsOrganizationsSource=dict(OrganizationSourceType='EntireOrganization')))
    error('NotImplemented', api.get_ops_summary, SyncName='organization')
    sync, = api.list_resource_data_sync(SyncType='SyncFromSource')['ResourceDataSyncItems']
    assert sync['LastStatus'] == 'Failed' and 'LastSuccessfulSyncTime' not in sync
