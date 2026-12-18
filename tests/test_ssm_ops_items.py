import json

from test_launch_templates import error
from test_ssm import client


def create(api, title='Synthetic incident', **kwargs):
    return api.create_ops_item(Title=title, Source='synthetic-test',
                               Description='Synthetic loopback fixture', **kwargs)


def test_ops_item_lifecycle_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    created = create(api, Priority=2, Category='Availability', Severity='2',
                     OperationalData={'public': {'Value': 'search me', 'Type': 'SearchableString'},
                                      'private': {'Value': 'detail', 'Type': 'String'}})
    item_id = created['OpsItemId']
    before = api.get_ops_item(OpsItemId=item_id)['OpsItem']
    assert before['OpsItemArn'] == created['OpsItemArn']
    assert before['Status'] == 'Open' and before['Version'] == '1'
    assert before['OpsItemType'] == '/aws/issue'
    assert before['CreatedBy'] and before['CreatedTime']
    summary = api.describe_ops_items()['OpsItemSummaries'][0]
    assert summary['OperationalData'] == {'public': {'Value': 'search me', 'Type': 'SearchableString'}}
    assert 'Description' not in summary
    for other in (client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')):
        assert other.describe_ops_items()['OpsItemSummaries'] == []
        error('OpsItemNotFoundException', other.get_ops_item, OpsItemId=item_id)
    api.update_ops_item(OpsItemId=item_id, Status='InProgress', Title='Investigating', Priority=1,
                        OperationalData={'new': {'Value': 'updated', 'Type': 'String'}},
                        OperationalDataToDelete=['private'], RelatedOpsItems=[{'OpsItemId': item_id}])
    process.terminate()
    process.wait(timeout=15)
    emulator()
    after = api.get_ops_item(OpsItemId=item_id)['OpsItem']
    assert after['Title'] == 'Investigating' and after['Priority'] == 1
    assert after['Status'] == 'InProgress' and after['Version'] == '2'
    assert after['CreatedTime'] == before['CreatedTime']
    assert after['LastModifiedTime'] >= before['LastModifiedTime']
    assert set(after['OperationalData']) == {'public', 'new'}
    assert after['RelatedOpsItems'] == [{'OpsItemId': item_id}]
    api.update_ops_item(OpsItemId=item_id, Status='Resolved')
    assert api.get_ops_item(OpsItemId=item_id)['OpsItem']['Status'] == 'Resolved'
    api.delete_ops_item(OpsItemId=item_id)
    api.delete_ops_item(OpsItemId=item_id)
    error('OpsItemNotFoundException', api.get_ops_item, OpsItemId=item_id)
    error('OpsItemNotFoundException', api.update_ops_item, OpsItemId=item_id, Status='Open')


def test_ops_item_filters_paging_and_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ids = [create(api, title=f'Incident {n}', Priority=n,
                  OperationalData={'kind': {'Value': 'synthetic', 'Type': 'SearchableString'}})['OpsItemId']
           for n in range(1, 4)]
    page = api.describe_ops_items(MaxResults=1)
    rest = api.describe_ops_items(MaxResults=2, NextToken=page['NextToken'])
    assert {v['OpsItemId'] for v in page['OpsItemSummaries'] + rest['OpsItemSummaries']} == set(ids)
    assert 'NextToken' not in rest
    filters = [{'Key': 'Priority', 'Operator': 'GreaterThan', 'Values': ['1']},
               {'Key': 'Title', 'Operator': 'Contains', 'Values': ['Incident']}]
    assert {v['OpsItemId'] for v in api.describe_ops_items(OpsItemFilters=filters)['OpsItemSummaries']} == set(ids[1:])
    filters = [{'Key': 'OperationalDataValue', 'Operator': 'Equal', 'Values': ['synthetic']}]
    assert len(api.describe_ops_items(OpsItemFilters=filters)['OpsItemSummaries']) == 3
    error('OpsItemInvalidParameterException', api.describe_ops_items,
          OpsItemFilters=filters, NextToken=page['NextToken'])
    error('OpsItemInvalidParameterException', client(endpoint, region='us-west-2').describe_ops_items,
          NextToken=page['NextToken'])
    error('OpsItemInvalidParameterException', api.describe_ops_items, NextToken='invalid')
    error('OpsItemInvalidParameterException', api.describe_ops_items,
          OpsItemFilters=[{'Key': 'Unknown', 'Operator': 'Equal', 'Values': ['x']}])
    error('OpsItemInvalidParameterException', api.update_ops_item, OpsItemId=ids[0],
          Title='Changed', Status='Invalid')
    error('OpsItemInvalidParameterException', api.update_ops_item, OpsItemId=ids[0],
          OperationalData={'kind': {'Value': 'changed'}}, OperationalDataToDelete=['kind'])
    error('OpsItemInvalidParameterException', api.update_ops_item, OpsItemId=ids[0], Priority=6)
    error('OpsItemInvalidParameterException', lambda **kw: create(api, **kw), title='  ')
    error('OpsItemInvalidParameterException', lambda **kw: create(api, **kw),
          OperationalData={'aws-reserved': {'Value': 'x'}})
    assert api.get_ops_item(OpsItemId=ids[0])['OpsItem']['Title'] == 'Incident 1'
    assert api.get_ops_item(OpsItemId=ids[0])['OpsItem']['Version'] == '1'


def test_ops_item_related_items_persist_filter_and_delete(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    item_id = create(api)['OpsItemId']
    args = dict(OpsItemId=item_id, AssociationType='RelatesTo', ResourceType='AWS::SSM::Document',
                ResourceUri='arn:aws:ssm:us-east-1:123456789012:document/synthetic')
    association = api.associate_ops_item_related_item(**args)['AssociationId']
    error('OpsItemRelatedItemAlreadyExistsException', api.associate_ops_item_related_item, **args)
    second = api.associate_ops_item_related_item(**{**args, 'ResourceUri': args['ResourceUri'] + '-2'})['AssociationId']
    page = api.list_ops_item_related_items(OpsItemId=item_id, MaxResults=1)
    rest = api.list_ops_item_related_items(OpsItemId=item_id, NextToken=page['NextToken'])
    assert {v['AssociationId'] for v in page['Summaries'] + rest['Summaries']} == {association, second}
    assert page['Summaries'][0]['CreatedBy']['Arn']
    assert len(api.list_ops_item_related_items(Filters=[{'Key': 'AssociationId', 'Operator': 'Equal',
                                                        'Values': [association]}])['Summaries']) == 1
    error('OpsItemInvalidParameterException', api.describe_ops_items, NextToken=page['NextToken'])
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert len(api.list_ops_item_related_items(OpsItemId=item_id)['Summaries']) == 2
    api.disassociate_ops_item_related_item(OpsItemId=item_id, AssociationId=association)
    error('OpsItemRelatedItemAssociationNotFoundException', api.disassociate_ops_item_related_item,
          OpsItemId=item_id, AssociationId=association)
    events = api.list_ops_item_events()['Summaries']
    assert len(events) == 4
    details = [json.loads(event['Detail']) for event in events]
    assert sorted(d['AssociationId'] for d in details if 'AssociationId' in d) == sorted([association, second, association])
    api.delete_ops_item(OpsItemId=item_id)
    assert api.list_ops_item_events()['Summaries'] == []
    assert api.list_ops_item_related_items()['Summaries'] == []


def test_ops_item_deduplication_and_atomic_update(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    data = {'/aws/dedup': {'Value': '{"dedupString":"synthetic-duplicate"}', 'Type': 'SearchableString'}}
    first = create(api, OperationalData=data)['OpsItemId']
    error('OpsItemAlreadyExistsException', lambda **kw: create(api, **kw), OperationalData=data)
    api.update_ops_item(OpsItemId=first, Status='Resolved')
    second = create(api, OperationalData=data)['OpsItemId']
    error('OpsItemAlreadyExistsException', api.update_ops_item, OpsItemId=first, Status='Open')
    assert api.get_ops_item(OpsItemId=first)['OpsItem']['Status'] == 'Resolved'
    api.delete_ops_item(OpsItemId=second)
    api.update_ops_item(OpsItemId=first, Status='Open')


def test_ops_item_events_lifecycle_scope_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.list_ops_item_events()['Summaries'] == []
    item_id = create(api)['OpsItemId']
    filters = [{'Key': 'OpsItemId', 'Operator': 'Equal', 'Values': [item_id]}]
    created = api.list_ops_item_events(Filters=filters)['Summaries']
    assert len(created) == 1
    api.update_ops_item(OpsItemId=item_id, Status='InProgress', Title='Investigating')
    events = api.list_ops_item_events(Filters=filters)['Summaries']
    by_id = {event['EventId']: event for event in events}
    assert len(by_id) == len(events) == 2
    assert by_id[created[0]['EventId']] == created[0]
    for event in events:
        assert event['OpsItemId'] == item_id
        assert event['Source'] and event['DetailType'] and event['Detail']
        assert event['CreatedBy']['Arn'] and event['CreatedTime']
    for other in (client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')):
        assert other.list_ops_item_events()['Summaries'] == []
        assert other.list_ops_item_events(Filters=filters)['Summaries'] == []
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert {event['EventId']: event for event in api.list_ops_item_events(Filters=filters)['Summaries']} == by_id


def test_ops_item_events_filters_and_pagination(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ids = [create(api, title=f'Event incident {n}')['OpsItemId'] for n in range(3)]
    api.update_ops_item(OpsItemId=ids[0], Status='Resolved')
    filters = [{'Key': 'OpsItemId', 'Operator': 'Equal', 'Values': ids[:2]}]
    expected = api.list_ops_item_events(Filters=filters)['Summaries']
    assert len(expected) == 3
    assert {event['OpsItemId'] for event in expected} == set(ids[:2])
    page = api.list_ops_item_events(Filters=filters, MaxResults=1)
    assert len(page['Summaries']) == 1
    token = page['NextToken']
    api.update_ops_item(OpsItemId=ids[1], Status='InProgress')
    rest = api.list_ops_item_events(Filters=filters, MaxResults=2, NextToken=token)
    combined = page['Summaries'] + rest['Summaries']
    assert len(combined) == len(expected)
    assert {event['EventId']: event for event in combined} == {event['EventId']: event for event in expected}
    assert 'NextToken' not in rest
    error('OpsItemInvalidParameterException', api.list_ops_item_events, NextToken=token)
    error('OpsItemInvalidParameterException', client(endpoint, region='us-west-2').list_ops_item_events,
          Filters=filters, NextToken=token)
    error('OpsItemInvalidParameterException', api.describe_ops_items, NextToken=token)
    assert api.list_ops_item_events(Filters=[{'Key': 'OpsItemId', 'Operator': 'Equal',
                                             'Values': ['oi-000000000000']}])['Summaries'] == []


def test_ops_item_events_validation_and_failed_writes(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    item_id = create(api)['OpsItemId']
    before = api.list_ops_item_events()['Summaries']
    for filters in ([{'Key': 'Unknown', 'Operator': 'Equal', 'Values': [item_id]}],
                    [{'Key': 'OpsItemId', 'Operator': 'Contains', 'Values': [item_id]}]):
        error('OpsItemInvalidParameterException', api.list_ops_item_events, Filters=filters)
    error('OpsItemInvalidParameterException', api.list_ops_item_events, MaxResults=51)
    error('OpsItemInvalidParameterException', api.list_ops_item_events, NextToken='invalid')
    error('OpsItemInvalidParameterException', api.update_ops_item,
          OpsItemId=item_id, Title='Rejected change', Status='Invalid')
    error('OpsItemNotFoundException', api.update_ops_item, OpsItemId='oi-000000000000', Status='Resolved')
    error('OpsItemInvalidParameterException', lambda **kw: create(api, **kw), title='  ')
    assert api.list_ops_item_events()['Summaries'] == before
    assert api.get_ops_item(OpsItemId=item_id)['OpsItem']['Title'] == 'Synthetic incident'


def test_ops_item_event_default_page_boundary_across_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    item_id = create(api)['OpsItemId']
    for n in range(50):
        api.update_ops_item(OpsItemId=item_id, Title=f'Iteration {n}')
    page = api.list_ops_item_events()
    assert len(page['Summaries']) == 50
    process.terminate()
    process.wait(timeout=15)
    emulator()
    last = api.list_ops_item_events(NextToken=page['NextToken'])
    assert len(last['Summaries']) == 1 and 'NextToken' not in last
    events = page['Summaries'] + last['Summaries']
    assert len({event['EventId'] for event in events}) == 51
    assert {int(json.loads(event['Detail'])['Version']) for event in events} == set(range(1, 52))
