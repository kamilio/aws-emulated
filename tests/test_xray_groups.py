import os
import sqlite3
import pytest
from botocore.exceptions import ClientError

from test_xray import client, error, put, segment, summaries, window, xray


def test_group_lifecycle_tags_identifiers_scope_and_restart(xray, emulator):
    process, api, database = xray
    default = api.get_group(GroupName='Default')['Group']
    assert default['GroupName'] == 'Default' and default['FilterExpression'] == ''
    error('InvalidRequestException', api.delete_group, GroupName='Default')
    error('InvalidRequestException', api.create_group, GroupName='Default')
    error('InvalidRequestException', api.create_group, GroupName='bad name')
    error('InvalidRequestException', api.create_group, GroupName='invalid', FilterExpression='fault AND')
    error('InvalidRequestException', api.create_group, GroupName='recursive', FilterExpression='group.name = "Default"')
    error('InvalidRequestException', api.create_group, GroupName='notifications', InsightsConfiguration={'NotificationsEnabled': True})
    error('InvalidRequestException', api.create_group, GroupName='insights', InsightsConfiguration={'InsightsEnabled': False, 'NotificationsEnabled': True})
    group = api.create_group(GroupName='orders', FilterExpression='service("orders") AND fault = true', Tags=[{'Key': 'env', 'Value': 'dev'}])['Group']
    arn = group['GroupARN']
    assert api.get_group(GroupARN=arn)['Group'] == group
    error('InvalidRequestException', api.get_group, GroupName='Default', GroupARN=arn)
    error('InvalidRequestException', api.get_group)
    error('InvalidRequestException', api.create_group, GroupName='orders')
    for other in [client(api.meta.endpoint_url, region='eu-west-1'), client(api.meta.endpoint_url, account='111111111111')]:
        error('InvalidRequestException', other.get_group, GroupARN=arn)
        assert [g['GroupName'] for g in other.get_groups()['Groups']] == ['Default']
    api.tag_resource(ResourceARN=arn, Tags=[{'Key': 'env', 'Value': 'test'}, {'Key': 'owner', 'Value': 'local'}])
    api.untag_resource(ResourceARN=arn, TagKeys=['owner'])
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'env', 'Value': 'test'}]
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_XRAY_BINARY'))
    assert api.get_group(GroupARN=arn)['Group'] == group
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'env', 'Value': 'test'}]
    api.delete_group(GroupARN=arn)
    error('InvalidRequestException', api.get_group, GroupARN=arn)
    new = api.create_group(GroupName='orders')['Group']
    assert new['GroupARN'] != arn
    error('InvalidRequestException', api.delete_group, GroupARN=arn)
    assert api.list_tags_for_resource(ResourceARN=new['GroupARN'])['Tags'] == []


def test_groups_use_ingestion_membership_and_keep_prior_filter_versions(xray):
    _, api, database = xray
    before = segment('before', fault=True)
    assert put(api, before) == []
    group = api.create_group(GroupName='failures', FilterExpression='fault')['Group']
    old = segment('old', fault=True)
    excluded = segment('ok')
    assert put(api, old, excluded) == []
    query = lambda expr: {v['Id'] for v in summaries(api, **window(), FilterExpression=expr)}
    assert query('group.name = "failures"') == {old['trace_id']}
    assert query(f'group.arn = "{group["GroupARN"]}" AND fault') == {old['trace_id']}
    graph = api.get_service_graph(**window(), GroupARN=group['GroupARN'])
    assert {v['Name'] for v in graph['Services']} == {'old'}
    assert graph['ContainsOldGroupVersions'] is False
    api.update_group(GroupName='failures', FilterExpression='error')
    new = segment('new', error=True, start_time=old['start_time'] + 60, end_time=old['start_time'] + 62)
    rejected = segment('later-fault', fault=True)
    assert put(api, new, rejected) == []
    assert query('group.name = "failures"') == {old['trace_id'], new['trace_id']}
    graph = api.get_service_graph(**window(), GroupName='failures')
    assert {v['Name'] for v in graph['Services']} == {'old', 'new'}
    assert graph['ContainsOldGroupVersions'] is True
    recent = api.get_service_graph(StartTime=old['start_time'] + 30, EndTime=new['end_time'] + 1, GroupName='failures')
    assert {v['Name'] for v in recent['Services']} == {'new'}
    assert recent['ContainsOldGroupVersions'] is False
    # Late updates retain the recorded version; newly matching traces join the current one.
    old['fault'] = False
    excluded['error'] = True
    assert put(api, old, excluded) == []
    assert query('group.name = "failures"') == {old['trace_id'], new['trace_id'], excluded['trace_id']}
    with sqlite3.connect(database) as db:
        versions = dict(db.execute('SELECT trace,version FROM xray_group_traces'))
    assert versions[old['trace_id']] == 1 and versions[excluded['trace_id']] == 2
    assert query('group.name = "Default"') == {v['trace_id'] for v in [before, old, excluded, new, rejected]}
    assert query('group.name = "missing"') == set()
    error('InvalidRequestException', api.get_service_graph, **window(), GroupName='missing')
    api.delete_group(GroupName='failures')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM xray_group_traces').fetchone()[0] == 0
    api.create_group(GroupName='failures', FilterExpression='error')
    assert query('group.name = "failures"') == set()


def test_group_pagination_is_scoped_and_survives_deleted_cursor(xray):
    _, api, _ = xray
    for index in range(30):
        api.create_group(GroupName=f'group-{index:025d}')
    first = api.get_groups()
    assert len(first['Groups']) == 25 and len(first['NextToken']) <= 100
    last = first['Groups'][-1]['GroupName']
    api.delete_group(GroupName=last)
    second = api.get_groups(NextToken=first['NextToken'])
    assert len(second['Groups']) == 6 and 'NextToken' not in second
    assert all(g['GroupName'] > last for g in second['Groups'])
    other = client(api.meta.endpoint_url, region='eu-west-1')
    error('InvalidRequestException', other.get_groups, NextToken=first['NextToken'])
    error('InvalidRequestException', api.get_groups, NextToken='bad')


def test_group_membership_and_trace_write_are_atomic(xray):
    _, api, database = xray
    api.create_group(GroupName='errors', FilterExpression='error')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_membership BEFORE INSERT ON xray_group_traces BEGIN SELECT RAISE(FAIL,'injected failure'); END")
    node = segment(error=True)
    with pytest.raises(ClientError):
        put(api, node)
    assert api.batch_get_traces(TraceIds=[node['trace_id']])['Traces'] == []
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_membership')
    assert put(api, node) == []
    assert len(summaries(api, **window(), FilterExpression='group.name = "errors"')) == 1
