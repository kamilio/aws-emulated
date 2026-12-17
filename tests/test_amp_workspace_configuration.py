"""AMP workspace configuration and query logging through the local SDK endpoint."""
import os
import sqlite3

import pytest

from test_aps import ACCOUNT, aps, client
from test_oam import error


DESTINATIONS = [{'cloudWatchLogs': {'logGroupArn': f'arn:aws:logs:us-east-1:{ACCOUNT}:log-group:/aws/prometheus/query:*'},
                 'filters': {'qspThreshold': 100}}]
LABELS = [{'labelSet': {'team': 'finance', '__name__': 'http:requests'}, 'limits': {'maxSeries': 200}}]


def test_settings_partial_update_restart_and_receipts(aps, emulator):
    _, api, _ = aps
    wid = api.create_workspace()['workspaceId']
    def describe():
        return api.describe_workspace_configuration(workspaceId=wid)['workspaceConfiguration']
    assert describe()['status'] == {'statusCode': 'ACTIVE'}
    assert describe()['retentionPeriodInDays'] == 150
    response = api.update_workspace_configuration(workspaceId=wid, limitsPerLabelSet=LABELS,
        retentionPeriodInDays=30, outOfOrderTimeWindowInSeconds=60, ruleQueryOffsetInSeconds=15,
        clientToken='initial')
    assert response['ResponseMetadata']['HTTPStatusCode'] == 202
    original = describe()
    assert original['limitsPerLabelSet'] == LABELS
    api.update_workspace_configuration(workspaceId=wid, retentionPeriodInDays=45, clientToken='retention')
    changed = describe()
    assert changed == dict(original, retentionPeriodInDays=45)
    api.update_workspace_configuration(workspaceId=wid, retentionPeriodInDays=90)
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    api.update_workspace_configuration(workspaceId=wid, retentionPeriodInDays=45, clientToken='retention')
    assert describe() == dict(original, retentionPeriodInDays=90)
    error('ConflictException', api.update_workspace_configuration, workspaceId=wid,
          retentionPeriodInDays=10, clientToken='retention')
    api.update_workspace_configuration(workspaceId=wid, limitsPerLabelSet=[])
    assert describe()['limitsPerLabelSet'] == []


@pytest.mark.parametrize('settings', [
    {}, {'outOfOrderTimeWindowInSeconds': 10},
    {'limitsPerLabelSet': [{'labelSet': {'bad-label': 'value'}, 'limits': {}}]},
    {'limitsPerLabelSet': [{'labelSet': {'team': ' '}, 'limits': {}}]},
    {'limitsPerLabelSet': [{'labelSet': {'team': 'nonascii-é'}, 'limits': {}}]},
    {'limitsPerLabelSet': [{'labelSet': {'__name__': 'invalid name'}, 'limits': {}}]},
    {'limitsPerLabelSet': LABELS + LABELS},
])
def test_invalid_settings_are_atomic(aps, settings):
    _, api, _ = aps
    wid = api.create_workspace()['workspaceId']
    original = api.describe_workspace_configuration(workspaceId=wid)['workspaceConfiguration']
    error('ValidationException', api.update_workspace_configuration, workspaceId=wid, **settings)
    assert api.describe_workspace_configuration(workspaceId=wid)['workspaceConfiguration'] == original


def test_query_logging_lifecycle_restart_and_cascade(aps, emulator):
    _, api, database = aps
    wid = api.create_workspace()['workspaceId']
    request = dict(workspaceId=wid)
    def describe():
        return api.describe_query_logging_configuration(**request)['queryLoggingConfiguration']
    error('ResourceNotFoundException', api.describe_query_logging_configuration, **request)
    error('ResourceNotFoundException', api.update_query_logging_configuration, **request, destinations=DESTINATIONS)
    result = api.create_query_logging_configuration(**request, destinations=DESTINATIONS, clientToken='create')
    assert result['ResponseMetadata']['HTTPStatusCode'] == 202
    assert result['status'] == {'statusCode': 'ACTIVE'}
    api.create_query_logging_configuration(**request, destinations=DESTINATIONS, clientToken='create')
    original = describe()
    assert original['destinations'] == DESTINATIONS
    assert original['workspace'] == wid
    assert original['createdAt'] == original['modifiedAt']
    error('ConflictException', api.create_query_logging_configuration, **request, destinations=DESTINATIONS)
    changed_destinations = [dict(DESTINATIONS[0], filters={'qspThreshold': 0})]
    api.update_query_logging_configuration(**request, destinations=changed_destinations, clientToken='update')
    changed = describe()
    assert changed['destinations'] == changed_destinations
    assert changed['createdAt'] == original['createdAt']
    assert changed['modifiedAt'] >= original['modifiedAt']
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert describe() == changed
    api.update_query_logging_configuration(**request, destinations=DESTINATIONS)
    api.update_query_logging_configuration(**request, destinations=changed_destinations, clientToken='update')
    assert describe()['destinations'] == DESTINATIONS
    assert api.delete_query_logging_configuration(**request, clientToken='delete')['ResponseMetadata']['HTTPStatusCode'] == 202
    error('ResourceNotFoundException', api.describe_query_logging_configuration, **request)
    error('ResourceNotFoundException', api.delete_query_logging_configuration, **request)
    api.create_query_logging_configuration(**request, destinations=DESTINATIONS)
    api.delete_query_logging_configuration(**request, clientToken='delete')
    assert describe()['destinations'] == DESTINATIONS
    api.update_workspace_configuration(**request, retentionPeriodInDays=10)
    api.delete_workspace(**request)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM aps_query_logging').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM aps_configuration').fetchone()[0] == 0


@pytest.mark.parametrize('destinations', [
    DESTINATIONS * 2,
    [dict(DESTINATIONS[0], cloudWatchLogs={'logGroupArn': 'not-an-arn'})],
    [dict(DESTINATIONS[0], cloudWatchLogs={'logGroupArn': DESTINATIONS[0]['cloudWatchLogs']['logGroupArn'].removesuffix(':*')})],
])
def test_query_logging_rejects_invalid_destinations(aps, destinations):
    _, api, _ = aps
    wid = api.create_workspace()['workspaceId']
    api.create_query_logging_configuration(workspaceId=wid, destinations=DESTINATIONS)
    original = api.describe_query_logging_configuration(workspaceId=wid)['queryLoggingConfiguration']
    error('ValidationException', api.update_query_logging_configuration, workspaceId=wid, destinations=destinations)
    assert api.describe_query_logging_configuration(workspaceId=wid)['queryLoggingConfiguration'] == original


def test_configuration_scope_and_failed_write(aps):
    _, api, database = aps
    wid = api.create_workspace()['workspaceId']
    api.update_workspace_configuration(workspaceId=wid, retentionPeriodInDays=30)
    api.create_query_logging_configuration(workspaceId=wid, destinations=DESTINATIONS)
    for other in [client(api.meta.endpoint_url, account='222222222222'),
                  client(api.meta.endpoint_url, region='eu-west-1')]:
        for method, arguments in [
            ('describe_workspace_configuration', {}),
            ('update_workspace_configuration', {'retentionPeriodInDays': 10}),
            ('describe_query_logging_configuration', {}),
            ('delete_query_logging_configuration', {}),
            ('create_query_logging_configuration', {'destinations': DESTINATIONS}),
            ('update_query_logging_configuration', {'destinations': DESTINATIONS}),
        ]:
            error('ResourceNotFoundException', getattr(other, method), workspaceId=wid, **arguments)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_configuration BEFORE UPDATE ON aps_configuration BEGIN SELECT RAISE(ABORT,'injected'); END")
    error('InternalServerException', api.update_workspace_configuration, workspaceId=wid,
          retentionPeriodInDays=60, clientToken='failed')
    assert api.describe_workspace_configuration(workspaceId=wid)['workspaceConfiguration']['retentionPeriodInDays'] == 30
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_configuration')
    api.update_workspace_configuration(workspaceId=wid, retentionPeriodInDays=60, clientToken='failed')
    assert api.describe_workspace_configuration(workspaceId=wid)['workspaceConfiguration']['retentionPeriodInDays'] == 60
