"""AMP anomaly detector control plane through the native boto3 service model."""
import os
import sqlite3

import boto3
from botocore.config import Config
import pytest

from test_aps import ACCOUNT, aps, body, client
from test_oam import error


CONFIGURATION = {'randomCutForest': {'query': 'sum(rate(http_requests_total[5m]))',
                                    'shingleSize': 8, 'sampleSize': 256}}
CHANGED = {'randomCutForest': {'query': 'avg(rate(http_requests_total[5m]))',
                              'shingleSize': 16, 'sampleSize': 512,
                              'ignoreNearExpectedFromAbove': {'amount': 2.5},
                              'ignoreNearExpectedFromBelow': {'ratio': 0.1}}}


def test_detector_lifecycle_tags_restart_and_workspace_cascade(aps, emulator):
    _, api, _ = aps
    wid = api.create_workspace()['workspaceId']
    created = api.create_anomaly_detector(workspaceId=wid, alias='requests',
        configuration=CONFIGURATION, evaluationIntervalInSeconds=60,
        missingDataAction={'skip': True}, labels={'team': 'app'}, tags={'owner': 'app'})
    did, arn = created['anomalyDetectorId'], created['arn']
    request = dict(workspaceId=wid, anomalyDetectorId=did)
    assert did.startswith('ad-')
    assert arn == f'arn:aws:aps:us-east-1:{ACCOUNT}:anomalydetector/{wid}/{did}'
    assert created['ResponseMetadata']['HTTPStatusCode'] == 202
    assert created['status'] == {'statusCode': 'ACTIVE'}
    original = api.describe_anomaly_detector(**request)['anomalyDetector']
    assert original['configuration'] == CONFIGURATION
    assert original['alias'] == 'requests'
    assert original['createdAt'] == original['modifiedAt']
    assert original['labels'] == {'team': 'app'}
    assert original['missingDataAction'] == {'skip': True}
    assert original['tags'] == {'owner': 'app'}
    api.tag_resource(resourceArn=arn, tags={'owner': 'ops', 'keep': 'yes'})
    api.untag_resource(resourceArn=arn, tagKeys=['owner', 'absent'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'keep': 'yes'}
    updated = api.put_anomaly_detector(**request, configuration=CHANGED,
        evaluationIntervalInSeconds=120, missingDataAction={'markAsAnomaly': True}, labels={})
    assert updated['ResponseMetadata']['HTTPStatusCode'] == 202
    assert updated['anomalyDetectorId'] == did and updated['arn'] == arn
    assert updated['status'] == {'statusCode': 'ACTIVE'}
    changed = api.describe_anomaly_detector(**request)['anomalyDetector']
    assert changed['configuration'] == CHANGED
    assert changed['evaluationIntervalInSeconds'] == 120
    assert changed['missingDataAction'] == {'markAsAnomaly': True}
    assert changed['labels'] == {} and changed['tags'] == {'keep': 'yes'}
    assert changed['alias'] == original['alias']
    assert changed['createdAt'] == original['createdAt']
    assert changed['modifiedAt'] >= original['modifiedAt']
    summary = api.list_anomaly_detectors(workspaceId=wid)['anomalyDetectors'][0]
    assert summary == {key: changed[key] for key in
        ['arn', 'anomalyDetectorId', 'alias', 'status', 'createdAt', 'modifiedAt', 'tags']}
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert api.describe_anomaly_detector(**request)['anomalyDetector'] == changed
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'keep': 'yes'}
    assert api.delete_anomaly_detector(**request)['ResponseMetadata']['HTTPStatusCode'] == 202
    error('ResourceNotFoundException', api.describe_anomaly_detector, **request)
    error('ResourceNotFoundException', api.put_anomaly_detector, **request, configuration=CONFIGURATION)
    error('ResourceNotFoundException', api.delete_anomaly_detector, **request)
    assert api.list_anomaly_detectors(workspaceId=wid)['anomalyDetectors'] == []
    created = api.create_anomaly_detector(workspaceId=wid, alias='requests', configuration=CONFIGURATION)
    api.delete_workspace(workspaceId=wid)
    error('ResourceNotFoundException', api.describe_anomaly_detector,
          workspaceId=wid, anomalyDetectorId=created['anomalyDetectorId'])
    error('ResourceNotFoundException', api.list_tags_for_resource, resourceArn=created['arn'])


def test_detector_receipts_survive_changes_restart_and_deletion(aps, emulator):
    _, api, _ = aps
    wid = api.create_workspace()['workspaceId']
    create = dict(workspaceId=wid, alias='receipts', configuration=CONFIGURATION,
                  tags={'version': 'one'}, clientToken='create')
    created = api.create_anomaly_detector(**create)
    request = dict(workspaceId=wid, anomalyDetectorId=created['anomalyDetectorId'])
    put = dict(request, configuration=CHANGED, clientToken='put')
    updated = api.put_anomaly_detector(**put)
    api.tag_resource(resourceArn=created['arn'], tags={'version': 'two'})
    api.put_anomaly_detector(**request, configuration=CONFIGURATION)
    current = api.describe_anomaly_detector(**request)['anomalyDetector']
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert body(api.create_anomaly_detector(**create)) == body(created)
    assert body(api.put_anomaly_detector(**put)) == body(updated)
    assert api.describe_anomaly_detector(**request)['anomalyDetector'] == current
    for change in [{'alias': 'other'}, {'configuration': CHANGED}, {'tags': {'version': 'two'}}]:
        error('ConflictException', api.create_anomaly_detector, **(create | change))
    error('ConflictException', api.put_anomaly_detector, **(put | {'configuration': CONFIGURATION}))
    deleted = api.delete_anomaly_detector(**request, clientToken='delete')
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert body(api.delete_anomaly_detector(**request, clientToken='delete')) == body(deleted)
    assert body(api.create_anomaly_detector(**create)) == body(created)
    assert body(api.put_anomaly_detector(**put)) == body(updated)
    error('ResourceNotFoundException', api.describe_anomaly_detector, **request)
    assert api.list_anomaly_detectors(workspaceId=wid)['anomalyDetectors'] == []


@pytest.mark.parametrize('region,partition', [
    ('us-east-1', 'aws'), ('cn-north-1', 'aws-cn'), ('us-gov-west-1', 'aws-us-gov')])
def test_detector_scope_and_partition(aps, region, partition):
    _, base, _ = aps
    api = client(base.meta.endpoint_url, region=region)
    wid = api.create_workspace()['workspaceId']
    created = api.create_anomaly_detector(workspaceId=wid, alias='scoped',
        configuration=CONFIGURATION, clientToken='scope')
    assert created['arn'].startswith(f'arn:{partition}:aps:{region}:{ACCOUNT}:anomalydetector/{wid}/')
    request = dict(workspaceId=wid, anomalyDetectorId=created['anomalyDetectorId'])
    other_wid = api.create_workspace()['workspaceId']
    error('ResourceNotFoundException', api.describe_anomaly_detector,
          **(request | {'workspaceId': other_wid}))
    other = api.create_anomaly_detector(workspaceId=other_wid, alias='scoped',
        configuration=CONFIGURATION, clientToken='scope')
    assert other['anomalyDetectorId'] != created['anomalyDetectorId']
    for foreign in [client(base.meta.endpoint_url, account='222222222222', region=region),
                    client(base.meta.endpoint_url, region='eu-west-1')]:
        error('ResourceNotFoundException', foreign.list_anomaly_detectors, workspaceId=wid)
        error('ResourceNotFoundException', foreign.create_anomaly_detector,
              workspaceId=wid, alias='scoped', configuration=CONFIGURATION)
        error('ResourceNotFoundException', foreign.describe_anomaly_detector, **request)
        error('ResourceNotFoundException', foreign.put_anomaly_detector, **request, configuration=CONFIGURATION)
        error('ResourceNotFoundException', foreign.delete_anomaly_detector, **request)
        error('ValidationException', foreign.list_tags_for_resource, resourceArn=created['arn'])


def test_detector_pagination_alias_filter_and_restart(aps, emulator):
    _, api, _ = aps
    wid = api.create_workspace()['workspaceId']
    created = [api.create_anomaly_detector(workspaceId=wid, alias=alias, configuration=CONFIGURATION)
               for alias in ['app', 'app-other', 'other', 'App']]
    assert [item['anomalyDetectorId'] for item in
        api.list_anomaly_detectors(workspaceId=wid, alias='app')['anomalyDetectors']] == [created[0]['anomalyDetectorId']]
    expected = sorted(item['anomalyDetectorId'] for item in created)
    pages = list(api.get_paginator('list_anomaly_detectors').paginate(
        workspaceId=wid, PaginationConfig={'PageSize': 2}))
    assert [item['anomalyDetectorId'] for page in pages for item in page['anomalyDetectors']] == expected
    assert 'nextToken' not in pages[-1]
    token = pages[0]['nextToken']
    api.delete_anomaly_detector(workspaceId=wid, anomalyDetectorId=expected[1])
    emulator.stop()
    emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert [item['anomalyDetectorId'] for item in
        api.list_anomaly_detectors(workspaceId=wid, nextToken=token)['anomalyDetectors']] == expected[2:]
    error('ValidationException', api.list_anomaly_detectors, workspaceId=wid, nextToken=token, alias='app')
    other_wid = api.create_workspace()['workspaceId']
    error('ValidationException', api.list_anomaly_detectors, workspaceId=other_wid, nextToken=token)
    error('ValidationException', api.list_anomaly_detectors, workspaceId=wid, nextToken='invalid')


@pytest.mark.parametrize('change', [
    {'alias': 'bad alias'}, {'alias': '_bad'},
    {'evaluationIntervalInSeconds': 29}, {'evaluationIntervalInSeconds': 86401},
    {'missingDataAction': {}}, {'missingDataAction': {'skip': True, 'markAsAnomaly': True}},
    {'configuration': {}}, {'configuration': {'randomCutForest': {'query': ''}}},
    {'configuration': {'randomCutForest': {'query': 'sum(up)', 'shingleSize': 1}}},
    {'configuration': {'randomCutForest': {'query': 'sum(up)', 'sampleSize': 1025}}},
    {'configuration': {'randomCutForest': {'query': 'sum(up)', 'ignoreNearExpectedFromAbove': {'amount': -1}}}},
    {'labels': {'bad-label': 'value'}}, {'labels': {'__reserved': 'value'}},
    {'clientToken': 'with space'},
])
def test_detector_validation_is_atomic(aps, change):
    _, base, _ = aps
    api = boto3.client('amp', endpoint_url=base.meta.endpoint_url, region_name='us-east-1',
        aws_access_key_id=ACCOUNT, aws_secret_access_key='test',
        config=Config(parameter_validation=False, retries={'max_attempts': 0},
                      connect_timeout=3, read_timeout=10))
    wid = api.create_workspace()['workspaceId']
    create = dict(workspaceId=wid, alias='valid', configuration=CONFIGURATION)
    error('ValidationException', api.create_anomaly_detector, **(create | change))
    assert api.list_anomaly_detectors(workspaceId=wid)['anomalyDetectors'] == []
    created = api.create_anomaly_detector(**create)
    request = dict(workspaceId=wid, anomalyDetectorId=created['anomalyDetectorId'])
    original = api.describe_anomaly_detector(**request)['anomalyDetector']
    if 'alias' not in change:
        error('ValidationException', api.put_anomaly_detector,
              **(dict(request, configuration=CONFIGURATION) | change))
        assert api.describe_anomaly_detector(**request)['anomalyDetector'] == original


def test_detector_defaults(aps):
    _, api, _ = aps
    wid = api.create_workspace()['workspaceId']
    created = api.create_anomaly_detector(workspaceId=wid, alias='defaults',
        configuration={'randomCutForest': {'query': 'sum(up)'}})
    detector = api.describe_anomaly_detector(workspaceId=wid,
        anomalyDetectorId=created['anomalyDetectorId'])['anomalyDetector']
    assert detector['evaluationIntervalInSeconds'] == 60
    assert detector['configuration']['randomCutForest'] == {
        'query': 'sum(up)', 'shingleSize': 8, 'sampleSize': 256}


def test_detector_receipt_failure_rolls_back_all_mutations(aps):
    _, api, path = aps
    wid = api.create_workspace()['workspaceId']
    create = dict(workspaceId=wid, alias='atomic', configuration=CONFIGURATION, clientToken='create')

    def reject(method, **params):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TRIGGER reject BEFORE INSERT ON aps_receipts BEGIN SELECT RAISE(ABORT,'injected'); END")
        error('InternalServerException', method, **params)
        with sqlite3.connect(path) as db:
            db.execute('DROP TRIGGER reject')

    reject(api.create_anomaly_detector, **create)
    assert api.list_anomaly_detectors(workspaceId=wid)['anomalyDetectors'] == []
    did = api.create_anomaly_detector(**create)['anomalyDetectorId']
    key = dict(workspaceId=wid, anomalyDetectorId=did)
    reject(api.put_anomaly_detector, **key, configuration=CHANGED, clientToken='update')
    assert api.describe_anomaly_detector(**key)['anomalyDetector']['configuration'] == CONFIGURATION
    api.put_anomaly_detector(**key, configuration=CHANGED, clientToken='update')
    reject(api.delete_anomaly_detector, **key, clientToken='delete')
    assert api.describe_anomaly_detector(**key)['anomalyDetector']['configuration'] == CHANGED
    api.delete_anomaly_detector(**key, clientToken='delete')


def test_detector_outer_promql_aggregation(aps):
    _, api, _ = aps
    wid = api.create_workspace()['workspaceId']
    for query in ['rate(up[5m])', 'sum(up) + 1', 'count()', 'min by (bad-label) (up)', 'sum((up)']:
        error('ValidationException', api.create_anomaly_detector, workspaceId=wid, alias='invalid',
              configuration={'randomCutForest': {'query': query}})
    for i, query in enumerate(['sum by (job) (rate(requests{path=")"}[5m]))',
                               'avg(up) without (instance)', '(quantile(0.95, latency))']):
        response = api.create_anomaly_detector(workspaceId=wid, alias=f'grouped-{i}',
            configuration={'randomCutForest': {'query': query}})
        doc = api.describe_anomaly_detector(workspaceId=wid, anomalyDetectorId=response['anomalyDetectorId'])
        assert doc['anomalyDetector']['configuration']['randomCutForest']['query'] == query
