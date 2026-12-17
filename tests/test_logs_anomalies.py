"""Deterministic local pattern novelty, suppression and persisted detector metadata."""
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_logs import client, setup


def put(api, messages, group='application'):
    now = int(time.time() * 1000)
    api.put_log_events(logGroupName=group, logStreamName='app', logEvents=[{'timestamp': now+i, 'message': message} for i, message in enumerate(messages)])


def detector(api, group='application', **options):
    arn = api.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['logGroupArn']
    return api.create_log_anomaly_detector(logGroupArnList=[arn], **options)['anomalyDetectorArn']


def test_pattern_baseline_real_samples_histograms_tags_and_restart(emulator):
    process, endpoint, db = emulator(); api = client(endpoint); setup(api, 'application')
    put(api, ['INFO request 10 duration 20 ms', 'INFO request 11 duration 25 ms'])
    arn = detector(api, detectorName='local', evaluationFrequency='ONE_MIN', tags={'owner': 'dev'})
    assert api.get_log_anomaly_detector(anomalyDetectorArn=arn)['anomalyDetectorStatus'] == 'ANALYZING'
    assert api.list_anomalies(anomalyDetectorArn=arn)['anomalies'] == []
    put(api, ['INFO request 200 duration 99 ms', 'ERROR connection 10.0.0.1 refused code 50', 'ERROR connection 10.0.0.2 refused code 51'])
    rows = api.list_anomalies(anomalyDetectorArn=arn)['anomalies']; assert len(rows) == 1
    anomaly = rows[0]
    assert anomaly['patternString'] == 'ERROR connection <*> refused code <*>'
    assert anomaly['priority'] == 'HIGH' and anomaly['state'] == 'Active' and anomaly['active']
    assert sum(anomaly['histogram'].values()) == 2
    assert len(anomaly['logSamples']) == 2 and anomaly['logSamples'][0]['message'].endswith('50')
    tokens = [token for token in anomaly['patternTokens'] if token['isDynamic']]
    assert tokens[0]['enumerations'] == {'10.0.0.1': 1, '10.0.0.2': 1}
    assert tokens[1]['dynamicTokenPosition'] == 2
    api.tag_resource(resourceArn=arn, tags={'team': 'runtime'}); api.untag_resource(resourceArn=arn, tagKeys=['owner'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'team': 'runtime'}
    process.terminate(); process.wait(timeout=10); emulator()
    put(api, ['ERROR connection 10.0.0.3 refused code 52'])
    latest = api.list_anomalies(anomalyDetectorArn=arn)['anomalies'][0]
    assert latest['anomalyId'] == anomaly['anomalyId'] and sum(latest['histogram'].values()) == 3
    api.delete_log_group(logGroupName='application')
    assert api.list_log_anomaly_detectors()['anomalyDetectors'] == []
    with sqlite3.connect(db) as connection:
        for table in ['logs_anomaly_detectors', 'logs_anomaly_patterns', 'logs_anomalies']:
            assert connection.execute('SELECT count(*) FROM '+table).fetchone()[0] == 0


def test_suppression_unsuppression_pattern_baseline_pause_and_filters(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, 'application')
    put(api, ['normal 1'])
    arn = detector(api, filterPattern='ERROR')
    put(api, ['WARN not selected', 'ERROR failure 1'])
    item = api.list_anomalies(anomalyDetectorArn=arn)['anomalies'][0]
    api.update_anomaly(anomalyDetectorArn=arn, anomalyId=item['anomalyId'], suppressionType='LIMITED', suppressionPeriod={'value': 1, 'suppressionUnit': 'SECONDS'})
    assert api.list_anomalies(anomalyDetectorArn=arn, suppressionState='UNSUPPRESSED')['anomalies'] == []
    assert api.list_anomalies(anomalyDetectorArn=arn, suppressionState='SUPPRESSED')['anomalies'][0]['state'] == 'Suppressed'
    deadline = time.monotonic() + 3
    while not api.list_anomalies(anomalyDetectorArn=arn, suppressionState='UNSUPPRESSED')['anomalies']:
        assert time.monotonic() < deadline; time.sleep(.1)
    api.update_anomaly(anomalyDetectorArn=arn, patternId=item['patternId'], suppressionType='INFINITE')
    put(api, ['ERROR failure 2'])
    suppressed = api.list_anomalies(anomalyDetectorArn=arn)['anomalies'][0]
    assert suppressed['isPatternLevelSuppression'] and suppressed['suppressedUntil'] == 0
    api.update_anomaly(anomalyDetectorArn=arn, anomalyId=item['anomalyId'])
    assert not api.list_anomalies(anomalyDetectorArn=arn)['anomalies'][0]['suppressed']
    api.update_anomaly(anomalyDetectorArn=arn, patternId=item['patternId'], baseline=True)
    put(api, ['ERROR failure 3'])
    assert api.list_anomalies(anomalyDetectorArn=arn)['anomalies'][0]['state'] == 'Baseline'
    api.update_log_anomaly_detector(anomalyDetectorArn=arn, enabled=False)
    put(api, ['ERROR while paused'])
    assert len(api.list_anomalies(anomalyDetectorArn=arn)['anomalies']) == 1
    assert api.get_log_anomaly_detector(anomalyDetectorArn=arn)['anomalyDetectorStatus'] == 'PAUSED'
    api.update_log_anomaly_detector(anomalyDetectorArn=arn, enabled=True, filterPattern='WARN')
    put(api, ['ERROR ignored now', 'WARN selected now'])
    assert len(api.list_anomalies(anomalyDetectorArn=arn)['anomalies']) == 2


def test_scope_pagination_validation_and_visibility(emulator):
    _, endpoint, db = emulator(); api = client(endpoint); setup(api, 'application')
    first = detector(api); second = detector(api)
    put(api, ['ERROR first pattern', 'WARN second pattern', 'INFO third pattern'])
    page = api.list_log_anomaly_detectors(limit=1)
    assert len(page['anomalyDetectors']) == 1 and len(api.list_log_anomaly_detectors(nextToken=page['nextToken'])['anomalyDetectors']) == 1
    page = api.list_anomalies(anomalyDetectorArn=first, limit=1)
    assert len(api.list_anomalies(anomalyDetectorArn=first, nextToken=page['nextToken'])['anomalies']) == 2
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.list_anomalies(anomalyDetectorArn=second, nextToken=page['nextToken'])
    for other in [client(endpoint, account='111122223333'), client(endpoint, region='us-west-2')]:
        assert other.list_anomalies()['anomalies'] == []
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            other.get_log_anomaly_detector(anomalyDetectorArn=first)
    for options in [{'enabled': True, 'anomalyVisibilityTime': 6}, {'enabled': True, 'evaluationFrequency': 'NEVER'}, {'enabled': True, 'filterPattern': '{ broken'}]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.update_log_anomaly_detector(anomalyDetectorArn=first, **options)
    assert api.get_log_anomaly_detector(anomalyDetectorArn=first)['evaluationFrequency'] == 'FIVE_MIN'
    sample = page['anomalies'][0]
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.update_anomaly(anomalyDetectorArn=first, anomalyId=sample['anomalyId'], suppressionType='LIMITED', suppressionPeriod={'value': -1, 'suppressionUnit': 'HOURS'})
    # Advance persisted observation age without sleeping for the seven-day minimum.
    with sqlite3.connect(db) as connection:
        connection.execute("UPDATE logs_anomalies SET document=json_set(document,'$.firstSeen',?) WHERE detector=?", [int(time.time())-30*86400, first])
    assert all(row['state'] == 'Baseline' and not row['active'] for row in api.list_anomalies(anomalyDetectorArn=first)['anomalies'])
    api.delete_log_anomaly_detector(anomalyDetectorArn=second)
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_log_anomaly_detector(anomalyDetectorArn=second)


def test_analysis_limits_preserve_raw_events_and_allow_reenable(emulator):
    process, endpoint, db = emulator(); api = client(endpoint); setup(api, 'application')
    put(api, [f'normal request {i}' for i in range(300)])
    arn = detector(api)
    put(api, ['normal request 999'])
    assert api.list_anomalies(anomalyDetectorArn=arn)['anomalies'] == []
    oversized = 'x' * 65537
    put(api, [oversized])
    assert api.get_log_anomaly_detector(anomalyDetectorArn=arn)['anomalyDetectorStatus'] == 'FAILED'
    raw = api.get_log_events(logGroupName='application', logStreamName='app', startFromHead=True)['events']
    assert any(event['message'] == oversized for event in raw)
    with sqlite3.connect(db) as connection:
        saved = json.loads(connection.execute('SELECT document FROM logs_anomaly_detectors WHERE arn=?', [arn]).fetchone()[0])
        assert '64 KiB' in saved['localFailureReason']
    process.terminate(); process.wait(timeout=10); emulator()
    assert api.get_log_anomaly_detector(anomalyDetectorArn=arn)['anomalyDetectorStatus'] == 'FAILED'
    api.update_log_anomaly_detector(anomalyDetectorArn=arn, enabled=True)
    put(api, ['ERROR resumed 1'])
    assert api.list_anomalies(anomalyDetectorArn=arn)['anomalies'][0]['patternString'] == 'ERROR resumed <*>'
    # Historical training also reports its limit without corrupting event ingestion.
    second = detector(api)
    assert api.get_log_anomaly_detector(anomalyDetectorArn=second)['anomalyDetectorStatus'] == 'FAILED'
