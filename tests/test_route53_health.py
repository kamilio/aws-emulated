import datetime as dt
import time

import boto3
from botocore.config import Config

from test_launch_templates import error
from test_route53 import client


def cloudwatch(endpoint, region='us-east-1'):
    return boto3.client('cloudwatch', endpoint_url=endpoint, region_name=region,
                        aws_access_key_id='test', aws_secret_access_key='test',
                        config=Config(retries={'max_attempts': 0}))


def alarm(api, name='health', **changes):
    values = dict(AlarmName=name, Namespace='HealthTests', MetricName=name,
                  Statistic='Average', Period=60, EvaluationPeriods=1, Threshold=5,
                  ComparisonOperator='GreaterThanThreshold')
    values.update(changes)
    api.put_metric_alarm(**values)


def create(api, reference='health', name='health', **changes):
    config = dict(Type='CLOUDWATCH_METRIC', AlarmIdentifier=dict(Name=name, Region='us-east-1'))
    config.update(changes)
    return api.create_health_check(CallerReference=reference, HealthCheckConfig=config)['HealthCheck']


def healthy(api, identifier):
    status = api.get_health_check_status(HealthCheckId=identifier)['HealthCheckObservations']
    return status[0]['StatusReport']['Status'].startswith('Success:')


def test_health_crud_pagination_tags_scope_restart(emulator):
    process, endpoint, _ = emulator()
    api, cw = client(endpoint), cloudwatch(endpoint)
    alarm(cw)
    first = create(api)
    identifier = first['Id']
    assert create(api) == first
    error('HealthCheckAlreadyExists', create, api=api, Inverted=True)
    second = create(api, reference='second')
    assert api.get_health_check_count()['HealthCheckCount'] == 2
    rows = [h for p in api.get_paginator('list_health_checks').paginate(PaginationConfig={'PageSize': '1'}) for h in p['HealthChecks']]
    assert {h['Id'] for h in rows} == {identifier, second['Id']}
    assert client(endpoint, region='eu-west-1').get_health_check(HealthCheckId=identifier)['HealthCheck'] == first
    error('NoSuchHealthCheck', client(endpoint, key='222222222222').get_health_check, HealthCheckId=identifier)
    assert client(endpoint, key='222222222222').get_health_check_count()['HealthCheckCount'] == 0
    api.change_tags_for_resource(ResourceType='healthcheck', ResourceId=identifier, AddTags=[{'Key': 'purpose', 'Value': 'local'}])
    assert api.list_tags_for_resources(ResourceType='healthcheck', ResourceIds=[identifier])['ResourceTagSets'][0]['Tags'] == [{'Key': 'purpose', 'Value': 'local'}]
    updated = api.update_health_check(HealthCheckId=identifier, HealthCheckVersion=1, Disabled=True)['HealthCheck']
    assert updated['HealthCheckVersion'] == 2 and updated['HealthCheckConfig']['Disabled']
    error('HealthCheckVersionMismatch', api.update_health_check, HealthCheckId=identifier, HealthCheckVersion=1, Disabled=False)
    process.terminate(); process.wait(timeout=10); emulator()
    assert api.get_health_check(HealthCheckId=identifier)['HealthCheck'] == updated
    assert healthy(api, identifier)
    api.delete_health_check(HealthCheckId=identifier)
    error('NoSuchHealthCheck', api.get_health_check, HealthCheckId=identifier)
    assert api.get_health_check_count()['HealthCheckCount'] == 1


def test_health_real_metrics_ignore_manual_state_and_snapshot_alarm(emulator):
    _, endpoint, _ = emulator()
    api, cw = client(endpoint), cloudwatch(endpoint)
    alarm(cw)
    timestamp = dt.datetime.fromtimestamp(int(time.time() // 60) * 60 - 30, dt.timezone.utc)
    cw.put_metric_data(Namespace='HealthTests', MetricData=[dict(MetricName='health', Timestamp=timestamp, Value=10)])
    identifier = create(api)['Id']
    cw.set_alarm_state(AlarmName='health', StateValue='OK', StateReason='manual override')
    assert not healthy(api, identifier)
    assert api.get_health_check_last_failure_reason(HealthCheckId=identifier)['HealthCheckObservations']
    alarm(cw, Threshold=100)
    api.update_health_check(HealthCheckId=identifier, Inverted=False)
    assert not healthy(api, identifier)  # Config is a snapshot until AlarmIdentifier is updated.
    api.update_health_check(HealthCheckId=identifier, AlarmIdentifier=dict(Name='health', Region='us-east-1'))
    cw.set_alarm_state(AlarmName='health', StateValue='ALARM', StateReason='manual override')
    assert healthy(api, identifier)
    api.update_health_check(HealthCheckId=identifier, Inverted=True)
    assert not healthy(api, identifier)
    api.update_health_check(HealthCheckId=identifier, Disabled=True, Inverted=False)
    assert healthy(api, identifier)


def test_health_missing_data_options_and_rejected_alarm_types(emulator):
    _, endpoint, _ = emulator()
    api, cw = client(endpoint), cloudwatch(endpoint)
    alarm(cw, TreatMissingData='breaching')
    for option, expected in [('Healthy', True), ('Unhealthy', False), ('LastKnownStatus', True)]:
        identifier = create(api, reference=option, InsufficientDataHealthStatus=option)['Id']
        assert healthy(api, identifier) is expected
    error('InvalidInput', create, api=api, reference='missing', name='absent')
    error('NotImplemented', api.create_health_check, CallerReference='network', HealthCheckConfig=dict(Type='HTTP', IPAddress='192.0.2.1', Port=80))
    alarm(cw, name='high-resolution', Period=10)
    error('NotImplemented', create, api=api, reference='high-resolution', name='high-resolution')
    alarm(cw, name='m-of-n', EvaluationPeriods=3, DatapointsToAlarm=2)
    error('NotImplemented', create, api=api, reference='m-of-n', name='m-of-n')


def test_health_marker_identifies_first_result_on_next_page(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    alarm(cloudwatch(endpoint))
    ids = sorted(create(api, reference=str(i))['Id'] for i in range(3))
    first = api.list_health_checks(MaxItems='1')
    assert first['NextMarker'] == ids[1]
    second = api.list_health_checks(Marker=first['NextMarker'], MaxItems='1001')
    assert second['Marker'] == ids[1]
    assert [row['Id'] for row in second['HealthChecks']] == ids[1:]
    assert not second['IsTruncated'] and 'NextMarker' not in second
    assert len(api.list_health_checks(MaxItems='1000')['HealthChecks']) == 3
