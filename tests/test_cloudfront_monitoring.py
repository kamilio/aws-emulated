import datetime as dt
import sqlite3

import pytest
import requests

from test_cloudfront import client, config, failure
from test_cloudfront_failover import backend, update
from test_cloudwatch_metrics import client as cloudwatch


def subscription(status='Enabled'):
    return {'RealtimeMetricsSubscriptionConfig': {'RealtimeMetricsSubscriptionStatus': status}}


def test_monitoring_subscription_lifecycle_scope_validation_restart(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint)
    dist = api.create_distribution(DistributionConfig=config())['Distribution']['Id']
    args = {'DistributionId': dist}
    for operation in [api.get_monitoring_subscription, api.delete_monitoring_subscription]:
        assert failure('NoSuchMonitoringSubscription', operation, **args)['ResponseMetadata']['HTTPStatusCode'] == 404
        failure('NoSuchDistribution', operation, DistributionId='missing')
    failure('NoSuchDistribution', api.create_monitoring_subscription, DistributionId='missing', MonitoringSubscription=subscription())
    failure('InvalidArgument', api.create_monitoring_subscription, **args, MonitoringSubscription=subscription('invalid'))
    created = api.create_monitoring_subscription(**args, MonitoringSubscription=subscription())
    assert created['MonitoringSubscription'] == subscription()
    assert created['ResponseMetadata']['HTTPStatusCode'] == 200
    assert failure('MonitoringSubscriptionAlreadyExists', api.create_monitoring_subscription, **args, MonitoringSubscription=subscription('Disabled'))['ResponseMetadata']['HTTPStatusCode'] == 409
    assert client(endpoint, region='eu-west-1').get_monitoring_subscription(**args)['MonitoringSubscription'] == subscription()
    failure('NoSuchDistribution', client(endpoint, key='111111111111').get_monitoring_subscription, **args)
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_monitoring_subscription(**args)['MonitoringSubscription'] == subscription()
    assert api.delete_monitoring_subscription(**args)['ResponseMetadata']['HTTPStatusCode'] == 200
    api.create_monitoring_subscription(**args, MonitoringSubscription=subscription('Disabled'))
    assert api.get_monitoring_subscription(**args)['MonitoringSubscription'] == subscription('Disabled')
    disabled = update(api, dist, Enabled=False)
    api.delete_distribution(Id=dist, IfMatch=disabled['ETag'])
    failure('NoSuchDistribution', api.get_monitoring_subscription, **args)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM cloudfront_monitoring_subscriptions').fetchone()[0] == 0


def test_local_viewer_metrics_subscription_gating_and_status_rates(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    metrics = cloudwatch(endpoint)
    start = dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=1)
    with backend('origin') as (port, routes, _, _):
        doc = api.create_distribution(DistributionConfig=config(port=port))['Distribution']
        dist = doc['Id']
        dims = [{'Name': 'DistributionId', 'Value': dist}, {'Name': 'Region', 'Value': 'Global'}]
        def points(name):
            return metrics.get_metric_statistics(Namespace='AWS/CloudFront', MetricName=name,
                Dimensions=dims, StartTime=start, EndTime=dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=1),
                Period=3600, Statistics=['Sum', 'SampleCount', 'Average'])['Datapoints']
        def request(status):
            routes['*'] = {'status': status}
            assert requests.get(endpoint + '/asset', headers={'Host': doc['DomainName']}, timeout=5).status_code == status
        request(200)
        assert points('Requests')[0]['Sum'] == 1
        assert points('403ErrorRate') == []
        api.create_monitoring_subscription(DistributionId=dist, MonitoringSubscription=subscription())
        request(403); request(503); request(200)
        assert points('403ErrorRate')[0]['Average'] == pytest.approx(100 / 3)
        assert points('503ErrorRate')[0]['Average'] == pytest.approx(100 / 3)
        api.delete_monitoring_subscription(DistributionId=dist)
        api.create_monitoring_subscription(DistributionId=dist, MonitoringSubscription=subscription('Disabled'))
        request(404)
        assert points('404ErrorRate')[0]['SampleCount'] == 3
        assert points('Requests')[0]['Sum'] == 5
        assert points('TotalErrorRate')[0]['Average'] == 60
        assert points('4xxErrorRate')[0]['Average'] == 40
        assert points('5xxErrorRate')[0]['Average'] == 20
        assert cloudwatch(endpoint, region='eu-west-1').list_metrics(Namespace='AWS/CloudFront')['Metrics'] == []
        assert cloudwatch(endpoint, account='111111111111').list_metrics(Namespace='AWS/CloudFront')['Metrics'] == []
        api.list_distributions()
        assert points('Requests')[0]['Sum'] == 5
