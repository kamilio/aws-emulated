"""Native SES metrics and exports use captured mail and local downloads."""
import csv
import io
import json
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

import pytest
import requests

from test_rds import error
from test_ses_tenants import client, send


@pytest.fixture
def exports(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.create_email_identity(EmailIdentity='example.test')
    api.create_configuration_set(ConfigurationSetName='local')
    start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    return endpoint, api, {'StartDate': start, 'EndDate': start + timedelta(days=1)}


def metrics_source(dates):
    return {'MetricsDataSource': dict(dates, Namespace='VDM',
        Dimensions={'CONFIGURATION_SET': ['local']},
        Metrics=[{'Name': 'SEND', 'Aggregation': 'VOLUME'}])}


def create_job(api, source, data_format='JSON'):
    return api.create_export_job(ExportDataSource=source,
                                ExportDestination={'DataFormat': data_format})['JobId']


def completed(api, job_id):
    deadline = time.monotonic() + 15
    while True:
        job = api.get_export_job(JobId=job_id)
        if job['JobStatus'] in ['COMPLETED', 'FAILED', 'CANCELLED']:
            assert job['JobStatus'] == 'COMPLETED', job
            assert job['CompletedTimestamp'] >= job['CreatedTimestamp']
            return job
        assert 'S3Url' not in job['ExportDestination']
        assert time.monotonic() < deadline, job
        time.sleep(0.05)


def download(endpoint, job):
    url = job['ExportDestination']['S3Url']
    assert urlparse(url).hostname == urlparse(endpoint).hostname
    response = requests.get(url, timeout=5)
    response.raise_for_status()
    if job['ExportDestination']['DataFormat'] == 'CSV':
        return list(csv.DictReader(io.StringIO(response.text)))
    return [json.loads(line) for line in response.text.splitlines() if line]


def test_batch_metrics_filters_scope_and_restart(exports, emulator):
    endpoint, api, dates = exports
    for _ in range(2):
        send(api, ConfigurationSetName='local')
    send(api)
    queries = [dict(dates, Id='sent', Namespace='VDM', Metric='SEND',
                    Dimensions={'CONFIGURATION_SET': 'local'}),
               dict(dates, Id='delivered', Namespace='VDM', Metric='DELIVERY'),
               dict(dates, Id='all', Namespace='VDM', Metric='SEND'),
               dict(dates, Id='missing', Namespace='VDM', Metric='SEND',
                    Dimensions={'CONFIGURATION_SET': 'missing'})]
    result = api.batch_get_metric_data(Queries=queries)
    assert not result.get('Errors')
    rows = {row['Id']: row for row in result['Results']}
    assert sum(rows['sent']['Values']) == 2
    assert sum(rows['all']['Values']) == 3
    assert sum(rows['delivered']['Values']) == 0
    assert sum(rows['missing']['Values']) == 0
    assert all(len(row['Timestamps']) == len(row['Values']) for row in rows.values())
    assert all(isinstance(stamp, datetime) for row in rows.values() for stamp in row['Timestamps'])
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        assert all(sum(row['Values']) == 0 for row in other.batch_get_metric_data(Queries=queries)['Results'])
    emulator.stop()
    emulator()
    assert api.batch_get_metric_data(Queries=queries)['Results'] == result['Results']


@pytest.mark.parametrize('data_format', ['CSV', 'JSON'])
def test_metrics_export_download_and_terminal_cancel(exports, data_format):
    endpoint, api, dates = exports
    send(api, ConfigurationSetName='local')
    send(api)
    source = metrics_source(dates)
    job_id = create_job(api, source, data_format)
    job = completed(api, job_id)
    assert job['JobId'] == job_id
    assert job['ExportSourceType'] == 'METRICS_DATA'
    assert job['ExportDataSource'] == source
    rows = download(endpoint, job)
    assert rows and sum(float(row['Value']) for row in rows) == 1
    assert all(row['Metric'] == 'SEND' and row['Aggregation'] == 'VOLUME' for row in rows)
    assert all(row['CONFIGURATION_SET'] == 'local' for row in rows)
    assert job['Statistics']['ExportedRecordsCount'] == len(rows)
    error('BadRequestException', api.cancel_export_job, JobId=job_id)


@pytest.mark.parametrize('data_format', ['CSV', 'JSON'])
def test_message_insights_include_exclude_and_csv_escaping(exports, data_format):
    endpoint, api, dates = exports
    subject = 'Local, "quoted" café'
    content = {'Simple': {'Subject': {'Data': subject}, 'Body': {'Text': {'Data': 'local'}}}}
    selected = send(api, Content=content, Destination={'ToAddresses': ['keep@example.test'],
                    'CcAddresses': ['exclude@example.test']})['MessageId']
    send(api, Destination={'ToAddresses': ['unrelated@example.test']})
    source = {'MessageInsightsDataSource': dict(dates,
        Include={'FromEmailAddress': ['sender@example.test'], 'Subject': [subject]},
        Exclude={'Destination': ['exclude@example.test']})}
    job = completed(api, create_job(api, source, data_format))
    assert job['ExportSourceType'] == 'MESSAGE_INSIGHTS'
    assert job['ExportDataSource'] == source
    rows = download(endpoint, job)
    assert len(rows) == 1
    assert rows[0]['MessageId'] == selected
    assert rows[0]['Destination'] == 'keep@example.test'
    assert rows[0]['Subject'] == subject
    assert rows[0]['LastDeliveryEvent'] == 'SEND'
    assert job['Statistics']['ExportedRecordsCount'] == 1


def test_export_pagination_cancel_scope_and_restart(exports, emulator):
    endpoint, api, dates = exports
    send(api, ConfigurationSetName='local')
    source = metrics_source(dates)
    cancelled = create_job(api, source)
    api.cancel_export_job(JobId=cancelled)
    cancelled_job = api.get_export_job(JobId=cancelled)
    assert cancelled_job['JobStatus'] == 'CANCELLED'
    assert 'S3Url' not in cancelled_job['ExportDestination']
    error('BadRequestException', api.cancel_export_job, JobId=cancelled)
    ids = {create_job(api, source) for _ in range(3)}
    for job_id in ids:
        completed(api, job_id)
    insight_id = create_job(api, {'MessageInsightsDataSource': dates})
    insight = completed(api, insight_id)
    filters = {'ExportSourceType': 'METRICS_DATA', 'JobStatus': 'COMPLETED', 'PageSize': 1}
    first = api.list_export_jobs(**filters)
    assert len(first['ExportJobs']) == 1
    token = first['NextToken']
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        assert other.list_export_jobs()['ExportJobs'] == []
        error('NotFoundException', other.get_export_job, JobId=insight_id)
        error('NotFoundException', other.cancel_export_job, JobId=insight_id)
    emulator.stop()
    emulator()
    seen = [first['ExportJobs'][0]['JobId']]
    while token:
        page = api.list_export_jobs(**filters, NextToken=token)
        seen.extend(job['JobId'] for job in page['ExportJobs'])
        token = page.get('NextToken')
    assert len(seen) == 3 and set(seen) == ids
    assert api.get_export_job(JobId=cancelled)['JobStatus'] == 'CANCELLED'
    restored = api.get_export_job(JobId=insight_id)
    assert restored['ExportDataSource'] == insight['ExportDataSource']
    assert download(endpoint, restored)[0]['MessageId']
    assert [job['JobId'] for job in api.list_export_jobs(JobStatus='CANCELLED')['ExportJobs']] == [cancelled]
    assert [job['JobId'] for job in api.list_export_jobs(ExportSourceType='MESSAGE_INSIGHTS')['ExportJobs']] == [insight_id]
    error('NotFoundException', api.get_export_job, JobId='missing')
    error('NotFoundException', api.cancel_export_job, JobId='missing')
    error('BadRequestException', api.list_export_jobs, NextToken='invalid')


def test_export_source_validation_and_empty_results(exports):
    endpoint, api, dates = exports
    destination = {'DataFormat': 'JSON'}
    for source in [{}, dict(metrics_source(dates), MessageInsightsDataSource=dates),
                   {'MessageInsightsDataSource': dict(dates, StartDate=dates['EndDate'] + timedelta(days=1))}]:
        error('BadRequestException', api.create_export_job,
              ExportDataSource=source, ExportDestination=destination)
    assert api.list_export_jobs()['ExportJobs'] == []
    job = completed(api, create_job(api, {'MessageInsightsDataSource': dates}))
    assert download(endpoint, job) == []
    assert job['Statistics']['ExportedRecordsCount'] == 0


def test_export_recovery_without_polling_and_link_renewal(exports, emulator, tmp_path):
    endpoint, api, dates = exports
    send(api)
    source = {'MessageInsightsDataSource': dates}
    error('BadRequestException', api.create_export_job, ExportDataSource=source,
          ExportDestination={'DataFormat': 'JSON', 'S3Url': 's3://example/export'})
    job_id = create_job(api, source)
    emulator.stop()
    database = tmp_path / 'state.sqlite'
    with sqlite3.connect(database) as db:
        status, = db.execute("SELECT json_extract(document,'$.JobStatus') FROM ses_resources "
                             "WHERE kind='export-job' AND name=?", (job_id,)).fetchone()
        assert status in ('CREATED', 'PROCESSING')
    emulator()
    deadline = time.monotonic() + 15
    with sqlite3.connect(database) as db:
        while not db.execute('SELECT 1 FROM ses_export_files WHERE job=?', (job_id,)).fetchone():
            assert time.monotonic() < deadline
            time.sleep(.05)
    job = api.get_export_job(JobId=job_id)
    original = download(endpoint, job)
    url = job['ExportDestination']['S3Url']
    with sqlite3.connect(database) as db:
        expiry, = db.execute('SELECT expires FROM ses_export_links WHERE job=?', (job_id,)).fetchone()
        assert 290 < expiry - time.time() <= 300
        db.execute('UPDATE ses_export_links SET expires=0 WHERE job=?', (job_id,))
    assert requests.get(url, timeout=5).status_code == 404
    send(api)
    renewed = api.get_export_job(JobId=job_id)
    assert renewed['ExportDestination']['S3Url'] != url
    assert download(endpoint, renewed) == original and len(original) == 1


def test_message_insights_wildcards_and_combined_exclusions(exports):
    endpoint, api, dates = exports
    for subject, recipient in [('A*B', 'keep'), ('A*B', 'drop'), ('AxB', 'keep')]:
        send(api, Destination={'ToAddresses': [recipient + '@example.test']},
             Content={'Simple': {'Subject': {'Data': subject}, 'Body': {'Text': {'Data': 'local'}}}})
    source = {'MessageInsightsDataSource': dict(dates,
        Include={'Subject': [r'A\*B'], 'Destination': ['*@example.test', 'other@example.org']},
        Exclude={'Destination': ['drop*'], 'FromEmailAddress': ['*example*']})}
    rows = download(endpoint, completed(api, create_job(api, source)))
    assert [(row['Subject'], row['Destination']) for row in rows] == [('A*B', 'keep@example.test')]
    source['MessageInsightsDataSource']['Include']['Subject'] = ['A*B']
    error('BadRequestException', create_job, api=api, source=source)


def test_vdm_send_eligibility_and_invalid_queries(exports):
    _, api, dates = exports
    send(api)
    send(api, Destination={'ToAddresses': ['first@example.test', 'second@example.test']})
    send(api, Destination={'ToAddresses': ['success@simulator.amazonses.com']})
    query = dict(dates, Id='total', Namespace='VDM', Metric='SEND')
    result = api.batch_get_metric_data(Queries=[query])
    assert sum(result['Results'][0]['Values']) == 1
    error('BadRequestException', api.batch_get_metric_data, Queries=[query, query])
    error('BadRequestException', api.batch_get_metric_data, Queries=[dict(query, Metric='OTHER')])
