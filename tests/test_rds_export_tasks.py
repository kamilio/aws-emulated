"""Native SDK export lifecycle with synthetic local Aurora sources; no data transfer."""
import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from test_rds import client, error


def source(state, kind='cluster-snapshot', status='available', engine='aurora-postgresql'):
    arn = f'arn:aws:rds:us-east-1:000000000000:{kind}:export-source'
    document = dict(Status=status, Engine=engine, SnapshotCreateTime='2026-01-01T00:00:00Z')
    with sqlite3.connect(state) as db:
        db.execute('INSERT OR REPLACE INTO rds_resources(account,region,kind,name,document) VALUES(?,?,?,?,?)',
                   ('000000000000', 'us-east-1', kind, 'export-source', json.dumps(document)))
    return arn


def start(api, arn, identifier='local-export', **changes):
    request = dict(ExportTaskIdentifier=identifier, SourceArn=arn, S3BucketName='export-bucket',
                   IamRoleArn='arn:aws:iam::000000000000:role/export', KmsKeyId='alias/local-export',
                   S3Prefix='exports/example', ExportOnly=['app.public.jobs'])
    return api.start_export_task(**(request | changes))


def task(api, identifier='local-export'):
    return api.describe_export_tasks(ExportTaskIdentifier=identifier)['ExportTasks'][0]


def expire(state):
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.TaskStartTime',?) WHERE kind='export-task'",
                   ((datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat(),))


@pytest.mark.parametrize('kind', ['cluster', 'cluster-snapshot', 'snapshot'])
def test_export_admission_cancel_restart_and_scope(emulator, kind):
    process, endpoint, state = emulator()
    api = client(endpoint)
    arn = source(state, kind)
    created = start(api, arn)
    assert created['Status'] == 'STARTING'
    assert created['SourceType'] == ('CLUSTER' if kind == 'cluster' else 'SNAPSHOT')
    assert created['ExportOnly'] == ['app.public.jobs']
    assert created['PercentProgress'] == created['TotalExtractedDataInGB'] == 0
    assert 'no data was exported' in created['WarningMessage']
    assert isinstance(created['TaskStartTime'], datetime)
    if kind != 'cluster':
        assert isinstance(created['SnapshotTime'], datetime)
    assert task(api)['Status'] == 'STARTING'
    canceled = api.cancel_export_task(ExportTaskIdentifier='local-export')
    assert canceled['Status'] == 'CANCELED' and isinstance(canceled['TaskEndTime'], datetime)
    error('InvalidExportTaskStateFault', api.cancel_export_task, ExportTaskIdentifier='local-export')
    error('ExportTaskAlreadyExistsFault', start, api=api, arn=arn)
    process.terminate(); process.wait(timeout=15); emulator()
    assert task(api)['Status'] == 'CANCELED'
    for scoped in [client(endpoint, region='us-west-2'), client(endpoint, account='222222222222')]:
        assert scoped.describe_export_tasks()['ExportTasks'] == []
        error('ExportTaskNotFoundFault', task, api=scoped)
    error('ExportTaskNotFoundFault', api.cancel_export_task, ExportTaskIdentifier='missing')


def test_export_failure_filters_and_pagination(emulator):
    _, endpoint, state = emulator()
    api = client(endpoint)
    arn = source(state)
    for i in range(21):
        start(api, arn, identifier=f'export-{i:02d}')
    expire(state)
    failed = task(api, 'export-00')
    assert failed['Status'] == 'FAILED' and failed['PercentProgress'] == 0
    assert failed['TotalExtractedDataInGB'] == 0
    assert 'Parquet' in failed['FailureCause'] and 'S3' in failed['FailureCause']
    assert failed['TaskEndTime'] == failed['TaskStartTime'] + timedelta(seconds=5)
    assert task(api, 'export-00') == failed
    error('InvalidExportTaskStateFault', api.cancel_export_task, ExportTaskIdentifier='export-00')
    first = api.describe_export_tasks(MaxRecords=20, SourceType='SNAPSHOT', SourceArn=arn)
    second = api.describe_export_tasks(MaxRecords=20, SourceType='SNAPSHOT', SourceArn=arn, Marker=first['Marker'])
    assert len(first['ExportTasks']) == 20 and len(second['ExportTasks']) == 1 and 'Marker' not in second
    assert len({t['ExportTaskIdentifier'] for t in first['ExportTasks'] + second['ExportTasks']}) == 21
    filters = [dict(Name='status', Values=['failed']), dict(Name='s3-bucket', Values=['export-bucket']),
               dict(Name='source-arn', Values=[arn]), dict(Name='export-task-identifier', Values=['export-00'])]
    assert api.describe_export_tasks(Filters=filters)['ExportTasks'] == [failed]
    assert api.describe_export_tasks(SourceType='CLUSTER')['ExportTasks'] == []
    error('InvalidParameterValue', api.describe_export_tasks, Filters=[dict(Name='unknown', Values=['x'])])
    error('InvalidParameterValue', api.describe_export_tasks, Filters=[dict(Name='status', Values=[])])
    error('InvalidParameterValue', api.describe_export_tasks, Marker=first['Marker'], SourceType='CLUSTER')


def test_export_validation_does_not_admit_tasks(emulator):
    _, endpoint, state = emulator()
    api = client(endpoint)
    arn = source(state)
    for changes in [dict(ExportTaskIdentifier='bad--id'), dict(ExportTaskIdentifier='x' * 61),
                    dict(IamRoleArn='not-an-arn'), dict(KmsKeyId=''),
                    dict(SourceArn=arn.replace('us-east-1', 'us-west-2'))]:
        error('InvalidParameterValue', start, api=api, arn=arn, **changes)
    error('InvalidS3BucketFault', start, api=api, arn=arn, S3BucketName='Bad_Bucket')
    error('InvalidExportOnlyFault', start, api=api, arn=arn, ExportOnly=['app..jobs'])
    error('DBClusterSnapshotNotFoundFault', start, api=api, arn=arn + '-missing')
    source(state, status='creating')
    error('InvalidExportSourceStateFault', start, api=api, arn=arn)
    source(state, engine='mysql')
    error('InvalidExportSourceStateFault', start, api=api, arn=arn)
    source(state, engine='aurora-mysql')
    error('InvalidExportOnlyFault', start, api=api, arn=arn, ExportOnly=['app.schema.jobs'])
    assert api.describe_export_tasks()['ExportTasks'] == []
