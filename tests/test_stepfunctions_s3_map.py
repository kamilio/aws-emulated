"""Distributed Map keeps a versioned dataset stable through restart and export."""
import json
import sqlite3
import time

import pytest

from test_sns import client as service
from test_stepfunctions import client, finished, start
from test_stepfunctions_map_runs import wait_run, workflow


def test_versioned_source_snapshot_survives_batch_restart_and_result_export(emulator, name):
    process, endpoint, _ = emulator()
    api, s3 = client(endpoint), service(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    original = [{'sequence': i, 'value': f'entry-{i}'} for i in range(6)]
    version = s3.put_object(Bucket=name, Key='input.json', Body=json.dumps(original).encode())['VersionId']
    s3.put_object(Bucket=name, Key='input.json', Body=b'[{"sequence":999}]')
    arn = workflow(api,
        {'Pause': {'Type': 'Wait', 'Seconds': 1, 'End': True}},
        MaxConcurrency=1,
        ItemReader={'Resource': 'arn:aws:states:::s3:getObject',
                    'Parameters': {'Bucket': name, 'Key': 'input.json', 'VersionId': version},
                    'ReaderConfig': {'InputType': 'JSON'}},
        ItemBatcher={'MaxItemsPerBatch': 2},
        ResultWriter={'Resource': 'arn:aws:states:::s3:putObject',
                      'Parameters': {'Bucket': name, 'Prefix': 'results'}})
    execution = start(api, arn)
    run = wait_run(api, execution, lambda value:
        value['executionCounts']['succeeded'] == 1 and value['executionCounts']['running'] == 1)
    assert run['itemCounts']['total'] == len(original)
    # The saved dataset must outlive both its pinned version and the live key.
    s3.delete_object(Bucket=name, Key='input.json', VersionId=version)
    s3.put_object(Bucket=name, Key='input.json', Body=b'[{"sequence":1000}]')
    s3.delete_object(Bucket=name, Key='input.json')
    process.kill(); process.wait(timeout=15)
    emulator()
    result = json.loads(finished(api, execution)['output'])
    assert result['MapRunArn'] == run['mapRunArn']
    details = result['ResultWriterDetails']
    assert details['Bucket'] == name
    manifest = json.loads(s3.get_object(Bucket=name, Key=details['Key'])['Body'].read())
    assert manifest['MapRunArn'] == run['mapRunArn']
    records = []
    for part in manifest['ResultFiles']['SUCCEEDED']:
        body = s3.get_object(Bucket=name, Key=part['Key'])['Body'].read()
        records.extend(json.loads(body))
    batches = [json.loads(record['Output'])['Items'] for record in records]
    assert sorted((item for batch in batches for item in batch), key=lambda item: item['sequence']) == original
    assert sorted(len(batch) for batch in batches) == [2, 2, 2]
    assert len({record['ExecutionArn'] for record in records}) == 3
    completed = api.describe_map_run(mapRunArn=run['mapRunArn'])
    assert completed['status'] == 'SUCCEEDED'
    assert completed['itemCounts']['succeeded'] == 6
    assert completed['executionCounts']['succeeded'] == 3
    assert completed['executionCounts']['resultsWritten'] == 3
    assert len(api.list_map_runs(executionArn=execution)['mapRuns']) == 1
    versions = s3.list_object_versions(Bucket=name, Prefix='results/')['Versions']
    assert len(versions) == len({entry['Key'] for entry in versions})


@pytest.mark.parametrize('termination', ['stop', 'timeout'])
def test_cancelled_map_exports_aborted_and_pending_work_after_restart(emulator, name, termination):
    process, endpoint, state = emulator()
    api, s3 = client(endpoint), service(endpoint, 's3')
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    arn = workflow(api, {'Pause': {'Type': 'Wait', 'Seconds': 30, 'End': True}},
        MaxConcurrency=1,
        ResultWriter={'Resource': 'arn:aws:states:::s3:putObject',
                      'Parameters': {'Bucket': name, 'Prefix': 'cancelled'}})
    if termination == 'timeout':
        definition = json.loads(api.describe_state_machine(stateMachineArn=arn)['definition'])
        definition['TimeoutSeconds'] = 1
        api.update_state_machine(stateMachineArn=arn, definition=json.dumps(definition))
    execution = start(api, arn, list(range(300)))
    run = wait_run(api, execution, lambda value: value['executionCounts']['running'] == 1)
    # A failed PUT must not strand terminal-parent exports or partially commit
    # result versions; the durable queue survives until the destination recovers.
    with sqlite3.connect(state) as db:
        db.executescript("CREATE TRIGGER hold_cancelled_exports BEFORE INSERT ON s3_objects WHEN NEW.key LIKE 'cancelled/%' BEGIN SELECT RAISE(ABORT,'temporary export failure'); END;")
    if termination == 'stop':
        api.stop_execution(executionArn=execution)
    finished(api, execution, status='ABORTED' if termination == 'stop' else 'TIMED_OUT')
    deadline = time.monotonic()+5
    while True:
        with sqlite3.connect(state) as db:
            attempts = db.execute('SELECT attempts FROM stepfunctions_map_exports WHERE map_run=?', (run['mapRunArn'],)).fetchone()
        if attempts and attempts[0] > 0:
            break
        assert time.monotonic() < deadline
        time.sleep(.03)
    draining = api.describe_map_run(mapRunArn=run['mapRunArn'])
    assert draining['status'] == 'RUNNING' and 'stopDate' not in draining
    assert not s3.list_objects_v2(Bucket=name, Prefix='cancelled/').get('Contents')
    process.kill(); process.wait(timeout=15); emulator()
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER hold_cancelled_exports')
    deadline = time.monotonic()+10
    while True:
        objects = s3.list_objects_v2(Bucket=name, Prefix='cancelled/').get('Contents', [])
        manifests = [entry['Key'] for entry in objects if entry['Key'].endswith('/manifest.json')]
        if manifests:
            break
        assert time.monotonic() < deadline, objects
        time.sleep(.05)
    assert len(manifests) == 1
    manifest = json.loads(s3.get_object(Bucket=name, Key=manifests[0])['Body'].read())
    records = {}
    for status, parts in manifest['ResultFiles'].items():
        records[status] = [record for part in parts for record in json.loads(
            s3.get_object(Bucket=name, Key=part['Key'])['Body'].read())]
    assert records['SUCCEEDED'] == []
    assert len(records['FAILED']) == 1 and records['FAILED'][0]['Status'] == 'ABORTED'
    assert len(records['PENDING']) == 299
    assert sorted(json.loads(record['Input']) for record in records['FAILED']+records['PENDING']) == list(range(300))
    completed = api.describe_map_run(mapRunArn=run['mapRunArn'])
    assert completed['status'] == 'ABORTED'
    assert completed['itemCounts']['resultsWritten'] == 300
    assert completed['executionCounts']['resultsWritten'] == 1
    assert len(api.list_executions(mapRunArn=run['mapRunArn'])['executions']) == 1
    versions = s3.list_object_versions(Bucket=name, Prefix='cancelled/')['Versions']
    assert len(versions) == len({entry['Key'] for entry in versions})
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM stepfunctions_map_exports').fetchone()[0] == 0
