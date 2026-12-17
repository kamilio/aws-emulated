"""Distributed Map keeps a versioned dataset stable through restart and export."""
import json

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
