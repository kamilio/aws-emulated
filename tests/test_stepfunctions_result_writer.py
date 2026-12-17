import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_sns import client as service, queue, messages
from test_stepfunctions import client, machine, start, finished
from test_stepfunctions_map_runs import processor, wait_run, workflow


def setup(emulator):
    process, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    s3 = service(endpoint, 's3')
    s3.create_bucket(Bucket='map-results')
    return process, endpoint, state, client(endpoint), s3


def writer(**config):
    return {'Resource': 'arn:aws:states:::s3:putObject', 'Parameters': {'Bucket': 'map-results', 'Prefix': 'jobs'}, **({'WriterConfig': config} if config else {})}


def read(s3, key):
    return s3.get_object(Bucket='map-results', Key=key)['Body'].read()


def manifest(s3, run):
    key = 'jobs/'+run['mapRunArn'].rsplit(':', 1)[1]+'/manifest.json'
    result = json.loads(read(s3, key))
    assert result['MapRunArn'] == run['mapRunArn'] and result['DestinationBucket'] == 'map-results'
    return result


def records(s3, manifest, status='SUCCEEDED', jsonl=False):
    result = []
    for file in manifest['ResultFiles'][status]:
        body = read(s3, file['Key'])
        assert file['Size'] == len(body)
        result.extend([json.loads(line) for line in body.splitlines()] if jsonl else json.loads(body))
    return result


@pytest.mark.parametrize('transformation', ['NONE', 'COMPACT', 'FLATTEN'])
@pytest.mark.parametrize('output_type', ['JSON', 'JSONL'])
def test_writer_formats_metadata_and_raw_outputs(emulator, transformation, output_type):
    _, _, _, api, s3 = setup(emulator)
    arn = workflow(api, ResultWriter=writer(Transformation=transformation, OutputType=output_type))
    values = [[1, 2], [3], 4]
    execution = start(api, arn, values)
    output = json.loads(finished(api, execution)['output'])
    run = wait_run(api, execution)
    exported = manifest(s3, run)
    assert output == {'MapRunArn': run['mapRunArn'], 'ResultWriterDetails': {'Bucket': 'map-results', 'Key': 'jobs/'+run['mapRunArn'].rsplit(':', 1)[1]+'/manifest.json'}}
    result = records(s3, exported, jsonl=output_type == 'JSONL')
    if transformation == 'NONE':
        assert [json.loads(item['Output']) for item in result] == values
        assert [json.loads(item['Input']) for item in result] == values
        for item in result:
            assert item['Status'] == 'SUCCEEDED' and item['InputDetails'] == item['OutputDetails'] == {'Included': True}
            assert item['ExecutionArn'].startswith('arn:aws:states:') and item['StartDate'].endswith('Z') and item['StopDate'].endswith('Z')
    else:
        assert result == ([1, 2, 3, 4] if transformation == 'FLATTEN' else values)
    assert run['itemCounts']['resultsWritten'] == run['executionCounts']['resultsWritten'] == 3


def test_writer_large_results_resume_checkpoint_without_duplicate_versions(emulator):
    process, endpoint, state, api, s3 = setup(emulator)
    s3.put_bucket_versioning(Bucket='map-results', VersioningConfiguration={'Status': 'Enabled'})
    value = 'x'*140000
    arn = workflow(api, {'Large': {'Type': 'Pass', 'Result': value, 'End': True}}, ResultWriter=writer(Transformation='COMPACT', OutputType='JSON'))
    execution = start(api, arn, list(range(80)))
    deadline = time.monotonic()+20
    while time.monotonic()<deadline:
        with sqlite3.connect(state) as db:
            row = db.execute("SELECT json_extract(runtime,'$.resultWriter.executionsWritten'),json_extract(document,'$.status') FROM stepfunctions_map_runs").fetchone()
        if row and row[0] and row[1] == 'RUNNING':break
        time.sleep(.01)
    else:raise AssertionError('no partial export checkpoint')
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    finished(api, execution, timeout=30)
    run = wait_run(api, execution)
    exported = manifest(s3, run)
    assert records(s3, exported) == [value]*80
    assert len(exported['ResultFiles']['SUCCEEDED']) > 1
    assert run['executionCounts']['resultsWritten'] == 80
    versions = s3.list_object_versions(Bucket='map-results')['Versions']
    assert len(versions) == len({entry['Key'] for entry in versions})


def test_failed_pending_exports_and_redrive_preserve_success_files(emulator):
    _, endpoint, _, api, s3 = setup(emulator)
    sqs = service(endpoint, 'sqs')
    ready, _ = queue(sqs, 'ready')
    missing = ready.rsplit('/', 1)[0]+'/recoverable'
    child = {'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl.$': '$.queue', 'MessageBody.$': '$.id'}, 'ResultPath': None, 'End': True}}
    arn = workflow(api, child, MaxConcurrency=1, ResultWriter=writer(Transformation='COMPACT', OutputType='JSON'))
    values = [{'id':'first','queue':ready}, {'id':'second','queue':missing}, {'id':'third','queue':ready}]
    execution = start(api, arn, values)
    assert finished(api, execution, status='FAILED')['error'] == 'States.ExceedToleratedFailureThreshold'
    run = wait_run(api, execution)
    original = manifest(s3, run)
    assert records(s3, original) == values[:1]
    failed = records(s3, original, 'FAILED')
    pending = records(s3, original, 'PENDING')
    assert len(failed) == len(pending) == 1
    assert failed[0]['Status'] == 'FAILED' and json.loads(failed[0]['Input']) == values[1]
    assert 'RedriveStatusReason' not in failed[0] and 'RedriveStatus' not in failed[0]
    assert pending[0]['Status'] == 'PENDING' and json.loads(pending[0]['Input']) == values[2]
    assert run['itemCounts']['resultsWritten'] == 3 and run['executionCounts']['resultsWritten'] == 2
    queue(sqs, 'recoverable')
    api.redrive_execution(executionArn=execution)
    finished(api, execution)
    run = api.describe_map_run(mapRunArn=run['mapRunArn'])
    exported = manifest(s3, run)
    assert all(file in exported['ResultFiles']['SUCCEEDED'] for file in original['ResultFiles']['SUCCEEDED'])
    assert records(s3, exported) == values
    assert exported['ResultFiles']['FAILED'] == exported['ResultFiles']['PENDING'] == []
    assert run['itemCounts']['resultsWritten'] == run['executionCounts']['resultsWritten'] == 3
    assert sorted(m['Body'] for m in messages(sqs, ready, count=10, wait=1)) == ['first', 'third']
    assert [m['Body'] for m in messages(sqs, missing, count=10, wait=1)] == ['second']


def test_manifest_put_failure_rolls_back_results_and_success_markers(emulator):
    _, _, state, api, s3 = setup(emulator)
    s3.put_bucket_versioning(Bucket='map-results', VersioningConfiguration={'Status': 'Enabled'})
    with sqlite3.connect(state) as db:
        db.executescript("CREATE TRIGGER reject_manifest BEFORE INSERT ON s3_objects WHEN NEW.key LIKE '%/manifest.json' BEGIN SELECT RAISE(ABORT,'injected manifest failure'); END;")
    arn = workflow(api, ResultWriter=writer(Transformation='COMPACT', OutputType='JSON'))
    execution = start(api, arn, [1, 2])
    assert finished(api, execution, status='FAILED')['error'] == 'States.ResultWriterFailed'
    assert not s3.list_object_versions(Bucket='map-results').get('Versions')
    with sqlite3.connect(state) as db:
        assert db.execute("SELECT count(*) FROM stepfunctions_executions WHERE json_extract(runtime,'$.resultWriterExport') IS NOT NULL").fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_manifest')
    api.redrive_execution(executionArn=execution)
    finished(api, execution)
    run = wait_run(api, execution)
    assert records(s3, manifest(s3, run)) == [1, 2]
    assert run['executionCounts']['resultsWritten'] == 2


def test_writer_empty_dynamic_parameters_missing_bucket_and_validation(emulator):
    _, _, _, api, s3 = setup(emulator)
    state = {'Type':'Map','ItemsPath':'$.items','ItemProcessor':processor(),'ResultWriter':{'Resource':'arn:aws:states:::s3:putObject','Parameters':{'Bucket.$':'$.bucket','Prefix.$':'$.prefix'}},'End':True}
    arn = machine(api, {'Map':state})['stateMachineArn']
    execution = start(api, arn, {'items':[],'bucket':'map-results','prefix':'jobs'})
    finished(api, execution)
    run = wait_run(api, execution)
    assert manifest(s3,run)['ResultFiles'] == {'SUCCEEDED':[],'FAILED':[],'PENDING':[]}
    assert run['itemCounts']['resultsWritten'] == 0
    execution = start(api, arn, {'items':[1],'bucket':'absent','prefix':'jobs'})
    assert finished(api, execution, status='FAILED')['error'] == 'States.ResultWriterFailed'
    for bad in [{}, {**writer(), 'WriterConfig':{'Transformation':'UNKNOWN'}}, {**writer(),'Parameters':{'Bucket':'map-results','Bucket.$':'$.bucket'}}, {**writer(),'Parameters':{'Bucket':'map-results','Prefix':7}}]:
        with pytest.raises(ClientError):workflow(api,ResultWriter=bad)


def test_writer_counts_batched_items_separately_from_executions(emulator):
    _, _, _, api, s3 = setup(emulator)
    arn = workflow(api, ItemBatcher={'MaxItemsPerBatch':2}, ResultWriter=writer(Transformation='COMPACT',OutputType='JSON'))
    execution = start(api, arn, [1,2,3,4,5])
    finished(api,execution)
    run=wait_run(api,execution)
    assert records(s3,manifest(s3,run)) == [{'Items':[1,2]},{'Items':[3,4]},{'Items':[5]}]
    assert run['itemCounts']['resultsWritten']==5 and run['executionCounts']['resultsWritten']==3


def test_tolerated_failures_export_metadata_without_failing_parent(emulator):
    _, _, _, api, s3 = setup(emulator)
    child={'Choose':{'Type':'Choice','Choices':[{'Variable':'$','NumericEquals':0,'Next':'Fail'}],'Default':'Pass'},'Fail':{'Type':'Fail','Error':'BadItem'},'Pass':{'Type':'Pass','End':True}}
    arn=workflow(api,child,ToleratedFailureCount=1,ResultWriter=writer(Transformation='FLATTEN',OutputType='JSONL'))
    execution=start(api,arn,[0,1]);finished(api,execution)
    run=wait_run(api,execution); exported=manifest(s3,run)
    assert records(s3,exported,jsonl=True)==[1]
    failed=records(s3,exported,'FAILED',jsonl=True)
    assert len(failed)==1 and failed[0]['Error']=='BadItem' and json.loads(failed[0]['Input'])==0
    assert run['itemCounts']['resultsWritten']==run['executionCounts']['resultsWritten']==2


@pytest.mark.parametrize('transformation', ['NONE','COMPACT','FLATTEN'])
@pytest.mark.parametrize('output_type', ['JSON','JSONL'])
def test_preview_only_writer_returns_formatted_state_output(emulator,transformation,output_type):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api=client(endpoint)
    arn=workflow(api,ResultWriter={'WriterConfig':{'Transformation':transformation,'OutputType':output_type}})
    execution=start(api,arn,[[1,2],[3],4]); result=json.loads(finished(api,execution)['output'])
    if output_type=='JSONL':result=[json.loads(line) for line in result.splitlines()]
    if transformation=='NONE':
        assert [json.loads(row['Output']) for row in result]==[[1,2],[3],4]
        assert all(row['Status']=='SUCCEEDED' for row in result)
    else:assert result==([1,2,3,4] if transformation=='FLATTEN' else [[1,2],[3],4])
    run=wait_run(api,execution)
    assert run['itemCounts']['resultsWritten']==run['executionCounts']['resultsWritten']==0


def test_preview_default_empty_and_size_limit(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api=client(endpoint)
    arn=workflow(api,ResultWriter={'WriterConfig':{}})
    assert json.loads(finished(api,start(api,arn,[1,2]))['output'])==[1,2]
    assert json.loads(finished(api,start(api,arn,[]))['output'])==[]
    child={'Large':{'Type':'Pass','Result':'x'*140000,'End':True}}
    definition={'StartAt':'Map','States':{'Map':{'Type':'Map','ItemProcessor':processor(child),'ResultWriter':{'WriterConfig':{'Transformation':'COMPACT','OutputType':'JSON'}},'End':True}}}
    api.update_state_machine(stateMachineArn=arn,definition=json.dumps(definition))
    assert finished(api,start(api,arn,[1,2]),status='FAILED')['error']=='States.DataLimitExceeded'
