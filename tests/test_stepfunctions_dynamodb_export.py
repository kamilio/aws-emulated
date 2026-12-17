"""Native DynamoDB export files feed a batched Distributed Map without conversion."""
import gzip
import json

from test_dynamodb_exports import setup, start as export, wait as exported, contents
from test_stepfunctions import client, start, finished
from test_stepfunctions_map_runs import workflow, wait_run


def test_dynamodb_export_gzip_jsonl_dataset_selects_and_batches_each_record(emulator):
    _, endpoint, _ = emulator()
    ddb, s3, table_arn = setup(endpoint)
    expected = [{'pk': {'S': f'row-{i:03}'}, 'score': {'N': str(i)},
                 'enabled': {'BOOL': i % 2 == 0}} for i in range(300)]
    for offset in range(0, len(expected), 25):
        result = ddb.batch_write_item(RequestItems={'records': [
            {'PutRequest': {'Item': item}} for item in expected[offset:offset+25]]})
        assert result.get('UnprocessedItems', {}) == {}
    snapshot = exported(ddb, export(ddb, table_arn, S3Prefix='batch-input'))
    rows, files = contents(s3, snapshot)
    assert snapshot['ItemCount'] == len(expected)
    assert sorted(rows, key=lambda item: item['pk']['S']) == expected
    assert len(files) == 2 and sorted(part['itemCount'] for part in files) == [44, 256]
    prefix = snapshot['ExportManifest'].rsplit('/', 1)[0]+'/data/'
    selected = []
    for part in sorted(files, key=lambda entry: entry['dataFileS3Key']):
        key = part['dataFileS3Key']
        assert key.startswith(prefix) and key.endswith('.json.gz')
        body = s3.get_object(Bucket='exports', Key=key)['Body'].read()
        assert body[:2] == b'\x1f\x8b'
        for line in gzip.decompress(body).splitlines():
            item = json.loads(line)['Item']
            selected.append({'key': item['pk']['S'], 'score': item['score']['N'],
                             'enabled': item['enabled']['BOOL'], 'source': f'S3://exports/{key}',
                             'index': len(selected)})
    # Later table changes cannot affect the completed export consumed below.
    ddb.delete_item(TableName='records', Key={'pk': {'S': 'row-000'}})
    ddb.put_item(TableName='records', Item={'pk': {'S': 'after-export'}})
    api = client(endpoint)
    arn = workflow(api, MaxConcurrency=2,
        ItemReader={'Resource': 'arn:aws:states:::s3:listObjectsV2',
                    'Parameters': {'Bucket': 'exports', 'Prefix': prefix},
                    'ReaderConfig': {'InputType': 'JSONL', 'Transformation': 'LOAD_AND_FLATTEN'}},
        ItemSelector={'key.$': '$$.Map.Item.Value.Item.pk.S',
                      'score.$': '$$.Map.Item.Value.Item.score.N',
                      'enabled.$': '$$.Map.Item.Value.Item.enabled.BOOL',
                      'source.$': '$$.Map.Item.Source', 'index.$': '$$.Map.Item.Index'},
        ItemBatcher={'MaxItemsPerBatch': 73})
    execution = start(api, arn)
    batches = json.loads(finished(api, execution)['output'])
    assert [len(batch['Items']) for batch in batches] == [73, 73, 73, 73, 8]
    assert [item for batch in batches for item in batch['Items']] == selected
    run = wait_run(api, execution)
    assert run['status'] == 'SUCCEEDED'
    assert run['itemCounts']['total'] == run['itemCounts']['succeeded'] == 300
    assert run['executionCounts']['total'] == run['executionCounts']['succeeded'] == 5
    children = api.list_executions(mapRunArn=run['mapRunArn'])['executions']
    assert len(children) == 5 and all(child['status'] == 'SUCCEEDED' for child in children)
