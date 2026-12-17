import csv
import io
import json
import os
import pytest
from botocore.exceptions import ClientError
from test_stepfunctions import client, machine, start, finished
from test_stepfunctions_map_runs import processor
from test_sns import client as service


def setup(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api, s3 = client(endpoint), service(endpoint, 's3')
    s3.create_bucket(Bucket='reader-data')
    return api, s3


def create(api, kind, config=None, params=None, **state_fields):
    state = dict(Type='Map', ItemProcessor=processor(), ItemReader={'Resource': 'arn:aws:states:::s3:getObject', 'Parameters': params or {'Bucket': 'reader-data', 'Key': 'input'}, 'ReaderConfig': dict(InputType=kind, **(config or {}))}, End=True, **state_fields)
    return machine(api, {'Map': state})['stateMachineArn']


def test_json_pointer_parameters_version_limit_and_s3_source(emulator):
    api, s3 = setup(emulator)
    s3.put_bucket_versioning(Bucket='reader-data', VersioningConfiguration={'Status': 'Enabled'})
    old = s3.put_object(Bucket='reader-data', Key='input', Body=json.dumps({'a/b': [1, 2]}))['VersionId']
    s3.put_object(Bucket='reader-data', Key='input', Body='[99]')
    arn = create(api, 'JSON', {'ItemsPointer': '/a~1b', 'MaxItemsPath': '$.limit'}, {'Bucket.$': '$.bucket', 'Key': 'input', 'VersionId.$': '$.version'}, ItemSelector={'value.$': '$$.Map.Item.Value', 'source.$': '$$.Map.Item.Source'})
    execution = start(api, arn, {'bucket': 'reader-data', 'version': old, 'limit': 1})
    assert json.loads(finished(api, execution)['output']) == [{'value': 1, 'source': 'S3://reader-data/input'}]
    s3.delete_object(Bucket='reader-data', Key='input', VersionId=old)
    execution = start(api, arn, {'bucket': 'reader-data', 'version': old, 'limit': 1})
    failure = finished(api, execution, status='FAILED')
    assert failure['error'] == 'States.ItemReaderFailed' and 'NoSuchVersion' in failure['cause']


@pytest.mark.parametrize('delimiter,enum', [(',', 'COMMA'), ('|', 'PIPE'), (';', 'SEMICOLON'), (' ', 'SPACE'), ('\t', 'TAB')])
@pytest.mark.parametrize('location', ['FIRST_ROW', 'GIVEN'])
def test_csv_quotes_multiline_missing_and_extra_columns(emulator, delimiter, enum, location):
    api, s3 = setup(emulator)
    text = io.StringIO(newline='')
    writer = csv.writer(text, delimiter=delimiter)
    if location == 'FIRST_ROW': writer.writerow(['name', 'value'])
    writer.writerows([['one', 'quoted "value"\nnext' + delimiter + 'field'], ['two'], ['three', 'last', 'ignored']])
    s3.put_object(Bucket='reader-data', Key='input', Body=text.getvalue())
    config = dict(CSVHeaderLocation=location, CSVDelimiter=enum)
    if location == 'GIVEN': config['CSVHeaders'] = ['name', 'value']
    arn = create(api, 'CSV', config)
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output == [{'name': 'one', 'value': 'quoted "value"\nnext' + delimiter + 'field'}, {'name': 'two', 'value': ''}, {'name': 'three', 'value': 'last'}]


def test_jsonl_limit_stops_before_later_bad_record_and_missing_source_redrives(emulator):
    api, s3 = setup(emulator)
    arn = create(api, 'JSONL', {'MaxItems': 1})
    execution = start(api, arn)
    failure = finished(api, execution, status='FAILED')
    assert failure['error'] == 'States.ItemReaderFailed' and failure['redriveStatus'] == 'REDRIVABLE'
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []
    s3.put_object(Bucket='reader-data', Key='input', Body='{"value":1}\nnot-json\n')
    api.redrive_execution(executionArn=execution)
    assert json.loads(finished(api, execution)['output']) == [{'value': 1}]
    s3.put_object(Bucket='reader-data', Key='input', Body='not-json\n')
    assert finished(api, start(api, arn), status='FAILED')['error'] == 'States.ItemReaderFailed'


def test_object_and_decoded_expansion_limits_fail_before_child_admission(emulator):
    api, s3 = setup(emulator)
    arn = create(api, 'CSV')
    s3.put_object(Bucket='reader-data', Key='input', Body=b'x' * (16 * 1024 * 1024 + 1))
    execution = start(api, arn)
    failure = finished(api, execution, status='FAILED')
    assert failure['error'] == 'States.ItemReaderFailed' and 'EntityTooLarge' in failure['cause']
    s3.put_object(Bucket='reader-data', Key='input', Body='h' * 8192 + '\n' + 'x\n' * 2200)
    execution = start(api, arn)
    assert 'decoded dataset exceeds 16 MiB' in finished(api, execution, status='FAILED')['cause']
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []
    s3.put_object(Bucket='reader-data', Key='input', Body='h' * 10241 + '\nx\n')
    assert '10 KiB' in finished(api, start(api, arn), status='FAILED')['cause']


@pytest.mark.parametrize('delimiter,enum', [(',', 'COMMA'), ('|', 'PIPE'), (';', 'SEMICOLON'), (' ', 'SPACE'), ('\t', 'TAB')])
def test_csv_backslash_escapes(emulator, delimiter, enum):
    api, s3 = setup(emulator)
    rows = [
        ['path', r'C:\\folder\\file'],
        ['unquoted', 'left\\' + delimiter + 'right'],
        ['quoted', '"left\\' + delimiter + r'right \"yes\""'],
        ['other', r'one\xtwo'],
        ['nul', 'literal\0d\0q\0b\0z'],
        ['unicode', 'a\\é'],
    ]
    text = delimiter.join(['na\\me', 'value']) + '\n' + '\n'.join(delimiter.join(row) for row in rows) + '\n'
    s3.put_object(Bucket='reader-data', Key='input', Body=text)
    arn = create(api, 'CSV', {'CSVDelimiter': enum})
    assert json.loads(finished(api, start(api, arn))['output']) == [
        {'name': 'path', 'value': r'C:\folder\file'},
        {'name': 'unquoted', 'value': 'left' + delimiter + 'right'},
        {'name': 'quoted', 'value': 'left' + delimiter + 'right "yes"'},
        {'name': 'other', 'value': 'onextwo'},
        {'name': 'nul', 'value': 'literal\0d\0q\0b\0z'},
        {'name': 'unicode', 'value': 'aé'},
    ]


def test_large_source_item_can_be_reduced_by_selector(emulator):
    api, s3 = setup(emulator)
    arn = create(api, 'JSON', ItemSelector={'kept.$': '$$.Map.Item.Value.kept'})
    s3.put_object(Bucket='reader-data', Key='input', Body=json.dumps([{'kept': 7, 'large': 'x' * (7 * 1024 * 1024)}]))
    assert json.loads(finished(api, start(api, arn))['output']) == [{'kept': 7}]
    s3.put_object(Bucket='reader-data', Key='input', Body=json.dumps([{'kept': 7, 'large': 'x' * (9 * 1024 * 1024)}]))
    assert '8 MiB' in finished(api, start(api, arn), status='FAILED')['cause']


def test_unsupported_reader_options_are_explicit(emulator):
    api, _ = setup(emulator)
    for kind, config in [('PARQUET', {}), ('JSON', {'MaxItems': 0}), ('JSON', {'MaxItems': 1, 'MaxItemsPath': '$.n'}), ('CSV', {'CSVHeaderLocation': 'GIVEN'}), ('JSONL', {'CSVHeaders': ['x']}), ('JSON', {'Transformation': 'LOAD_AND_FLATTEN'})]:
        with pytest.raises(ClientError): create(api, kind, config)
