import gzip
import json
import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def s3_select(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_S3_SELECT_BINARY'))
    api = boto3.client('s3', endpoint_url=endpoint, aws_access_key_id='test', aws_secret_access_key='test',
                       region_name='us-east-1', config=Config(retries={'max_attempts': 0}))
    api.create_bucket(Bucket='select-local')
    return api


def select(api, expression='SELECT * FROM S3Object', input=None, output=None, **kwargs):
    result = api.select_object_content(Bucket='select-local', Key='data', ExpressionType='SQL',
        Expression=expression, InputSerialization=input or {'CSV': {'FileHeaderInfo': 'USE'}},
        OutputSerialization=output or {'JSON': {}}, **kwargs)
    events = list(result['Payload'])
    assert list(events[-1]) == ['End']
    assert sum('End' in event for event in events) == 1
    records = b''.join(event['Records']['Payload'] for event in events if 'Records' in event)
    statistics = [event['Stats']['Details'] for event in events if 'Stats' in event]
    assert len(statistics) == 1
    assert statistics[0]['BytesReturned'] == len(records)
    return records, events, statistics[0]


def test_csv_filter_projection_aggregate_alias_and_progress(s3_select):
    api = s3_select
    body = b'name,amount,kind\nalice,12,paid\nbob,8,free\n"carol, jr",30,paid\n'
    api.put_object(Bucket='select-local', Key='data', Body=body)
    records, events, stats = select(api, "SELECT s.name, CAST(s.amount AS INT) AS amount FROM S3Object s WHERE CAST(s.amount AS INT) >= 10 AND s.kind = 'paid'", RequestProgress={'Enabled': True})
    assert [json.loads(v) for v in records.splitlines()] == [{'name': 'alice', 'amount': 12}, {'name': 'carol, jr', 'amount': 30}]
    assert stats['BytesScanned'] == stats['BytesProcessed'] == len(body)
    assert [e['Progress']['Details'] for e in events if 'Progress' in e] == [stats]
    records, _, _ = select(api, 'SELECT COUNT(*) AS count, SUM(CAST(amount AS INT)) AS total, AVG(CAST(amount AS FLOAT)) AS average, MIN(CAST(amount AS INT)) AS minimum, MAX(CAST(amount AS INT)) AS maximum FROM S3Object')
    assert json.loads(records) == {'count': 3, 'total': 50, 'average': 50 / 3, 'minimum': 8, 'maximum': 30}
    records, _, _ = select(api, "SELECT UPPER(name) AS name FROM S3Object WHERE kind IN ('paid') LIMIT 1")
    assert json.loads(records) == {'name': 'ALICE'}


def test_csv_serialization_headers_escaping_and_empty_results(s3_select):
    api = s3_select
    body = b'#ignored\nname;note\nfirst;"multi\nline"\nsecond;"a;quote"\n'
    api.put_object(Bucket='select-local', Key='data', Body=body)
    input = {'CSV': {'FileHeaderInfo': 'USE', 'FieldDelimiter': ';', 'AllowQuotedRecordDelimiter': True}}
    output = {'CSV': {'FieldDelimiter': '|', 'RecordDelimiter': '\r\n', 'QuoteFields': 'ALWAYS'}}
    records, _, _ = select(api, input=input, output=output)
    assert records == b'"first"|"multi\nline"\r\n"second"|"a;quote"\r\n'
    records, _, _ = select(api, "SELECT name FROM S3Object WHERE name = 'missing'", input=input)
    assert records == b''
    api.put_object(Bucket='select-local', Key='data', Body=b'one,1\ntwo,2\n')
    records, _, _ = select(api, "SELECT s._1 FROM S3Object s WHERE s._2 = '2'", input={'CSV': {'FileHeaderInfo': 'NONE'}})
    assert json.loads(records) == {'_1': 'two'}
    records, _, _ = select(api, input={'CSV': {'FileHeaderInfo': 'IGNORE'}}, output={'CSV': {}})
    assert records == b'two,2\n'


def test_json_types_missing_fields_document_and_gzip(s3_select):
    api = s3_select
    source = [{'name': 'one', 'amount': 10, 'active': True, 'nested': {'value': 1}}, {'name': 'two', 'amount': 2, 'active': False}, {'name': 'three', 'amount': None}]
    body = b'\n'.join(json.dumps(v).encode() for v in source) + b'\n'
    compressed = gzip.compress(body)
    api.put_object(Bucket='select-local', Key='data', Body=compressed)
    input = {'JSON': {'Type': 'LINES'}, 'CompressionType': 'GZIP'}
    records, _, stats = select(api, 'SELECT s.name, s.amount, s.active, s.nested FROM S3Object s WHERE s.amount >= 5', input=input)
    assert json.loads(records) == source[0]
    assert stats['BytesScanned'] == len(compressed) and stats['BytesProcessed'] == len(body)
    records, _, _ = select(api, 'SELECT name FROM S3Object WHERE active IS NULL', input=input)
    assert json.loads(records) == {'name': 'three'}
    api.put_object(Bucket='select-local', Key='data', Body=json.dumps(source[0]).encode())
    records, _, _ = select(api, input={'JSON': {'Type': 'DOCUMENT'}})
    assert json.loads(records) == source[0]


def test_large_result_sdk_decodes_multiple_frames(s3_select):
    api = s3_select
    body = b'name,value\n' + b'row,' + b'x' * 100000 + b'\n'
    api.put_object(Bucket='select-local', Key='data', Body=body)
    records, events, _ = select(api, output={'CSV': {}})
    assert records == body[len(b'name,value\n'):]
    assert sum('Records' in event for event in events) >= 2


@pytest.mark.parametrize('expression', [
    'SELECT * FROM S3Object ORDER BY name',
    'SELECT name, COUNT(*) FROM S3Object GROUP BY name',
    'SELECT * FROM S3Object a JOIN S3Object b ON a.name=b.name',
    'SELECT * FROM S3Object UNION SELECT * FROM S3Object',
    'SELECT name FROM S3Object LIMIT 1 OFFSET 1',
    'SELECT unknown_function(name) FROM S3Object',
])
def test_unsupported_sql_explicit(s3_select, expression):
    api = s3_select
    api.put_object(Bucket='select-local', Key='data', Body=b'name\none\n')
    with pytest.raises(ClientError) as caught:
        select(api, expression)
    assert caught.value.response['Error']['Code'] == 'NotImplemented'


@pytest.mark.parametrize('expression,code', [
    ('SELECT missing FROM S3Object', 'InvalidColumnReference'),
    ('SELECT CAST(name AS INT) FROM S3Object', 'EvaluatorInvalidArguments'),
    ('SELECT FROM', 'ParseUnexpectedToken'),
])
def test_query_errors(s3_select, expression, code):
    api = s3_select
    api.put_object(Bucket='select-local', Key='data', Body=b'name\nnot-a-number\n')
    with pytest.raises(ClientError) as caught:
        select(api, expression)
    assert caught.value.response['Error']['Code'] == code


def test_input_errors_and_existing_object_semantics(s3_select):
    api = s3_select
    with pytest.raises(ClientError) as caught:
        select(api)
    assert caught.value.response['Error']['Code'] == 'NoSuchKey'
    api.put_object(Bucket='select-local', Key='data', Body=b'{bad')
    with pytest.raises(ClientError) as caught:
        select(api, input={'JSON': {'Type': 'LINES'}})
    assert caught.value.response['Error']['Code'] == 'JSONParsingError'
    with pytest.raises(ClientError) as caught:
        select(api, input={'Parquet': {}})
    assert caught.value.response['Error']['Code'] == 'ParquetParsingError'
    api.delete_object(Bucket='select-local', Key='data')
    with pytest.raises(ClientError) as caught:
        select(api)
    assert caught.value.response['Error']['Code'] == 'NoSuchKey'


def test_strict_numeric_arguments_and_case_sensitive_headers(s3_select):
    api = s3_select
    api.put_object(Bucket='select-local', Key='data', Body=b'Name,name,amount\nUpper,lower,nope\n')
    records, _, _ = select(api, 'SELECT "Name", "name" AS lower_name FROM S3Object')
    assert json.loads(records) == {'Name': 'Upper', 'lower_name': 'lower'}
    for expression, code in [
        ('SELECT name FROM S3Object', 'InvalidColumnReference'),
        ('SELECT SUM(amount) FROM S3Object', 'EvaluatorInvalidArguments'),
        ('SELECT amount + 1 FROM S3Object', 'EvaluatorInvalidArguments'),
        ('SELECT amount, COUNT(*) FROM S3Object', 'EvaluatorInvalidArguments'),
    ]:
        with pytest.raises(ClientError) as caught:
            select(api, expression)
        assert caught.value.response['Error']['Code'] == code


def test_empty_input_and_json_csv_conversion(s3_select):
    api = s3_select
    api.put_object(Bucket='select-local', Key='data', Body=b'name,amount\n')
    records, _, _ = select(api, 'SELECT COUNT(*) AS count FROM S3Object')
    assert json.loads(records) == {'count': 0}
    api.put_object(Bucket='select-local', Key='data', Body=b'{"name":"one","amount":12}\n{"name":"two","amount":null}\n')
    records, _, _ = select(api, 'SELECT name, amount FROM S3Object', input={'JSON': {'Type': 'LINES'}}, output={'CSV': {}})
    assert records == b'one,12\ntwo,\n'
    api.put_object(Bucket='select-local', Key='data', Body=b'{}')
    records, _, _ = select(api, input={'JSON': {'Type': 'DOCUMENT'}})
    assert records == b'{}\n'


def test_encrypted_objects_and_local_limits(s3_select):
    api = s3_select
    api.put_object(Bucket='select-local', Key='data', Body=b'name\none\n', ServerSideEncryption='AES256')
    records, _, _ = select(api)
    assert json.loads(records) == {'name': 'one'}
    api.put_object(Bucket='select-local', Key='data', Body=b'x\n' * 100002)
    with pytest.raises(ClientError) as caught:
        select(api)
    assert caught.value.response['Error']['Code'] == 'NotImplemented'
    api.put_object(Bucket='select-local', Key='data', Body=b'not gzip')
    with pytest.raises(ClientError) as caught:
        select(api, input={'CSV': {}, 'CompressionType': 'GZIP'})
    assert caught.value.response['Error']['Code'] == 'TruncatedInput'


@pytest.mark.parametrize('format', ['CSV', 'JSON'])
def test_scan_range_record_starts_and_partial_records(s3_select, format):
    if format == 'CSV':
        header = b'name,amount\n'
        lines = [b'alice,12\n', b'bob,8\n', b'carol,30']
        input = {'CSV': {'FileHeaderInfo': 'USE'}}
        expected = [{'name': 'alice', 'amount': '12'}, {'name': 'bob', 'amount': '8'},
                    {'name': 'carol', 'amount': '30'}]
    else:
        header = b''
        expected = [{'name': 'alice', 'amount': 12}, {'name': 'bob', 'amount': 8},
                    {'name': 'carol', 'amount': 30}]
        lines = [json.dumps(row).encode() + b'\n' for row in expected]
        lines[-1] = lines[-1].rstrip(b'\n')
        input = {'JSON': {'Type': 'LINES'}}
    body = header + b''.join(lines)
    starts = [len(header), len(header) + len(lines[0]), len(header) + len(lines[0]) + len(lines[1])]
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    for scan, rows in [
        ({'Start': starts[0], 'End': starts[0]}, expected[:1]),
        ({'Start': starts[0] + 1, 'End': starts[1]}, expected[1:2]),
        ({'Start': starts[1], 'End': starts[1] + 2}, expected[1:2]),
        ({'Start': starts[0] + 1, 'End': starts[1] - 1}, []),
        ({'Start': starts[1]}, expected[1:]),
        ({'End': len(lines[-1])}, expected[-1:]),
        ({'End': len(lines[-1]) - 1}, []),
        ({'Start': len(body)}, []),
    ]:
        records, _, _ = select(s3_select, input=input, ScanRange=scan)
        assert [json.loads(row) for row in records.splitlines()] == rows


@pytest.mark.parametrize('scan', [{}, {'Start': 10, 'End': 1}, {'Start': -1}, {'End': -1}])
def test_invalid_scan_ranges(s3_select, scan):
    s3_select.put_object(Bucket='select-local', Key='data', Body=b'name\nalice\n')
    with pytest.raises(ClientError) as caught:
        select(s3_select, ScanRange=scan)
    assert caught.value.response['Error']['Code'] == 'InvalidRequest'


@pytest.mark.parametrize('input,body', [
    ({'CSV': {'FileHeaderInfo': 'USE'}, 'CompressionType': 'GZIP'}, gzip.compress(b'name\nalice\n')),
    ({'CSV': {'AllowQuotedRecordDelimiter': True}}, b'"multi\nline"\n'),
    ({'JSON': {'Type': 'DOCUMENT'}}, b'{"name":"alice"}'),
    ({'JSON': {'Type': 'LINES'}, 'CompressionType': 'GZIP'}, gzip.compress(b'{"name":"alice"}\n')),
    ({'CSV': {}, 'CompressionType': 'BZIP2'}, b'compressed input is rejected before reading'),
])
def test_scan_range_rejects_incompatible_inputs(s3_select, input, body):
    s3_select.put_object(Bucket='select-local', Key='data', Body=body)
    with pytest.raises(ClientError) as caught:
        select(s3_select, input=input, ScanRange={'Start': 0})
    assert caught.value.response['Error']['Code'] == 'InvalidRequest'
