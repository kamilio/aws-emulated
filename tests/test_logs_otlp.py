"""Native OTLP ingestion: CWL_HTTP_Endpoints_OTLP and GetLogObject contracts."""
import gzip
import json
import struct
import time

import pytest
import requests
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
from test_logs import setup
from test_logs_live_tail import client


def post(endpoint, group, payload, content_type='application/json', compressed=False,
         stream='app', account='test', region='us-east-1'):
    headers = {'Content-Type': content_type}
    if group is not None:
        headers['x-aws-log-group'] = group
    if stream is not None:
        headers['x-aws-log-stream'] = stream
    if compressed:
        payload = gzip.compress(payload)
        headers['Content-Encoding'] = 'gzip'
    request = AWSRequest(method='POST', url=endpoint + '/v1/logs', data=payload, headers=headers)
    SigV4Auth(Credentials(account, 'test'), 'logs', region).add_auth(request)
    return requests.post(request.url, data=payload, headers=dict(request.headers), timeout=10)


def document(records):
    return json.dumps({'resourceLogs': [{
        'resource': {'attributes': [{'key': 'service.name', 'value': {'stringValue': 'checkout'}}]},
        'scopeLogs': [{'scope': {'name': 'test-library'}, 'logRecords': records}],
    }]}).encode()


def record(timestamp, body):
    return {'timeUnixNano': str(timestamp * 1_000_000), 'severityNumber': 9,
            'severityText': 'INFO', 'body': {'stringValue': body},
            'attributes': [{'key': 'user.id', 'value': {'stringValue': '12345'}}]}


def varint(value):
    encoded = bytearray()
    while value > 127:
        encoded.append((value & 127) | 128)
        value >>= 7
    encoded.append(value)
    return bytes(encoded)


def field(number, value):
    return varint((number << 3) | 2) + varint(len(value)) + value


def protobuf(timestamp):
    # ExportLogsServiceRequest -> ResourceLogs -> ScopeLogs -> LogRecord.
    resource = field(1, field(1, b'service.name') + field(2, field(1, b'checkout')))
    attributes = field(1, b'user.id') + field(2, field(1, b'12345'))
    log = (b'\x09' + struct.pack('<Q', timestamp * 1_000_000) + b'\x10\x09'
           + field(3, b'INFO') + field(5, field(1, b'User logged in')) + field(6, attributes))
    scope = field(1, field(1, b'test-library')) + field(2, log)
    return field(1, field(1, resource) + field(2, scope))


@pytest.mark.parametrize('encoding', ['json', 'protobuf'])
@pytest.mark.parametrize('compressed', [False, True])
def test_otlp_formats_gzip_normalization_and_restart(emulator, name, encoding, compressed):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    timestamp = int(time.time() * 1000)
    payload = document([record(timestamp, 'User logged in')]) if encoding == 'json' else protobuf(timestamp)
    content_type = 'application/json' if encoding == 'json' else 'application/x-protobuf'
    response = post(endpoint, name, payload, content_type, compressed)
    assert response.status_code == 200, response.content
    assert response.headers['Content-Type'].split(';')[0] == content_type
    if encoding == 'json':
        assert response.json() == {}
    else:
        assert response.content == b''  # Empty ExportLogsServiceResponse.
    events = api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)['events']
    assert len(events) == 1 and events[0]['timestamp'] == timestamp
    message = json.loads(events[0]['message'])
    assert message['body'] == 'User logged in'
    assert message['severityText'] == 'INFO'
    assert message['attributes']['user.id'] == '12345'
    assert message['resource']['attributes']['service.name'] == 'checkout'
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)['events'] == events
    api.delete_log_group(logGroupName=name)


def test_otlp_partial_time_rejection_and_retention(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    api.put_retention_policy(logGroupName=name, retentionInDays=1)
    now = int(time.time() * 1000)
    hour = 60 * 60 * 1000
    payload = document([record(now - 15 * 24 * hour, 'too old'),
                        record(now - 2 * 24 * hour, 'expired'),
                        record(now, 'accepted'), record(now + 3 * hour, 'too new')])
    response = post(endpoint, name, payload)
    assert response.status_code == 200, response.content
    partial = response.json()['partialSuccess']
    assert int(partial['rejectedLogRecords']) == 3
    counts = json.loads(partial['errorMessage'])
    assert counts['tooOldLogEventCount'] == 1
    assert counts['expiredLogEventCount'] == 1
    assert counts['tooNewLogEventCount'] == 1
    events = api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)['events']
    assert [json.loads(event['message'])['body'] for event in events] == ['accepted']


@pytest.mark.parametrize('delete', ['stream', 'group'])
def test_otlp_large_nested_string_object_restart_and_cleanup(emulator, name, delete):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    original = 'é🙂' * 250_000
    entry = record(int(time.time() * 1000), '')
    entry['body'] = {'kvlistValue': {'values': [
        {'key': 'message', 'value': {'stringValue': original}},
        {'key': 'status', 'value': {'stringValue': 'ok'}},
    ]}}
    response = post(endpoint, name, document([entry]), compressed=True)
    assert response.status_code == 200, response.content
    events = api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True)['events']
    assert len(events) == 1
    assert len(events[0]['message'].encode()) <= 1_048_576
    message = json.loads(events[0]['message'])
    assert message['body']['status'] == 'ok'
    prefix = message['body']['message']
    assert original.startswith(prefix) and len(prefix) < len(original)
    pointer = message["@ptr.$['body']['message']"]
    for restarted in [False, True]:
        if restarted:
            process.kill()
            process.wait(timeout=10)
            emulator()
        result = api.get_log_object(logObjectPointer=pointer)
        excess = b''.join(event['fields']['data'] for event in result['fieldStream'])
        assert excess and prefix.encode() + excess == original.encode()
    for other in [client(endpoint, account='111222333444'), client(endpoint, region='eu-west-1')]:
        with pytest.raises(ClientError):
            other.get_log_object(logObjectPointer=pointer)
    if delete == 'stream':
        api.delete_log_stream(logGroupName=name, logStreamName='app')
        api.create_log_stream(logGroupName=name, logStreamName='app')
    else:
        api.delete_log_group(logGroupName=name)
        setup(api, name)
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_log_object(logObjectPointer=pointer)
    assert api.get_log_events(logGroupName=name, logStreamName='app')['events'] == []


def test_otlp_invalid_requests_do_not_create_resources_or_events(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    valid = document([record(int(time.time() * 1000), 'must not be stored')])
    cases = [
        (None, 'app', valid, 'application/json'),
        (name, None, valid, 'application/json'),
        (name + '-missing', 'app', valid, 'application/json'),
        (name, 'missing', valid, 'application/json'),
        (name, 'app', b'{', 'application/json'),
        (name, 'app', b'\x0a\xff', 'application/x-protobuf'),
        (name, 'app', valid, 'text/plain'),
    ]
    for group, stream, payload, content_type in cases:
        response = post(endpoint, group, payload, content_type, stream=stream)
        assert 400 <= response.status_code < 500, response.content
    response = requests.post(endpoint + '/v1/logs', data=valid, timeout=10, headers={
        'Content-Type': 'application/json', 'Content-Encoding': 'gzip',
        'x-aws-log-group': name, 'x-aws-log-stream': 'app',
    })
    assert 400 <= response.status_code < 500
    assert api.get_log_events(logGroupName=name, logStreamName='app')['events'] == []
    assert [row['logGroupName'] for row in api.describe_log_groups()['logGroups']] == [name]
    assert [row['logStreamName'] for row in api.describe_log_streams(logGroupName=name)['logStreams']] == ['app']
    for pointer in ['', 'missing-pointer']:
        with pytest.raises(ClientError):
            api.get_log_object(logObjectPointer=pointer)


def test_otlp_multiple_escaped_fields_expire_with_parent(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    timestamp = int(time.time() * 1000) - 2 * 86400000
    values = ['"\n\\' * 180000, '界' * 380000]
    entry = record(timestamp, '')
    entry['body'] = {'arrayValue': {'values': [{'stringValue': v} for v in values]}}
    result = post(endpoint, name, document([entry]), compressed=True)
    assert result.status_code == 200, result.content
    event, = api.get_log_events(logGroupName=name, logStreamName='app')['events']
    assert len(event['message'].encode()) + 26 <= 1048576
    message = json.loads(event['message'])
    pointers = [message[f"@ptr.$['body'][{i}]"] for i in range(2)]
    for index, pointer in enumerate(pointers):
        stream = api.get_log_object(logObjectPointer=pointer)['fieldStream']
        assert message['body'][index].encode() + b''.join(x['fields']['data'] for x in stream) == values[index].encode()
    api.put_retention_policy(logGroupName=name, retentionInDays=1)
    for pointer in pointers:
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            api.get_log_object(logObjectPointer=pointer)


def test_otlp_rejects_unrepresentable_export_atomically(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    timestamp = int(time.time() * 1000)
    entry = record(timestamp, '')
    entry['body'] = {'arrayValue': {'values': [{'stringValue': 'x' * 100000}] * 21}}
    result = post(endpoint, name, document([record(timestamp, 'first'), entry]), compressed=True)
    assert result.status_code == 400
    assert not api.get_log_events(logGroupName=name, logStreamName='app')['events']


def test_otlp_protobuf_partial_success_and_old_only_batch(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    old = int(time.time() * 1000) - 16 * 86400000
    result = post(endpoint, name, protobuf(old), 'application/x-protobuf')
    assert result.status_code == 200
    counts = json.dumps({'expiredLogEventCount': 0, 'tooNewLogEventCount': 0,
                         'tooOldLogEventCount': 1}, separators=(',', ':')).encode()
    assert result.content == field(1, b'\x08\x01' + field(2, counts))
    assert not api.get_log_events(logGroupName=name, logStreamName='app')['events']


def test_otlp_out_of_order_and_large_export_spans_batches(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    now = int(time.time() * 1000)
    entries = [record(now - i * 3600000, str(i) + 'x' * 50000) for i in range(28)]
    response = post(endpoint, name, document(entries), compressed=True)
    assert response.json() == {}
    events = []
    token = {}
    while len(events) < len(entries):
        page = api.get_log_events(logGroupName=name, logStreamName='app', startFromHead=True, **token)
        assert page['events']
        events.extend(page['events'])
        token = {'nextToken': page['nextForwardToken']}
    assert [json.loads(e['message'])['body'] for e in events] == [
        e['body']['stringValue'] for e in reversed(entries)]
