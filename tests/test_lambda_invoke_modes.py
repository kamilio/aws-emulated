import base64
import json
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from test_lambda_native import native, native_create
from test_lambda_runtime import deployment, invoke


def test_response_stream_buffered_handler_versions_and_tail(native, name):
    _, api, _ = native
    native_create(api, name, Publish=True)
    api.create_alias(FunctionName=name, Name='stable', FunctionVersion='1')
    api.update_function_code(FunctionName=name, ZipFile=deployment(
        'def handler(event, context):\n return "latest"\n'))
    try:
        for qualifier, counter in [('1', 1), ('stable', 2)]:
            response = api.invoke_with_response_stream(
                FunctionName=name, Qualifier=qualifier, LogType='Tail',
                Payload=json.dumps({'message': 'buffered 界'}).encode(),
                ClientContext=base64.b64encode(json.dumps(
                    {'custom': {'value': 'stream-context'}}).encode()).decode())
            assert response['StatusCode'] == 200
            assert response['ExecutedVersion'] == '1'
            assert response['ResponseStreamContentType'] == 'application/json'
            events = list(response['EventStream'])
            assert list(events[-1]) == ['InvokeComplete']
            assert all(list(event) == ['PayloadChunk'] for event in events[:-1])
            value = json.loads(b''.join(event['PayloadChunk']['Payload'] for event in events[:-1]))
            assert value['event'] == {'message': 'buffered 界'}
            assert value['version'] == '1'
            assert value['counter'] == counter
            assert value['custom'] == {'value': 'stream-context'}
            complete = events[-1]['InvokeComplete']
            assert 'ErrorCode' not in complete
            assert 'ErrorDetails' not in complete
            logs = base64.b64decode(complete['LogResult']).decode()
            assert f'function-log-{counter}' in logs
            assert 'REPORT RequestId:' in logs
        response = api.invoke_with_response_stream(FunctionName=name, Payload=b'{}')
        events = list(response['EventStream'])
        assert response['ExecutedVersion'] == '$LATEST'
        assert events[-1] == {'InvokeComplete': {}}
        assert json.loads(b''.join(event['PayloadChunk']['Payload'] for event in events[:-1])) == 'latest'
        # Both API modes use the same warm version and execute once per call.
        assert invoke(api, name, Qualifier='1')[1]['counter'] == 3
    finally:
        api.delete_function(FunctionName=name)


def test_response_stream_function_failure_completes(native, name):
    _, api, _ = native
    native_create(api, name)
    try:
        response = api.invoke_with_response_stream(
            FunctionName=name, Payload=b'{"fail":true}', LogType='Tail')
        assert response['StatusCode'] == 200
        events = list(response['EventStream'])
        assert list(events[-1]) == ['InvokeComplete']
        assert sum('InvokeComplete' in event for event in events) == 1
        complete = events[-1]['InvokeComplete']
        assert complete['ErrorCode'] == 'Unhandled'
        assert 'requested failure' in complete['ErrorDetails']
        assert 'function-log-1' in base64.b64decode(complete['LogResult']).decode()
        # An application object with error-looking keys remains a successful result.
        response = api.invoke_with_response_stream(
            FunctionName=name, Payload=b'{"error_shaped":true}')
        events = list(response['EventStream'])
        assert events[-1] == {'InvokeComplete': {}}
        assert json.loads(b''.join(event['PayloadChunk']['Payload'] for event in events[:-1])) == {
            'errorType': 'user-data', 'errorMessage': 'success'}
        assert invoke(api, name)[1]['counter'] == 3
    finally:
        api.delete_function(FunctionName=name)


@pytest.mark.parametrize('options,code', [
    ({'InvocationType': 'Event'}, 'InvalidParameterValueException'),
    ({'InvocationType': 'invalid'}, 'InvalidParameterValueException'),
    ({'LogType': 'invalid'}, 'InvalidParameterValueException'),
    ({'Payload': b'not JSON'}, 'InvalidRequestContentException'),
    ({'Payload': b'"' + b'x' * (6 * 1024 * 1024) + b'"'}, 'RequestTooLargeException'),
    ({'Qualifier': '999'}, 'ResourceNotFoundException'),
])
def test_response_stream_invalid_request_does_not_invoke(native, name, options, code):
    _, api, _ = native
    native_create(api, name)
    try:
        with pytest.raises(ClientError) as error:
            api.invoke_with_response_stream(FunctionName=name, **{'Payload': b'{}', **options})
        assert error.value.response['Error']['Code'] == code
        assert invoke(api, name)[1]['counter'] == 1
    finally:
        api.delete_function(FunctionName=name)


@pytest.mark.parametrize('method,payload_key', [
    ('invoke_async', 'InvokeArgs'),
    ('invoke_with_response_stream', 'Payload'),
])
def test_invoke_modes_missing_function(native, name, method, payload_key):
    _, api, _ = native
    with pytest.raises(ClientError) as error:
        getattr(api, method)(FunctionName=name, **{payload_key: b'{}'})
    assert error.value.response['Error']['Code'] == 'ResourceNotFoundException'


def test_legacy_async_delivers_once_to_qualified_function(native, name):
    _, api, _ = native
    marker = Path('.work', name + '-invoke-async.jsonl').resolve()
    source = '''import json, os
def handler(event, context):
 with open(os.environ['MARKER'], 'a') as output:
  output.write(json.dumps({'event': event, 'version': context.function_version}) + '\\n')
 return {'delivered': True}
'''
    native_create(api, name, source, Publish=True,
                  Environment={'Variables': {'MARKER': str(marker)}})
    api.create_alias(FunctionName=name, Name='stable', FunctionVersion='1')
    try:
        response = api.invoke_async(FunctionName=name + ':stable',
                                    InvokeArgs=b'{"message":"legacy async"}')
        assert response['Status'] == 202
        assert response['ResponseMetadata']['HTTPStatusCode'] == 202
        deadline = time.monotonic() + 10
        while not marker.exists() or not marker.read_text().endswith('\n'):
            assert time.monotonic() < deadline, 'InvokeAsync did not deliver the event'
            time.sleep(.05)
        expected = [{'event': {'message': 'legacy async'}, 'version': '1'}]
        assert [json.loads(line) for line in marker.read_text().splitlines()] == expected
        time.sleep(.5)
        assert [json.loads(line) for line in marker.read_text().splitlines()] == expected
    finally:
        api.delete_function(FunctionName=name)
        marker.unlink(missing_ok=True)


@pytest.mark.parametrize('payload,code', [
    (b'not JSON', 'InvalidRequestContentException'),
    (b'"' + b'x' * (1024 * 1024) + b'"', 'RequestTooLargeException'),
])
def test_legacy_async_rejects_invalid_payload(native, name, payload, code):
    _, api, _ = native
    native_create(api, name)
    try:
        with pytest.raises(ClientError) as error:
            api.invoke_async(FunctionName=name, InvokeArgs=payload)
        assert error.value.response['Error']['Code'] == code
        time.sleep(.2)
        assert invoke(api, name)[1]['counter'] == 1
    finally:
        api.delete_function(FunctionName=name)


def test_node_response_stream_delivers_before_handler_finishes(native, name):
    _, api, _ = native
    gate = Path('.work', name + '-stream-gate').resolve()
    source = '''const fs = require('fs');
exports.handler = awslambda.streamifyResponse(async (event, stream) => {
 stream.setContentType('text/plain');
 stream.write('first');
 while (!fs.existsSync(process.env.GATE)) {
  await new Promise(resolve => setTimeout(resolve, 10));
 }
 stream.end('second');
});
'''
    native_create(api, name, source, runtime='nodejs22.x', path='app.js',
                  Environment={'Variables': {'GATE': str(gate)}})
    try:
        response = api.invoke_with_response_stream(FunctionName=name, Payload=b'{}')
        assert response['StatusCode'] == 200
        assert response['ResponseStreamContentType'] == 'text/plain'
        events = iter(response['EventStream'])
        assert next(events) == {'PayloadChunk': {'Payload': b'first'}}
        # The handler cannot produce the second chunk until the client sees the first.
        gate.touch()
        remaining = list(events)
        assert remaining[-1] == {'InvokeComplete': {}}
        assert b''.join(event['PayloadChunk']['Payload'] for event in remaining[:-1]) == b'second'
        ordinary = api.invoke(FunctionName=name, Payload=b'{}')
        assert ordinary['StatusCode'] == 200
        assert 'FunctionError' not in ordinary
        assert ordinary['Payload'].read() == b'firstsecond'
    finally:
        api.delete_function(FunctionName=name)
        gate.unlink(missing_ok=True)


def test_node_response_stream_late_failure_preserves_sent_payload(native, name):
    _, api, _ = native
    gate = Path('.work', name + '-stream-failure-gate').resolve()
    source = '''const fs = require('fs');
exports.handler = awslambda.streamifyResponse(async (event, stream) => {
 stream.setContentType('text/plain');
 stream.write('before-failure');
 while (!fs.existsSync(process.env.GATE)) {
  await new Promise(resolve => setTimeout(resolve, 10));
 }
 throw new Error('late-stream-failure');
});
'''
    native_create(api, name, source, runtime='nodejs22.x', path='app.js',
                  Environment={'Variables': {'GATE': str(gate)}})
    try:
        response = api.invoke_with_response_stream(FunctionName=name, Payload=b'{}', LogType='Tail')
        assert response['StatusCode'] == 200
        events = iter(response['EventStream'])
        assert next(events) == {'PayloadChunk': {'Payload': b'before-failure'}}
        gate.touch()
        remaining = list(events)
        assert list(remaining[-1]) == ['InvokeComplete']
        assert sum('InvokeComplete' in event for event in remaining) == 1
        assert b''.join(event['PayloadChunk']['Payload'] for event in remaining[:-1]) == b''
        complete = remaining[-1]['InvokeComplete']
        assert complete['ErrorCode']
        assert 'late-stream-failure' in complete['ErrorDetails']
        assert 'REPORT RequestId:' in base64.b64decode(complete['LogResult']).decode()
    finally:
        api.delete_function(FunctionName=name)
        gate.unlink(missing_ok=True)


def test_node_response_stream_exceeds_buffered_response_limit(native, name):
    _, api, _ = native
    source = '''const {once} = require('events');
exports.handler = awslambda.streamifyResponse(async (event, stream) => {
 stream.setContentType('text/plain');
 const chunk = Buffer.alloc(64 * 1024, 'x');
 for (let i = 0; i < 112; i++) {
  if (!stream.write(chunk)) await once(stream, 'drain');
 }
 stream.end();
});
'''
    native_create(api, name, source, runtime='nodejs22.x', path='app.js')
    try:
        response = api.invoke_with_response_stream(FunctionName=name, Payload=b'{}')
        assert response['StatusCode'] == 200
        assert response['ResponseStreamContentType'] == 'text/plain'
        received = 0
        completed = False
        for event in response['EventStream']:
            assert not completed, 'received an event after InvokeComplete'
            if 'PayloadChunk' in event:
                chunk = event['PayloadChunk']['Payload']
                assert chunk == b'x' * len(chunk)
                received += len(chunk)
            else:
                assert event == {'InvokeComplete': {}}
                completed = True
        assert completed
        assert received == 7 * 1024 * 1024
        ordinary = api.invoke(FunctionName=name)
        assert ordinary["FunctionError"] == "Unhandled"
        assert json.load(ordinary["Payload"])["errorType"] == "Runtime.InvalidResponse"
    finally:
        api.delete_function(FunctionName=name)


def test_stream_admission_and_validation(native, name):
    _, api, _ = native
    native_create(api, name)
    try:
        response = api.invoke_with_response_stream(FunctionName=name, InvocationType='DryRun')
        assert response['StatusCode'] == 204
        for options in ({'TenantId': 'example'}, {'ClientContext': 'invalid'}):
            with pytest.raises(ClientError) as exc:
                api.invoke_with_response_stream(FunctionName=name, **options)
            assert exc.value.response['Error']['Code'] == 'InvalidParameterValueException'
        api.put_function_concurrency(FunctionName=name, ReservedConcurrentExecutions=0)
        with pytest.raises(ClientError) as exc:
            api.invoke_with_response_stream(FunctionName=name)
        assert exc.value.response['ResponseMetadata']['HTTPStatusCode'] == 429
        api.delete_function_concurrency(FunctionName=name)
        assert invoke(api, name)[1]['counter'] == 1
    finally:
        api.delete_function(FunctionName=name)


def test_stream_timeout_and_recovery(native, name):
    _, api, _ = native
    source = '''exports.handler = awslambda.streamifyResponse(async (event, stream) => {
 stream.write('start');
 if (event.wait) await new Promise(resolve => setTimeout(resolve, 30000));
 stream.end();
});'''
    native_create(api, name, source, runtime='nodejs22.x', path='app.js')
    try:
        events = list(api.invoke_with_response_stream(
            FunctionName=name, Payload=b'{"wait":true}')['EventStream'])
        assert events[0] == {'PayloadChunk': {'Payload': b'start'}}
        assert 'timed out' in events[-1]['InvokeComplete']['ErrorDetails']
        assert list(api.invoke_with_response_stream(FunctionName=name)['EventStream']) == [
            {'PayloadChunk': {'Payload': b'start'}}, {'InvokeComplete': {}}]
    finally:
        api.delete_function(FunctionName=name)


def test_stream_disconnect_does_not_cancel_handler(native, name):
    _, api, _ = native
    marker = Path('.work', name + '-stream-closed').resolve()
    source = '''const fs = require('fs');
const {once} = require('events');
exports.handler = awslambda.streamifyResponse(async (event, stream) => {
 if (event.fail) throw new Error("before first byte");
 if (event.send) {
  stream.write("started");
  while (!fs.existsSync(process.env.MARKER)) {
   await new Promise(resolve => setTimeout(resolve, 10));
  }
  for (let i = 0; i < 64; i++) {
   if (!stream.write(Buffer.alloc(65536))) await once(stream, 'drain');
  }
  fs.writeFileSync(process.env.MARKER, "finished");
 }
 stream.end();
});'''
    native_create(api, name, source, runtime='nodejs22.x', path='app.js',
                  Environment={'Variables': {'MARKER': str(marker)}})
    try:
        response = api.invoke_with_response_stream(FunctionName=name, Payload=b'{"send":true}')
        stream = response['EventStream']
        assert next(iter(stream)) == {'PayloadChunk': {'Payload': b'started'}}
        stream.close()
        marker.touch()
        deadline = time.monotonic() + 5
        while marker.read_text() != 'finished':
            assert time.monotonic() < deadline
            time.sleep(.02)
        events = list(api.invoke_with_response_stream(
            FunctionName=name, Payload=b'{"fail":true}')['EventStream'])
        assert len(events) == 1
        assert 'before first byte' in events[0]['InvokeComplete']['ErrorDetails']
        assert list(api.invoke_with_response_stream(FunctionName=name)['EventStream']) == [
            {'InvokeComplete': {}}]
    finally:
        api.delete_function(FunctionName=name)
        marker.unlink(missing_ok=True)
