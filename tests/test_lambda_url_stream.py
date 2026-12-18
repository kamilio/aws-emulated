import os
from pathlib import Path

import pytest
import requests

from test_lambda_native import native, native_create
from test_lambda_urls import public


def test_url_stream_metadata_binary_and_progressive_delivery(native, name):
    _, api, _ = native
    gate = Path('.work', name + '-url-stream-gate').resolve()
    source = '''const fs = require('fs');
exports.handler = awslambda.streamifyResponse(async (event, stream) => {
 stream = awslambda.HttpResponseStream.from(stream, {
  statusCode: 201,
  headers: {'content-type': 'application/octet-stream', 'x-app': 'streamed'},
  cookies: ['first=1; Path=/', 'second=2; HttpOnly']
 });
 stream.write(Buffer.from([0, 255, 128, 1]));
 while (!fs.existsSync(process.env.GATE)) {
  await new Promise(resolve => setTimeout(resolve, 10));
 }
 stream.end(Buffer.from([254, 0, 2]));
});
'''
    native_create(api, name, source, runtime='nodejs22.x', path='app.js',
                  Environment={'Variables': {'GATE': str(gate)}})
    try:
        config = api.create_function_url_config(
            FunctionName=name, AuthType='NONE', InvokeMode='RESPONSE_STREAM',
            Cors={'AllowOrigins': ['https://example.test'],
                  'ExposeHeaders': ['x-app'], 'AllowCredentials': True})
        public(api, name)
        assert config['InvokeMode'] == 'RESPONSE_STREAM'
        with requests.get(config['FunctionUrl'], stream=True, timeout=10,
                          headers={'Origin': 'https://example.test'}) as response:
            assert response.status_code == 201
            assert response.headers['content-type'] == 'application/octet-stream'
            assert response.headers['x-app'] == 'streamed'
            assert response.headers['access-control-allow-origin'] == 'https://example.test'
            assert response.headers['access-control-expose-headers'] == 'x-app'
            assert response.headers['access-control-allow-credentials'] == 'true'
            assert response.raw.headers.getlist('set-cookie') == [
                'first=1; Path=/', 'second=2; HttpOnly']
            assert response.raw.read(4) == b'\x00\xff\x80\x01'
            # Completion requires the client to receive the first bytes first.
            gate.touch()
            assert response.raw.read() == b'\xfe\x00\x02'
    finally:
        gate.touch()
        api.delete_function(FunctionName=name)
        gate.unlink(missing_ok=True)


def test_url_stream_raw_binary_without_http_metadata(native, name):
    _, api, _ = native
    source = '''exports.handler = awslambda.streamifyResponse(async (event, stream) => {
 stream.setContentType('application/octet-stream');
 stream.write(Buffer.from([0, 255, 128]));
 stream.end(Buffer.from('raw-stream'));
});
'''
    native_create(api, name, source, runtime='nodejs22.x', path='app.js')
    try:
        config = api.create_function_url_config(
            FunctionName=name, AuthType='NONE', InvokeMode='RESPONSE_STREAM')
        public(api, name)
        response = requests.get(config['FunctionUrl'], timeout=10)
        assert response.status_code == 200
        assert response.headers['content-type'] == 'application/octet-stream'
        assert response.content == b'\x00\xff\x80raw-stream'
    finally:
        api.delete_function(FunctionName=name)


def test_url_stream_buffered_handler_mode_switch_and_restart(native, emulator, name):
    process, api, _ = native
    source = '''import base64
def handler(event, context):
 return {'statusCode': 202, 'headers': {'content-type': 'application/octet-stream', 'x-app': 'buffered'}, 'cookies': ['a=1', 'b=2'], 'body': base64.b64encode(b'\\x00\\xffbuffered').decode(), 'isBase64Encoded': True}
'''
    native_create(api, name, source)
    try:
        config = api.create_function_url_config(FunctionName=name, AuthType='NONE')
        public(api, name)
        url = config['FunctionUrl']
        assert config['InvokeMode'] == 'BUFFERED'
        for mode in ['RESPONSE_STREAM', 'BUFFERED', 'RESPONSE_STREAM']:
            updated = api.update_function_url_config(FunctionName=name, InvokeMode=mode)
            assert updated['InvokeMode'] == mode
            assert updated['FunctionUrl'] == url
            assert updated['CreationTime'] == config['CreationTime']
            assert api.get_function_url_config(FunctionName=name)['InvokeMode'] == mode
            response = requests.get(url, timeout=10)
            assert response.status_code == 202
            assert response.headers['content-type'] == 'application/octet-stream'
            assert response.headers['x-app'] == 'buffered'
            assert response.raw.headers.getlist('set-cookie') == ['a=1', 'b=2']
            assert response.content == b'\x00\xffbuffered'
        process.terminate()
        process.wait(timeout=20)
        emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
        restored = api.get_function_url_config(FunctionName=name)
        assert restored['FunctionUrl'] == url
        assert restored['InvokeMode'] == 'RESPONSE_STREAM'
        assert api.list_function_url_configs(FunctionName=name)['FunctionUrlConfigs'][0]['InvokeMode'] == 'RESPONSE_STREAM'
        response = requests.get(url, timeout=10)
        assert response.status_code == 202
        assert response.content == b'\x00\xffbuffered'
    finally:
        api.delete_function(FunctionName=name)


def test_url_stream_metadata_boundaries_and_failures(native, name):
    _, api, _ = native
    gate = Path('.work', name + '-url-failure-gate').resolve()
    source = r'''const fs = require('fs');
exports.handler = awslambda.streamifyResponse(async (event, stream) => {
 const path = event.rawPath;
 if (path === '/split' || path === '/malformed') {
  stream.setContentType('application/vnd.awslambda.http-integration-response');
  stream.write('{"statusCode":206}\0\0\0');
  if (path === '/split') stream.end('\0\0\0\0\0data');
  else stream.end();
  return;
 }
 stream = awslambda.HttpResponseStream.from(stream, {
  statusCode: path === '/empty' ? 204 : 200, headers: {'x-meta': 'ok'}
 });
 if (path === '/early') throw new Error('early failure');
 if (path === '/late') {
  stream.write('partial');
  while (!fs.existsSync(process.env.GATE)) {
   await new Promise(resolve => setTimeout(resolve, 10));
  }
  throw new Error('late failure');
 }
 stream.end();
 await stream.finished();
});'''
    native_create(api, name, source, runtime='nodejs22.x', path='app.js',
                  Environment={'Variables': {'GATE': str(gate)}})
    try:
        url = api.create_function_url_config(
            FunctionName=name, AuthType='NONE', InvokeMode='RESPONSE_STREAM')['FunctionUrl']
        public(api, name)
        for path in ['early', 'malformed']:
            response = requests.get(url + path, timeout=10)
            assert response.status_code == 502
        response = requests.get(url + 'split', timeout=10)
        assert response.status_code == 206
        assert response.content == b'data'
        with requests.get(url + 'late', stream=True, timeout=10) as response:
            assert response.status_code == 200
            assert response.raw.read(7) == b'partial'
            gate.touch()
            with pytest.raises(requests.exceptions.ChunkedEncodingError):
                list(response.iter_content())
        response = requests.get(url + 'empty', timeout=10)
        assert response.status_code == 204
        assert response.headers['x-meta'] == 'ok'
        assert response.content == b''
    finally:
        api.delete_function(FunctionName=name)
        gate.unlink(missing_ok=True)


def test_streamed_alias_keeps_sdk_prelude_and_strips_it_for_http(native, name):
    _, api, _ = native
    source = '''exports.handler = awslambda.streamifyResponse(async (event, stream, context) => {
 stream = awslambda.HttpResponseStream.from(stream, {
  statusCode: 202, headers: {'content-type': 'text/plain'}
 });
 stream.end(context.functionVersion);
 await stream.finished();
});'''
    native_create(api, name, source, runtime='nodejs22.x', path='app.js', Publish=True)
    api.create_alias(FunctionName=name, Name='live', FunctionVersion='1')
    try:
        url = api.create_function_url_config(
            FunctionName=name, Qualifier='live', AuthType='NONE',
            InvokeMode='RESPONSE_STREAM')['FunctionUrl']
        public(api, name, 'live')
        response = requests.head(url, timeout=10)
        assert response.status_code == 202
        assert response.content == b''
        response = requests.get(url, timeout=10)
        assert response.status_code == 202
        assert response.content == b'1'
        sdk = api.invoke_with_response_stream(FunctionName=name, Qualifier='live')
        assert sdk['ResponseStreamContentType'] == 'application/vnd.awslambda.http-integration-response'
        events = list(sdk['EventStream'])
        assert events[-1] == {'InvokeComplete': {}}
        payload = b''.join(event['PayloadChunk']['Payload'] for event in events[:-1])
        assert payload == b'{"statusCode":202,"headers":{"content-type":"text/plain"}}' + bytes(8) + b'1'
    finally:
        api.delete_function(FunctionName=name)
