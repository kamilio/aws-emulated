import base64
import io
import json
import os
import shutil
import sqlite3
import subprocess
import time
import zipfile
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from test_lambda_runtime import SOURCE, client, deployment, invoke
from test_logs import client as logs_client


def native_create(api, name, source=SOURCE, runtime='python3.12', path='app.py', **kwargs):
    return api.create_function(FunctionName=name, Runtime=runtime, Handler='app.handler',
        Role='arn:aws:iam::000000000000:role/test', MemorySize=256, Timeout=3,
        Code={'ZipFile':deployment(source, path)}, **kwargs)


@pytest.fixture
def native(emulator, monkeypatch):
    if not shutil.which('python3.12') or not shutil.which('node'):
        pytest.skip('Native tests require Python 3.12 and Node 22 on PATH')
    monkeypatch.setenv('AWS_MOCK_LAMBDA_DOCKER', 'false')
    monkeypatch.setenv('AWS_SESSION_TOKEN','host-secret')
    process, endpoint, database = emulator('--docker', '/nonexistent/docker', executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    return process, client(endpoint), database


def directories(database):
    return list(database.with_suffix('.lambda').iterdir())


def gone(pid):
    deadline = time.monotonic() + 5
    while True:
        try:
            stat = Path(f'/proc/{pid}/stat').read_text()
        except (FileNotFoundError, ProcessLookupError):
            return
        # A terminated orphan can await the host's init reaper.
        if stat.rsplit(') ', 1)[1].startswith('Z '):
            return
        assert time.monotonic() < deadline, f'process {pid} survived'
        time.sleep(.02)


def test_native_python_context_versions_logs_and_cleanup(native, name):
    process, api, database = native
    native_create(api, name, Publish=True, Environment={'Variables':{'GREETING':'hello'}})
    response, value = invoke(api, name, {'message':'first'}, LogType='Tail',
        ClientContext=base64.b64encode(json.dumps({'custom':{'value':'context'}}).encode()).decode())
    assert 'FunctionError' not in response, value
    assert value['counter'] == 1 and value['custom'] == {'value':'context'}
    assert value['greeting'] == 'hello' and value['memory'] == '256'
    assert 0 < value['remaining'] <= 3000
    assert response['ResponseMetadata']['RequestId'] == value['request_id']
    text = base64.b64decode(response['LogResult']).decode()
    assert 'function-log-1' in text and 'REPORT RequestId:' in text
    assert invoke(api, name)[1]['counter'] == 2
    response, value = invoke(api, name, {'fail':True})
    assert response['FunctionError'] == 'Unhandled' and value['errorType'] == 'ValueError'
    response, value = invoke(api, name, {'error_shaped':True})
    assert 'FunctionError' not in response and value['errorType'] == 'user-data'
    assert invoke(api, name, Qualifier='1')[1]['version'] == '1'
    assert len(directories(database)) == 2
    api.update_function_code(FunctionName=name, ZipFile=deployment('def handler(event, context):\n return "changed"\n'))
    assert len(directories(database)) == 1
    assert invoke(api, name)[1] == 'changed'
    assert invoke(api, name, Qualifier='1')[1]['counter'] == 2
    api.delete_function(FunctionName=name)
    assert directories(database) == []


@pytest.mark.parametrize('environment', [{}, {'Variables': {}}])
def test_native_clear_environment_preserves_published_version(native, name, environment):
    _, api, _ = native
    source = 'import os\ndef handler(event, context):\n return os.environ.get("GREETING")\n'
    native_create(api, name, source, Publish=True,
                  Environment={'Variables': {'GREETING': 'hello'}})
    try:
        assert invoke(api, name)[1] == 'hello'
        assert invoke(api, name, Qualifier='1')[1] == 'hello'
        updated = api.update_function_configuration(FunctionName=name, Environment=environment)
        assert 'Environment' not in updated
        assert 'Environment' not in api.get_function_configuration(FunctionName=name)
        assert invoke(api, name)[1] is None
        assert invoke(api, name, Qualifier='1')[1] == 'hello'
        version = api.publish_version(FunctionName=name)['Version']
        assert invoke(api, name, Qualifier=version)[1] is None
    finally:
        api.delete_function(FunctionName=name)


def test_native_create_empty_environment(native, name):
    _, api, _ = native
    created = native_create(api, name, Environment={})
    try:
        assert 'Environment' not in created
        response, value = invoke(api, name)
        assert 'FunctionError' not in response, value
        assert value['greeting'] is None
    finally:
        api.delete_function(FunctionName=name)


@pytest.mark.parametrize('extension,source', [
    ('js', "exports.handler = async (event, ctx) => { console.log('node-output'); return {event, version:ctx.functionVersion, remaining:ctx.getRemainingTimeInMillis()}; };"),
    ('mjs', "export async function handler(event, ctx) { console.log('node-output'); return {event, version:ctx.functionVersion, remaining:ctx.getRemainingTimeInMillis()}; }"),
    ('cjs', "exports.handler = (event, ctx, done) => { console.log('node-output'); setTimeout(() => done(null, {event, version:ctx.functionVersion, remaining:ctx.getRemainingTimeInMillis()}), 10); };"),
])
def test_native_node_module_formats_and_callbacks(native, name, extension, source):
    _, api, _ = native
    native_create(api, name, source, runtime='nodejs22.x', path='app.'+extension)
    response, value = invoke(api, name, {'message':'node'}, LogType='Tail')
    assert 'FunctionError' not in response, value
    assert value['event'] == {'message':'node'} and value['version'] == '$LATEST'
    assert 0 < value['remaining'] <= 3000
    assert 'node-output' in base64.b64decode(response['LogResult']).decode()
    api.delete_function(FunctionName=name)


def test_native_timeout_exit_and_initialization_failure(native, name, tmp_path):
    _, api, database = native
    child_file = tmp_path / 'child.pid'
    source = '''import os, subprocess, time
counter=0
def handler(event,context):
 global counter
 counter+=1
 if event.get('sleep'):
  child=subprocess.Popen(['sleep','60'])
  with open(os.environ['CHILD_FILE'],'w') as output: output.write(str(child.pid))
  time.sleep(60)
 if event.get('exit'): os._exit(17)
 return counter
'''
    native_create(api,name,source,Environment={'Variables':{'CHILD_FILE':str(child_file)}})
    response, value = invoke(api,name,{'sleep':True})
    assert response['FunctionError'] == 'Unhandled' and value['errorType']=='Sandbox.Timedout'
    gone(int(child_file.read_text()))
    assert directories(database)==[]
    assert invoke(api,name)[1]==1
    response, value=invoke(api,name,{'exit':True})
    assert value['errorType']=='Runtime.ExitError'
    assert invoke(api,name)[1]==1
    api.update_function_code(FunctionName=name,ZipFile=deployment('raise RuntimeError("initialization failed")'))
    response,value=invoke(api,name)
    assert response['FunctionError']=='Unhandled' and value['errorMessage']=='initialization failed'
    assert directories(database)==[]


def test_native_layers_environment_and_temp_directory(native, name, monkeypatch):
    _,api,database=native
    monkeypatch.setenv('AWS_SESSION_TOKEN','host-secret')
    output=io.BytesIO()
    with zipfile.ZipFile(output,'w') as archive: archive.writestr('python/shared.py','VALUE="from-layer"')
    layer=api.publish_layer_version(LayerName=name,Content={'ZipFile':output.getvalue()})
    native_create(api,name,'''import os, tempfile, shared
def handler(event,context):
 with tempfile.NamedTemporaryFile() as f:
  return {'layer':shared.VALUE,'tmp':f.name,'token':os.getenv('AWS_SESSION_TOKEN'),'endpoint':os.environ['AWS_ENDPOINT_URL']}
''',Layers=[layer['LayerVersionArn']])
    response,value=invoke(api,name)
    assert 'FunctionError' not in response,value
    assert value['layer']=='from-layer' and value['token'] is None
    assert Path(value['tmp']).is_relative_to(database.with_suffix('.lambda'))
    assert value['endpoint']==api.meta.endpoint_url
    api.delete_function(FunctionName=name)
    api.delete_layer_version(LayerName=name,VersionNumber=layer['Version'])


def test_native_crash_stops_children_and_recovers_logs(native, emulator, name):
    process,api,database=native
    logs=logs_client(api.meta.endpoint_url)
    source='''import os, subprocess, threading, time
child=subprocess.Popen(['sleep','60'])
def handler(event,context):
 print('before-crash',flush=True)
 def background():
  time.sleep(.1)
  print('background-output',flush=True)
 threading.Thread(target=background,daemon=True).start()
 return {'pid':os.getpid(),'child':child.pid}
'''
    native_create(api,name,source)
    _,value=invoke(api,name)
    time.sleep(.3)
    process.kill();process.wait(timeout=10)
    gone(value['pid']);gone(value['child'])
    emulator(executable=os.environ.get("AWS_MOCK_NATIVE_LAMBDA_BINARY"))
    records=logs.filter_log_events(logGroupName='/aws/lambda/'+name)['events']
    text=''.join(v['message'] for v in records)
    assert text.count('before-crash')==1 and text.count('background-output')==1
    assert directories(database)==[]
    _,next_value=invoke(api,name)
    assert value['pid']!=next_value['pid']
    emulator.stop()
    gone(next_value['pid']);gone(next_value['child'])
    assert directories(database)==[]


def test_native_logs_retry_without_duplicates(native, emulator, name):
    _,api,database=native
    logs=logs_client(api.meta.endpoint_url)
    native_create(api,name,'def handler(event,context):\n print("界"*100000,flush=True)\n return "ok"')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER native_log_failure BEFORE INSERT ON logs_events BEGIN SELECT RAISE(FAIL,'injected log failure'); END")
    assert invoke(api,name)[1]=='ok'
    api.delete_function(FunctionName=name)
    assert len(directories(database))==1
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER native_log_failure')
    # Recovery runs on restart and commits the event batch and byte offset atomically.
    emulator.stop()
    emulator(executable=os.environ.get("AWS_MOCK_NATIVE_LAMBDA_BINARY"))
    records=logs.filter_log_events(logGroupName='/aws/lambda/'+name)['events']
    assert ''.join(v['message'] for v in records).count('界')==100000
    assert directories(database)==[]


@pytest.mark.parametrize('runtime,path,source',[
    ('python3.12','app.py','import logging\ndef handler(event,context):\n logging.info("hidden")\n logging.error("visible")\n return context.aws_request_id'),
    ('nodejs22.x','app.js','exports.handler = async (event,ctx) => { console.info("hidden"); console.error("visible"); return ctx.awsRequestId; };')
])
def test_native_json_logging_levels(native,name,runtime,path,source):
    _,api,_=native
    native_create(api,name,source,runtime=runtime,path=path,
        LoggingConfig={'LogFormat':'JSON','ApplicationLogLevel':'ERROR','SystemLogLevel':'WARN'})
    response,value=invoke(api,name,LogType='Tail')
    assert 'FunctionError' not in response,value
    records=[json.loads(line) for line in base64.b64decode(response['LogResult']).decode().splitlines()]
    assert len(records)==1 and records[0]['message']=='visible'
    assert records[0]['requestId']==value
    api.delete_function(FunctionName=name)


def test_native_missing_runtime_does_not_silently_use_another_version(native,name):
    _,api,database=native
    native_create(api,name,runtime='nodejs18.x',path='app.js',source='exports.handler=async()=>1;')
    with pytest.raises(ClientError,match='Native Lambda needs nodejs18.x'):
        invoke(api,name)
    assert directories(database)==[]


def test_native_node_callback_event_loop(native,name):
    _,api,_=native
    native_create(api,name,runtime='nodejs22.x',path='app.js',source='''
exports.handler=(event,context,callback)=>{
 context.callbackWaitsForEmptyEventLoop=!event.early;
 setTimeout(()=>console.log('timer-complete'),200);
 callback(null,'ok');
};''')
    response,value=invoke(api,name,LogType='Tail')
    assert value=='ok' and 'timer-complete' in base64.b64decode(response['LogResult']).decode()
    response,value=invoke(api,name,{'early':True},LogType='Tail')
    assert value=='ok' and 'timer-complete' not in base64.b64decode(response['LogResult']).decode()
    api.delete_function(FunctionName=name)


def test_native_pending_logs_survive_removing_logs_module(native,emulator,name):
    stripped=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_ONLY_BINARY')
    if not stripped:pytest.skip('Set AWS_MOCK_NATIVE_LAMBDA_ONLY_BINARY for module removal')
    _,api,database=native
    logs=logs_client(api.meta.endpoint_url)
    native_create(api,name,'def handler(event,context):\n print("pending-across-module-removal",flush=True)\n return 1')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER native_log_failure BEFORE INSERT ON logs_events BEGIN SELECT RAISE(FAIL,'injected log failure'); END")
    assert invoke(api,name)[1]==1
    emulator.stop()
    assert len(directories(database))==1
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER native_log_failure')
    emulator(executable=stripped)
    assert invoke(api,name)[1]==1
    assert len(directories(database))==2
    emulator.stop()
    assert len(directories(database))==1
    emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    records=logs.filter_log_events(logGroupName='/aws/lambda/'+name)['events']
    assert ''.join(v['message'] for v in records).count('pending-across-module-removal')==1
    assert directories(database)==[]


def test_explicit_docker_mode_uses_configured_executable(native,emulator,name):
    _,api,database=native
    native_create(api,name)
    emulator.stop()
    emulator('--lambda-docker','--docker','/nonexistent/docker',executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    with pytest.raises(ClientError,match='Unable to run Docker'):
        invoke(api,name)
    assert directories(database)==[]


def test_native_node_layer(native,name):
    _,api,_=native
    output=io.BytesIO()
    with zipfile.ZipFile(output,'w') as archive:
        archive.writestr('nodejs/node_modules/shared/index.js','module.exports={value:42};')
    layer=api.publish_layer_version(LayerName=name,Content={'ZipFile':output.getvalue()})
    native_create(api,name,'const shared=require("shared");exports.handler=async()=>shared.value;',
        runtime='nodejs22.x',path='app.js',Layers=[layer['LayerVersionArn']])
    assert invoke(api,name)[1]==42
    api.delete_function(FunctionName=name)
    api.delete_layer_version(LayerName=name,VersionNumber=layer['Version'])


@pytest.mark.parametrize('kind',['crc','backslash','special','normalized-duplicate'])
def test_native_deployment_validation_is_atomic(native,name,kind):
    _,api,_=native
    original=native_create(api,name,'def handler(event,context):\n return "original"')
    output=io.BytesIO()
    with zipfile.ZipFile(output,'w',zipfile.ZIP_STORED) as archive:
        if kind=='special':
            entry=zipfile.ZipInfo('app.py');entry.create_system=3;entry.external_attr=0o020666<<16
            archive.writestr(entry,'bad')
        elif kind=='backslash':archive.writestr('..\\app.py','bad')
        else:
            archive.writestr('app.py','def handler(event,context):\n return "changed"')
            if kind=='normalized-duplicate':archive.writestr('x/../app.py','bad')
    data=bytearray(output.getvalue())
    if kind=='crc':data[30+len('app.py')]^=1
    with pytest.raises(ClientError,match='InvalidParameterValueException'):
        api.update_function_code(FunctionName=name,ZipFile=bytes(data))
    with pytest.raises(ClientError,match='InvalidParameterValueException'):
        api.publish_layer_version(LayerName=name,Content={'ZipFile':bytes(data)})
    assert api.get_function_configuration(FunctionName=name)['RevisionId']==original['RevisionId']
    assert invoke(api,name)[1]=='original'
    api.delete_function(FunctionName=name)


def test_native_streamed_extraction_preserves_executable_files(native,name):
    _,api,_=native
    output=io.BytesIO()
    with zipfile.ZipFile(output,'w',zipfile.ZIP_DEFLATED) as archive:
        archive.writestr('app.py','import os,stat,subprocess\ndef handler(event,context):\n return [subprocess.check_output(["./bin/hello"]).decode().strip(),stat.S_IMODE(os.stat("bin/hello").st_mode)]')
        script=zipfile.ZipInfo('bin/hello');script.create_system=3;script.external_attr=0o104755<<16
        archive.writestr(script,'#!/bin/sh\nprintf hello')
    api.create_function(FunctionName=name,Runtime='python3.12',Handler='app.handler',
        Role='arn:aws:iam::000000000000:role/test',Code={'ZipFile':output.getvalue()})
    response,value=invoke(api,name)
    assert 'FunctionError' not in response,value
    assert value==['hello',0o755]
    api.delete_function(FunctionName=name)
