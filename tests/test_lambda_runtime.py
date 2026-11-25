import base64
import hashlib
import io
import json
import os
import subprocess
import zipfile

import boto3
import pytest
from botocore.config import Config

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Set AWS_MOCK_TEST_LAMBDA=1 with a reachable Docker daemon and official Python 3.11 runtime image')

SOURCE = '''import os, time
counter = 0
def handler(event, context):
 global counter
 counter += 1
 print("function-log-" + str(counter), flush=True)
 if event.get("fail"): raise ValueError("requested failure")
 if event.get("sleep"): time.sleep(event["sleep"])
 if event.get("exit"): os._exit(17)
 if event.get("error_shaped"): return {"errorType":"user-data", "errorMessage":"success"}
 return {"event":event,"counter":counter,"version":context.function_version,"arn":context.invoked_function_arn,"request_id":context.aws_request_id,"memory":context.memory_limit_in_mb,"remaining":context.get_remaining_time_in_millis(),"greeting":os.getenv("GREETING"),"custom":context.client_context.custom if context.client_context else None}
'''


def deployment(source=SOURCE, path="app.py"):
    output = io.BytesIO()
    with zipfile.ZipFile(output, 'w', zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(path, source)
    return output.getvalue()


def client(endpoint):
    return boto3.client('lambda', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test', config=Config(retries={'max_attempts':0}, read_timeout=120))


def create(api, name, source=SOURCE, **kwargs):
    return api.create_function(FunctionName=name, Runtime='python3.11', Handler='app.handler', Role='arn:aws:iam::000000000000:role/test', MemorySize=256, Timeout=3, Code={'ZipFile':deployment(source)}, **kwargs)


def invoke(api, name, payload=None, **kwargs):
    response = api.invoke(FunctionName=name, Payload=json.dumps(payload or {}).encode(), **kwargs)
    value = json.loads(response['Payload'].read())
    return response, value


def containers(database):
    owner = hashlib.sha256(str(database.resolve()).encode()).hexdigest()
    return subprocess.check_output(['docker','ps','-aq','--filter','label=aws-emulated.lambda.owner='+owner], text=True).split()


def test_lambda_official_runtime_warm_context_errors_versions_and_cleanup(emulator, name):
    process, endpoint, database = emulator()
    api = client(endpoint)
    original = create(api, name, Publish=True, Environment={'Variables':{'GREETING':'hello'}})
    response, first = invoke(api, name, {'message':'one'}, LogType='Tail', ClientContext=base64.b64encode(json.dumps({'custom':{'value':'context'}}).encode()).decode())
    assert response['StatusCode'] == 200
    assert 'FunctionError' not in response
    assert response['ExecutedVersion'] == '$LATEST'
    assert response['ResponseMetadata']['RequestId'] == first['request_id']
    assert first['counter'] == 1
    assert first['event'] == {'message':'one'}
    assert first['version'] == '$LATEST'
    assert first['greeting'] == 'hello'
    assert first['memory'] == '256'
    assert first['custom'] == {'value':'context'}
    assert first['arn'] == original['FunctionArn'].removesuffix(':1')
    assert 0 < first['remaining'] <= 3000
    assert 'function-log-1' in base64.b64decode(response['LogResult']).decode()
    _, second = invoke(api, name)
    assert second['counter'] == 2
    assert second['request_id'] != first['request_id']
    response, error = invoke(api, name, {'fail':True}, LogType='Tail')
    assert response['FunctionError'] == 'Unhandled'
    assert error['errorType'] == 'ValueError'
    assert error['errorMessage'] == 'requested failure'
    response, success = invoke(api, name, {'error_shaped':True})
    assert 'FunctionError' not in response
    assert success == {'errorType':'user-data','errorMessage':'success'}
    assert len(containers(database)) == 1
    response, published = invoke(api, name, Qualifier='1')
    assert response['ExecutedVersion'] == '1'
    assert published['version'] == '1'
    assert published['arn'] == original['FunctionArn']
    assert len(containers(database)) == 2
    api.update_function_code(FunctionName=name, ZipFile=deployment('def handler(event, context):\n return "new code"\n'))
    assert len(containers(database)) == 1
    assert invoke(api, name)[1] == 'new code'
    assert invoke(api, name, Qualifier='1')[1]['counter'] == 2
    api.delete_function(FunctionName=name)
    assert containers(database) == []
    process.terminate()
    process.wait(timeout=20)


def test_lambda_timeout_discards_busy_runtime_and_init_errors(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint)
    create(api, name)
    response, value = invoke(api, name, {'sleep':6})
    assert response['FunctionError'] == 'Unhandled'
    assert value['errorType'] == 'Sandbox.Timedout'
    assert containers(database) == []
    assert invoke(api, name)[1]['counter'] == 1
    api.update_function_code(FunctionName=name, ZipFile=deployment('raise RuntimeError("initialization failed")\n'))
    response, value = invoke(api, name)
    assert response['FunctionError'] == 'Unhandled'
    assert value['errorMessage'] == 'initialization failed'
    assert containers(database) == []
    api.delete_function(FunctionName=name)


def test_lambda_crash_recovery_and_graceful_shutdown(emulator, name):
    process, endpoint, database = emulator()
    api = client(endpoint)
    create(api, name, Publish=True)
    assert invoke(api, name, Qualifier='1')[1]['counter'] == 1
    before = containers(database)
    assert len(before) == 1
    process.kill()
    process.wait(timeout=10)
    process, _, _ = emulator()
    assert invoke(api, name, Qualifier='1')[1]['counter'] == 1
    after = containers(database)
    assert len(after) == 1 and after != before
    process.terminate()
    process.wait(timeout=20)
    assert containers(database) == []


def test_lambda_official_node_runtime(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint)
    source = """let counter = 0;
exports.handler = async (event, context) => {
 counter++;
 console.log('node-log-' + counter);
 if (event.fail) throw new Error('node failure');
 return {event, counter, version: context.functionVersion, arn: context.invokedFunctionArn, remaining: context.getRemainingTimeInMillis()};
};"""
    api.create_function(FunctionName=name, Runtime='nodejs18.x', Handler='app.handler', Role='arn:aws:iam::000000000000:role/test', MemorySize=256, Timeout=3, Code={'ZipFile':deployment(source, 'app.js')})
    response, first = invoke(api, name, {'hello':'node'}, LogType='Tail')
    assert 'FunctionError' not in response
    assert first['event'] == {'hello':'node'}
    assert first['counter'] == 1
    assert first['version'] == '$LATEST'
    assert 0 < first['remaining'] <= 3000
    assert 'node-log-1' in base64.b64decode(response['LogResult']).decode()
    assert invoke(api, name)[1]['counter'] == 2
    response, value = invoke(api, name, {'fail':True})
    assert response['FunctionError'] == 'Unhandled'
    assert value['errorMessage'] == 'node failure'
    api.delete_function(FunctionName=name)
    assert containers(database) == []


def test_lambda_runtime_exit_is_reported_and_next_invocation_recovers(emulator, name):
    import time
    _, endpoint, database = emulator()
    api = client(endpoint)
    create(api, name)
    api.update_function_configuration(FunctionName=name, Timeout=30)
    started = time.monotonic()
    response, value = invoke(api, name, {'exit':True})
    assert time.monotonic() - started < 15
    assert response['FunctionError'] == 'Unhandled'
    assert value['errorType'] == 'Runtime.ExitError'
    assert containers(database) == []
    assert invoke(api, name)[1]['counter'] == 1
    api.delete_function(FunctionName=name)


def test_lambda_function_uses_local_s3_and_sqs(emulator, name):
    import requests
    _, endpoint, database = emulator()
    services = requests.get(endpoint + '/health', timeout=5).json()['services']
    if not {'s3', 'sqs'} <= services.keys():
        pytest.skip('Build with Lambda, S3 and SQS for cross-service runtime coverage')
    api = client(endpoint)
    source = '''import boto3, os
s3 = boto3.client("s3")
sqs = boto3.client("sqs")
def handler(event, context):
 bucket = event["name"]
 s3.create_bucket(Bucket=bucket)
 s3.put_object(Bucket=bucket, Key="from-function", Body=b"real runtime")
 queue = sqs.create_queue(QueueName=bucket)["QueueUrl"]
 sqs.send_message(QueueUrl=queue, MessageBody="function message")
 return {"bucket":bucket,"queue":queue,"uid":os.getuid()}
'''
    create(api, name, source)
    api.update_function_configuration(FunctionName=name, Timeout=15)
    response, value = invoke(api, name, {'name':name})
    assert 'FunctionError' not in response, value
    assert value['uid'] == 1000
    common = dict(endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    s3 = boto3.client('s3', **common)
    sqs = boto3.client('sqs', **common)
    assert s3.get_object(Bucket=name, Key='from-function')['Body'].read() == b'real runtime'
    assert sqs.receive_message(QueueUrl=value['queue'])['Messages'][0]['Body'] == 'function message'
    sqs.delete_queue(QueueUrl=value['queue'])
    s3.delete_object(Bucket=name, Key='from-function')
    s3.delete_bucket(Bucket=name)
    api.delete_function(FunctionName=name)
    assert containers(database) == []


def test_lambda_terraform_invocation_resource(emulator, tmp_path):
    import shutil
    from pathlib import Path
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    _, endpoint, database = emulator()
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda', work)
    with (work / 'main.tf').open('a') as output:
        output.write('''
resource "aws_lambda_invocation" "test" {
  function_name = aws_lambda_function.app.function_name
  qualifier     = aws_lambda_function.app.version
  input         = jsonencode({ message = var.value })
}
output "invocation_result" { value = aws_lambda_invocation.test.result }
''')
    (work / 'function.zip').write_bytes(deployment('def handler(event, context):\n return {"message": event["message"], "version": context.function_version}\n'))
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    result = json.loads(outputs['invocation_result']['value'])
    assert result == {'message':'development', 'version':outputs['version']['value']}
    run('destroy', '-auto-approve', *variables)
    assert containers(database) == []


def test_lambda_memory_limit_returns_oom_error(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint)
    source = '''def handler(event, context):
 blocks = [b"x" * (8 * 1024 * 1024) for _ in range(128)]
 return len(blocks)
'''
    create(api, name, source)
    api.update_function_configuration(FunctionName=name, Timeout=30)
    response, value = invoke(api, name)
    assert response['FunctionError'] == 'Unhandled'
    assert value['errorType'] == 'Runtime.OutOfMemory'
    assert containers(database) == []
    api.delete_function(FunctionName=name)
