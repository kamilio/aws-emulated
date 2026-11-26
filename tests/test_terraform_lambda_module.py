import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_lambda_runtime import client, invoke, containers
from test_logs import client as logs_client
from test_ecs_logs import until

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires a reachable Docker daemon and Python 3.11 runtime image')


def test_published_lambda_module_packages_executes_versions_imports_and_destroys(emulator, tmp_path):
    process, endpoint, database = emulator()
    api = client(endpoint); logs = logs_client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda-module', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    (work / 'app').mkdir()
    def source(value):
        (work / 'app/app.py').write_text('import json,os\ndef handler(event, context):\n value=' + repr(value) + '\n print(value+":"+os.environ["ENVIRONMENT"],flush=True)\n return {"statusCode":200,"body":json.dumps({"code":value,"environment":os.environ["ENVIRONMENT"],"version":context.function_version})}\n')
    source('module-v1')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    http = requests.Session(); http.trust_env = False
    def request(url, code, environment):
        response = http.get(url, timeout=90)
        assert response.status_code == 200, response.text
        value = response.json()
        assert value['code'] == code and value['environment'] == environment
    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    first = outputs()
    assert list((work / 'builds').glob('*.zip'))
    request(first['url'], 'module-v1', 'development')
    response, value = invoke(api, 'module-function', Qualifier=first['version'])
    assert 'FunctionError' not in response
    assert json.loads(value['body']) == {'code': 'module-v1', 'environment': 'development', 'version': first['version']}
    source('module-v2'); variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    updated = outputs()
    assert updated['function_arn'] == first['function_arn'] and updated['url'] == first['url']
    assert updated['version'] != first['version']
    request(updated['url'], 'module-v2', 'staging')
    _, original = invoke(api, 'module-function', Qualifier=first['version'])
    assert json.loads(original['body'])['code'] == 'module-v1'
    group = '/aws/lambda/module-function'
    until(lambda: any(v['message'].strip() == 'module-v2:staging' for v in logs.filter_log_events(logGroupName=group)['events']))
    records = logs.filter_log_events(logGroupName=group)['events']
    assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['retentionInDays'] == 7
    process.kill(); process.wait(timeout=15); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    request(updated['url'], 'module-v2', 'staging')
    assert {v['eventId'] for v in records} <= {v['eventId'] for v in logs.filter_log_events(logGroupName=group)['events']}
    address = 'module.function.aws_lambda_function.this[0]'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    run('import', *variables, address, 'module-function')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    request(outputs()['url'], 'module-v2', 'staging')
    run('destroy', '-auto-approve', *variables)
    assert not api.list_functions()['Functions']
    assert not logs.describe_log_groups()['logGroups']
    assert not containers(database)
