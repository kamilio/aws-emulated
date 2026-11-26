import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_stepfunctions import client, start, finished, wait_for_history
from test_sns import client as service, messages
from test_lambda_runtime import deployment

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')


def test_terraform_lambda_workflow_alias_updates_and_restart(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator(); api, sqs = client(endpoint), service(endpoint, "sqs")
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/stepfunctions-lambda', work)
    (work / 'function.zip').write_bytes(deployment('import os,json,boto3\ndef handler(event,context):\n result={"received":event.get("value",event),"version":context.function_version,"arn":context.invoked_function_arn,"environment":os.environ["GREETING"]}\n if "token" in event:\n  boto3.client("sqs").send_message(QueueUrl=os.environ["WORK_QUEUE"],MessageBody=json.dumps({"token":event["token"],"result":result}))\n  return {"ignored":True}\n return result\n'))
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs(): return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    first = outputs()
    result = json.loads(finished(api, start(api, first['workflow_arn'], {'order': 1}), timeout=30)['output'])
    assert result == {'received': {'order': 1}, 'version': first['version'], 'arn': first['alias_arn'], 'environment': 'development'}
    def callback_item(resources, order):
        execution = start(api, resources['callback_workflow_arn'], {'order': order})
        received = messages(sqs, resources['callback_queue'], wait=10)
        assert len(received) == 1
        item = json.loads(received[0]['Body'])
        wait_for_history(api, execution, 'TaskSubmitted')
        return execution, item
    execution, item = callback_item(first, 1)
    assert item['result'] == result
    api.send_task_success(taskToken=item['token'], output=json.dumps(item['result']))
    assert json.loads(finished(api, execution)['output']) == result
    subprocess.run([terraform, 'state', 'rm', 'aws_sfn_state_machine.callback'], cwd=work, check=True, capture_output=True)
    run('import', *variables, 'aws_sfn_state_machine.callback', first['callback_workflow_arn'])
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=value=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    second = outputs(); assert second['version'] != first['version']
    callback_execution, callback = callback_item(second, 2)
    assert callback['result']['version'] == second['version'] and callback['result']['environment'] == 'staging'
    process.kill(); process.wait(timeout=10); emulator()
    api.send_task_heartbeat(taskToken=callback['token'])
    api.send_task_success(taskToken=callback['token'], output=json.dumps(callback['result']))
    assert json.loads(finished(api, callback_execution)['output']) == callback['result']
    assert messages(sqs, second['callback_queue'], wait=1) == []
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    result = json.loads(finished(api, start(api, second['workflow_arn'], {'order': 2}), timeout=30)['output'])
    assert result == {'received': {'order': 2}, 'version': second['version'], 'arn': second['alias_arn'], 'environment': 'staging'}
    run('destroy', '-auto-approve', *variables)
    assert api.list_state_machines()['stateMachines'] == []
