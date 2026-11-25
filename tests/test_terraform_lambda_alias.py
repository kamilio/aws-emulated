import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_lambda_runtime import client, deployment, invoke
from test_lambda_async import event
from test_lambda_sqs import sqs_client, receive, wait_empty

SOURCE = '''import boto3, json, os
sqs = boto3.client("sqs")
def handler(event, context):
 result = {"version":context.function_version,"arn":context.invoked_function_arn,"greeting":os.environ["GREETING"]}
 if "Records" in event: sqs.send_message(QueueUrl=os.environ["AUDIT"],MessageBody=json.dumps(result))
 return result
'''


def test_terraform_alias_routing_async_configuration_and_sqs_mapping(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda-alias',work)
    (work / 'function.zip').write_bytes(deployment(SOURCE))
    def run(*args):
        result = subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs():
        return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    api, sqs = client(endpoint), sqs_client(endpoint)
    def exercise(values,version,greeting):
        if os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1': return
        expected = {'version':version,'greeting':greeting,'arn':values['alias_arn']}
        response, body = invoke(api,values['alias_arn'])
        assert response['ExecutedVersion'] == version
        assert body == expected
        event(api,values['alias_arn'],{})
        record = receive(sqs,values['audit_url'])
        assert record['responsePayload'] == expected
        assert record['responseContext']['executedVersion'] == version
        sqs.send_message(QueueUrl=values['source_url'],MessageBody='Terraform alias trigger')
        assert receive(sqs,values['audit_url']) == expected
        wait_empty(sqs,values['source_url'])
    run('init','-lockfile=readonly')
    variables = ['-var=endpoint='+endpoint]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    initial = outputs()
    exercise(initial,initial['version'],'development')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables += ['-var=value=staging','-var=canary_version='+initial['version']]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    updated = outputs()
    assert updated['version'] != initial['version']
    assert updated['mapping_id'] == initial['mapping_id']
    assert api.get_function_configuration(FunctionName=updated['alias_arn'])['Version'] == updated['version']
    assert api.get_event_source_mapping(UUID=updated['mapping_id'])['FunctionArn'] == updated['alias_arn']
    exercise(updated,initial['version'],'development')
    variables += ['-var=canary_weight=0']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    exercise(outputs(),updated['version'],'staging')
    run('destroy','-auto-approve',*variables)
    assert api.list_functions()['Functions'] == []
    assert api.list_event_source_mappings()['EventSourceMappings'] == []
    assert sqs.list_queues().get('QueueUrls',[]) == []
