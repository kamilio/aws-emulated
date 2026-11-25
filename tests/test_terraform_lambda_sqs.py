import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_lambda_runtime import client, deployment
from test_lambda_sqs import SOURCE, receive, sqs_client, wait_empty


def test_terraform_sqs_event_source_lifecycle_and_execution(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda-sqs', work)
    (work / 'function.zip').write_bytes(deployment(SOURCE))
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs():
        return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    values = outputs()
    api, sqs = client(endpoint), sqs_client(endpoint)
    mapping = api.get_event_source_mapping(UUID=values['mapping_id'])
    assert mapping['FunctionArn'].endswith(':' + values['version'])
    assert mapping['BatchSize'] == 2
    assert json.loads(mapping['FilterCriteria']['Filters'][0]['Pattern']) == {'body':['terraform invokes']}
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags'] == {'Environment':'local','Team':'development'}
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') == '1':
        sqs.send_message(QueueUrl=values['source_url'], MessageBody='filtered-out')
        message = sqs.send_message(QueueUrl=values['source_url'], MessageBody='terraform invokes')['MessageId']
        record = receive(sqs, values['audit_url'])
        assert record['version'] == values['version']
        assert record['records'][0]['messageId'] == message
        wait_empty(sqs, values['source_url'])
    subprocess.run([terraform,'state','rm','aws_lambda_event_source_mapping.queue'],cwd=work,capture_output=True,check=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_lambda_event_source_mapping.queue',values['mapping_id']],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=enabled=false', '-var=batch_size=3', '-var=value=staging','-var=filter_body=after-update']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    values = outputs()
    mapping = api.get_event_source_mapping(UUID=values['mapping_id'])
    assert mapping['State'] == 'Disabled'
    assert mapping['BatchSize'] == 3
    assert mapping['FunctionArn'].endswith(':' + values['version'])
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags'] == {'Environment':'local','Team':'staging'}
    assert json.loads(mapping['FilterCriteria']['Filters'][0]['Pattern'])=={'body':['after-update']}
    variables+=['-var=enabled=true']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    if os.environ.get('AWS_MOCK_TEST_LAMBDA')=='1':
        sqs.send_message(QueueUrl=values['source_url'],MessageBody='terraform invokes')
        expected=sqs.send_message(QueueUrl=values['source_url'],MessageBody='after-update')['MessageId']
        assert [r['messageId'] for r in receive(sqs,values['audit_url'])['records']]==[expected]
        wait_empty(sqs,values['source_url'])
    variables+=['-var=filter_enabled=false']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert 'FilterCriteria' not in api.get_event_source_mapping(UUID=values['mapping_id'])
    if os.environ.get('AWS_MOCK_TEST_LAMBDA')=='1':
        expected=sqs.send_message(QueueUrl=values['source_url'],MessageBody='unfiltered')['MessageId']
        assert [r['messageId'] for r in receive(sqs,values['audit_url'])['records']]==[expected]
        wait_empty(sqs,values['source_url'])
    run('destroy', '-auto-approve', *variables)
    assert api.list_event_source_mappings()['EventSourceMappings'] == []
    assert sqs.list_queues().get('QueueUrls', []) == []
