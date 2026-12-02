import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_lambda_runtime import client, deployment
from test_lambda_sqs import SOURCE, receive, sqs_client, wait_empty
from test_discovered_logs import services


@pytest.mark.parametrize("version", ["5.100.0", "6.74.0"])
@pytest.mark.parametrize("independent", [False, True], ids=["combined", "independent"])
def test_terraform_sqs_event_source_lifecycle_and_execution(emulator, tmp_path, services, independent, version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    binary=os.environ.get('AWS_MOCK_LAMBDA_SQS_BINARY')
    if independent:
        qp,qe,_=services('sqs');services('logs')
        process,endpoint,_=services('lambda','--docker','/usr/bin/false')
    else:
        process, endpoint, _ = emulator(executable=binary)
        qe=endpoint
    native=independent or os.environ.get('AWS_MOCK_TEST_LAMBDA')=='1'

    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda-sqs', work, ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';text=main.read_text().replace('= 6.70.0','= '+version)
    if independent:
        text=text.replace('python3.11','python3.12')
        (work/'endpoints.auto.tfvars.json').write_text(json.dumps({'service_endpoints':services.endpoints}))
    main.write_text(text)
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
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
    api, sqs = client(endpoint), sqs_client(qe)
    mapping = api.get_event_source_mapping(UUID=values['mapping_id'])
    assert mapping['FunctionArn'].endswith(':' + values['version'])
    assert mapping['BatchSize'] == 2
    assert json.loads(mapping['FilterCriteria']['Filters'][0]['Pattern']) == {'body':['terraform invokes']}
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags'] == {'Environment':'local','Team':'development'}
    if native:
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
    if independent:
        services('lambda','--docker','/usr/bin/false')
        qp.kill();qp.wait(timeout=15);services('sqs')
    else:emulator(executable=binary)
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
    if native:
        sqs.send_message(QueueUrl=values['source_url'],MessageBody='terraform invokes')
        expected=sqs.send_message(QueueUrl=values['source_url'],MessageBody='after-update')['MessageId']
        assert [r['messageId'] for r in receive(sqs,values['audit_url'])['records']]==[expected]
        wait_empty(sqs,values['source_url'])
    variables+=['-var=filter_enabled=false']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert 'FilterCriteria' not in api.get_event_source_mapping(UUID=values['mapping_id'])
    if native:
        expected=sqs.send_message(QueueUrl=values['source_url'],MessageBody='unfiltered')['MessageId']
        assert [r['messageId'] for r in receive(sqs,values['audit_url'])['records']]==[expected]
        wait_empty(sqs,values['source_url'])
    run('destroy', '-auto-approve', *variables)
    assert api.list_event_source_mappings()['EventSourceMappings'] == []
    assert sqs.list_queues().get('QueueUrls', []) == []
