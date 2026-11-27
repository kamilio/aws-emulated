import json
import os
import shutil
import subprocess
from pathlib import Path
from urllib.parse import unquote_plus

import pytest

from test_sns import client, messages


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_terraform_provider_major_versions_provision_application_resources(emulator, tmp_path, version):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COMPATIBILITY_BINARY'))
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/provider-compatibility', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work / 'main.tf'
        main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(work / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]

    def run(*args, variables=variables):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}

    s3, sqs, ddb, ssm, secrets, ec2 = [client(endpoint, name) for name in ['s3', 'sqs', 'dynamodb', 'ssm', 'secretsmanager', 'ec2']]

    def application(resources, environment, content):
        obj = s3.get_object(Bucket=resources['bucket'], Key='config/app.txt')
        assert obj['Body'].read().decode() == content and obj['Metadata'] == {'environment': environment}
        assert ddb.get_item(TableName=resources['table'], Key={'pk': {'S': 'configuration'}})['Item']['environment']['S'] == environment
        assert ssm.get_parameter(Name=resources['parameter'])['Parameter']['Value'] == environment
        assert json.loads(secrets.get_secret_value(SecretId=resources['secret'])['SecretString']) == {'content': content}
        config = ec2.describe_launch_template_versions(LaunchTemplateId=resources['template'], Versions=['$Default'])['LaunchTemplateVersions'][0]
        assert config['VersionNumber'] == resources['template_version']
        assert config['LaunchTemplateData']['MetadataOptions']['HttpTokens'] == 'required'
        return obj['VersionId']

    def object_event(resources):
        received = []
        for _ in range(3):
            received.extend(json.loads(message['Body']) for message in messages(sqs, resources['queue'], wait=2))
            if any(record.get('Records') for record in received):
                break
        events = [event for record in received for event in record.get('Records', [])]
        assert any(event['eventName'].startswith('ObjectCreated:') and unquote_plus(event['s3']['object']['key']) == 'config/app.txt' for event in events), received

    run('init', '-lockfile=readonly', variables=[])
    run('apply', '-auto-approve')
    resources = output()
    first_version = application(resources, 'development', 'configuration-v1')
    object_event(resources)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for address, identity in [('aws_vpc.app', resources['vpc']), ('aws_s3_bucket.config', resources['bucket']),
                              ('aws_sns_topic.events', resources['topic']), ('aws_iam_role.app', 'provider-compatibility')]:
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, capture_output=True, check=True)
        run('import', address, identity)
    # force_destroy is a Terraform-only bucket setting; reconcile it after import.
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=environment=staging', '-var=content=configuration-v2', '-var=visibility=45']
    run('apply', '-auto-approve')
    updated = output()
    assert updated['template'] == resources['template'] and updated['template_version'] > resources['template_version']
    assert application(updated, 'staging', 'configuration-v2') != first_version
    object_event(updated)
    assert sqs.get_queue_attributes(QueueUrl=updated['queue'], AttributeNames=['VisibilityTimeout'])['Attributes']['VisibilityTimeout'] == '45'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_COMPATIBILITY_BINARY'))
    application(updated, 'staging', 'configuration-v2')
    assert 'No changes' in run('plan', '-detailed-exitcode') and output() == updated
    run('destroy', '-auto-approve')
    assert not s3.list_buckets()['Buckets'] and not sqs.list_queues().get('QueueUrls')
    assert not ec2.describe_vpcs(Filters=[{'Name':'is-default','Values':['false']}])['Vpcs'] and not ddb.list_tables()['TableNames']
