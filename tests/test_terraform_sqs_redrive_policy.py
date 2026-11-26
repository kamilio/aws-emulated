import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_sns import client
from test_sqs_dead_letters import receive
from test_sqs_redrive import wait_task


def test_terraform_separate_redrive_policies_import_update_restart_destroy(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    binary=os.environ.get('AWS_MOCK_SQS_BINARY')
    process,endpoint,_=emulator(executable=binary);api=client(endpoint,'sqs')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/sqs-redrive-policy',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint]
    def run(*args,variable=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variable else [])],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly',variable=False);run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    outputs=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    source=outputs['source']['value'];dead=outputs['dead']['value'];dead_arn=outputs['dead_arn']['value']
    api.send_message(QueueUrl=source,MessageBody='configured by Terraform')
    assert receive(api,source);assert not receive(api,source)
    api.start_message_move_task(SourceArn=dead_arn)
    assert wait_task(api,dead_arn)['ApproximateNumberOfMessagesMoved']==1
    message=receive(api,source)[0];api.delete_message(QueueUrl=source,ReceiptHandle=message['ReceiptHandle'])
    denied=json.dumps({'deadLetterTargetArn':dead_arn,'maxReceiveCount':1})
    with pytest.raises(ClientError):api.create_queue(QueueName='unlisted-source',Attributes={'RedrivePolicy':denied})
    # All queue references must be imported consistently: the provider accepts only
    # regional HTTPS SQS import IDs, while its configured API endpoint remains local.
    resources=[('aws_sqs_queue.jobs',source),('aws_sqs_queue.dead',dead),('aws_sqs_queue_redrive_allow_policy.dead',dead),('aws_sqs_queue_redrive_policy.jobs',source),('aws_sqs_queue_policy.jobs',source)]
    for resource,url in resources:
        subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
        canonical='https://sqs.us-east-1.amazonaws.com/'+url.split('/',3)[3]
        result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,canonical],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
    run('apply','-refresh-only','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=permission=denyAll']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    api.send_message(QueueUrl=source,MessageBody='held until reopened')
    for count in range(1,4):assert receive(api,source)[0]['Attributes']['ApproximateReceiveCount']==str(count)
    assert not receive(api,dead)
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert receive(api,source)[0]['Attributes']['ApproximateReceiveCount']=='4'
    variables[-1]='-var=permission=byQueue';variables+=['-var=max_receive_count=2']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    assert not receive(api,source)
    api.start_message_move_task(SourceArn=dead_arn)
    assert wait_task(api,dead_arn)['ApproximateNumberOfMessagesMoved']==1
    assert receive(api,source)[0]['Body']=='held until reopened'
    run('destroy','-auto-approve')
    assert not api.list_queues().get('QueueUrls')
