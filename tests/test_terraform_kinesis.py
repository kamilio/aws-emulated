import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_sns import client
from test_kinesis import iterator


def test_terraform_kinesis_traffic_import_update_restart_destroy(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_TEST_KINESIS_ONLY'))
    api=client(endpoint,'kinesis')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/kinesis',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint]
    def run(*args,variable=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variable else [])],cwd=work,text=True,capture_output=True,timeout=150)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly',variable=False)
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    output=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    name=output['name']['value'];arn=output['arn']['value']
    response=api.put_record(StreamARN=arn,Data=b'from-terraform',PartitionKey='events')
    saved=iterator(api,response['ShardId'],name=name)
    assert api.get_records(ShardIterator=saved)['Records'][0]['Data']==b'from-terraform'
    subprocess.run([terraform,'state','rm','aws_kinesis_stream.events'],cwd=work,capture_output=True,check=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_kinesis_stream.events',name],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_TEST_KINESIS_ONLY'))
    assert api.get_records(ShardIterator=saved)['Records'][0]['Data']==b'from-terraform'
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging','-var=retention=48']
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert api.describe_stream_summary(StreamName=name)['StreamDescriptionSummary']['RetentionPeriodHours']==48
    assert {t['Key']:t['Value'] for t in api.list_tags_for_stream(StreamName=name)['Tags']}=={'ManagedBy':'Terraform','Environment':'staging'}
    run('destroy','-auto-approve')
    assert api.list_streams()['StreamNames']==[]
