import gzip
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_logs_subscriptions import client, start, put, records
from test_firehose import objects


@pytest.mark.parametrize('version',['5.100.0','6.70.0','6.74.0'])
@pytest.mark.parametrize('destination',['kinesis','firehose'])
def test_terraform_subscription_delivery_import_update_restart_destroy(emulator,tmp_path,version,destination):
    process,endpoint,_=start(emulator)
    logs,kinesis,s3=[client(endpoint,v) for v in ['logs','kinesis','s3']]
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/logs-subscriptions',work)
    if version!='6.70.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint,'-var=destination='+destination]
    def run(*args,configured=True):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:],*(variables if configured else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,(result.stdout+result.stderr)[-10000:]
        return result.stdout
    def delivered(count):
        if destination=='kinesis':raw=[v['Data'] for v in records(kinesis,count=count)]
        else:raw=[s3.get_object(Bucket='terraform-log-subscriptions',Key=v['Key'])['Body'].read() for v in objects(s3,'terraform-log-subscriptions',count=count)]
        return sorted(v['message'] for data in raw for v in json.loads(gzip.decompress(data))['logEvents'])
    run('init','-lockfile=readonly',configured=False);run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    put(logs,'INFO skip','ERROR before')
    assert delivered(1)==['ERROR before']
    subprocess.run([terraform,'state','rm','aws_cloudwatch_log_subscription_filter.events'],cwd=work,check=True,capture_output=True)
    result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_cloudwatch_log_subscription_filter.events','application|forward-events'],cwd=work,text=True,capture_output=True,timeout=180)
    assert result.returncode==0,result.stdout+result.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=pattern=WARN']
    if destination=='kinesis':variables+=['-var=distribution=Random']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);start(emulator)
    put(logs,'ERROR skip','WARN after')
    assert delivered(2)==['ERROR before','WARN after']
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert logs.describe_log_groups()['logGroups']==[]
    assert kinesis.list_streams()['StreamNames']==[] and s3.list_buckets()['Buckets']==[]
