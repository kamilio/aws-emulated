"""Terraform discovers and consumes real independently owned resources by tags."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services
from test_discovered_credentials import api


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
def test_tag_discovery_lifecycle(emulator,services,tmp_path,version,independent):
    names=['s3','sqs','logs','resourcegroupstaggingapi']
    if independent: processes={s:services(s) for s in names}
    else:
        instance=emulator();processes={s:instance for s in names}
    endpoints={s:v[1] for s,v in processes.items()}
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/resourcegroupstaggingapi',work)
    path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    variables=['-var=service_endpoints='+json.dumps(endpoints)]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    def outputs():return json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    out=outputs();assert set(out['discovered']['value'])==set(out['expected']['value'])
    queue=out['queue_url']['value'];sqs=api('sqs',endpoints['sqs']);s3=api('s3',endpoints['s3'])
    sqs.send_message(QueueUrl=queue,MessageBody='found through Terraform tags')
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body']=='found through Terraform tags'
    s3.put_object(Bucket='tagging-terraform-bucket',Key='hello',Body=b'live catalog')
    subprocess.run([terraform,'state','rm','aws_sqs_queue.jobs'],cwd=work,check=True,capture_output=True,timeout=30)
    run('import',*variables,'aws_sqs_queue.jobs','https://sqs.us-east-1.amazonaws.com/111122223333/tagging-terraform-jobs')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=environment=stage'];run('apply','-auto-approve',*variables)
    assert set(outputs()['discovered']['value'])==set(outputs()['expected']['value'])
    if independent:
        for name,(process,_,_) in processes.items():process.kill();process.wait(timeout=10);services(name)
    else:
        process=next(iter(processes.values()))[0];process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert s3.get_object(Bucket='tagging-terraform-bucket',Key='hello')['Body'].read()==b'live catalog'
    run('destroy','-auto-approve',*variables)
    assert api('resourcegroupstaggingapi',endpoints['resourcegroupstaggingapi']).get_resources()['ResourceTagMappingList']==[]
