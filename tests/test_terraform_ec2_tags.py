import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_instances import ec2_client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_standalone_ec2_tag_import_updates_drift_restart_and_destroy(emulator,tmp_path,version):
    binary=os.environ.get('AWS_MOCK_EC2_BINARY')
    process,endpoint,_=emulator(executable=binary);api=ec2_client(endpoint)
    vpc=api.create_vpc(CidrBlock='10.104.0.0/16',TagSpecifications=[{'ResourceType':'vpc','Tags':[{'Key':'untouched','Value':'retained'}]}])['Vpc']['VpcId']
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/ec2-tags',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint,'-var=resource_id='+vpc]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def tags():return {t['Key']:t['Value'] for t in api.describe_tags(Filters=[{'Name':'resource-id','Values':[vpc]}])['Tags']}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert tags()=={'untouched':'retained','managed':'initial'}
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_ec2_tag.managed'],cwd=work,check=True,capture_output=True)
    run('import','aws_ec2_tag.managed',vpc+',managed')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=value=updated'];run('apply','-auto-approve')
    assert tags()=={'untouched':'retained','managed':'updated'}
    api.delete_tags(Resources=[vpc],Tags=[{'Key':'managed'}])
    run('apply','-auto-approve');assert tags()=={'untouched':'retained','managed':'updated'}
    process.terminate();process.wait(timeout=10);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve');assert tags()=={'untouched':'retained'}
    api.delete_vpc(VpcId=vpc)
