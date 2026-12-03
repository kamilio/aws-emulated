"""Ordinary Terraform image functions use independent Lambda, ECR, Logs and STS."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_discovered_logs import services, until, events
from test_lambda_discovered_ecr import independent_image_code, native_images
from test_lambda_runtime import invoke, containers


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_image_versions_import_update_restart_and_destroy(native_images,services,tmp_path,monkeypatch,version):
    s=native_images;sp,_,_=services('sts')
    temporary=tmp_path/'t';temporary.mkdir();monkeypatch.setenv('TMPDIR',str(temporary))
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/lambda-image',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    first=s.push(10)
    variables=['-var=endpoint='+s.endpoint,'-var=service_endpoints='+json.dumps(services.endpoints),'-var=repository=images','-var=digest='+first]
    def run(*args):
        supplied=[] if args[0]=='init' else variables
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*supplied,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,(result.stdout+result.stderr)[-10000:]
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    original=s.api.get_alias(FunctionName='terraform-image',Name='live')['FunctionVersion']
    assert invoke(s.api,'terraform-image',Qualifier='live')[1]['build']==10
    until(lambda:any('image-log-' in e['message'] for e in events(s.logs,'/aws/lambda/terraform-image')))
    for resource,identifier in [('aws_lambda_function.app','terraform-image'),('aws_lambda_alias.live','terraform-image/live')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
        run('import',resource,identifier)
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    second=s.push(20);variables[-1]='-var=digest='+second
    variables+=['-var=command=app.alternate','-var=environment=staging']
    run('apply','-auto-approve')
    assert invoke(s.api,'terraform-image',Qualifier='live')[1]['alternate']==20
    assert invoke(s.api,'terraform-image',Qualifier=original)[1]['build']==10
    s.restart();s.ecr_process.kill();s.ecr_process.wait(timeout=10);s.ecr_process,_,_=services('ecr')
    sp.kill();sp.wait(timeout=10);services('sts')
    assert invoke(s.api,'terraform-image',Qualifier='live')[1]['alternate']==20
    assert invoke(s.api,'terraform-image',Qualifier=original)[1]['build']==10
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert s.api.list_functions()['Functions']==[] and containers(s.database)==[]
    s.process.terminate();s.process.wait(timeout=30)
    assert not s.docker('image','ls','--format','{{.Repository}}:{{.Tag}}','--filter','reference=aws-emulated-lambda-'+s.owner+':*').stdout.strip()
