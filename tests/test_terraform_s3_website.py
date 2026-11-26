import json
from pathlib import Path
import shutil
import subprocess

import pytest
import requests
from test_sts import client


@pytest.mark.parametrize('version',['5.100.0','6.70.0'])
def test_terraform_s3_website_real_http_import_updates_restart_destroy(emulator,tmp_path,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator();s3=client('s3',endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/s3-website',work)
    if version!='6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('6.70.0',version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if args[0]!='init' else [])],cwd=work,capture_output=True,text=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve');first=output()
    def browser(path='/'):
        return requests.get(endpoint+path,headers={'Host':first['website']},allow_redirects=False,timeout=5)
    def verify(content,destination):
        response=browser();assert response.status_code==200 and response.text==content
        missing=browser('/missing');assert missing.status_code==404 and missing.text=='Terraform error page'
        redirect=browser('/old/item');assert redirect.status_code==307 and redirect.headers['Location'].endswith('/'+destination+'item')
        redirect=browser('/redirect');assert redirect.status_code==301 and redirect.headers['Location'].endswith('/'+destination)
    verify('Local Terraform website','docs/')
    assert 'No changes' in run('plan','-detailed-exitcode')
    resource='aws_s3_bucket_website_configuration.site'
    subprocess.run([terraform,'state','rm',resource],cwd=work,capture_output=True,check=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,resource,first['bucket']+',000000000000'],cwd=work,capture_output=True,text=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=content=Updated website','-var=index=home.html','-var=destination=updated/'];run('apply','-auto-approve')
    verify('Updated website','updated/')
    assert s3.head_object(Bucket=first['bucket'],Key='redirect')['WebsiteRedirectLocation']=='/updated/'
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode');verify('Updated website','updated/')
    run('destroy','-auto-approve')
    assert s3.list_buckets()['Buckets']==[] and browser().status_code==404
