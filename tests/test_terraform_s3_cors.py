import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_sns import client


def test_terraform_s3_cors_import_update_browser_requests_restart_destroy(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    binary=os.environ.get('AWS_MOCK_S3_BINARY')
    process,endpoint,_=emulator(executable=binary);s3=client(endpoint,'s3')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/s3-cors',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint]
    def run(*args,variable=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variable else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly',variable=False);run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    name=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))['bucket']['value']
    def browser(origin,age,expose):
        preflight=requests.options(endpoint+'/'+name+'/application.txt',headers={'Origin':origin,'Access-Control-Request-Method':'PUT','Access-Control-Request-Headers':'Content-Type, X-Amz-Meta-Source'},timeout=5)
        assert preflight.status_code==200,preflight.text
        assert preflight.headers['access-control-allow-origin']==origin
        assert preflight.headers['access-control-max-age']==str(age)
        assert set(preflight.headers['access-control-expose-headers'].split(', '))==set(expose)
        url=s3.generate_presigned_url('get_object',Params={'Bucket':name,'Key':'application.txt'},ExpiresIn=60)
        result=requests.get(url,headers={'Origin':origin},timeout=5)
        assert result.text=='browser development' and result.headers['access-control-allow-origin']==origin
        absent=requests.get(endpoint+'/'+name+'/missing',headers={'Origin':origin},timeout=5)
        assert absent.status_code==404 and absent.headers['access-control-allow-origin']==origin
    browser('http://localhost:3000',300,['ETag'])
    subprocess.run([terraform,'state','rm','aws_s3_bucket_cors_configuration.app'],cwd=work,capture_output=True,check=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_s3_bucket_cors_configuration.app',name+',000000000000'],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=origin=http://localhost:5173','-var=max_age=0','-var=expose=["ETag","x-amz-version-id"]']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    browser('http://localhost:5173',0,['ETag','x-amz-version-id'])
    rejected=requests.options(endpoint+'/'+name+'/application.txt',headers={'Origin':'http://localhost:3000','Access-Control-Request-Method':'GET'},timeout=5)
    assert rejected.status_code==403 and 'access-control-allow-origin' not in rejected.headers
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert 'No changes' in run('plan','-detailed-exitcode')
    browser('http://localhost:5173',0,['ETag','x-amz-version-id'])
    run('destroy','-auto-approve')
    assert s3.list_buckets()['Buckets']==[]
