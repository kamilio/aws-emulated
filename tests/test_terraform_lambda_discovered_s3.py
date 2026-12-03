"""Existing function and layer Terraform configurations use independently owned S3 packages."""
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_discovered_logs import services, until, events
from test_lambda_discovered_s3 import independent_packages
from test_lambda import deployment
from test_lambda_layers import archive
from test_lambda_runtime import invoke


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
@pytest.mark.parametrize('kind',['function','layer'])
def test_terraform_package_import_update_versions_restart_and_destroy(independent_packages,services,tmp_path,monkeypatch,version,kind):
    s=independent_packages
    if kind=='function':
        binary=os.environ.get('AWS_MOCK_S3_KMS_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_S3_KMS_BINARY')
        s.restart_s3(binary)
    sp,_,_=services('sts');temporary=tmp_path/'t';temporary.mkdir();monkeypatch.setenv('TMPDIR',str(temporary))
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'tf'
    shutil.copytree('tests/terraform/'+('lambda-s3' if kind=='function' else 'lambda-layers'),work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+s.endpoint,'-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args,codes=(0,)):
        supplied=[] if args[0]=='init' else variables
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*supplied,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode in codes,(result.stdout+result.stderr)[-12000:]
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def imports(items):
        for address,identifier in items:
            subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True)
            run('import',address,identifier)
    if kind=='function':
        name='rust-terraform-function';first=deployment('def handler(event,context):\n print("terraform-package",flush=True)\n return "first"\n');(work/'function.zip').write_bytes(first)
    else:
        name='terraform-layer-function';s.s3.put_bucket_versioning(Bucket='packages',VersioningConfiguration={'Status':'Enabled'})
        first=archive({'python/shared.py':'VALUE="first"'});(work/'layer.zip').write_bytes(first)
        source={'bucket':'packages','key':'layer.zip','version':s.s3.put_object(Bucket='packages',Key='layer.zip',Body=first)['VersionId']}
        variables.append('-var=layer_source='+json.dumps(source))
        (work/'function.zip').write_bytes(deployment('import shared\ndef handler(event,context):\n print("terraform-package",flush=True)\n return shared.VALUE\n'))
    run('init','-lockfile=readonly');run('apply','-auto-approve');initial=outputs()
    original=initial['version'] if kind=='function' else initial['function_version']
    assert invoke(s.api,name)[1]=='first'
    until(lambda:any('terraform-package' in e['message'] for e in events(s.logs,'/aws/lambda/'+name)))
    assert 'No changes' in run('plan','-detailed-exitcode')
    if kind=='function':
        bucket=initial['bucket'];kms=s.s3.head_object(Bucket=bucket,Key='releases/function.zip')['SSEKMSKeyId']
        imports([('aws_s3_bucket.deployment',bucket),('aws_s3_bucket_versioning.deployment',bucket),('aws_kms_key.deployment',kms.rsplit('/',1)[1]),('aws_lambda_function.app',name)])
        run('apply','-auto-approve')
        (work/'function.zip').write_bytes(deployment('def handler(event,context):\n return "second"\n'));variables.append('-var=value=staging')
    else:
        imports([('aws_lambda_layer_version.dependencies',initial['layer']),('aws_lambda_function.app',name),('aws_lambda_alias.live',name+'/live')])
        plan=run('plan','-detailed-exitcode',codes=(2,))
        assert 'source_code_hash' in plan and 'forces replacement' in plan
        run('apply','-auto-approve');assert outputs()['version']=='2'
        second=archive({'python/shared.py':'VALUE="second"'});(work/'layer.zip').write_bytes(second)
        source['version']=s.s3.put_object(Bucket='packages',Key='layer.zip',Body=second)['VersionId'];variables[-1]='-var=layer_source='+json.dumps(source)
    run('apply','-auto-approve')
    assert invoke(s.api,name)[1]=='second' and invoke(s.api,name,Qualifier=original)[1]=='first'
    assert 'No changes' in run('plan','-detailed-exitcode')
    s.restart();s.restart_s3();sp.kill();sp.wait(timeout=10);services('sts')
    assert invoke(s.api,name)[1]=='second' and invoke(s.api,name,Qualifier=original)[1]=='first'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert s.api.list_functions()['Functions']==[]
    if kind=='layer':assert s.api.list_layers()['Layers']==[]
    else:assert not any(b['Name']==initial['bucket'] for b in s.s3.list_buckets()['Buckets'])
