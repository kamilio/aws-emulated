"""Encrypted S3 Terraform lifecycles use separate S3, KMS and STS processes."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_discovered_logs import services
from test_s3_discovered_kms import independent


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
@pytest.mark.parametrize('managed',[False,True])
def test_encrypted_object_import_updates_restarts_destroy(independent,services,tmp_path,monkeypatch,version,managed):
    s=independent;sp,_,_=services('sts');temporary=tmp_path/'t';temporary.mkdir();monkeypatch.setenv('TMPDIR',str(temporary))
    work=tmp_path/'tf';shutil.copytree('tests/terraform/s3-kms',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    variables=['-var=endpoint='+s.endpoint,'-var=service_endpoints='+json.dumps(services.endpoints),'-var=managed_key='+str(managed).lower()]
    def run(*args,codes=(0,)):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*([] if args[0]=='init' else variables),*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode in codes,(result.stdout+result.stderr)[-12000:]
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    outputs={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    bucket=outputs['bucket'];key=s.kms.describe_key(KeyId='alias/aws/s3')['KeyMetadata']['Arn'] if managed else outputs['key_arn']
    original={}
    for name in ['default.txt','explicit.txt']:
        result=s.api.get_object(Bucket=bucket,Key=name);assert result['SSEKMSKeyId']==key and result['Body'].read()==b'Local encrypted application data';original[name]=result['VersionId']
    assert 'No changes' in run('plan','-detailed-exitcode')
    for address,identifier in [('aws_s3_bucket.app',bucket),('aws_s3_bucket_versioning.app',bucket),('aws_s3_bucket_server_side_encryption_configuration.app',bucket),('aws_kms_key.app',outputs['key_arn'].rsplit('/',1)[1])]:
        subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True);run('import',address,identifier)
    run('apply','-auto-approve')
    variables.append('-var=content=Updated encrypted configuration');run('apply','-auto-approve')
    for name in original:
        assert s.api.get_object(Bucket=bucket,Key=name)['Body'].read()==b'Updated encrypted configuration'
        assert s.api.get_object(Bucket=bucket,Key=name,VersionId=original[name])['Body'].read()==b'Local encrypted application data'
    s.restart();s.restart_kms();sp.kill();sp.wait(timeout=10);services('sts')
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert s.api.get_object(Bucket=bucket,Key='default.txt')['Body'].read()==b'Updated encrypted configuration'
    run('destroy','-auto-approve');assert not any(b['Name']==bucket for b in s.api.list_buckets()['Buckets'])
