"""Firehose and S3 share their checkpoint transaction while Terraform owns remote KMS."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_discovered_logs import services
from test_s3_discovered_kms import independent
from test_lambda_s3 import client
from test_firehose import decode,objects


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_encrypted_delivery_import_update_restart_destroy(independent,services,tmp_path,monkeypatch,version):
    s=independent;iam_process,_,_=services('iam');sts_process,_,_=services('sts')
    temporary=tmp_path/'t';temporary.mkdir();monkeypatch.setenv('TMPDIR',str(temporary))
    work=tmp_path/'tf';shutil.copytree('tests/terraform/firehose',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve());api=client(s.endpoint,'firehose')
    variables=['-var=endpoint='+s.endpoint,'-var=service_endpoints='+json.dumps(services.endpoints),'-var=encrypt=true']
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*([] if args[0]=='init' else variables),*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,(result.stdout+result.stderr)[-12000:]
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def check(prefix,compression,count):
        body=b'\x00Terraform encrypted output\xff'
        api.put_record(DeliveryStreamName=saved['stream'],Record={'Data':body})
        items=objects(s.api,saved['bucket'],count=count);item,=[v for v in items if v['Key'].startswith(prefix)]
        result=s.api.get_object(Bucket=saved['bucket'],Key=item['Key'])
        assert result['SSEKMSKeyId']==key and decode(result['Body'].read(),compression)==body
    run('init','-lockfile=readonly');run('apply','-auto-approve');saved=output()
    key=api.describe_delivery_stream(DeliveryStreamName=saved['stream'])['DeliveryStreamDescription']['Destinations'][0]['ExtendedS3DestinationDescription']['EncryptionConfiguration']['KMSEncryptionConfig']['AWSKMSKeyARN']
    assert 'No changes' in run('plan','-detailed-exitcode');check('development/','GZIP',1)
    for address,identifier in [('aws_kinesis_firehose_delivery_stream.events',saved['arn']),('aws_s3_bucket.events',saved['bucket']),('aws_kms_key.delivery[0]',key.rsplit('/',1)[1])]:
        subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True);run('import',address,identifier)
    run('plan','-out=import.plan')
    plan=json.loads(subprocess.check_output([terraform,'show','-json','import.plan'],cwd=work))
    changes=[v for v in plan.get('resource_changes',[]) if v['change']['actions']!=['no-op']]
    expected={'aws_s3_bucket.events':{'force_destroy':(None if version=='5.100.0' else False,True)},'aws_kms_key.delivery[0]':{'bypass_policy_lockout_safety_check':(None,False),'deletion_window_in_days':(None,7)}}
    assert {v['address'] for v in changes}==set(expected)
    for resource in changes:
        change=resource['change'];assert change['actions']==['update']
        assert {k:(v,change['after'].get(k)) for k,v in change['before'].items() if v!=change['after'].get(k)}==expected[resource['address']]
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging','-var=compression=ZIP'];run('apply','-auto-approve')
    s.restart();s.restart_kms()
    for process in [iam_process,sts_process]:process.kill();process.wait(timeout=10)
    services('iam');services('sts')
    check('staging/','ZIP',2);assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve');assert api.list_delivery_streams()['DeliveryStreamNames']==[]
    assert not any(bucket['Name']==saved['bucket'] for bucket in s.api.list_buckets()['Buckets'])
