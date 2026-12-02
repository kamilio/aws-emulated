import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_firehose import start, objects, decode, description
from test_sns import client
from test_discovered_logs import services


@pytest.mark.parametrize('version',['5.100.0','6.70.0','6.74.0'])
@pytest.mark.parametrize('kinesis_source',[False,True])
def test_terraform_firehose_traffic_import_update_restart_and_destroy(emulator,tmp_path,version,kinesis_source):
    lifecycle(emulator,tmp_path,version,kinesis_source)


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_independent_kinesis_source_import_update_restart_destroy(emulator,tmp_path,version,services):
    lifecycle(emulator,tmp_path,version,True,services)


def lifecycle(emulator,tmp_path,version,kinesis_source,services=None):
    if services:
        children={kind:services(kind) for kind in ['kinesis','firehose','s3','iam','sts']}
        endpoint=services.endpoints['firehose']
        api,s3,kinesis=[client(services.endpoints[v],v) for v in ['firehose','s3','kinesis']]
    else:
        process,endpoint,_=start(emulator)
        api,s3,kinesis=[client(endpoint,v) for v in ['firehose','s3','kinesis']]
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/firehose',work)
    if version!='6.70.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint,'-var=kinesis_source='+str(kinesis_source).lower()]
    if services:variables.append('-var=service_endpoints='+json.dumps(services.endpoints))
    def run(*args,configured=True):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:],*(variables if configured else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,(result.stdout+result.stderr)[-10000:]
        return result.stdout
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def check(prefix,compression,count):
        body=b'\x00Terraform records\xff\n'
        if kinesis_source:kinesis.put_record(StreamName=saved['source'],PartitionKey='key',Data=body)
        else:api.put_record(DeliveryStreamName=saved['stream'],Record={'Data':body})
        values=objects(s3,saved['bucket'],count=count)
        item,=[v for v in values if v['Key'].startswith(prefix)]
        assert decode(s3.get_object(Bucket=saved['bucket'],Key=item['Key'])['Body'].read(),compression)==body
    run('init','-lockfile=readonly',configured=False);run('apply','-auto-approve');saved=output()
    assert 'No changes' in run('plan','-detailed-exitcode');check('development/','GZIP',1)
    subprocess.run([terraform,'state','rm','aws_kinesis_firehose_delivery_stream.events'],cwd=work,check=True,capture_output=True)
    # Import expects the stream ARN, not its name.
    result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_kinesis_firehose_delivery_stream.events',saved['arn']],cwd=work,text=True,capture_output=True,timeout=180)
    assert result.returncode==0,result.stdout+result.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=environment=staging','-var=compression=ZIP','-var=shard_count=2'];run('apply','-auto-approve')
    assert output()==saved and 'No changes' in run('plan','-detailed-exitcode')
    assert {v['Key']:v['Value'] for v in api.list_tags_for_delivery_stream(DeliveryStreamName=saved['stream'])['Tags']}=={'Environment':'staging','ManagedBy':'Terraform'}
    assert description(api,saved['stream'])['VersionId']=='2'
    if kinesis_source:
        assert description(api,saved['stream'])['DeliveryStreamType']=='KinesisStreamAsSource'
        assert kinesis.describe_stream_summary(StreamName=saved['source'])['StreamDescriptionSummary']['OpenShardCount']==2
    if services:
        for child,_,_ in children.values():child.kill();child.wait(timeout=15)
        for kind in children:services(kind)
    else:
        process.kill();process.wait(timeout=15);start(emulator)
    check('staging/','ZIP',2)
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_delivery_streams()['DeliveryStreamNames']==[] and s3.list_buckets()['Buckets']==[]
    if kinesis_source:assert kinesis.list_streams()['StreamNames']==[]
