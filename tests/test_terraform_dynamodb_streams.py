import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_dynamodb_streams import records
from test_sns import client as service


def test_terraform_dynamodb_stream_enable_import_update_disable_restart_destroy(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator();streams=service(endpoint,'dynamodbstreams')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/dynamodb-streams',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint]
    def run(*args,variable=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variable else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly',variable=False);run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    initial=outputs();arn=initial['stream'];assert arn.endswith('/stream/'+initial['label'])
    shard=streams.describe_stream(StreamArn=arn)['StreamDescription']['Shards'][0]['ShardId']
    events=records(streams,arn,shard);assert len(events)==1 and events[0]['eventName']=='INSERT'
    assert events[0]['dynamodb']['NewImage']['value']=={'S':'development'}
    subprocess.run([terraform,'state','rm','aws_dynamodb_table.app'],cwd=work,capture_output=True,check=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_dynamodb_table.app',initial['table']],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=value=staging']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    events=records(streams,arn,shard)
    assert events[-1]['dynamodb']['NewImage']['value']=={'S':'staging'}
    variables+=['-var=enabled=false']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    assert streams.describe_stream(StreamArn=arn)['StreamDescription']['StreamStatus']=='DISABLED'
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=enabled=true','-var=view=NEW_IMAGE']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    updated=outputs();assert updated['stream']!=arn
    current_shard=streams.describe_stream(StreamArn=updated['stream'])['StreamDescription']['Shards'][0]['ShardId']
    variables+=['-var=value=after-restart']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    events=records(streams,updated['stream'],current_shard)
    assert events[-1]['dynamodb']['NewImage']['value']=={'S':'after-restart'} and 'OldImage' not in events[-1]['dynamodb']
    run('destroy','-auto-approve')
    assert service(endpoint,'dynamodb').list_tables()['TableNames']==[]
    assert records(streams,updated['stream'],current_shard)[-1]['eventName']=='REMOVE'
    assert len(streams.list_streams(TableName=initial['table'])['Streams'])==2
