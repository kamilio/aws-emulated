import json
import shutil
import subprocess
import time
from pathlib import Path

import pytest
from test_dynamodb_ttl import description, wait_items
from test_dynamodb_streams import records
from test_sns import client as service


def test_terraform_dynamodb_ttl_import_rename_disable_remove_restart_destroy(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,database=emulator();ddb=service(endpoint,'dynamodb');streams=service(endpoint,'dynamodbstreams')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/dynamodb-ttl',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    variables=['-var=endpoint='+endpoint]
    def run(*args,variable=True):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if variable else [])],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly',variable=False);run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    initial=outputs();name=initial['table'];arn=initial['stream']
    shard=streams.describe_stream(StreamArn=arn)['StreamDescription']['Shards'][0]['ShardId']
    assert initial['ttl']==[{'attribute_name':'expires','enabled':True}]
    ddb.put_item(TableName=name,Item={'pk':{'S':'expired'},'expires':{'N':str(int(time.time())-30)}})
    wait_items(database,1)
    assert records(streams,arn,shard)[-1]['userIdentity']['PrincipalId']=='dynamodb.amazonaws.com'
    subprocess.run([terraform,'state','rm','aws_dynamodb_table.app'],cwd=work,capture_output=True,check=True)
    imported=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_dynamodb_table.app',name],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode==0,imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode')
    # Provider 6.70 sends the new setting directly; AWS requires disabling the old
    # attribute before renaming it. A single enabled-to-enabled rename must fail.
    variables+=['-var=attribute=ttl.changed']
    renamed=subprocess.run([terraform,'apply','-auto-approve','-input=false','-no-color',*variables],cwd=work,text=True,capture_output=True,timeout=120)
    assert renamed.returncode!=0 and 'ValidationException' in renamed.stderr
    assert description(ddb,name)=={'TimeToLiveStatus':'ENABLED','AttributeName':'expires'}
    variables+=['-var=attribute=expires','-var=enabled=false']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=attribute=ttl.changed','-var=enabled=true']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    assert description(ddb,name)=={'TimeToLiveStatus':'ENABLED','AttributeName':'ttl.changed'}
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode')
    ddb.put_item(TableName=name,Item={'pk':{'S':'after-restart'},'ttl.changed':{'N':str(int(time.time())-30)}})
    wait_items(database,1)
    variables+=['-var=enabled=false']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    assert description(ddb,name)=={'TimeToLiveStatus':'DISABLED'}
    ddb.put_item(TableName=name,Item={'pk':{'S':'disabled'},'ttl.changed':{'N':str(int(time.time())-30)}})
    assert len(ddb.scan(TableName=name)['Items'])==2
    variables+=['-var=enabled=true']
    run('apply','-auto-approve');wait_items(database,1)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=configured=false']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    # TTL is Optional+Computed: omitting the block preserves the enabled setting.
    assert description(ddb,name)=={'TimeToLiveStatus':'ENABLED','AttributeName':'ttl.changed'}
    variables+=['-var=configured=true','-var=enabled=false']
    run('apply','-auto-approve');assert 'No changes' in run('plan','-detailed-exitcode')
    assert description(ddb,name)=={'TimeToLiveStatus':'DISABLED'}
    run('destroy','-auto-approve')
    assert ddb.list_tables()['TableNames']==[]
