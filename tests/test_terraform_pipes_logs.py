"""Real Terraform creates encrypted independent Pipes execution logs and updates destinations."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_discovered_logs import services
from test_pipes import client,receive,until
from test_pipes_logs import logged,pending


@pytest.mark.parametrize('provider',['5.100.0','6.74.0'])
def test_independent_encrypted_pipe_logs_lifecycle(services,tmp_path,provider):
    processes={service:services(service)[0] for service in ['pipes','sqs','sts','logs','kms']}
    api=client(services.endpoints['pipes']);sqs=client(services.endpoints['sqs'],'sqs');logs=client(services.endpoints['logs'],'logs')
    terraform=str(Path('.tools/terraform').resolve());work=tmp_path/'terraform';shutil.copytree('tests/terraform/pipes-logs',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('6.74.0',provider))
    variables=['-var=endpoints='+json.dumps(services.endpoints)]
    def run(command,*args):
        result=subprocess.run([terraform,command,'-input=false','-no-color',*([] if command=='init' else variables),*args],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init');run('apply','-auto-approve');values=output()
    def deliver(revision,count=1):
        sqs.send_message(QueueUrl=values['source'],MessageBody=json.dumps({'kind':'keep','value':'encrypted pipe delivery'}))
        assert json.loads(receive(sqs,values['target'])[0]['Body'])=={'revision':revision,'value':'encrypted pipe delivery'}
        rows=logged(logs,values['log_groups'][revision],count=count)
        if revision=='one':assert any('awsRequest' in row for row in rows)
        else:assert all(not {'payload','awsRequest','awsResponse'} & row.keys() for row in rows)
        until(lambda:pending(tmp_path/'pipes/state.sqlite')==0)
        assert b'encrypted pipe delivery' not in (tmp_path/'logs/state.sqlite').read_bytes()
    deliver('one');assert 'No changes' in run('plan','-detailed-exitcode')
    for address,identifier in [('aws_pipes_pipe.events',values['pipe'])]+[(f'aws_cloudwatch_log_group.execution["{key}"]',name) for key,name in values['log_groups'].items()]:
        subprocess.run([terraform,'state','rm',address],cwd=work,capture_output=True,check=True)
        run('import',address,identifier)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=revision=two'];run('apply','-auto-approve');deliver('two')
    for service,process in processes.items():
        process.kill();process.wait(timeout=10);services(service)
    deliver('two',count=2);assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_pipes()['Pipes']==[] and logs.describe_log_groups()['logGroups']==[]
    assert sqs.list_queues().get('QueueUrls',[])==[]
    assert pending(tmp_path/'pipes/state.sqlite')==0
