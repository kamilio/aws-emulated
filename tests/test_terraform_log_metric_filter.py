import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_logs import client
from test_cloudwatch_metrics import client as metrics
from test_cloudwatch_alarms import recent, state
from test_logs_metrics import points


def test_terraform_log_metrics_updates_import_restart_and_alarm_evaluation(emulator,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    process,endpoint,_=emulator();api,cw=client(endpoint),metrics(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/log-metric-filter',work)
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=120)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly')
    variables=['-var=endpoint='+endpoint]
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    outputs={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    at=int(recent().timestamp()*1000)
    def logs(*messages):
        api.put_log_events(logGroupName=outputs['group_name'],logStreamName=outputs['stream_name'],
            logEvents=[{'timestamp':at+i,'message':message} for i,message in enumerate(messages)])
    logs('ERROR first','ERROR second','{"bytes":42,"region":"eu"}')
    assert points(cw)[0]['Sum']==2
    assert points(cw,name='Bytes',dimensions=[{'Name':'Region','Value':'eu'}])[0]['Sum']==42
    state(cw,'ALARM','application-log-errors')
    subprocess.run([terraform,'state','rm','aws_cloudwatch_log_metric_filter.errors'],cwd=work,check=True,capture_output=True,timeout=30)
    result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_cloudwatch_log_metric_filter.errors',outputs['group_name']+':application-errors'],cwd=work,text=True,capture_output=True,timeout=120)
    assert result.returncode==0,result.stdout+result.stderr
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=metric_value=3','-var=filter_pattern=WARN']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    logs('WARN after update')
    assert points(cw)[0]['Sum']==5
    process.kill();process.wait(timeout=10);emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert points(cw)[0]['Sum']==5
    run('destroy','-auto-approve',*variables)
    assert api.describe_metric_filters()['metricFilters']==[]
    assert cw.describe_alarms()['MetricAlarms']==[]
    assert points(cw)[0]['Sum']==5
