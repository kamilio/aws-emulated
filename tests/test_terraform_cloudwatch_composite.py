import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_discovered_logs import services
from test_cloudwatch_composite import info, set_state
from test_cloudwatch_discovered_alarms import decoded
from test_sns import client


@pytest.mark.parametrize('independent',[False,True])
@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_terraform_composite_lifecycle(emulator,services,tmp_path,independent,version):
    if independent:
        sns_process,sns_endpoint,_=services('sns')
        _,sqs_endpoint,_=services('sqs')
        process,endpoint,_=services('cloudwatch')
    else:
        process,endpoint,_=emulator();sns_endpoint=sqs_endpoint=endpoint
    api=client(endpoint,'cloudwatch');sqs=client(sqs_endpoint,'sqs')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/cloudwatch-composite',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    base=['-var=endpoint='+endpoint,'-var=service_endpoints='+json.dumps({'cloudwatch':endpoint,'sns':sns_endpoint,'sqs':sqs_endpoint})]
    variables=base.copy()
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    outputs=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work));url=outputs['queue']['value']
    assert json.loads(decoded(sqs,url)[0]['Message'])['NewStateValue']=='OK'
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,name in [('parent','composite-parent'),('root','composite-root')]:
        subprocess.check_call([terraform,'state','rm','aws_cloudwatch_composite_alarm.'+resource],cwd=work,stdout=subprocess.DEVNULL)
        run('import','aws_cloudwatch_composite_alarm.'+resource,name)
    assert 'No changes' in run('plan','-detailed-exitcode')
    set_state(api,'composite-child','ALARM')
    assert json.loads(decoded(sqs,url)[0]['Message'])['NewStateValue']=='ALARM'
    assert info(api,'composite-root')['StateValue']=='ALARM'
    assert info(api,'composite-parent')['ActionsSuppressorWaitPeriod']==2
    set_state(api,'composite-maintenance','ALARM')
    assert info(api,'composite-parent')['ActionsSuppressedBy']=='Alarm'
    set_state(api,'composite-child','OK')
    assert info(api,'composite-parent')['StateValue']=='OK'
    variables[:]=[*base,'-var=revision=second'];run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert info(api,'composite-parent')['AlarmRule'].startswith('NOT OK(')
    assert api.list_tags_for_resource(ResourceARN=info(api,'composite-parent')['AlarmArn'])['Tags']==[{'Key':'Revision','Value':'second'}]
    assert info(api,'composite-parent')['ActionsSuppressorWaitPeriod']==1
    assert info(api,'composite-parent')['ActionsSuppressorExtensionPeriod']==2
    process.kill();process.wait(timeout=10)
    if independent:
        sns_process.kill();sns_process.wait(timeout=10);services('sns');services('cloudwatch')
    else:emulator()
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert info(api,'composite-parent')['ActionsSuppressedBy']=='Alarm'
    set_state(api,'composite-maintenance','OK')
    assert info(api,'composite-parent')['ActionsSuppressedBy']=='ExtensionPeriod'
    assert json.loads(decoded(sqs,url)[0]['Message'])['NewStateValue']=='OK'
    variables.append('-var=suppression=false');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert 'ActionsSuppressor' not in info(api,'composite-parent')
    set_state(api,'composite-child','ALARM')
    assert json.loads(decoded(sqs,url)[0]['Message'])['NewStateValue']=='ALARM'
    run('destroy','-auto-approve')
    assert api.describe_alarms(AlarmTypes=['MetricAlarm','CompositeAlarm'])['CompositeAlarms']==[]
    assert api.describe_alarms()['MetricAlarms']==[]
