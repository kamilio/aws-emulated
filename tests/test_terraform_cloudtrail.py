import json
from pathlib import Path
import shutil
import subprocess
import time

import pytest
from test_discovered_logs import services, until
from test_sns import client
from test_cloudtrail import delivered, event
from test_cloudtrail_logs import captured


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_cloudtrail_independent_terraform_lifecycle(services,tmp_path,version):
    cp,endpoint,_=services('cloudtrail');api=client(endpoint,'cloudtrail')
    sp,endpoint,_=services('s3');s3=client(endpoint,'s3')
    ip,endpoint,_=services('iam')
    lp,endpoint,_=services('logs');logs=client(endpoint,'logs')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/cloudtrail',work)
    config=work/'main.tf';config.write_text(config.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    variables={'endpoints':services.endpoints};terraform=str(Path('.tools/terraform').resolve())
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags=[] if args[0]=='state' else ['-input=false','-no-color']
        result=subprocess.run([terraform,args[0],*flags,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,(result.stdout+result.stderr)[-18000:]
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    arn=api.describe_trails()['trailList'][0]['TrailARN']
    created=until(lambda:event(api,'CreateUser'))[0]
    assert created['requestParameters']['userName']=='terraform-cloudtrail-user'
    assert created['responseElements']['user']['userName']=='terraform-cloudtrail-user'
    assert created['responseElements']['user']['arn'].endswith(':user/terraform-cloudtrail-user')
    def exercise(prefix):
        s3.put_object(Bucket='terraform-cloudtrail-app',Key='selected/'+prefix,Body=b'private application bytes')
        found=until(lambda:[item for item in delivered(s3,'terraform-cloudtrail-audit','PutObject') if item[1]['requestParameters']['key']=='selected/'+prefix])
        assert found[0][0].startswith(prefix+'/AWSLogs/')
        assert found[0][1]['eventCategory']=='Data'
        output=until(lambda:[e for e in captured(logs,'/aws/cloudtrail/terraform') if e['eventName']=='PutObject' and e['requestParameters']['key']=='selected/'+prefix])
        assert output==[found[0][1]]
    exercise('one')
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('state','rm','aws_cloudtrail.app');run('import','aws_cloudtrail.app',arn)
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('state','rm','aws_cloudwatch_log_group.audit');run('import','aws_cloudwatch_log_group.audit','/aws/cloudtrail/terraform')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables['revision']='two';run('apply','-auto-approve');exercise('two')
    changed=until(lambda:[e for e in event(api,'TagUser') if e['requestParameters'].get('tags')==[{'key':'Revision','value':'two'}]])
    assert changed[0]['responseElements'] is None
    api.add_tags(ResourceId=arn,TagsList=[{'Key':'Revision','Value':'drift'}]);run('apply','-auto-approve')
    assert api.list_tags(ResourceIdList=[arn])['ResourceTagList'][0]['TagsList']==[{'Key':'Revision','Value':'two'}]
    for process in [cp,sp,ip,lp]:process.kill();process.wait(timeout=10)
    services('cloudtrail');services('s3');services('iam');services('logs')
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert len([e for e in captured(logs,'/aws/cloudtrail/terraform') if e['eventName']=='PutObject'])==2
    assert len(delivered(s3,'terraform-cloudtrail-audit','PutObject'))==2
    variables['logging']=False;run('apply','-auto-approve')
    s3.put_object(Bucket='terraform-cloudtrail-app',Key='selected/stopped',Body=b'not recorded')
    time.sleep(.5);assert len(delivered(s3,'terraform-cloudtrail-audit','PutObject'))==2
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert logs.describe_log_groups()['logGroups']==[]
    assert api.describe_trails()['trailList']==[] and s3.list_buckets()['Buckets']==[]
