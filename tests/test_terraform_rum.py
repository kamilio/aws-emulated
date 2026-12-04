"""RUM Terraform resources with independent RUM and STS processes."""
import json
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services
from test_rum import client


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_monitor_import_update_restart_and_destroy(services,tmp_path,monkeypatch,version):
    process,endpoint,_=services('rum');sts,sts_endpoint,_=services('sts')
    api=client(endpoint,'000000000000')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/rum',work)
    scratch=tmp_path.parent/'scratch';scratch.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(scratch))
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.74.0','= '+version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    variables=['-var=endpoint='+endpoint,'-var=sts_endpoint='+sts_endpoint]
    def run(*args):
        supplied=[] if args[0]=='init' else variables
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*supplied,*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    outputs=json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))
    resource=outputs['arn']['value'];identifier=outputs['id']['value'];name='local-application'
    assert resource=='arn:aws:rum:us-east-1:000000000000:appmonitor/'+name
    assert api.get_app_monitor(Name=name)['AppMonitor']['Id']==identifier
    assert 'No changes' in run('plan','-detailed-exitcode')
    subprocess.run([terraform,'state','rm','aws_rum_app_monitor.application'],cwd=work,check=True,capture_output=True)
    run('import','aws_rum_app_monitor.application',name)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=revision=two','-var=sample_rate=0.75','-var=domains=["localhost","new.example.com"]']
    run('apply','-auto-approve')
    current=api.get_app_monitor(Name=name)['AppMonitor']
    assert current['Id']==identifier and current['DomainList']==['localhost','new.example.com'] and 'Domain' not in current
    assert current['AppMonitorConfiguration']['SessionSampleRate']==.75
    assert current['AppMonitorConfiguration']['AllowCookies'] is False
    assert current['AppMonitorConfiguration']['FavoritePages']==['/two/home']
    assert current['Tags']=={'ManagedBy':'Terraform','Revision':'two'}
    assert current['DataStorage']=={'CwLog':{'CwLogEnabled':True}}
    assert api.list_tags_for_resource(ResourceArn=resource)['Tags']==current['Tags']
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);services('rum')
    sts.terminate();assert sts.wait(timeout=15)==0;services('sts')
    assert api.get_app_monitor(Name=name)['AppMonitor']==current
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.list_app_monitors()['AppMonitorSummaries']==[]
