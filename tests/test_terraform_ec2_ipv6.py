import json
import shutil
import subprocess
from pathlib import Path

from test_ec2_ipv6 import start
from test_ec2_acls import client


def test_terraform_ipv6_enable_import_update_restart_and_destroy(emulator, tmp_path):
    process, endpoint, _ = start(emulator)
    api=client(endpoint,account='test')
    terraform=str(Path('.tools/terraform').resolve())
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/ec2-ipv6',work)
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        command=[terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]]
        result=subprocess.run(command,cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():
        return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly')
    run('apply','-auto-approve')
    original=outputs();assert original['addresses']==[]
    variables+=['-var=ipv6=true']
    run('apply','-auto-approve')
    enabled=outputs()
    assert {k:v for k,v in enabled.items() if k!='addresses'}=={k:v for k,v in original.items() if k!='addresses'}
    assert len(enabled['addresses'])==1
    assert 'No changes' in run('plan','-detailed-exitcode')
    for kind,name in [('vpc','vpc'),('subnet','subnet'),('network_interface','interface')]:
        address='aws_'+kind+'.app'
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
        run('import',address,enabled[name])
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables+=['-var=addresses=3']
    run('apply','-auto-approve');updated=outputs()
    assert len(updated['addresses'])==3 and set(enabled['addresses'])<=set(updated['addresses'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=10);start(emulator)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables[-1]='-var=addresses=1'
    run('apply','-auto-approve');assert len(outputs()['addresses'])==1
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not api.describe_vpcs(Filters=[{'Name':'tag:Name','Values':['ipv6-development']}])['Vpcs']
    assert not api.describe_network_interfaces(Filters=[{'Name':'tag:Name','Values':['ipv6-interface']}])['NetworkInterfaces']
