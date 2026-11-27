import json
import http.client
import shutil
import subprocess
from pathlib import Path

import pytest

from test_instances import ec2_client, vm_tools
from test_ec2_cpu_options import start, instance
from test_ec2_defaults import cleanup
from test_ec2_dhcp_native import guest_dns, live_dns


@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_terraform_dhcp_replacement_updates_running_guest(emulator,vm_tools,tmp_path,version):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-dhcp-guest',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.74.0','= '+version))
        lockfile='.terraform.lock.hcl' if version=='6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lockfile,work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color',*(variables if args[0]!='init' else [])],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    first=outputs();iid=first['instance_id']
    identity=guest_dns(ec2,iid,'development.internal','203.0.113.77')
    assert 'No changes' in run('plan','-detailed-exitcode')
    connection=http.client.HTTPConnection(instance(ec2,iid)['PublicIpAddress'],8080,timeout=10)
    try:
        connection.request('GET','/');before=json.loads(connection.getresponse().read())
        variables+=['-var=domain=staging.internal','-var=dns_server=127.0.0.2'];run('apply','-auto-approve')
        after=outputs()
        assert after['options_id']!=first['options_id']
        assert all(after[k]==first[k] for k in ['vpc_id','instance_id','volume_id'])
        assert live_dns(connection,before,'staging.internal','203.0.113.88')['identity']==identity
    finally:connection.close()
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);start(emulator,vm_tools)
    assert guest_dns(ec2,iid,'staging.internal','203.0.113.88')==identity
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
    assert len(ec2.describe_dhcp_options()['DhcpOptions'])==1
    cleanup(ec2,first['vpc_id'])
