import json
import os
import shutil
import subprocess
import time
import urllib.parse
from pathlib import Path

import pytest
import requests
from test_ec2_egress import external_servers
from test_ec2_network import request
from test_instances import AMI, ec2_client, vm_tools, wait_application


@pytest.mark.parametrize('version',['6.74.0','5.100.0','6.70.0'])
def test_terraform_private_nat_traffic_import_route_changes_restart_and_destroy(emulator,vm_tools,external_servers,tmp_path,version):
    qemu,qemu_img,image=vm_tools
    def start():return emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}',executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    process,endpoint,database=start();ec2=ec2_client(endpoint)
    host,server,udp_port=external_servers
    work=tmp_path/'terraform';terraform=str(Path('.tools/terraform').resolve())
    shutil.copytree('tests/terraform/ec2-egress',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        lock='.terraform.lock.hcl' if version=='6.70.0' else version+'.lock.hcl'
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/lock,work/'.terraform.lock.hcl')
    variables=['-var=endpoint='+endpoint]
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(variables if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=300)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    def outputs():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    before=outputs();public,private=before['guests']
    assert public['PublicIpAddress'] and not private['PublicIpAddress']
    with requests.Session() as session:
        session.trust_env=False
        def fetch(path):
            url='http://'+private['PrivateIpAddress']+':8080'+path
            result=request(session,public,'/fetch?url='+urllib.parse.quote(url,safe=''))
            assert 'error' not in result,result
            return result['response']
        def ready():
            wait_application(public['PublicIpAddress'],ec2,public['InstanceId'])
            deadline=time.monotonic()+150
            while True:
                try:return fetch('/')['identity']
                except AssertionError:
                    assert time.monotonic()<deadline,ec2.get_console_output(InstanceId=private['InstanceId'])
                    time.sleep(1)
        identity=ready()
        def check(allowed):
            for path in [f'/stream?ip={host}&port={server.server_port}',f'/datagram?ip={host}&port={udp_port}']:
                result=fetch(path)
                assert ('error' not in result)==allowed,result
                if allowed:assert result['remote']=='external-host' and result['source']==host,result
        check(True)
        result=fetch(f'/probe?transport=udp&ip={host}&port={udp_port}')
        assert result['correct'] and result['received']==59904,result
        assert 'No changes' in run('plan','-detailed-exitcode')
        for address,identifier in [('aws_nat_gateway.app',before['nat']),('aws_route.private',before['private_table']+'_0.0.0.0/0')]:
            subprocess.check_call([terraform,'state','rm',address],cwd=work,stdout=subprocess.DEVNULL)
            run('import',address,identifier)
            assert 'No changes' in run('plan','-detailed-exitcode')
        for setting in ['internet_route','use_nat']:
            run('apply','-auto-approve','-var='+setting+'=false');check(False)
            assert outputs()==before
            assert 'No changes' in run('plan','-detailed-exitcode','-var='+setting+'=false')
            run('apply','-auto-approve');check(True)
            assert outputs()==before
            assert 'No changes' in run('plan','-detailed-exitcode')
        process.kill();process.wait(timeout=15);start()
        assert ready()==identity
        check(True)
        assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not ec2.describe_volumes()['Volumes']
    assert not ec2.describe_addresses()['Addresses']
    assert not list(database.with_suffix('.ec2').iterdir())
