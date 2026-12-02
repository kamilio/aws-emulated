import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_autoscaling import wait_for
from test_elbv2 import client,free_port
from test_instances import AMI,ec2_client,vm_tools
from test_discovered_logs import services


@pytest.mark.parametrize('remote',[False,True],ids=['combined','independent'])
@pytest.mark.parametrize('version',['6.70.0','5.100.0','6.74.0'])
def test_terraform_private_alb_application_import_update_restart_destroy(emulator,vm_tools,tmp_path,services,remote,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    qemu,qemu_img,image=vm_tools
    vm_args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    binary=None
    if remote:
        binary=os.environ.get('AWS_MOCK_ELBV2_NETWORK_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_ELBV2_NETWORK_BINARY to cli,elbv2')
        ep,ee,_=services('ec2',*vm_args)
        process,endpoint,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    else:
        process,endpoint,_=emulator(*vm_args)
        ee=endpoint
    api=client(endpoint);ec2=ec2_client(ee);port=free_port()
    env=dict(os.environ,TMPDIR=str(tmp_path.parent.resolve()))
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/elbv2',work)
    if version!='6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,env=env,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,(result.stdout+result.stderr)[-8000:]
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint,f'-var=listener_port={port}']
    if remote:variables+=['-var=service_endpoints='+json.dumps({'ec2':ee,'elbv2':endpoint})]
    session=requests.Session();session.trust_env=False
    def application(url):
        try:
            response=session.get(url,timeout=3);return response.status_code,response.text
        except requests.RequestException:return 0,''
    def ready(url):return wait_for(lambda:application(url),lambda result:result[0]==200 and 'Terraform launched a real Linux application' in result[1],timeout=120)
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables);first=output();url=f'http://{first["address"]}:{port}'
    ready(url);assert session.get(url+'/fixed/check',timeout=5).text=='initial response'
    assert 'PublicIpAddress' not in ec2.describe_instances(InstanceIds=[first['instance_id']])['Reservations'][0]['Instances'][0]
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    for resource,key in [('aws_lb.app','load_balancer_arn'),('aws_lb_target_group.app','target_group_arn'),('aws_lb_listener.app','listener_arn'),('aws_lb_listener_rule.fixed','rule_arn')]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,text=True,capture_output=True,check=True)
        run('import',*variables,resource,first[key])
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    port=free_port();variables[1]=f'-var=listener_port={port}';variables+=['-var=message=updated response','-var=health_path=/index.html']
    run('apply','-auto-approve',*variables);assert output()==first
    url=f'http://{first["address"]}:{port}';ready(url);assert session.get(url+'/fixed/check',timeout=5).text=='updated response'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);emulator(executable=binary);ready(url)
    if remote:
        ep.kill();ep.wait(timeout=15);services('ec2',*vm_args);ready(url)
    assert session.get(url+'/fixed/check',timeout=5).text=='updated response'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.describe_load_balancers()['LoadBalancers']==[]
    assert api.describe_target_groups()['TargetGroups']==[]
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[] and ec2.describe_volumes()['Volumes']==[]
