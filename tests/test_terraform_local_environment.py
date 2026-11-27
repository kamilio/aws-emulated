import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from cryptography import x509

from test_acm import client as acm_client
from test_autoscaling import client as scaling_client,wait_for
from test_elbv2 import client as elb_client,free_port
from test_elbv2_tls import request
from test_instances import AMI,ec2_client,vm_tools
from test_route53 import client as dns_client
from test_route53_dns import query,values


@pytest.mark.parametrize('version', ['6.70.0', '6.74.0'])
def test_terraform_dns_tls_autoscaling_real_private_apps_restart_destroy(emulator,vm_tools,tmp_path,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    qemu,qemu_img,image=vm_tools;dns_port=free_port();port=free_port()
    binary=os.environ.get('AWS_MOCK_LOCAL_ENVIRONMENT_BINARY')
    process,endpoint,_=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}','--dns-bind',f'127.0.0.1:{dns_port}',executable=binary)
    api=elb_client(endpoint);asg=scaling_client(endpoint);ec2=ec2_client(endpoint);acm=acm_client(endpoint);route53=dns_client(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/local-environment',work)
    if version != '6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=300)
        assert result.returncode==0,(result.stdout+result.stderr)[-10000:]
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint,f'-var=listener_port={port}']
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    first=output();hostname=first['hostname'].rstrip('.');tg=first['target_group_arn']
    cert=acm.get_certificate(CertificateArn=first['certificate_arn'])
    root=(x509.load_pem_x509_certificate(cert['CertificateChain'].encode()),None)
    def healthy(count):return wait_for(lambda:api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'],lambda rows:len(rows)==count and all(r['TargetHealth']['State']=='healthy' for r in rows),timeout=180)
    def greeting():
        addresses=values(query('127.0.0.1',dns_port,hostname));assert addresses=={first['address']}
        headers,body,_,_=request(next(iter(addresses)),port,root,name=hostname)
        return body.decode().strip() if b'200 OK' in headers else ''
    initial=healthy(1)[0]['Target']['Id'];assert greeting()=='version-one'
    assert 'PublicIpAddress' not in ec2.describe_instances(InstanceIds=[initial])['Reservations'][0]['Instances'][0]
    assert route53.get_hosted_zone(Id=first['zone_id'])['HostedZone']['Config']['PrivateZone'] is True
    validation=acm.describe_certificate(CertificateArn=first['certificate_arn'])['Certificate']['DomainValidationOptions'][0]['ResourceRecord']
    assert values(query('127.0.0.1',dns_port,validation['Name'],'CNAME'))=={validation['Value']}
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=greeting=version-two','-var=capacity=2'];run('apply','-auto-approve',*variables)
    healthy(2);assert {greeting() for _ in range(4)}=={'version-one','version-two'}
    before={i['InstanceId'] for i in asg.describe_auto_scaling_groups(AutoScalingGroupNames=[first['group_name']])['AutoScalingGroups'][0]['Instances']}
    process.kill();process.wait(timeout=10);emulator(executable=binary);healthy(2)
    def greetings():
        try:return {greeting() for _ in range(4)}
        except (OSError,ValueError):return set()
    wait_for(greetings,lambda result:result=={'version-one','version-two'},timeout=180)
    assert {i['InstanceId'] for i in asg.describe_auto_scaling_groups(AutoScalingGroupNames=[first['group_name']])['AutoScalingGroups'][0]['Instances']}==before
    assert acm.get_certificate(CertificateArn=first['certificate_arn'])['CertificateChain']==cert['CertificateChain']
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert route53.list_hosted_zones()['HostedZones']==[] and acm.list_certificates()['CertificateSummaryList']==[]
    assert api.describe_load_balancers()['LoadBalancers']==[] and asg.describe_auto_scaling_groups()['AutoScalingGroups']==[]
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[] and ec2.describe_volumes()['Volumes']==[]
